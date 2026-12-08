// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bufio"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"slices"
	"strings"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const csgWriteBufBytes = 64 << 10

type csgWriterOptions struct {
	segmentSeq          uint64
	isL1                bool
	zstdPool            *zstdCodecPool
	subBlockMaxSeries   int
	subBlockMaxBytes    int
	tier1MaxLabelValues int
	postingsWriteCap    int
	tocWriteCap         int
	faultHooks          *StorageFaultHooks
	faultOp             string
	relPath             string
}

type pendingSeries struct {
	labels          []pipeline.LabelPair
	chunks          []encodedChunk
	lastTimestampMs int64
	exemplar        *csgExemplar
	chunkBytes      uint64
}

type subBlockBuf struct {
	series            []pendingSeries
	symbols           map[string]struct{}
	symBytes          int
	totalLabelPairs   int
	totalChunks       int
	totalChunkBytes   uint64
	exemplarCount     int
	totalExLabelPairs int
}

func (b *subBlockBuf) reset() {
	b.series = b.series[:0]
	clear(b.symbols)
	b.symBytes = 0
	b.totalLabelPairs = 0
	b.totalChunks = 0
	b.totalChunkBytes = 0
	b.exemplarCount = 0
	b.totalExLabelPairs = 0
}

func (b *subBlockBuf) uncompressedIndexBytes() int {
	return csgSubIndexFixedHeader +
		len(b.symbols)*8 + b.symBytes +
		len(b.series)*csgSeriesDescDiskBytes +
		b.totalLabelPairs*8 +
		b.totalChunks*csgChunkDescDiskBytes +
		b.exemplarCount*csgExemplarDescDiskSize +
		b.totalExLabelPairs*8
}

func (b *subBlockBuf) additionalIndexBytes(ps pendingSeries) int {
	delta := csgSeriesDescDiskBytes + len(ps.labels)*8 + len(ps.chunks)*csgChunkDescDiskBytes
	var seenLocal map[string]struct{}
	addSym := func(str string) {
		if _, ok := b.symbols[str]; ok {
			return
		}
		if seenLocal == nil {
			seenLocal = make(map[string]struct{}, len(ps.labels)*2)
		}
		if _, ok := seenLocal[str]; ok {
			return
		}
		seenLocal[str] = struct{}{}
		delta += 8 + len(str)
	}
	for _, lp := range ps.labels {
		addSym(lp.Name)
		addSym(lp.Value)
	}
	if ps.exemplar != nil {
		delta += csgExemplarDescDiskSize + len(ps.exemplar.Labels)*8
		for _, lp := range ps.exemplar.Labels {
			addSym(lp.Name)
			addSym(lp.Value)
		}
	}
	return delta
}

func (b *subBlockBuf) add(ps pendingSeries) {
	if b.symbols == nil {
		b.symbols = make(map[string]struct{}, 64)
	}
	addSym := func(str string) {
		if _, ok := b.symbols[str]; ok {
			return
		}
		b.symbols[str] = struct{}{}
		b.symBytes += len(str)
	}
	for _, lp := range ps.labels {
		addSym(lp.Name)
		addSym(lp.Value)
	}
	if ps.exemplar != nil {
		b.exemplarCount++
		b.totalExLabelPairs += len(ps.exemplar.Labels)
		for _, lp := range ps.exemplar.Labels {
			addSym(lp.Name)
			addSym(lp.Value)
		}
	}
	b.series = append(b.series, ps)
	b.totalLabelPairs += len(ps.labels)
	b.totalChunks += len(ps.chunks)
	b.totalChunkBytes += ps.chunkBytes
}

type labelPostingBuilder struct {
	metricOrds []uint32
	lastMetric uint32
	hasMetric  bool
	overflow   bool
	values     map[string][]uint32
}

// csgWriter streams canonically ordered metric series into an immutable
// little-endian .csg v1 segment file with mode 0600.
type csgWriter struct {
	file    *os.File
	bw      *bufio.Writer
	written int64
	closed  bool

	segmentSeq          uint64
	flags               uint16
	zstdPool            *zstdCodecPool
	subBlockMaxSeries   int
	subBlockMaxBytes    int
	tier1MaxLabelValues int
	postingsWriteCap    int
	tocWriteCap         int

	hasMetric         bool
	curMetric         string
	curMetricOrd      uint32
	curMetricMinTS    int64
	curMetricMaxTS    int64
	curMetricHasTS    bool
	curMetricSeries   uint32
	curMetricSubBlks  []csgSubBlockRef
	lastLabels        []pipeline.LabelPair
	subBuf            subBlockBuf
	tocMetrics        []csgTOCMetric
	tocFinishedBytes  int
	postings          map[string]*labelPostingBuilder
	segHasTS          bool
	segMinTS          int64
	segMaxTS          int64
	totalSeries       uint32
	rawSubIdxScratch  []byte
	rawSectionScratch []byte
}

func newCSGWriterInRoot(root *os.Root, relPath string, opts csgWriterOptions) (*csgWriter, error) {
	if root == nil {
		return nil, errors.New("history: nil os.Root for csg writer")
	}
	openOp := "csg_open"
	if opts.faultOp != "" {
		openOp = opts.faultOp + "_open"
	}
	if err := opts.faultHooks.beforeOpen(openOp, relPath); err != nil {
		return nil, fmt.Errorf("history: create csg file: %w", err)
	}
	f, err := root.OpenFile(relPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("history: create csg file: %w", err)
	}
	if opts.relPath == "" {
		opts.relPath = relPath
	}
	w, err := newCSGWriter(f, opts)
	if err != nil {
		_ = f.Close()
		_ = root.Remove(relPath)
		return nil, err
	}
	return w, nil
}

func newCSGWriter(f *os.File, opts csgWriterOptions) (*csgWriter, error) {
	if f == nil {
		return nil, errors.New("history: nil file for csg writer")
	}
	if opts.zstdPool == nil {
		opts.zstdPool = defaultZstdPool
	}
	if opts.subBlockMaxSeries <= 0 {
		opts.subBlockMaxSeries = config.HistorySubBlockMaxSeries
	}
	if opts.subBlockMaxBytes <= 0 {
		opts.subBlockMaxBytes = config.HistorySubBlockMaxBytes
	}
	if opts.tier1MaxLabelValues <= 0 {
		opts.tier1MaxLabelValues = config.HistoryTier1MaxLabelValues
	}
	if opts.postingsWriteCap <= 0 {
		opts.postingsWriteCap = csgPostingsWriteCapBytes
	}
	if opts.postingsWriteCap < 5 {
		opts.postingsWriteCap = 5 // minimum postings header: flags(1) + labelCount(4)
	}
	if opts.tocWriteCap <= 0 {
		opts.tocWriteCap = csgTOCWriteCapBytes
	}
	if opts.postingsWriteCap > csgMaxSectionReadBytes {
		opts.postingsWriteCap = csgMaxSectionReadBytes
	}
	if opts.tocWriteCap > csgMaxSectionReadBytes {
		opts.tocWriteCap = csgMaxSectionReadBytes
	}

	var flags uint16
	if opts.isL1 {
		flags |= csgFlagL1
	}

	writeOp := "csg_write"
	if opts.faultOp != "" {
		writeOp = opts.faultOp + "_write"
	}
	dst := opts.faultHooks.wrapWriter(f, writeOp, opts.relPath)

	w := &csgWriter{
		file:                f,
		bw:                  bufio.NewWriterSize(dst, csgWriteBufBytes),
		segmentSeq:          opts.segmentSeq,
		flags:               flags,
		zstdPool:            opts.zstdPool,
		subBlockMaxSeries:   opts.subBlockMaxSeries,
		subBlockMaxBytes:    opts.subBlockMaxBytes,
		tier1MaxLabelValues: opts.tier1MaxLabelValues,
		postingsWriteCap:    opts.postingsWriteCap,
		tocWriteCap:         opts.tocWriteCap,
		tocFinishedBytes:    4, // metricCount uint32
		postings:            make(map[string]*labelPostingBuilder),
	}

	var hdr [csgHeaderSize]byte
	copy(hdr[0:4], csgMagic[:])
	binary.LittleEndian.PutUint16(hdr[4:6], csgVersion)
	binary.LittleEndian.PutUint16(hdr[6:8], flags)
	binary.LittleEndian.PutUint64(hdr[8:16], opts.segmentSeq)
	if err := w.writeBytes(hdr[:]); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *csgWriter) writeBytes(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	n, err := w.bw.Write(p)
	w.written += int64(n)
	return err
}

func tocMetricEntryBytes(name string, subBlocks int) int {
	if subBlocks < 1 {
		subBlocks = 1
	}
	return csgTOCMetricFixedBytes + len(name) + subBlocks*csgSubBlockRefDiskBytes
}

func (w *csgWriter) currentMetricTOCBytes() int {
	if !w.hasMetric {
		return 0
	}
	subBlocks := len(w.curMetricSubBlks)
	if len(w.subBuf.series) > 0 {
		subBlocks++
	}
	return tocMetricEntryBytes(w.curMetric, subBlocks)
}

// estimatedTOCBytes returns the current uncompressed Metric Directory TOC size
// in bytes including the in-progress metric.
func (w *csgWriter) estimatedTOCBytes() int {
	return w.tocFinishedBytes + w.currentMetricTOCBytes()
}

// canFitMetric reports whether adding a metric with the given name and
// estimated sub-block count fits within the 3.5 MiB uncompressed TOC write cap.
func (w *csgWriter) canFitMetric(name string, estSubBlocks int) bool {
	if w.hasMetric && name == w.curMetric {
		extra := max(0, estSubBlocks-len(w.curMetricSubBlks))
		return w.estimatedTOCBytes()+extra*csgSubBlockRefDiskBytes <= w.tocWriteCap
	}
	return w.estimatedTOCBytes()+tocMetricEntryBytes(name, estSubBlocks) <= w.tocWriteCap
}

// addSeries appends one series in canonical (__name__ asc, labels.Compare asc)
// order. When adding a new metric or sub-block would exceed the uncompressed
// TOC write cap, addSeries returns errTOCLimitExceeded without mutating the
// writer so the caller can finish this segment and spill to a new one.
func (w *csgWriter) addSeries(in csgSeriesInput) error {
	if w.closed {
		return os.ErrClosed
	}
	metricName, err := validateCanonicalLabels(in.Labels)
	if err != nil {
		return err
	}
	if len(in.Observations) == 0 && in.Exemplar == nil {
		return errors.New("history: series has neither observations nor exemplar")
	}

	// Enforce canonical (__name__ asc, labels.Compare asc) ordering before encoding.
	startingNewMetric := !w.hasMetric || metricName != w.curMetric
	if w.hasMetric {
		if metricName < w.curMetric {
			return fmt.Errorf("history: metric order violation: %q before %q", metricName, w.curMetric)
		}
		if !startingNewMetric && compareLabelPairs(w.lastLabels, in.Labels) >= 0 {
			return errors.New("history: intra-metric series order violation: labels must be strictly ascending")
		}
	}

	if startingNewMetric && !w.canFitMetric(metricName, 1) {
		return errTOCLimitExceeded
	}

	chunks, obsMinTS, obsMaxTS, err := encodeSeriesObservations(in.Observations)
	if err != nil {
		return err
	}

	var (
		hasTS  bool
		minTS  int64
		maxTS  int64
		lastTS int64
	)
	if len(in.Observations) > 0 {
		hasTS = true
		minTS = obsMinTS
		maxTS = obsMaxTS
		lastTS = obsMaxTS
	}
	if in.Exemplar != nil {
		if !hasTS {
			hasTS = true
			minTS = in.Exemplar.TimestampMs
			maxTS = in.Exemplar.TimestampMs
			lastTS = in.Exemplar.TimestampMs
		} else {
			if in.Exemplar.TimestampMs < minTS {
				minTS = in.Exemplar.TimestampMs
			}
			if in.Exemplar.TimestampMs > maxTS {
				maxTS = in.Exemplar.TimestampMs
			}
			if in.Exemplar.TimestampMs > lastTS {
				lastTS = in.Exemplar.TimestampMs
			}
		}
	}

	var chunkBytes uint64
	for _, c := range chunks {
		chunkBytes += uint64(len(c.data))
	}
	if chunkBytes > math.MaxUint32 {
		return errors.New("history: single series chunk payload exceeds 4 GiB")
	}

	labelsCopy := slices.Clone(in.Labels)
	var exCopy *csgExemplar
	if in.Exemplar != nil {
		c := *in.Exemplar
		c.Labels = slices.Clone(in.Exemplar.Labels)
		exCopy = &c
	}

	ps := pendingSeries{
		labels:          labelsCopy,
		chunks:          chunks,
		lastTimestampMs: lastTS,
		exemplar:        exCopy,
		chunkBytes:      chunkBytes,
	}

	// Check whether adding this series will require splitting into a new sub-block
	// inside the current metric, and verify TOC capacity BEFORE mutating state.
	needSplitCurrent := false
	if !startingNewMetric && len(w.subBuf.series) > 0 {
		addIdx := w.subBuf.additionalIndexBytes(ps)
		if len(w.subBuf.series) >= w.subBlockMaxSeries ||
			w.subBuf.uncompressedIndexBytes()+addIdx >= w.subBlockMaxBytes ||
			w.subBuf.totalChunkBytes+chunkBytes > math.MaxUint32 {
			needSplitCurrent = true
			if w.estimatedTOCBytes()+csgSubBlockRefDiskBytes > w.tocWriteCap {
				return errTOCLimitExceeded
			}
		}
	}

	// Verify that a single wide series can still decode within the 4 MiB section cap.
	if startingNewMetric || needSplitCurrent || len(w.subBuf.series) == 0 {
		var probe subBlockBuf
		if probe.uncompressedIndexBytes()+probe.additionalIndexBytes(ps) > csgMaxSectionReadBytes {
			return fmt.Errorf("history: single series sub-index exceeds %d byte limit", csgMaxSectionReadBytes)
		}
	} else if w.subBuf.uncompressedIndexBytes()+w.subBuf.additionalIndexBytes(ps) > csgMaxSectionReadBytes {
		return fmt.Errorf("history: sub-index exceeds %d byte limit", csgMaxSectionReadBytes)
	}

	if startingNewMetric {
		if w.hasMetric {
			if err := w.finishCurrentMetric(); err != nil {
				return err
			}
		}
		ord, err := checkedUint32(len(w.tocMetrics))
		if err != nil {
			return fmt.Errorf("history: metric count overflow: %w", err)
		}
		w.hasMetric = true
		w.curMetric = metricName
		w.curMetricOrd = ord
		w.curMetricHasTS = false
		w.curMetricSeries = 0
		w.curMetricSubBlks = w.curMetricSubBlks[:0]
		w.lastLabels = nil
	} else if needSplitCurrent {
		if err := w.flushSubBlock(); err != nil {
			return err
		}
	}

	w.subBuf.add(ps)
	w.lastLabels = labelsCopy
	w.curMetricSeries++
	w.totalSeries++

	if hasTS {
		if !w.curMetricHasTS {
			w.curMetricHasTS = true
			w.curMetricMinTS = minTS
			w.curMetricMaxTS = maxTS
		} else {
			if minTS < w.curMetricMinTS {
				w.curMetricMinTS = minTS
			}
			if maxTS > w.curMetricMaxTS {
				w.curMetricMaxTS = maxTS
			}
		}
		if !w.segHasTS {
			w.segHasTS = true
			w.segMinTS = minTS
			w.segMaxTS = maxTS
		} else {
			if minTS < w.segMinTS {
				w.segMinTS = minTS
			}
			if maxTS > w.segMaxTS {
				w.segMaxTS = maxTS
			}
		}
	}

	w.recordPostings(w.curMetricOrd, labelsCopy)
	return nil
}

func (w *csgWriter) recordPostings(metricOrd uint32, ls []pipeline.LabelPair) {
	for _, lp := range ls {
		b, ok := w.postings[lp.Name]
		if !ok {
			b = &labelPostingBuilder{
				values: make(map[string][]uint32, 8),
			}
			w.postings[lp.Name] = b
		}
		if !b.hasMetric || b.lastMetric != metricOrd {
			b.metricOrds = append(b.metricOrds, metricOrd)
			b.lastMetric = metricOrd
			b.hasMetric = true
		}
		if b.overflow {
			continue
		}
		ords, exists := b.values[lp.Value]
		if !exists {
			if len(b.values) >= w.tier1MaxLabelValues {
				b.overflow = true
				b.values = nil
				continue
			}
			b.values[lp.Value] = []uint32{metricOrd}
			continue
		}
		if ords[len(ords)-1] != metricOrd {
			b.values[lp.Value] = append(ords, metricOrd)
		}
	}
}

func (w *csgWriter) flushSubBlock() error {
	if len(w.subBuf.series) == 0 {
		return nil
	}

	chunksOff, err := checkedUint64FromInt64(w.written)
	if err != nil {
		return err
	}

	chunkDescs := make([]csgChunkDesc, 0, w.subBuf.totalChunks)
	var relOff uint64
	for _, ps := range w.subBuf.series {
		for _, c := range ps.chunks {
			if relOff > math.MaxUint32 {
				return errors.New("history: sub-block chunk offset overflow")
			}
			cLen, err := checkedUint32(len(c.data))
			if err != nil {
				return fmt.Errorf("history: chunk length overflow: %w", err)
			}
			if err := w.writeBytes(c.data); err != nil {
				return err
			}
			chunkDescs = append(chunkDescs, csgChunkDesc{
				enc:   c.enc,
				off:   uint32(relOff),
				len:   cLen,
				minTS: c.minTS,
				maxTS: c.maxTS,
			})
			relOff += uint64(cLen)
		}
	}

	chunksEnd, err := checkedUint64FromInt64(w.written)
	if err != nil {
		return err
	}
	chunksLen := chunksEnd - chunksOff

	// Build sorted local symbol table.
	syms := make([]string, 0, len(w.subBuf.symbols))
	for s := range w.subBuf.symbols {
		syms = append(syms, s)
	}
	slices.Sort(syms)

	symIDs := make(map[string]uint32, len(syms))
	for i, s := range syms {
		id, err := checkedUint32(i)
		if err != nil {
			return fmt.Errorf("history: sub-index symbol count overflow: %w", err)
		}
		symIDs[s] = id
	}

	symCount, err := checkedUint32(len(syms))
	if err != nil {
		return err
	}
	slabLen, err := checkedUint32(w.subBuf.symBytes)
	if err != nil {
		return err
	}
	seriesCount, err := checkedUint32(len(w.subBuf.series))
	if err != nil {
		return err
	}
	totalLabelPairs, err := checkedUint32(w.subBuf.totalLabelPairs)
	if err != nil {
		return err
	}
	totalChunks, err := checkedUint32(len(chunkDescs))
	if err != nil {
		return err
	}
	exemplarCount, err := checkedUint32(w.subBuf.exemplarCount)
	if err != nil {
		return err
	}
	totalExLabelPairs, err := checkedUint32(w.subBuf.totalExLabelPairs)
	if err != nil {
		return err
	}

	rawSize := w.subBuf.uncompressedIndexBytes()
	if rawSize > csgMaxSectionReadBytes {
		return fmt.Errorf("history: sub-index size %d exceeds %d byte cap", rawSize, csgMaxSectionReadBytes)
	}

	buf := w.rawSubIdxScratch[:0]
	if cap(buf) < rawSize {
		buf = make([]byte, 0, rawSize)
	}

	// 1. Local symbol table.
	buf = binary.LittleEndian.AppendUint32(buf, symCount)
	buf = binary.LittleEndian.AppendUint32(buf, slabLen)
	var symOff uint32
	for _, s := range syms {
		sLen, err := checkedUint32(len(s))
		if err != nil {
			return err
		}
		buf = binary.LittleEndian.AppendUint32(buf, symOff)
		buf = binary.LittleEndian.AppendUint32(buf, sLen)
		symOff += sLen
	}
	for _, s := range syms {
		buf = append(buf, s...)
	}

	// 2. Fixed-width series descriptors.
	buf = binary.LittleEndian.AppendUint32(buf, seriesCount)
	var (
		labelCursor uint32
		chunkCursor uint32
		exCursor    int32
	)
	for _, ps := range w.subBuf.series {
		lLen, err := checkedUint32(len(ps.labels))
		if err != nil {
			return err
		}
		cLen, err := checkedUint32(len(ps.chunks))
		if err != nil {
			return err
		}
		exIdx := int32(-1)
		if ps.exemplar != nil {
			exIdx = exCursor
			exCursor++
		}
		buf = binary.LittleEndian.AppendUint64(buf, uint64(ps.lastTimestampMs)) //nolint:gosec // int64 timestamp bit pattern
		buf = binary.LittleEndian.AppendUint32(buf, labelCursor)
		buf = binary.LittleEndian.AppendUint32(buf, lLen)
		buf = binary.LittleEndian.AppendUint32(buf, chunkCursor)
		buf = binary.LittleEndian.AppendUint32(buf, cLen)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(exIdx)) //nolint:gosec // -1 sentinel or small non-negative index
		labelCursor += lLen
		chunkCursor += cLen
	}

	// 3. Flat label symID pairs.
	buf = binary.LittleEndian.AppendUint32(buf, totalLabelPairs)
	for _, ps := range w.subBuf.series {
		for _, lp := range ps.labels {
			buf = binary.LittleEndian.AppendUint32(buf, symIDs[lp.Name])
			buf = binary.LittleEndian.AppendUint32(buf, symIDs[lp.Value])
		}
	}

	// 4. Flat chunk descriptors.
	buf = binary.LittleEndian.AppendUint32(buf, totalChunks)
	for _, cd := range chunkDescs {
		buf = append(buf, uint8(cd.enc))
		buf = binary.LittleEndian.AppendUint32(buf, cd.off)
		buf = binary.LittleEndian.AppendUint32(buf, cd.len)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(cd.minTS)) //nolint:gosec // int64 timestamp bit pattern
		buf = binary.LittleEndian.AppendUint64(buf, uint64(cd.maxTS)) //nolint:gosec // int64 timestamp bit pattern
	}

	// 5. Flat exemplars and exemplar label symID pairs.
	buf = binary.LittleEndian.AppendUint32(buf, exemplarCount)
	var exLabelCursor uint32
	for _, ps := range w.subBuf.series {
		if ps.exemplar == nil {
			continue
		}
		elLen, err := checkedUint32(len(ps.exemplar.Labels))
		if err != nil {
			return err
		}
		buf = binary.LittleEndian.AppendUint64(buf, uint64(ps.exemplar.TimestampMs)) //nolint:gosec // int64 timestamp bit pattern
		buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(ps.exemplar.Value))
		buf = binary.LittleEndian.AppendUint32(buf, exLabelCursor)
		buf = binary.LittleEndian.AppendUint32(buf, elLen)
		exLabelCursor += elLen
	}
	buf = binary.LittleEndian.AppendUint32(buf, totalExLabelPairs)
	for _, ps := range w.subBuf.series {
		if ps.exemplar == nil {
			continue
		}
		for _, lp := range ps.exemplar.Labels {
			buf = binary.LittleEndian.AppendUint32(buf, symIDs[lp.Name])
			buf = binary.LittleEndian.AppendUint32(buf, symIDs[lp.Value])
		}
	}
	w.rawSubIdxScratch = buf

	comp, err := w.zstdPool.encode(buf)
	if err != nil {
		return fmt.Errorf("history: compress csg sub-index: %w", err)
	}
	subIdxOff, err := checkedUint64FromInt64(w.written)
	if err != nil {
		return err
	}
	subIdxLen, err := checkedUint32(len(comp))
	if err != nil {
		return fmt.Errorf("history: compressed sub-index length overflow: %w", err)
	}
	subIdxCRC := crc32.Checksum(comp, csgCRC32CTable)
	if err := w.writeBytes(comp); err != nil {
		return err
	}

	w.curMetricSubBlks = append(w.curMetricSubBlks, csgSubBlockRef{
		subIdxOff: subIdxOff,
		subIdxLen: subIdxLen,
		subIdxCRC: subIdxCRC,
		chunksOff: chunksOff,
		chunksLen: chunksLen,
	})
	w.subBuf.reset()
	return nil
}

func (w *csgWriter) finishCurrentMetric() error {
	if !w.hasMetric {
		return nil
	}
	if err := w.flushSubBlock(); err != nil {
		return err
	}
	subBlks := make([]csgSubBlockRef, len(w.curMetricSubBlks))
	copy(subBlks, w.curMetricSubBlks)

	w.tocMetrics = append(w.tocMetrics, csgTOCMetric{
		name:        w.curMetric,
		minTS:       w.curMetricMinTS,
		maxTS:       w.curMetricMaxTS,
		seriesCount: w.curMetricSeries,
		subBlocks:   subBlks,
	})
	w.tocFinishedBytes += tocMetricEntryBytes(w.curMetric, len(subBlks))
	w.hasMetric = false
	w.curMetric = ""
	w.curMetricSubBlks = w.curMetricSubBlks[:0]
	w.lastLabels = nil
	return nil
}

type postingsPlanEntry struct {
	name            string
	mode            uint8
	metricOrds      []uint32
	values          []csgPostingsValue
	valSectionBytes int
}

func (w *csgWriter) encodePostings() ([]byte, error) {
	names := make([]string, 0, len(w.postings))
	for name := range w.postings {
		names = append(names, name)
	}
	slices.Sort(names)

	entries := make([]postingsPlanEntry, len(names))
	totalBytes := 5 // flags(1) + labelCount(4)

	for i, name := range names {
		b := w.postings[name]
		e := postingsPlanEntry{
			name:       name,
			mode:       csgPostingsModeNameOnly,
			metricOrds: b.metricOrds,
		}
		// Base bytes: nameLen(4) + name + mode(1) + metricOrdCount(4) + 4*len(metricOrds)
		totalBytes += 9 + len(name) + 4*len(b.metricOrds)
		if !b.overflow {
			vals := make([]csgPostingsValue, 0, len(b.values))
			valBytes := 4 // valCount uint32
			for v, ords := range b.values {
				vals = append(vals, csgPostingsValue{value: v, metricOrds: ords})
				valBytes += 8 + len(v) + 4*len(ords)
			}
			slices.SortFunc(vals, func(a, b csgPostingsValue) int {
				return strings.Compare(a.value, b.value)
			})
			e.mode = csgPostingsModeWithValues
			e.values = vals
			e.valSectionBytes = valBytes
			totalBytes += valBytes
		}
		entries[i] = e
	}

	// Enforce the 2 MiB uncompressed write cap gracefully by dropping value-level
	// postings for the highest-cardinality labels first.
	if totalBytes > w.postingsWriteCap {
		order := make([]int, 0, len(entries))
		for i := range entries {
			if entries[i].mode == csgPostingsModeWithValues {
				order = append(order, i)
			}
		}
		slices.SortFunc(order, func(i, j int) int {
			if c := cmp.Compare(len(entries[j].values), len(entries[i].values)); c != 0 {
				return c
			}
			if c := cmp.Compare(entries[j].valSectionBytes, entries[i].valSectionBytes); c != 0 {
				return c
			}
			return strings.Compare(entries[i].name, entries[j].name)
		})
		for _, idx := range order {
			if totalBytes <= w.postingsWriteCap {
				break
			}
			totalBytes -= entries[idx].valSectionBytes
			entries[idx].mode = csgPostingsModeNameOnly
			entries[idx].values = nil
			entries[idx].valSectionBytes = 0
		}
	}

	// Extreme fallback: if even labelName -> []metricOrd alone exceeds the 2 MiB
	// cap, switch highest-fanout label names to mode AllMetrics (sound wildcard).
	if totalBytes > w.postingsWriteCap {
		order := make([]int, len(entries))
		for i := range entries {
			order[i] = i
		}
		slices.SortFunc(order, func(i, j int) int {
			if c := cmp.Compare(len(entries[j].metricOrds), len(entries[i].metricOrds)); c != 0 {
				return c
			}
			return strings.Compare(entries[i].name, entries[j].name)
		})
		for _, idx := range order {
			if totalBytes <= w.postingsWriteCap {
				break
			}
			if len(entries[idx].metricOrds) == 0 {
				continue
			}
			totalBytes -= 4 * len(entries[idx].metricOrds)
			entries[idx].mode = csgPostingsModeAllMetrics
			entries[idx].metricOrds = nil
		}
	}

	// Stage 3 fallback: if even the label-name list alone exceeds the 2 MiB
	// cap, drop excess label entries (largest names first) and set
	// csgPostingsFlagTruncated so readers fall back to all metrics for omitted
	// labels without false negatives and finish() never aborts.
	var postFlags uint8
	if totalBytes > w.postingsWriteCap {
		postFlags |= csgPostingsFlagTruncated
		dropOrder := make([]int, len(entries))
		for i := range entries {
			dropOrder[i] = i
		}
		slices.SortFunc(dropOrder, func(i, j int) int {
			if c := cmp.Compare(len(entries[j].name), len(entries[i].name)); c != 0 {
				return c
			}
			return strings.Compare(entries[j].name, entries[i].name)
		})
		dropped := make([]bool, len(entries))
		for _, idx := range dropOrder {
			if totalBytes <= w.postingsWriteCap {
				break
			}
			// Every entry at this point is in AllMetrics mode (metricOrds == nil, values == nil):
			// disk cost is 9 + len(name) bytes.
			totalBytes -= 9 + len(entries[idx].name) + 4*len(entries[idx].metricOrds)
			dropped[idx] = true
		}
		kept := entries[:0]
		for i, e := range entries {
			if !dropped[i] {
				kept = append(kept, e)
			}
		}
		entries = kept
	}

	buf := w.rawSectionScratch[:0]
	if cap(buf) < totalBytes {
		buf = make([]byte, 0, totalBytes)
	}

	labelCount, err := checkedUint32(len(entries))
	if err != nil {
		return nil, err
	}
	buf = append(buf, postFlags)
	buf = binary.LittleEndian.AppendUint32(buf, labelCount)
	for _, e := range entries {
		nLen, err := checkedUint32(len(e.name))
		if err != nil {
			return nil, err
		}
		ordCount, err := checkedUint32(len(e.metricOrds))
		if err != nil {
			return nil, err
		}
		buf = binary.LittleEndian.AppendUint32(buf, nLen)
		buf = append(buf, e.name...)
		buf = append(buf, e.mode)
		buf = binary.LittleEndian.AppendUint32(buf, ordCount)
		for _, ord := range e.metricOrds {
			buf = binary.LittleEndian.AppendUint32(buf, ord)
		}
		if e.mode == csgPostingsModeWithValues {
			vCount, err := checkedUint32(len(e.values))
			if err != nil {
				return nil, err
			}
			buf = binary.LittleEndian.AppendUint32(buf, vCount)
			for _, v := range e.values {
				vLen, err := checkedUint32(len(v.value))
				if err != nil {
					return nil, err
				}
				vOrdCount, err := checkedUint32(len(v.metricOrds))
				if err != nil {
					return nil, err
				}
				buf = binary.LittleEndian.AppendUint32(buf, vLen)
				buf = append(buf, v.value...)
				buf = binary.LittleEndian.AppendUint32(buf, vOrdCount)
				for _, ord := range v.metricOrds {
					buf = binary.LittleEndian.AppendUint32(buf, ord)
				}
			}
		}
	}
	w.rawSectionScratch = buf
	return buf, nil
}

func (w *csgWriter) encodeTOC() ([]byte, error) {
	if w.tocFinishedBytes > w.tocWriteCap || w.tocFinishedBytes > csgMaxSectionReadBytes {
		return nil, errTOCLimitExceeded
	}
	buf := w.rawSectionScratch[:0]
	if cap(buf) < w.tocFinishedBytes {
		buf = make([]byte, 0, w.tocFinishedBytes)
	}

	metricCount, err := checkedUint32(len(w.tocMetrics))
	if err != nil {
		return nil, err
	}
	buf = binary.LittleEndian.AppendUint32(buf, metricCount)
	for _, m := range w.tocMetrics {
		nLen, err := checkedUint32(len(m.name))
		if err != nil {
			return nil, err
		}
		sbCount, err := checkedUint32(len(m.subBlocks))
		if err != nil {
			return nil, err
		}
		buf = binary.LittleEndian.AppendUint32(buf, nLen)
		buf = append(buf, m.name...)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(m.minTS)) //nolint:gosec // int64 timestamp bit pattern
		buf = binary.LittleEndian.AppendUint64(buf, uint64(m.maxTS)) //nolint:gosec // int64 timestamp bit pattern
		buf = binary.LittleEndian.AppendUint32(buf, m.seriesCount)
		buf = binary.LittleEndian.AppendUint32(buf, sbCount)
		for _, sb := range m.subBlocks {
			buf = binary.LittleEndian.AppendUint64(buf, sb.subIdxOff)
			buf = binary.LittleEndian.AppendUint32(buf, sb.subIdxLen)
			buf = binary.LittleEndian.AppendUint32(buf, sb.subIdxCRC)
			buf = binary.LittleEndian.AppendUint64(buf, sb.chunksOff)
			buf = binary.LittleEndian.AppendUint64(buf, sb.chunksLen)
		}
	}
	w.rawSectionScratch = buf
	return buf, nil
}

// finish flushes the final sub-block, writes the Tier-1 postings, Metric
// Directory TOC, and 36-byte footer, closes the file, and returns the O(1)
// csgEnvelope describing the completed segment.
func (w *csgWriter) finish() (csgEnvelope, error) {
	if w.closed {
		return csgEnvelope{}, os.ErrClosed
	}

	if err := w.finishCurrentMetric(); err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}

	// Write Tier-1 postings section.
	rawPost, err := w.encodePostings()
	if err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}
	compPost, err := w.zstdPool.encode(rawPost)
	if err != nil {
		_ = w.abort()
		return csgEnvelope{}, fmt.Errorf("history: compress csg postings: %w", err)
	}
	postOff, err := checkedUint64FromInt64(w.written)
	if err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}
	postLen, err := checkedUint32(len(compPost))
	if err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}
	postCRC := crc32.Checksum(compPost, csgCRC32CTable)
	if err := w.writeBytes(compPost); err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}

	// Write Metric Directory TOC section.
	rawTOC, err := w.encodeTOC()
	if err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}
	compTOC, err := w.zstdPool.encode(rawTOC)
	if err != nil {
		_ = w.abort()
		return csgEnvelope{}, fmt.Errorf("history: compress csg toc: %w", err)
	}
	tocOff, err := checkedUint64FromInt64(w.written)
	if err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}
	tocLen, err := checkedUint32(len(compTOC))
	if err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}
	tocCRC := crc32.Checksum(compTOC, csgCRC32CTable)
	if err := w.writeBytes(compTOC); err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}

	// Write 36-byte Footer.
	var footer [csgFooterSize]byte
	binary.LittleEndian.PutUint64(footer[0:8], tocOff)
	binary.LittleEndian.PutUint32(footer[8:12], tocLen)
	binary.LittleEndian.PutUint32(footer[12:16], tocCRC)
	binary.LittleEndian.PutUint64(footer[16:24], postOff)
	binary.LittleEndian.PutUint32(footer[24:28], postLen)
	binary.LittleEndian.PutUint32(footer[28:32], postCRC)
	copy(footer[32:36], csgMagic[:])
	if err := w.writeBytes(footer[:]); err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}

	if err := w.bw.Flush(); err != nil {
		_ = w.abort()
		return csgEnvelope{}, err
	}

	w.closed = true
	if err := w.file.Close(); err != nil {
		return csgEnvelope{}, err
	}

	metricCount, err := checkedUint32(len(w.tocMetrics))
	if err != nil {
		return csgEnvelope{}, err
	}

	return csgEnvelope{
		segmentSeq:  w.segmentSeq,
		flags:       w.flags,
		hasTS:       w.segHasTS,
		minTS:       w.segMinTS,
		maxTS:       w.segMaxTS,
		tocOff:      tocOff,
		tocLen:      tocLen,
		tocCRC:      tocCRC,
		postOff:     postOff,
		postLen:     postLen,
		postCRC:     postCRC,
		fileSize:    w.written,
		metricCount: metricCount,
		seriesCount: w.totalSeries,
	}, nil
}

// abort closes the underlying file without writing a footer. Callers should
// unlink the partial temporary file after aborting.
func (w *csgWriter) abort() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.file.Close()
}
