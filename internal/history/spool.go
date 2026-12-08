// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/klauspost/compress/s2"
	"github.com/prometheus/prometheus/model/histogram"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	spoolWriteBufBytes        = 64 << 10 // 64 KiB write buffer
	spoolS2BlockSize          = 64 << 10 // 64 KiB s2 block size
	spoolReadBufBytes         = 64 << 10 // 64 KiB reader buffer
	spoolMinEffectiveMaxBytes = 1 << 20  // 1 MiB lower clamp for effectiveSpoolMaxBytes
	spoolBytesPerSeries       = 256      // spool size trigger scale per -max-series slot

	spoolTagSeriesDef uint8 = 1
	spoolTagFloat     uint8 = 2
	spoolTagFloatST   uint8 = 3
	spoolTagHist      uint8 = 4
	spoolTagExemplar  uint8 = 5

	spoolFloatFrameBytes   = 21 // 1 B tag + 4 B localID + 8 B ts + 8 B float64Bits
	spoolFloatSTFrameBytes = 29 // 1 B tag + 4 B localID + 8 B ts + 8 B startTS + 8 B float64Bits

	spoolHistFlagFloat  uint8 = 1 << 0
	spoolHistResetShift       = 1
	spoolHistResetMask  uint8 = 0x07

	spoolMaxStringBytes   = 4 << 20
	spoolCtxCheckInterval = 256
)

var (
	errCorruptSpool = errors.New("history: corrupt active spool")
	errSpoolClosed  = errors.New("history: active spool closed")
)

// seriesHasher computes process-seeded 128-bit SeriesKeys over length-prefixed
// canonical label pairs so valid UTF-8 values containing NUL bytes never alias.
type seriesHasher struct {
	s1 maphash.Seed
	s2 maphash.Seed
}

func newSeriesHasher() seriesHasher {
	return seriesHasher{
		s1: maphash.MakeSeed(),
		s2: maphash.MakeSeed(),
	}
}

func (h seriesHasher) hash(ls []pipeline.LabelPair) [2]uint64 {
	var h1, h2 maphash.Hash
	h1.SetSeed(h.s1)
	h2.SetSeed(h.s2)

	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(ls))) //nolint:gosec // label count bounded by config.MaxLabelsPerSeries
	_, _ = h1.Write(lenBuf[:])
	_, _ = h2.Write(lenBuf[:])

	for _, lp := range ls {
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(lp.Name))) //nolint:gosec // label name length bounded
		_, _ = h1.Write(lenBuf[:])
		_, _ = h2.Write(lenBuf[:])
		_, _ = h1.WriteString(lp.Name)
		_, _ = h2.WriteString(lp.Name)

		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(lp.Value))) //nolint:gosec // label value length bounded
		_, _ = h1.Write(lenBuf[:])
		_, _ = h2.Write(lenBuf[:])
		_, _ = h1.WriteString(lp.Value)
		_, _ = h2.WriteString(lp.Value)
	}
	return [2]uint64{h1.Sum64(), h2.Sum64()}
}

func canonicalLabelsKeyLen(ls []pipeline.LabelPair) int64 {
	size := int64(4)
	for _, lp := range ls {
		size += 8 + int64(len(lp.Name)) + int64(len(lp.Value))
	}
	return size
}

// canonicalLabelsKey returns a collision-free length-prefixed binary string key
// uniquely identifying a canonical label slice during spool scan and sealing.
func canonicalLabelsKey(ls []pipeline.LabelPair) string {
	buf := make([]byte, 0, canonicalLabelsKeyLen(ls))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(ls))) //nolint:gosec // label count bounded
	for _, lp := range ls {
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(lp.Name))) //nolint:gosec // label length bounded
		buf = append(buf, lp.Name...)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(lp.Value))) //nolint:gosec // label length bounded
		buf = append(buf, lp.Value...)
	}
	return string(buf)
}

func checkedUint16(n int) (uint16, error) {
	if n < 0 || n > math.MaxUint16 {
		return 0, fmt.Errorf("value %d out of uint16 range", n)
	}
	return uint16(n), nil
}

// ingestEpochForTime returns floor(t.Unix() / 900) matching the 15-minute
// wall-clock L0 -> L1 coalescing epoch boundary.
func ingestEpochForTime(t time.Time) int64 {
	const spanSec = int64(config.HistoryCoalesceSpan / time.Second)
	sec := t.Unix()
	if sec >= 0 {
		return sec / spanSec
	}
	return (sec - spanSec + 1) / spanSec
}

// computeEffectiveSpoolMaxBytes returns the compressed spool rotation cap,
// clamp(effectiveDiskCap / 4, 1 MiB, max(16 MiB, 256 B * maxSeries)), so one
// workspace spool rotates on age rather than size up to -max-series
// (16 MiB up to 65,536 series; ~244 MiB at 1M when the disk cap allows).
func computeEffectiveSpoolMaxBytes(effectiveDiskCap int64, maxSeries int) int64 {
	if effectiveDiskCap <= 0 {
		return spoolMinEffectiveMaxBytes
	}
	if maxSeries < 0 {
		maxSeries = 0
	}
	upper := max(config.HistorySpoolMaxBytes, spoolBytesPerSeries*int64(maxSeries))
	return min(max(effectiveDiskCap/4, spoolMinEffectiveMaxBytes), upper)
}

// resolveSpoolTimestamp substitutes receivedAtMs when a wire timestamp is zero.
func resolveSpoolTimestamp(ts, receivedAtMs int64) int64 {
	if ts == 0 {
		return receivedAtMs
	}
	return ts
}

// spoolSeriesBudget enforces max_spool_series = 2 * max_series across the
// active spool with one atomic counter. A spool reserves one slot per unseen
// series and releases its reservation when it closes.
type spoolSeriesBudget struct {
	capSeries int64
	used      atomic.Int64
}

func newSpoolSeriesBudget(maxSeries int) *spoolSeriesBudget {
	if maxSeries <= 0 {
		maxSeries = config.DefaultMaxSeries
	}
	return &spoolSeriesBudget{capSeries: 2 * int64(maxSeries)}
}

// tryAcquire reserves n series slots, or none when that would pass the cap.
func (b *spoolSeriesBudget) tryAcquire(n int64) bool {
	if n <= 0 {
		return true
	}
	for {
		cur := b.used.Load()
		if cur+n > b.capSeries {
			return false
		}
		if b.used.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

func (b *spoolSeriesBudget) release(n int64) {
	subClampZero(&b.used, n)
}

func (b *spoolSeriesBudget) usedSeries() int64 {
	return b.used.Load()
}

type countingFileWriter struct {
	f       *os.File
	written int64
	hooks   *StorageFaultHooks
	op      string
	relPath string
}

func (w *countingFileWriter) Write(p []byte) (int, error) {
	if err := w.hooks.beforeWrite(w.op, w.relPath, len(p)); err != nil {
		return 0, err
	}
	n, err := w.f.Write(p)
	w.written += int64(n)
	return n, err
}

// spoolExemplarInput carries one exemplar observation to write into an ActiveSpool.
type spoolExemplarInput struct {
	TimestampMs int64
	Value       float64
	Labels      []pipeline.LabelPair
}

// spoolSeriesWrite carries one series's observations for a single appendBatch call.
type spoolSeriesWrite struct {
	Labels     []pipeline.LabelPair
	Floats     []pipeline.FloatSample
	Histograms []pipeline.HistogramSample
	Exemplars  []spoolExemplarInput
}

// spoolAppendOptions controls timestamp resolution and optional window filtering
// during appendBatch.
type spoolAppendOptions struct {
	ReceivedAt    time.Time
	EnforceWindow bool
	MinAllowedTS  int64
	MaxAllowedTS  int64
}

// spoolAppendResult summarises what appendBatch wrote and dropped.
type spoolAppendResult struct {
	SeriesWritten     int
	FloatsWritten     uint64
	HistogramsWritten uint64
	ExemplarsWritten  uint64
	DroppedSeriesCap  uint64
	DroppedOutOfWin   uint64
	DroppedFutureSkew uint64
}

// activeSpoolOptions configures a new s2-framed sequential scratch spool.
type activeSpoolOptions struct {
	Root           *os.Root
	RelPath        string
	SegmentSeq     uint64
	CreatedAt      time.Time
	RotateInterval time.Duration
	Hasher         seriesHasher
	DiskBudget     *diskBudget
	SeriesBudget   *spoolSeriesBudget
	LiveRefs       *atomic.Int64
	OnZeroLive     func()
	// IndexMaxBytes caps the spool's block index (spoolIndexMaxBytes);
	// <= 0 uses spoolIndexMinBytes.
	IndexMaxBytes int64
	FaultHooks    *StorageFaultHooks
}

// activeSpool writes admitted observations sequentially into a single s2-framed
// scratch file backed by a ref-counted fileRef while keeping only seen
// SeriesKey -> localSeriesID, metricCounts, and a 64 KiB write buffer in RAM.
type activeSpool struct {
	root    *os.Root
	relPath string
	fileRef *fileRef

	segmentSeq     uint64
	ingestEpochID  int64
	createdAt      time.Time
	rotateInterval time.Duration

	hasher seriesHasher
	budget *spoolSeriesBudget

	file   *os.File
	cfw    *countingFileWriter
	bw     *bufio.Writer
	s2w    *s2.Writer
	closed bool
	broken bool

	seen            map[[2]uint64]uint32
	metricCounts    map[string]uint32
	metricNameBytes int64
	reservedSeries  int64
	nextLocalID     uint32
	seriesCount     int
	frameScratch    []byte

	minTS             int64
	maxTS             int64
	hasTS             bool
	uncompressedBytes int64
	compressedBytes   int64
	accountedUsed     int64
	publishedOffset   atomic.Int64

	// index maps each metric to the decoded runs that hold its frames
	// (spool_index.go); decodedPublished is the decoded offset matching
	// publishedOffset, so a query uses only runs it can read. chunkStart is
	// the decoded offset where the open s2 chunk starts.
	index            *spoolIndex
	idxw             spoolIndexWriter
	decodedPublished atomic.Int64
	chunkStart       int64
	orderScratch     []int32
	nameScratch      []string
}

func newActiveSpool(opts activeSpoolOptions) (*activeSpool, error) {
	if opts.Root == nil {
		return nil, errors.New("history: nil os.Root for active spool")
	}
	if opts.RelPath == "" {
		return nil, errors.New("history: empty relative path for active spool")
	}
	if opts.CreatedAt.IsZero() {
		opts.CreatedAt = time.Now()
	}
	if opts.RotateInterval <= 0 {
		opts.RotateInterval = config.HistorySpoolInterval
	}
	if opts.Hasher == (seriesHasher{}) {
		opts.Hasher = newSeriesHasher()
	}

	if err := opts.FaultHooks.beforeOpen("spool_open", opts.RelPath); err != nil {
		return nil, fmt.Errorf("history: create active spool: %w", err)
	}
	f, err := opts.Root.OpenFile(opts.RelPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("history: create active spool: %w", err)
	}

	cfw := &countingFileWriter{
		f:       f,
		hooks:   opts.FaultHooks,
		op:      "spool_write",
		relPath: opts.RelPath,
	}
	bw := bufio.NewWriterSize(cfw, spoolWriteBufBytes)
	s2w := s2.NewWriter(bw,
		s2.WriterBlockSize(spoolS2BlockSize),
		s2.WriterConcurrency(1),
	)

	fref := newFileRefWithHooks(opts.Root, opts.RelPath, opts.DiskBudget, opts.LiveRefs, opts.OnZeroLive, opts.FaultHooks)
	indexMax := opts.IndexMaxBytes
	if indexMax <= 0 {
		indexMax = spoolIndexMinBytes
	}
	index := newSpoolIndex(indexMax)

	return &activeSpool{
		root:           opts.Root,
		relPath:        opts.RelPath,
		fileRef:        fref,
		segmentSeq:     opts.SegmentSeq,
		ingestEpochID:  ingestEpochForTime(opts.CreatedAt),
		createdAt:      opts.CreatedAt,
		rotateInterval: opts.RotateInterval,
		hasher:         opts.Hasher,
		budget:         opts.SeriesBudget,
		file:           f,
		cfw:            cfw,
		bw:             bw,
		s2w:            s2w,
		seen:           make(map[[2]uint64]uint32),
		metricCounts:   make(map[string]uint32),
		index:          index,
		idxw:           spoolIndexWriter{idx: index},
	}, nil
}

func (s *activeSpool) updateTS(ts int64) {
	if !s.hasTS {
		s.hasTS = true
		s.minTS = ts
		s.maxTS = ts
		return
	}
	if ts < s.minTS {
		s.minTS = ts
	}
	if ts > s.maxTS {
		s.maxTS = ts
	}
}

func (s *activeSpool) writeRawFrame(frame []byte) error {
	// End the open s2 chunk before this frame would carry it past the block
	// size, so every chunk starts on a frame boundary the index can seek to.
	if open := s.uncompressedBytes - s.chunkStart; open > 0 && open+int64(len(frame)) > spoolS2BlockSize {
		if err := s.s2w.Flush(); err != nil {
			return err
		}
		s.markChunk()
	}
	n, err := s.s2w.Write(frame)
	s.uncompressedBytes += int64(n)
	if s.cfw.written-s.accountedUsed >= spoolWriteBufBytes {
		s.reconcileWritten(0)
	}
	return err
}

// markChunk records that the next s2 chunk starts at the current compressed
// and decoded offsets. Call it right after s2w.Flush.
func (s *activeSpool) markChunk() {
	s.chunkStart = s.uncompressedBytes
	s.idxw.mark(s.cfw.written+int64(s.bw.Buffered()), s.uncompressedBytes)
}

// batchOrder returns the order appendBatch writes batch in: grouped by
// metric name (a stable sort, so each series keeps its observations' order
// and a series listed twice keeps both writes in order), so one metric's
// frames from a batch form one run of the spool. names[i] is batch[i]'s
// metric name; the caller clears names after the batch.
func (s *activeSpool) batchOrder(batch []spoolSeriesWrite) ([]int32, []string) {
	names := slices.Grow(s.nameScratch[:0], len(batch))[:len(batch)]
	order := slices.Grow(s.orderScratch[:0], len(batch))[:len(batch)]
	grouped := true
	for i := range batch {
		names[i] = metricNameFromLabels(batch[i].Labels)
		order[i] = int32(i) //nolint:gosec // a batch holds far fewer than 2^31 series
		if i > 0 && names[i] < names[i-1] {
			grouped = false
		}
	}
	if !grouped {
		slices.SortStableFunc(order, func(a, b int32) int { return strings.Compare(names[a], names[b]) })
	}
	s.nameScratch, s.orderScratch = names, order
	return order, names
}

func (s *activeSpool) reconcileWritten(reserved int64) {
	newSize := s.cfw.written
	delta := newSize - s.accountedUsed
	if reserved != 0 || delta != 0 {
		s.fileRef.Reconcile(-reserved, delta)
		s.accountedUsed = newSize
	}
}

// appendBatch encodes all admitted observations in batch into s2-framed spool
// records, flushes a self-contained s2 block boundary to the OS file, reconciles
// disk budget atomically via fileRef, and atomically advances publishedOffset.
func (s *activeSpool) appendBatch(batch []spoolSeriesWrite, opts spoolAppendOptions) (spoolAppendResult, error) {
	if s.closed {
		return spoolAppendResult{}, errSpoolClosed
	}
	if s.broken {
		return spoolAppendResult{}, errors.New("history: active spool encountered prior write error")
	}
	if len(batch) == 0 {
		return spoolAppendResult{}, nil
	}

	receivedAtMs := opts.ReceivedAt.UnixMilli()
	if opts.ReceivedAt.IsZero() {
		receivedAtMs = s.createdAt.UnixMilli()
	}

	var (
		res            spoolAppendResult
		wroteAnyFrame  bool
		batchReserved  int64
		reservePending = true
	)

	ensureReserved := func() {
		if reservePending {
			reservePending = false
			batchReserved = s.fileRef.Reserve(spoolWriteBufBytes)
		}
	}

	order, names := s.batchOrder(batch)
	defer clear(names)

	failWrite := func(err error) (spoolAppendResult, error) {
		s.broken = true
		s.idxw.discard()
		s.reconcileWritten(batchReserved)
		return res, err
	}

	checkTS := func(rawTS int64) (int64, bool) {
		ts := resolveSpoolTimestamp(rawTS, receivedAtMs)
		if !opts.EnforceWindow {
			return ts, true
		}
		if ts < opts.MinAllowedTS {
			res.DroppedOutOfWin++
			return 0, false
		}
		if ts > opts.MaxAllowedTS {
			res.DroppedFutureSkew++
			return 0, false
		}
		return ts, true
	}

	for _, bi := range order {
		sw := &batch[bi]
		if len(sw.Floats) == 0 && len(sw.Histograms) == 0 && len(sw.Exemplars) == 0 {
			continue
		}
		s.idxw.beginSeries(names[bi], s.uncompressedBytes)

		// Filter surviving observations first so series whose observations are
		// all out-of-window do not consume spoolSeriesBudget or write SERIES_DEF.
		var (
			validFloats int
			validHists  int
			validExs    int
		)
		for _, fl := range sw.Floats {
			ts := resolveSpoolTimestamp(fl.TimestampMs, receivedAtMs)
			if opts.EnforceWindow && (ts < opts.MinAllowedTS || ts > opts.MaxAllowedTS) {
				continue
			}
			validFloats++
		}
		for _, h := range sw.Histograms {
			if h.Int == nil && h.Float == nil {
				continue
			}
			ts := resolveSpoolTimestamp(h.TimestampMs, receivedAtMs)
			if opts.EnforceWindow && (ts < opts.MinAllowedTS || ts > opts.MaxAllowedTS) {
				continue
			}
			validHists++
		}
		for _, ex := range sw.Exemplars {
			ts := resolveSpoolTimestamp(ex.TimestampMs, receivedAtMs)
			if opts.EnforceWindow && (ts < opts.MinAllowedTS || ts > opts.MaxAllowedTS) {
				continue
			}
			validExs++
		}

		if validFloats == 0 && validHists == 0 && validExs == 0 {
			// Count all dropped out-of-window / future-skew observations.
			for _, fl := range sw.Floats {
				_, _ = checkTS(fl.TimestampMs)
			}
			for _, h := range sw.Histograms {
				if h.Int == nil && h.Float == nil {
					continue
				}
				_, _ = checkTS(h.TimestampMs)
			}
			for _, ex := range sw.Exemplars {
				_, _ = checkTS(ex.TimestampMs)
			}
			continue
		}

		key := s.hasher.hash(sw.Labels)
		localID, exists := s.seen[key]
		if !exists {
			metricName, err := validateCanonicalLabels(sw.Labels)
			if err != nil {
				return failWrite(err)
			}
			if s.budget != nil && !s.budget.tryAcquire(1) {
				// Still tally any out-of-window drops; surviving observations
				// drop with reason="series_cap" without triggering rotation.
				for _, fl := range sw.Floats {
					if _, ok := checkTS(fl.TimestampMs); ok {
						res.DroppedSeriesCap++
					}
				}
				for _, h := range sw.Histograms {
					if h.Int == nil && h.Float == nil {
						continue
					}
					if _, ok := checkTS(h.TimestampMs); ok {
						res.DroppedSeriesCap++
					}
				}
				for _, ex := range sw.Exemplars {
					if _, ok := checkTS(ex.TimestampMs); ok {
						res.DroppedSeriesCap++
					}
				}
				continue
			}

			localID = s.nextLocalID
			s.nextLocalID++
			s.seen[key] = localID
			s.seriesCount++
			s.reservedSeries++
			if _, seenMetric := s.metricCounts[metricName]; !seenMetric {
				s.metricNameBytes += int64(len(metricName))
			}
			s.metricCounts[metricName]++

			s.idxw.addSeriesLabels(sw.Labels)
			ensureReserved()
			var encErr error
			s.frameScratch, encErr = appendSeriesDefFrame(s.frameScratch[:0], localID, sw.Labels)
			if encErr != nil {
				return failWrite(encErr)
			}
			if err := s.writeRawFrame(s.frameScratch); err != nil {
				return failWrite(fmt.Errorf("history: write spool series def: %w", err))
			}
			wroteAnyFrame = true
		}

		seriesWrote := false
		for _, fl := range sw.Floats {
			ts, ok := checkTS(fl.TimestampMs)
			if !ok {
				continue
			}
			fl.TimestampMs = ts
			ensureReserved()
			s.frameScratch = appendFloatFrame(s.frameScratch[:0], localID, fl)
			if err := s.writeRawFrame(s.frameScratch); err != nil {
				return failWrite(fmt.Errorf("history: write spool float: %w", err))
			}
			s.updateTS(ts)
			res.FloatsWritten++
			wroteAnyFrame = true
			seriesWrote = true
		}

		for _, h := range sw.Histograms {
			if h.Int == nil && h.Float == nil {
				continue
			}
			ts, ok := checkTS(h.TimestampMs)
			if !ok {
				continue
			}
			h.TimestampMs = ts
			ensureReserved()
			var encErr error
			s.frameScratch, encErr = appendHistFrame(s.frameScratch[:0], localID, h)
			if encErr != nil {
				return failWrite(encErr)
			}
			if err := s.writeRawFrame(s.frameScratch); err != nil {
				return failWrite(fmt.Errorf("history: write spool histogram: %w", err))
			}
			s.updateTS(ts)
			res.HistogramsWritten++
			wroteAnyFrame = true
			seriesWrote = true
		}

		for _, ex := range sw.Exemplars {
			ts, ok := checkTS(ex.TimestampMs)
			if !ok {
				continue
			}
			ex.TimestampMs = ts
			ensureReserved()
			var encErr error
			s.frameScratch, encErr = appendExemplarFrame(s.frameScratch[:0], localID, ex)
			if encErr != nil {
				return failWrite(encErr)
			}
			if err := s.writeRawFrame(s.frameScratch); err != nil {
				return failWrite(fmt.Errorf("history: write spool exemplar: %w", err))
			}
			s.updateTS(ts)
			res.ExemplarsWritten++
			wroteAnyFrame = true
			seriesWrote = true
		}

		if seriesWrote {
			res.SeriesWritten++
		}
	}

	s.idxw.endRun(s.uncompressedBytes)
	if !wroteAnyFrame {
		s.idxw.discard()
		return res, nil
	}

	if err := s.s2w.Flush(); err != nil {
		return failWrite(fmt.Errorf("history: flush spool s2 block: %w", err))
	}
	s.markChunk()
	if err := s.bw.Flush(); err != nil {
		return failWrite(fmt.Errorf("history: flush spool buffer: %w", err))
	}

	s.compressedBytes = s.cfw.written
	s.reconcileWritten(batchReserved)
	s.publishedOffset.Store(s.compressedBytes)
	s.idxw.publish()
	s.decodedPublished.Store(s.uncompressedBytes)
	return res, nil
}

// shouldRotate checks the three spool rotation triggers in order:
// 1. Spool age >= rotateInterval ("age")
// 2. Compressed spool bytes >= effectiveSpoolMaxBytes ("spool_size")
// 3. Uncompressed spool bytes >= 4 * effectiveSpoolMaxBytes ("spool_size")
func (s *activeSpool) shouldRotate(now time.Time, effectiveSpoolMaxBytes int64) (bool, string) {
	if effectiveSpoolMaxBytes <= 0 {
		effectiveSpoolMaxBytes = config.HistorySpoolMaxBytes
	}
	if s.rotateInterval > 0 && now.Sub(s.createdAt) >= s.rotateInterval {
		return true, "age"
	}
	if s.compressedBytes >= effectiveSpoolMaxBytes {
		return true, "spool_size"
	}
	if s.uncompressedBytes >= 4*effectiveSpoolMaxBytes {
		return true, "spool_size"
	}
	return false, ""
}

// estRAMBytes estimates active RAM held by this spool for the
// HistoryActiveBufferBytes self-observability gauge.
func (s *activeSpool) estRAMBytes() int64 {
	var total int64
	if !s.closed {
		total += spoolWriteBufBytes
		total += int64(len(s.seen)) * 32
	}
	if len(s.metricCounts) > 0 {
		total += int64(len(s.metricCounts))*32 + s.metricNameBytes
	}
	total += s.index.ramBytes()
	total += int64(cap(s.orderScratch))*int64(unsafe.Sizeof(int32(0))) + int64(cap(s.nameScratch))*int64(unsafe.Sizeof(""))
	total += int64(cap(s.idxw.runs))*int64(unsafe.Sizeof(pendingSpoolRun{})) + int64(cap(s.idxw.marks))*spoolBlockMarkBytes
	return total
}

func (s *activeSpool) publishedOffsetBytes() int64 {
	return s.publishedOffset.Load()
}

// closeForSeal flushes and closes the s2 writer and backing write handle,
// reconciles the final file size into fileRef, drops seen immediately so
// pendingSpools hold zero series-map RAM, and releases spoolSeriesBudget.
// metricCounts, publishedOffset, fileRef, segmentSeq, ingestEpochID, and
// [minTS, maxTS] remain intact for live queries and sealing.
func (s *activeSpool) closeForSeal() error {
	if s.closed {
		return nil
	}
	s.closed = true

	var firstErr error
	if s.s2w != nil {
		if err := s.s2w.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.s2w = nil
	}
	if s.bw != nil {
		if err := s.bw.Flush(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.bw = nil
	}
	if s.file != nil {
		if err := s.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		s.file = nil
	}

	if !s.broken && firstErr == nil && s.cfw != nil {
		s.compressedBytes = s.cfw.written
		s.publishedOffset.Store(s.compressedBytes)
	}

	finalSize := s.accountedUsed
	if s.cfw != nil {
		finalSize = s.cfw.written
	}
	if fi, err := s.root.Stat(s.relPath); err == nil {
		finalSize = fi.Size()
	}
	delta := finalSize - s.accountedUsed
	if delta != 0 {
		s.fileRef.Reconcile(0, delta)
		s.accountedUsed = finalSize
	}

	s.cfw = nil
	s.frameScratch = nil
	s.seen = nil
	s.orderScratch = nil
	s.nameScratch = nil
	s.idxw.runs = nil
	s.idxw.marks = nil

	if s.budget != nil && s.reservedSeries > 0 {
		s.budget.release(s.reservedSeries)
		s.reservedSeries = 0
	}

	return firstErr
}

// --- Spool Frame Codec ---

func appendSeriesDefFrame(dst []byte, localID uint32, ls []pipeline.LabelPair) ([]byte, error) {
	labelCount, err := checkedUint16(len(ls))
	if err != nil {
		return nil, fmt.Errorf("history: spool series label count: %w", err)
	}
	dst = append(dst, spoolTagSeriesDef)
	dst = binary.LittleEndian.AppendUint32(dst, localID)
	dst = binary.LittleEndian.AppendUint16(dst, labelCount)
	for _, lp := range ls {
		nLen, err := checkedUint32(len(lp.Name))
		if err != nil {
			return nil, fmt.Errorf("history: spool label name length: %w", err)
		}
		vLen, err := checkedUint32(len(lp.Value))
		if err != nil {
			return nil, fmt.Errorf("history: spool label value length: %w", err)
		}
		dst = binary.LittleEndian.AppendUint32(dst, nLen)
		dst = append(dst, lp.Name...)
		dst = binary.LittleEndian.AppendUint32(dst, vLen)
		dst = append(dst, lp.Value...)
	}
	return dst, nil
}

func appendFloatFrame(dst []byte, localID uint32, s pipeline.FloatSample) []byte {
	if s.StartTimestampMs != 0 {
		dst = append(dst, spoolTagFloatST)
		dst = binary.LittleEndian.AppendUint32(dst, localID)
		dst = binary.LittleEndian.AppendUint64(dst, uint64(s.TimestampMs))      //nolint:gosec // int64 timestamp bit pattern
		dst = binary.LittleEndian.AppendUint64(dst, uint64(s.StartTimestampMs)) //nolint:gosec // int64 timestamp bit pattern
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(s.Value))
		return dst
	}
	dst = append(dst, spoolTagFloat)
	dst = binary.LittleEndian.AppendUint32(dst, localID)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(s.TimestampMs)) //nolint:gosec // int64 timestamp bit pattern
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(s.Value))
	return dst
}

func appendHistFrame(dst []byte, localID uint32, h pipeline.HistogramSample) ([]byte, error) {
	if h.Int == nil && h.Float == nil {
		return nil, errors.New("history: empty histogram sample")
	}

	var (
		flags         uint8
		schema        int32
		zeroThreshold float64
		zeroCountBits uint64
		countBits     uint64
		sumBits       uint64
		posSpans      []histogram.Span
		negSpans      []histogram.Span
		posInt        []int64
		negInt        []int64
		posFlt        []float64
		negFlt        []float64
		customValues  []float64
	)

	if h.Float != nil {
		fh := h.Float
		flags = spoolHistFlagFloat | ((uint8(fh.CounterResetHint) & spoolHistResetMask) << spoolHistResetShift)
		schema = fh.Schema
		zeroThreshold = fh.ZeroThreshold
		zeroCountBits = math.Float64bits(fh.ZeroCount)
		countBits = math.Float64bits(fh.Count)
		sumBits = math.Float64bits(fh.Sum)
		posSpans = fh.PositiveSpans
		negSpans = fh.NegativeSpans
		posFlt = fh.PositiveBuckets
		negFlt = fh.NegativeBuckets
		customValues = fh.CustomValues
	} else {
		ih := h.Int
		flags = (uint8(ih.CounterResetHint) & spoolHistResetMask) << spoolHistResetShift
		schema = ih.Schema
		zeroThreshold = ih.ZeroThreshold
		zeroCountBits = ih.ZeroCount
		countBits = ih.Count
		sumBits = math.Float64bits(ih.Sum)
		posSpans = ih.PositiveSpans
		negSpans = ih.NegativeSpans
		posInt = ih.PositiveBuckets
		negInt = ih.NegativeBuckets
		customValues = ih.CustomValues
	}

	posSpanN, err := checkedUint32(len(posSpans))
	if err != nil {
		return nil, err
	}
	negSpanN, err := checkedUint32(len(negSpans))
	if err != nil {
		return nil, err
	}
	var posBktN, negBktN uint32
	if h.Float != nil {
		posBktN, err = checkedUint32(len(posFlt))
		if err != nil {
			return nil, err
		}
		negBktN, err = checkedUint32(len(negFlt))
		if err != nil {
			return nil, err
		}
	} else {
		posBktN, err = checkedUint32(len(posInt))
		if err != nil {
			return nil, err
		}
		negBktN, err = checkedUint32(len(negInt))
		if err != nil {
			return nil, err
		}
	}
	customN, err := checkedUint32(len(customValues))
	if err != nil {
		return nil, err
	}

	dst = append(dst, spoolTagHist)
	dst = binary.LittleEndian.AppendUint32(dst, localID)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(h.TimestampMs))      //nolint:gosec // int64 timestamp bit pattern
	dst = binary.LittleEndian.AppendUint64(dst, uint64(h.StartTimestampMs)) //nolint:gosec // int64 timestamp bit pattern
	dst = append(dst, flags)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(schema)) //nolint:gosec // int32 schema bit pattern
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(zeroThreshold))
	dst = binary.LittleEndian.AppendUint64(dst, zeroCountBits)
	dst = binary.LittleEndian.AppendUint64(dst, countBits)
	dst = binary.LittleEndian.AppendUint64(dst, sumBits)

	dst = binary.LittleEndian.AppendUint32(dst, posSpanN)
	for _, sp := range posSpans {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(sp.Offset)) //nolint:gosec // int32 span offset bit pattern
		dst = binary.LittleEndian.AppendUint32(dst, sp.Length)
	}
	dst = binary.LittleEndian.AppendUint32(dst, negSpanN)
	for _, sp := range negSpans {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(sp.Offset)) //nolint:gosec // int32 span offset bit pattern
		dst = binary.LittleEndian.AppendUint32(dst, sp.Length)
	}

	dst = binary.LittleEndian.AppendUint32(dst, posBktN)
	if h.Float != nil {
		for _, v := range posFlt {
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v))
		}
	} else {
		for _, v := range posInt {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v)) //nolint:gosec // int64 bucket delta bit pattern
		}
	}

	dst = binary.LittleEndian.AppendUint32(dst, negBktN)
	if h.Float != nil {
		for _, v := range negFlt {
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v))
		}
	} else {
		for _, v := range negInt {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v)) //nolint:gosec // int64 bucket delta bit pattern
		}
	}

	dst = binary.LittleEndian.AppendUint32(dst, customN)
	for _, cv := range customValues {
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(cv))
	}
	return dst, nil
}

func appendExemplarFrame(dst []byte, localID uint32, ex spoolExemplarInput) ([]byte, error) {
	labelCount, err := checkedUint16(len(ex.Labels))
	if err != nil {
		return nil, fmt.Errorf("history: spool exemplar label count: %w", err)
	}
	dst = append(dst, spoolTagExemplar)
	dst = binary.LittleEndian.AppendUint32(dst, localID)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(ex.TimestampMs)) //nolint:gosec // int64 timestamp bit pattern
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(ex.Value))
	dst = binary.LittleEndian.AppendUint16(dst, labelCount)
	for _, lp := range ex.Labels {
		nLen, err := checkedUint32(len(lp.Name))
		if err != nil {
			return nil, fmt.Errorf("history: spool exemplar label name length: %w", err)
		}
		vLen, err := checkedUint32(len(lp.Value))
		if err != nil {
			return nil, fmt.Errorf("history: spool exemplar label value length: %w", err)
		}
		dst = binary.LittleEndian.AppendUint32(dst, nLen)
		dst = append(dst, lp.Name...)
		dst = binary.LittleEndian.AppendUint32(dst, vLen)
		dst = append(dst, lp.Value...)
	}
	return dst, nil
}

type spoolFrame struct {
	tag      uint8
	localID  uint32
	labels   []pipeline.LabelPair
	obs      csgObservation
	exemplar csgExemplar
}

func readStreamUint16(r io.Reader, buf *[8]byte) (uint16, error) {
	if _, err := io.ReadFull(r, buf[:2]); err != nil {
		return 0, fmt.Errorf("%w: %w", errCorruptSpool, err)
	}
	return binary.LittleEndian.Uint16(buf[:2]), nil
}

func readStreamUint32(r io.Reader, buf *[8]byte) (uint32, error) {
	if _, err := io.ReadFull(r, buf[:4]); err != nil {
		return 0, fmt.Errorf("%w: %w", errCorruptSpool, err)
	}
	return binary.LittleEndian.Uint32(buf[:4]), nil
}

func readStreamUint64(r io.Reader, buf *[8]byte) (uint64, error) {
	if _, err := io.ReadFull(r, buf[:8]); err != nil {
		return 0, fmt.Errorf("%w: %w", errCorruptSpool, err)
	}
	return binary.LittleEndian.Uint64(buf[:8]), nil
}

func (r *poolReservation) releasePartial(n int64) {
	if r == nil || r.pool == nil || n <= 0 {
		return
	}
	if n > r.held {
		n = r.held
	}
	r.pool.ReleasePartial(n)
	r.held -= n
}

func labelsHeapBytes(ls []pipeline.LabelPair) int64 {
	if len(ls) == 0 {
		return 0
	}
	total := int64(len(ls)) * int64(unsafe.Sizeof(pipeline.LabelPair{}))
	for _, lp := range ls {
		total += int64(len(lp.Name) + len(lp.Value))
	}
	return total
}

func obsPayloadHeapBytes(obs csgObservation) int64 {
	switch obs.Kind {
	case csgObsHistogram:
		if obs.Histogram == nil {
			return 0
		}
		h := obs.Histogram
		return int64(unsafe.Sizeof(histogram.Histogram{})) +
			int64(len(h.PositiveSpans)+len(h.NegativeSpans))*int64(unsafe.Sizeof(histogram.Span{})) +
			int64(len(h.PositiveBuckets)+len(h.NegativeBuckets))*int64(unsafe.Sizeof(int64(0))) +
			int64(len(h.CustomValues))*int64(unsafe.Sizeof(float64(0)))
	case csgObsFloatHistogram:
		if obs.FloatHistogram == nil {
			return 0
		}
		fh := obs.FloatHistogram
		return int64(unsafe.Sizeof(histogram.FloatHistogram{})) +
			int64(len(fh.PositiveSpans)+len(fh.NegativeSpans))*int64(unsafe.Sizeof(histogram.Span{})) +
			int64(len(fh.PositiveBuckets)+len(fh.NegativeBuckets))*int64(unsafe.Sizeof(float64(0))) +
			int64(len(fh.CustomValues))*int64(unsafe.Sizeof(float64(0)))
	default:
		return 0
	}
}

func readStreamString(r io.Reader, n uint32, scratch *[]byte, scratchRes, strRes *poolReservation) (string, error) {
	if n == 0 {
		return "", nil
	}
	if n > spoolMaxStringBytes {
		return "", fmt.Errorf("%w: string length %d exceeds cap", errCorruptSpool, n)
	}
	if cap(*scratch) < int(n) {
		oldCap := int64(cap(*scratch))
		if err := scratchRes.reserve(int64(n)); err != nil {
			return "", err
		}
		*scratch = make([]byte, n)
		scratchRes.releasePartial(oldCap)
	}
	b := (*scratch)[:n]
	if _, err := io.ReadFull(r, b); err != nil {
		return "", fmt.Errorf("%w: %w", errCorruptSpool, err)
	}
	if err := strRes.reserveString(n); err != nil {
		return "", err
	}
	return string(b), nil
}

func readStreamLabels(
	r io.Reader,
	count uint16,
	maxLabels int,
	buf *[8]byte,
	scratch *[]byte,
	scratchRes *poolReservation,
	dstRes *poolReservation,
) ([]pipeline.LabelPair, error) {
	if int(count) > maxLabels {
		return nil, fmt.Errorf("%w: label count %d exceeds cap %d", errCorruptSpool, count, maxLabels)
	}
	if count == 0 {
		return nil, nil
	}
	if err := dstRes.reserveSlice(uint32(count), unsafe.Sizeof(pipeline.LabelPair{})); err != nil {
		return nil, err
	}
	out := make([]pipeline.LabelPair, count)
	for i := range count {
		nLen, err := readStreamUint32(r, buf)
		if err != nil {
			return nil, err
		}
		name, err := readStreamString(r, nLen, scratch, scratchRes, dstRes)
		if err != nil {
			return nil, err
		}
		vLen, err := readStreamUint32(r, buf)
		if err != nil {
			return nil, err
		}
		val, err := readStreamString(r, vLen, scratch, scratchRes, dstRes)
		if err != nil {
			return nil, err
		}
		out[i] = pipeline.LabelPair{Name: name, Value: val}
	}
	return out, nil
}

func readStreamSpans(r io.Reader, count uint32, buf *[8]byte, dstRes *poolReservation) ([]histogram.Span, error) {
	if count > config.MaxHistogramSpansPerSide {
		return nil, fmt.Errorf("%w: histogram span count %d exceeds cap %d", errCorruptSpool, count, config.MaxHistogramSpansPerSide)
	}
	if count == 0 {
		return nil, nil
	}
	if err := dstRes.reserveSlice(count, unsafe.Sizeof(histogram.Span{})); err != nil {
		return nil, err
	}
	out := make([]histogram.Span, count)
	for i := range count {
		if _, err := io.ReadFull(r, buf[:8]); err != nil {
			return nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
		}
		out[i] = histogram.Span{
			Offset: int32(binary.LittleEndian.Uint32(buf[0:4])), //nolint:gosec // int32 span offset bit pattern
			Length: binary.LittleEndian.Uint32(buf[4:8]),
		}
	}
	return out, nil
}

// readSpoolFrame decodes the next frame from br. It returns ok=false, err=nil
// strictly on clean io.EOF at a frame boundary. Frame-level caps are enforced
// before any BytePool reservation or heap allocation.
func readSpoolFrame(br *bufio.Reader, scratch *[]byte, scratchRes, dstRes *poolReservation) (spoolFrame, bool, error) {
	tag, err := br.ReadByte()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return spoolFrame{}, false, nil
		}
		return spoolFrame{}, false, fmt.Errorf("%w: read frame tag: %w", errCorruptSpool, err)
	}

	var buf [8]byte
	localID, err := readStreamUint32(br, &buf)
	if err != nil {
		return spoolFrame{}, false, err
	}

	switch tag {
	case spoolTagSeriesDef:
		count, err := readStreamUint16(br, &buf)
		if err != nil {
			return spoolFrame{}, false, err
		}
		if count == 0 || int(count) > config.MaxLabelsPerSeries {
			return spoolFrame{}, false, fmt.Errorf("%w: series label count %d outside [1, %d]", errCorruptSpool, count, config.MaxLabelsPerSeries)
		}
		ls, err := readStreamLabels(br, count, config.MaxLabelsPerSeries, &buf, scratch, scratchRes, dstRes)
		if err != nil {
			return spoolFrame{}, false, err
		}
		if _, err := validateCanonicalLabels(ls); err != nil {
			return spoolFrame{}, false, fmt.Errorf("%w: %w", errCorruptSpool, err)
		}
		return spoolFrame{
			tag:     spoolTagSeriesDef,
			localID: localID,
			labels:  ls,
		}, true, nil

	case spoolTagFloat:
		var payload [spoolFloatFrameBytes - 5]byte
		if _, err := io.ReadFull(br, payload[:]); err != nil {
			return spoolFrame{}, false, fmt.Errorf("%w: %w", errCorruptSpool, err)
		}
		return spoolFrame{
			tag:     spoolTagFloat,
			localID: localID,
			obs: csgObservation{
				Kind:        csgObsFloat,
				TimestampMs: int64(binary.LittleEndian.Uint64(payload[0:8])), //nolint:gosec // int64 timestamp bit pattern
				Value:       math.Float64frombits(binary.LittleEndian.Uint64(payload[8:16])),
			},
		}, true, nil

	case spoolTagFloatST:
		var payload [spoolFloatSTFrameBytes - 5]byte
		if _, err := io.ReadFull(br, payload[:]); err != nil {
			return spoolFrame{}, false, fmt.Errorf("%w: %w", errCorruptSpool, err)
		}
		return spoolFrame{
			tag:     spoolTagFloatST,
			localID: localID,
			obs: csgObservation{
				Kind:             csgObsFloat,
				TimestampMs:      int64(binary.LittleEndian.Uint64(payload[0:8])),  //nolint:gosec // int64 timestamp bit pattern
				StartTimestampMs: int64(binary.LittleEndian.Uint64(payload[8:16])), //nolint:gosec // int64 timestamp bit pattern
				Value:            math.Float64frombits(binary.LittleEndian.Uint64(payload[16:24])),
			},
		}, true, nil

	case spoolTagHist:
		var fixed [53]byte // ts(8) + startTS(8) + flags(1) + schema(4) + zeroThresh(8) + zeroCount(8) + count(8) + sum(8)
		if _, err := io.ReadFull(br, fixed[:]); err != nil {
			return spoolFrame{}, false, fmt.Errorf("%w: %w", errCorruptSpool, err)
		}
		ts := int64(binary.LittleEndian.Uint64(fixed[0:8]))       //nolint:gosec // int64 timestamp bit pattern
		startTS := int64(binary.LittleEndian.Uint64(fixed[8:16])) //nolint:gosec // int64 timestamp bit pattern
		flags := fixed[16]
		isFloat := flags&spoolHistFlagFloat != 0
		resetHint := histogram.CounterResetHint((flags >> spoolHistResetShift) & spoolHistResetMask)
		schema := int32(binary.LittleEndian.Uint32(fixed[17:21])) //nolint:gosec // int32 schema bit pattern
		zeroThresh := math.Float64frombits(binary.LittleEndian.Uint64(fixed[21:29]))
		zeroCountBits := binary.LittleEndian.Uint64(fixed[29:37])
		countBits := binary.LittleEndian.Uint64(fixed[37:45])
		sumVal := math.Float64frombits(binary.LittleEndian.Uint64(fixed[45:53]))

		posSpanN, err := readStreamUint32(br, &buf)
		if err != nil {
			return spoolFrame{}, false, err
		}
		posSpans, err := readStreamSpans(br, posSpanN, &buf, dstRes)
		if err != nil {
			return spoolFrame{}, false, err
		}
		negSpanN, err := readStreamUint32(br, &buf)
		if err != nil {
			return spoolFrame{}, false, err
		}
		negSpans, err := readStreamSpans(br, negSpanN, &buf, dstRes)
		if err != nil {
			return spoolFrame{}, false, err
		}

		posBktN, err := readStreamUint32(br, &buf)
		if err != nil {
			return spoolFrame{}, false, err
		}
		if posBktN > config.MaxHistogramBucketsPerSample {
			return spoolFrame{}, false, fmt.Errorf("%w: histogram positive bucket count %d exceeds cap %d", errCorruptSpool, posBktN, config.MaxHistogramBucketsPerSample)
		}
		var (
			posInt []int64
			posFlt []float64
		)
		if isFloat {
			if posBktN > 0 {
				if err := dstRes.reserveSlice(posBktN, unsafe.Sizeof(float64(0))); err != nil {
					return spoolFrame{}, false, err
				}
				posFlt = make([]float64, posBktN)
				for i := range posBktN {
					v, err := readStreamUint64(br, &buf)
					if err != nil {
						return spoolFrame{}, false, err
					}
					posFlt[i] = math.Float64frombits(v)
				}
			}
		} else if posBktN > 0 {
			if err := dstRes.reserveSlice(posBktN, unsafe.Sizeof(int64(0))); err != nil {
				return spoolFrame{}, false, err
			}
			posInt = make([]int64, posBktN)
			for i := range posBktN {
				v, err := readStreamUint64(br, &buf)
				if err != nil {
					return spoolFrame{}, false, err
				}
				posInt[i] = int64(v) //nolint:gosec // int64 bucket delta bit pattern
			}
		}

		negBktN, err := readStreamUint32(br, &buf)
		if err != nil {
			return spoolFrame{}, false, err
		}
		if negBktN > config.MaxHistogramBucketsPerSample || uint64(posBktN)+uint64(negBktN) > config.MaxHistogramBucketsPerSample {
			return spoolFrame{}, false, fmt.Errorf("%w: histogram bucket count (%d+%d) exceeds cap %d", errCorruptSpool, posBktN, negBktN, config.MaxHistogramBucketsPerSample)
		}
		var (
			negInt []int64
			negFlt []float64
		)
		if isFloat {
			if negBktN > 0 {
				if err := dstRes.reserveSlice(negBktN, unsafe.Sizeof(float64(0))); err != nil {
					return spoolFrame{}, false, err
				}
				negFlt = make([]float64, negBktN)
				for i := range negBktN {
					v, err := readStreamUint64(br, &buf)
					if err != nil {
						return spoolFrame{}, false, err
					}
					negFlt[i] = math.Float64frombits(v)
				}
			}
		} else if negBktN > 0 {
			if err := dstRes.reserveSlice(negBktN, unsafe.Sizeof(int64(0))); err != nil {
				return spoolFrame{}, false, err
			}
			negInt = make([]int64, negBktN)
			for i := range negBktN {
				v, err := readStreamUint64(br, &buf)
				if err != nil {
					return spoolFrame{}, false, err
				}
				negInt[i] = int64(v) //nolint:gosec // int64 bucket delta bit pattern
			}
		}

		customN, err := readStreamUint32(br, &buf)
		if err != nil {
			return spoolFrame{}, false, err
		}
		if customN > config.MaxCustomValuesPerSample {
			return spoolFrame{}, false, fmt.Errorf("%w: histogram custom value count %d exceeds cap %d", errCorruptSpool, customN, config.MaxCustomValuesPerSample)
		}
		var customVals []float64
		if customN > 0 {
			if err := dstRes.reserveSlice(customN, unsafe.Sizeof(float64(0))); err != nil {
				return spoolFrame{}, false, err
			}
			customVals = make([]float64, customN)
			for i := range customN {
				v, err := readStreamUint64(br, &buf)
				if err != nil {
					return spoolFrame{}, false, err
				}
				customVals[i] = math.Float64frombits(v)
			}
		}

		if isFloat {
			if err := dstRes.reserve(int64(unsafe.Sizeof(histogram.FloatHistogram{}))); err != nil {
				return spoolFrame{}, false, err
			}
			return spoolFrame{
				tag:     spoolTagHist,
				localID: localID,
				obs: csgObservation{
					Kind:             csgObsFloatHistogram,
					TimestampMs:      ts,
					StartTimestampMs: startTS,
					FloatHistogram: &histogram.FloatHistogram{
						CounterResetHint: resetHint,
						Schema:           schema,
						ZeroThreshold:    zeroThresh,
						ZeroCount:        math.Float64frombits(zeroCountBits),
						Count:            math.Float64frombits(countBits),
						Sum:              sumVal,
						PositiveSpans:    posSpans,
						NegativeSpans:    negSpans,
						PositiveBuckets:  posFlt,
						NegativeBuckets:  negFlt,
						CustomValues:     customVals,
					},
				},
			}, true, nil
		}

		if err := dstRes.reserve(int64(unsafe.Sizeof(histogram.Histogram{}))); err != nil {
			return spoolFrame{}, false, err
		}
		return spoolFrame{
			tag:     spoolTagHist,
			localID: localID,
			obs: csgObservation{
				Kind:             csgObsHistogram,
				TimestampMs:      ts,
				StartTimestampMs: startTS,
				Histogram: &histogram.Histogram{
					CounterResetHint: resetHint,
					Schema:           schema,
					ZeroThreshold:    zeroThresh,
					ZeroCount:        zeroCountBits,
					Count:            countBits,
					Sum:              sumVal,
					PositiveSpans:    posSpans,
					NegativeSpans:    negSpans,
					PositiveBuckets:  posInt,
					NegativeBuckets:  negInt,
					CustomValues:     customVals,
				},
			},
		}, true, nil

	case spoolTagExemplar:
		var fixed [18]byte // ts(8) + valBits(8) + labelCount(2)
		if _, err := io.ReadFull(br, fixed[:]); err != nil {
			return spoolFrame{}, false, fmt.Errorf("%w: %w", errCorruptSpool, err)
		}
		ts := int64(binary.LittleEndian.Uint64(fixed[0:8])) //nolint:gosec // int64 timestamp bit pattern
		val := math.Float64frombits(binary.LittleEndian.Uint64(fixed[8:16]))
		count := binary.LittleEndian.Uint16(fixed[16:18])
		if int(count) > config.MaxExemplarLabels {
			return spoolFrame{}, false, fmt.Errorf("%w: exemplar label count %d exceeds cap %d", errCorruptSpool, count, config.MaxExemplarLabels)
		}
		ls, err := readStreamLabels(br, count, config.MaxExemplarLabels, &buf, scratch, scratchRes, dstRes)
		if err != nil {
			return spoolFrame{}, false, err
		}
		return spoolFrame{
			tag:     spoolTagExemplar,
			localID: localID,
			exemplar: csgExemplar{
				TimestampMs: ts,
				Value:       val,
				Labels:      ls,
			},
		}, true, nil

	default:
		return spoolFrame{}, false, fmt.Errorf("%w: unknown spool frame tag %d", errCorruptSpool, tag)
	}
}

// --- Concurrent Lock-Free Spool Scanner ---

type orderedSpoolObs struct {
	obs   csgObservation
	order uint64
}

type scannedSeriesAcc struct {
	labels   []pipeline.LabelPair
	obs      []orderedSpoolObs
	exemplar *csgExemplar
}

// scanSpoolOptions configures a concurrent lock-free spool read up to publishedOffset.
type scanSpoolOptions struct {
	Root            *os.Root
	RelPath         string
	PublishedOffset int64
	Mem             *limit.BytePool
	// Index, when set, lets scanSpoolFiltered read only the runs of the
	// metrics its matchers can match, among those published up to decoded
	// offset DecodedOffset. scanSpool (the seal) ignores both.
	Index         *spoolIndex
	DecodedOffset int64
}

// scanSpool opens an independent read-only handle via os.Root, reads the s2
// stream strictly up to PublishedOffset via io.SectionReader (never racing on
// the writer's OS file offset or buffers), verifies series identity by exact
// canonical []pipeline.LabelPair, resolves duplicate timestamps (including
// float-vs-histogram ties) by last-write-wins using intraSegmentAppendOrder,
// keeps the latest exemplar (>= tie-break), and returns series sorted in
// canonical (__name__ asc, labels.Compare asc) order.
//
// When opts.Mem is non-nil, every transient and retained Go-heap allocation is
// reserved from opts.Mem BEFORE allocating. On any error, 100% of reservations
// are released; on success, transient scan charges are released before return
// and the returned release callback holds the exact retained footprint of out.
func scanSpool(ctx context.Context, opts scanSpoolOptions) ([]csgSeriesInput, func(), error) {
	if opts.PublishedOffset <= 0 {
		return nil, func() {}, nil
	}
	if opts.Root == nil || opts.RelPath == "" {
		return nil, nil, errors.New("history: invalid spool scan target")
	}

	const (
		readerScratchBytes    = scanReaderScratchBytes
		localMapEntryBytes    = scanLocalMapEntryBytes
		byCanonicalEntryBytes = scanByCanonicalEntryBytes
	)

	transient := &poolReservation{pool: opts.Mem}
	retained := &poolReservation{pool: opts.Mem}
	committed := false
	defer func() {
		transient.release()
		if !committed {
			retained.release()
		}
	}()

	if err := transient.reserve(readerScratchBytes); err != nil {
		return nil, nil, err
	}

	rf, err := opts.Root.Open(opts.RelPath)
	if err != nil {
		return nil, nil, fmt.Errorf("history: open spool for scan: %w", err)
	}
	defer func() { _ = rf.Close() }()

	sr := io.NewSectionReader(rf, 0, opts.PublishedOffset)
	s2r := s2.NewReader(sr)
	br := bufio.NewReaderSize(s2r, spoolReadBufBytes)

	localMap := make(map[uint32]*scannedSeriesAcc)
	byCanonical := make(map[string]*scannedSeriesAcc)
	var (
		scratch    []byte
		appendOrd  uint64
		frameCount int
	)

	for {
		if frameCount%spoolCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
		}
		frameCount++

		frame, ok, err := readSpoolFrame(br, &scratch, transient, retained)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			break
		}

		switch frame.tag {
		case spoolTagSeriesDef:
			keyLen := canonicalLabelsKeyLen(frame.labels)
			if err := transient.reserve(keyLen); err != nil {
				return nil, nil, err
			}
			key := canonicalLabelsKey(frame.labels)
			acc, exists := byCanonical[key]
			if !exists {
				if err := transient.reserve(byCanonicalEntryBytes); err != nil {
					return nil, nil, err
				}
				acc = &scannedSeriesAcc{labels: frame.labels}
				byCanonical[key] = acc
			} else {
				// Canonical series already registered; release duplicate labels
				// and the temporary lookup key immediately.
				retained.releasePartial(labelsHeapBytes(frame.labels))
				transient.releasePartial(keyLen)
			}
			if _, hadLocal := localMap[frame.localID]; !hadLocal {
				if err := transient.reserve(localMapEntryBytes); err != nil {
					return nil, nil, err
				}
			}
			localMap[frame.localID] = acc

		case spoolTagFloat, spoolTagFloatST, spoolTagHist:
			acc, exists := localMap[frame.localID]
			if !exists {
				return nil, nil, fmt.Errorf("%w: observation references unknown localID %d", errCorruptSpool, frame.localID)
			}
			if len(acc.obs) == cap(acc.obs) {
				oldCap := cap(acc.obs)
				newCap := max(oldCap*2, 4)
				newCapU32, err := checkedUint32(newCap)
				if err != nil {
					return nil, nil, limit.ErrPoolLimitExceeded
				}
				if err := transient.reserveSlice(newCapU32, unsafe.Sizeof(orderedSpoolObs{})); err != nil {
					return nil, nil, err
				}
				next := make([]orderedSpoolObs, len(acc.obs), newCap)
				copy(next, acc.obs)
				acc.obs = next
				if oldCap > 0 {
					transient.releasePartial(int64(oldCap) * int64(unsafe.Sizeof(orderedSpoolObs{})))
				}
			}
			appendOrd++
			acc.obs = append(acc.obs, orderedSpoolObs{
				obs:   frame.obs,
				order: appendOrd,
			})

		case spoolTagExemplar:
			acc, exists := localMap[frame.localID]
			if !exists {
				return nil, nil, fmt.Errorf("%w: exemplar references unknown localID %d", errCorruptSpool, frame.localID)
			}
			ex := frame.exemplar
			switch {
			case acc.exemplar == nil:
				if err := retained.reserve(int64(unsafe.Sizeof(csgExemplar{}))); err != nil {
					return nil, nil, err
				}
				acc.exemplar = &ex
			case ex.TimestampMs >= acc.exemplar.TimestampMs:
				oldLabelBytes := labelsHeapBytes(acc.exemplar.Labels)
				*acc.exemplar = ex
				retained.releasePartial(oldLabelBytes)
			default:
				retained.releasePartial(labelsHeapBytes(ex.Labels))
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	// Release reader buffers, scratch buffer, and localID map immediately so
	// peak BytePool usage stays tight while materialising out.
	transient.releasePartial(readerScratchBytes + int64(cap(scratch)) + int64(len(localMap))*localMapEntryBytes)
	scratch = nil

	nonEmptyCount := 0
	for _, acc := range byCanonical {
		if len(acc.obs) == 0 && acc.exemplar == nil {
			retained.releasePartial(labelsHeapBytes(acc.labels))
			continue
		}
		nonEmptyCount++
	}

	if nonEmptyCount == 0 {
		transient.release()
		committed = true
		return nil, retained.releaseFunc(), nil
	}

	outCountU32, err := checkedUint32(nonEmptyCount)
	if err != nil {
		return nil, nil, limit.ErrPoolLimitExceeded
	}
	if err := retained.reserveSlice(outCountU32, unsafe.Sizeof(csgSeriesInput{})); err != nil {
		return nil, nil, err
	}
	out := make([]csgSeriesInput, 0, nonEmptyCount)

	for _, acc := range byCanonical {
		if len(acc.obs) == 0 && acc.exemplar == nil {
			continue
		}
		obsCap := cap(acc.obs)
		deduped, err := sortAndDedupObservations(acc.obs, retained)
		if err != nil {
			return nil, nil, err
		}
		acc.obs = nil
		if obsCap > 0 {
			transient.releasePartial(int64(obsCap) * int64(unsafe.Sizeof(orderedSpoolObs{})))
		}
		out = append(out, csgSeriesInput{
			Labels:       acc.labels,
			Observations: deduped,
			Exemplar:     acc.exemplar,
		})
	}
	sortSeriesInputs(out)
	transient.release()
	committed = true
	return out, retained.releaseFunc(), nil
}

// scanSpool's fixed per-scan and per-series accounting, shared with the
// seal's decode estimate (scanSeriesDecodeBytes, scanObsSlabBytes).
const (
	scanReaderScratchBytes    = int64(spoolReadBufBytes + spoolS2BlockSize)
	scanLocalMapEntryBytes    = int64(unsafe.Sizeof(uint32(0)) + unsafe.Sizeof((*scannedSeriesAcc)(nil)))
	scanByCanonicalEntryBytes = int64(unsafe.Sizeof("") + unsafe.Sizeof((*scannedSeriesAcc)(nil)) + unsafe.Sizeof(scannedSeriesAcc{}))
)

// scanSeriesDecodeBytes is what scanSpool reserves at its peak for one
// series' identity: its labels, lookup key, map entries and output slot.
func scanSeriesDecodeBytes(ls []pipeline.LabelPair) int64 {
	return labelsHeapBytes(ls) + canonicalLabelsKeyLen(ls) +
		scanByCanonicalEntryBytes + scanLocalMapEntryBytes +
		int64(unsafe.Sizeof(csgSeriesInput{}))
}

// scanObsSlabBytes is the observation slice scanSpool holds at its peak for
// a series of n observations: capacity starts at 4 and doubles.
func scanObsSlabBytes(n uint32) int64 {
	if n == 0 {
		return 0
	}
	c := int64(4)
	for c < int64(n) {
		c *= 2
	}
	return c * int64(unsafe.Sizeof(orderedSpoolObs{}))
}

// sortAndDedupObservations orders observations by (TimestampMs asc,
// intraSegmentAppendOrder asc), resolves identical timestamps (including
// float-vs-histogram ties) deterministically via last-write-wins, releases any
// superseded histogram payload charges from retained, and allocates an
// exact-sized output slice after reserving from retained.
func sortAndDedupObservations(in []orderedSpoolObs, retained *poolReservation) ([]csgObservation, error) {
	if len(in) == 0 {
		return nil, nil
	}
	if len(in) == 1 {
		if err := retained.reserveSlice(1, unsafe.Sizeof(csgObservation{})); err != nil {
			return nil, err
		}
		return []csgObservation{in[0].obs}, nil
	}

	slices.SortFunc(in, func(a, b orderedSpoolObs) int {
		if c := cmp.Compare(a.obs.TimestampMs, b.obs.TimestampMs); c != 0 {
			return c
		}
		return cmp.Compare(a.order, b.order)
	})

	uniqueCount := 0
	for i := range in {
		if i+1 < len(in) && in[i+1].obs.TimestampMs == in[i].obs.TimestampMs {
			// A later observation (higher intraSegmentAppendOrder) has the same
			// timestamp; release any retained histogram payload on the loser.
			retained.releasePartial(obsPayloadHeapBytes(in[i].obs))
			continue
		}
		uniqueCount++
	}

	uniqueU32, err := checkedUint32(uniqueCount)
	if err != nil {
		return nil, limit.ErrPoolLimitExceeded
	}
	if err := retained.reserveSlice(uniqueU32, unsafe.Sizeof(csgObservation{})); err != nil {
		return nil, err
	}

	out := make([]csgObservation, 0, uniqueCount)
	for i := range in {
		if i+1 < len(in) && in[i+1].obs.TimestampMs == in[i].obs.TimestampMs {
			continue
		}
		out = append(out, in[i].obs)
	}
	return out, nil
}
