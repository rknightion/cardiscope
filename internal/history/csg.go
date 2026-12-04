// SPDX-License-Identifier: Apache-2.0

package history

import (
	"cmp"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	csgVersion uint16 = 1
	csgFlagL1  uint16 = 1 << 0
)

const (
	csgMetricNameLabel = "__name__"
	csgHeaderSize      = 16
	csgFooterSize      = 36

	csgMaxSectionReadBytes       = 4 << 20  // 4 MiB hard read cap per Zstd section
	csgMaxSectionCompressedSlop  = 64 << 10 // 64 KiB framing/incompressibility headroom
	csgMaxSectionCompressedBytes = csgMaxSectionReadBytes + csgMaxSectionCompressedSlop
	csgPostingsWriteCapBytes     = 2 << 20    // 2 MiB uncompressed write cap for Tier-1 postings
	csgTOCWriteCapBytes          = 3584 << 10 // 3.5 MiB uncompressed write cap for TOC

	csgSubBlockRefDiskBytes = 32 // subIdxOff(8) + subIdxLen(4) + subIdxCRC(4) + chunksOff(8) + chunksLen(8)
	csgTOCMetricFixedBytes  = 28 // nameLen(4) + minTS(8) + maxTS(8) + seriesCount(4) + subBlockCount(4)
	csgSeriesDescDiskBytes  = 28 // lastTimestampMs(8) + labelOff(4) + labelLen(4) + chunkOff(4) + chunkLen(4) + exemplarIdx(4)
	csgChunkDescDiskBytes   = 25 // enc(1) + off(4) + len(4) + minTS(8) + maxTS(8)
	csgExemplarDescDiskSize = 24 // ts(8) + valBits(8) + labelOff(4) + labelLen(4)
	csgSubIndexFixedHeader  = 28 // symCount(4) + slabLen(4) + seriesCount(4) + labelPairs(4) + chunks(4) + exemplars(4) + exLabelPairs(4)
)

const (
	csgPostingsFlagTruncated uint8 = 1 << 0
)

const (
	csgPostingsModeNameOnly   uint8 = 0 // exact labelName -> []metricOrd; value postings omitted
	csgPostingsModeWithValues uint8 = 1 // exact labelName -> []metricOrd and exact (labelName, value) -> []metricOrd
	csgPostingsModeAllMetrics uint8 = 2 // labelName present; metricOrds elided to stay within 2 MiB cap (scan all metrics)
)

var (
	csgMagic       = [4]byte{'C', 'S', 'G', '1'}
	csgCRC32CTable = crc32.MakeTable(crc32.Castagnoli)

	errCorruptSegment   = errors.New("history: corrupt csg segment")
	errTOCLimitExceeded = errors.New("history: csg toc exceeds write cap")
)

// csgEnvelope holds the fixed O(1) resident RAM metadata for a single immutable
// .csg v1 segment without retaining its TOC or postings in memory.
type csgEnvelope struct {
	segmentSeq  uint64
	flags       uint16
	hasTS       bool
	minTS       int64
	maxTS       int64
	tocOff      uint64
	tocLen      uint32
	tocCRC      uint32
	postOff     uint64
	postLen     uint32
	postCRC     uint32
	fileSize    int64
	metricCount uint32
	seriesCount uint32
}

// csgSubBlockRef points to one metric sub-block's raw chunk payloads and Zstd
// sub-index inside a .csg file.
type csgSubBlockRef struct {
	subIdxOff uint64
	subIdxLen uint32
	subIdxCRC uint32
	chunksOff uint64
	chunksLen uint64
}

// csgTOCMetric is one metric entry in a .csg segment's sorted Metric Directory TOC.
type csgTOCMetric struct {
	name        string
	minTS       int64
	maxTS       int64
	seriesCount uint32
	subBlocks   []csgSubBlockRef
}

// csgTOC holds the decoded Metric Directory TOC of a .csg segment.
type csgTOC struct {
	metrics []csgTOCMetric
}

func (t *csgTOC) findMetric(name string) (uint32, *csgTOCMetric, bool) {
	idx, ok := slices.BinarySearchFunc(t.metrics, name, func(m csgTOCMetric, target string) int {
		return strings.Compare(m.name, target)
	})
	if !ok {
		return 0, nil, false
	}
	ord, err := checkedUint32(idx)
	if err != nil {
		return 0, nil, false
	}
	return ord, &t.metrics[idx], true
}

// csgPostingsValue maps one exact label value to sorted metric ordinals.
type csgPostingsValue struct {
	value      string
	metricOrds []uint32
}

// csgPostingsLabel stores Tier-1 postings for one label name in a .csg segment.
type csgPostingsLabel struct {
	name       string
	mode       uint8
	metricOrds []uint32
	values     []csgPostingsValue
}

// csgPostings holds the decoded Tier-1 inverted postings of a .csg segment.
type csgPostings struct {
	truncated bool
	labels    []csgPostingsLabel
}

func (p *csgPostings) findLabel(name string) (*csgPostingsLabel, bool) {
	idx, ok := slices.BinarySearchFunc(p.labels, name, func(l csgPostingsLabel, target string) int {
		return strings.Compare(l.name, target)
	})
	if !ok {
		return nil, false
	}
	return &p.labels[idx], true
}

// metricsForLabel looks up the metric ordinals that contain label name.
// When allMetrics is true, the caller must scan all metrics because either the
// label's metricOrds were elided or the postings table was truncated to stay
// within the 2 MiB write cap.
func (p *csgPostings) metricsForLabel(name string) (ords []uint32, allMetrics bool, found bool) {
	lbl, ok := p.findLabel(name)
	if !ok {
		if p.truncated {
			return nil, true, true
		}
		return nil, false, false
	}
	if lbl.mode == csgPostingsModeAllMetrics {
		return nil, true, true
	}
	return lbl.metricOrds, false, true
}

// metricsForLabelValue looks up metric ordinals matching (name, value).
// When exact is true, ords is the exact matching set (and found == false means
// zero metrics match). When exact is false, value postings were omitted or
// postings were truncated and the caller must scan ords (or all metrics if
// allMetrics is true).
func (p *csgPostings) metricsForLabelValue(name, val string) (ords []uint32, exact bool, allMetrics bool, found bool) {
	lbl, ok := p.findLabel(name)
	if !ok {
		if p.truncated {
			return nil, false, true, true
		}
		return nil, true, false, false
	}
	switch lbl.mode {
	case csgPostingsModeWithValues:
		idx, vOK := slices.BinarySearchFunc(lbl.values, val, func(v csgPostingsValue, target string) int {
			return strings.Compare(v.value, target)
		})
		if !vOK {
			return nil, true, false, false
		}
		return lbl.values[idx].metricOrds, true, false, true
	case csgPostingsModeNameOnly:
		return lbl.metricOrds, false, false, true
	default:
		return nil, false, true, true
	}
}

// csgSymbolSpan locates one UTF-8 string inside a sub-index's contiguous slab.
type csgSymbolSpan struct {
	off uint32
	len uint32
}

// csgLabelSym is a pair of local symbol IDs for one label (name, value).
type csgLabelSym struct {
	nameSym uint32
	valSym  uint32
}

// csgChunkDesc describes one raw chunkenc payload within a sub-block.
type csgChunkDesc struct {
	enc   chunkenc.Encoding
	off   uint32 // relative to csgSubBlockRef.chunksOff
	len   uint32
	minTS int64
	maxTS int64
}

// csgSeriesDesc is the fixed-width descriptor for one series inside a sub-index.
type csgSeriesDesc struct {
	lastTimestampMs int64
	labelOff        uint32
	labelLen        uint32
	chunkOff        uint32
	chunkLen        uint32
	exemplarIdx     int32 // -1 when the series carries no exemplar
}

// csgExemplarDesc stores the latest exemplar metadata in a sub-index.
type csgExemplarDesc struct {
	timestampMs int64
	value       float64
	labelOff    uint32
	labelLen    uint32
}

// csgSubIndex holds the decoded symbol table and flat descriptor arrays of one
// metric sub-block.
type csgSubIndex struct {
	symSpans       []csgSymbolSpan
	symSlab        string
	series         []csgSeriesDesc
	labelSyms      []csgLabelSym
	chunks         []csgChunkDesc
	exemplars      []csgExemplarDesc
	exemplarLabels []csgLabelSym
}

func (s *csgSubIndex) symbol(id uint32) string {
	sp := s.symSpans[id]
	return s.symSlab[sp.off : sp.off+sp.len]
}

func (s *csgSubIndex) seriesLabels(i int) []pipeline.LabelPair {
	desc := s.series[i]
	syms := s.labelSyms[desc.labelOff : desc.labelOff+desc.labelLen]
	out := make([]pipeline.LabelPair, len(syms))
	for j, pair := range syms {
		out[j] = pipeline.LabelPair{
			Name:  s.symbol(pair.nameSym),
			Value: s.symbol(pair.valSym),
		}
	}
	return out
}

func (s *csgSubIndex) seriesChunks(i int) []csgChunkDesc {
	desc := s.series[i]
	return s.chunks[desc.chunkOff : desc.chunkOff+desc.chunkLen]
}

func (s *csgSubIndex) seriesExemplar(i int) (csgExemplar, bool) {
	desc := s.series[i]
	if desc.exemplarIdx < 0 {
		return csgExemplar{}, false
	}
	ex := s.exemplars[desc.exemplarIdx]
	var exLabels []pipeline.LabelPair
	if ex.labelLen > 0 {
		syms := s.exemplarLabels[ex.labelOff : ex.labelOff+ex.labelLen]
		exLabels = make([]pipeline.LabelPair, len(syms))
		for j, pair := range syms {
			exLabels[j] = pipeline.LabelPair{
				Name:  s.symbol(pair.nameSym),
				Value: s.symbol(pair.valSym),
			}
		}
	}
	return csgExemplar{
		TimestampMs: ex.timestampMs,
		Value:       ex.value,
		Labels:      exLabels,
	}, true
}

// csgObsKind identifies the observation payload type inside a csgObservation.
type csgObsKind uint8

const (
	csgObsFloat csgObsKind = iota + 1
	csgObsHistogram
	csgObsFloatHistogram
)

// csgObservation is a single chronologically ordered sample for one series.
type csgObservation struct {
	Kind             csgObsKind
	TimestampMs      int64
	StartTimestampMs int64
	Value            float64
	Histogram        *histogram.Histogram
	FloatHistogram   *histogram.FloatHistogram
}

// csgExemplar is the latest exemplar stored on a series inside a .csg segment.
type csgExemplar struct {
	TimestampMs int64
	Value       float64
	Labels      []pipeline.LabelPair
}

// csgSeriesInput holds one canonical series ready to be written into a .csg segment.
type csgSeriesInput struct {
	Labels       []pipeline.LabelPair
	Observations []csgObservation
	Exemplar     *csgExemplar
}

type encodedChunk struct {
	enc   chunkenc.Encoding
	data  []byte
	minTS int64
	maxTS int64
}

func checkedUint32(n int) (uint32, error) {
	if n < 0 || n > math.MaxUint32 {
		return 0, fmt.Errorf("value %d out of uint32 range", n)
	}
	return uint32(n), nil
}

func checkedUint64FromInt64(n int64) (uint64, error) {
	if n < 0 {
		return 0, fmt.Errorf("negative offset %d", n)
	}
	return uint64(n), nil
}

func checkedInt64FromUint64(n uint64) (int64, error) {
	if n > math.MaxInt64 {
		return 0, fmt.Errorf("offset %d exceeds int64 range", n)
	}
	return int64(n), nil
}

// compareLabelPairs compares two canonically sorted label slices using the
// exact lexicographical UTF-8 order defined by prometheus/model/labels.Compare.
func compareLabelPairs(a, b []pipeline.LabelPair) int {
	n := min(len(a), len(b))
	for i := range n {
		if c := strings.Compare(a[i].Name, b[i].Name); c != 0 {
			return c
		}
		if c := strings.Compare(a[i].Value, b[i].Value); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

func validateCanonicalLabels(ls []pipeline.LabelPair) (string, error) {
	if len(ls) == 0 {
		return "", errors.New("history: series has no labels")
	}
	var metricName string
	for i, lp := range ls {
		if lp.Name == "" {
			return "", errors.New("history: series has empty label name")
		}
		if i > 0 && ls[i-1].Name >= lp.Name {
			return "", fmt.Errorf("history: series labels not in strict canonical order at index %d", i)
		}
		if lp.Name == csgMetricNameLabel {
			metricName = lp.Value
		}
	}
	if metricName == "" {
		return "", errors.New("history: series missing __name__ label")
	}
	return metricName, nil
}

func metricNameFromLabels(ls []pipeline.LabelPair) string {
	idx, ok := slices.BinarySearchFunc(ls, csgMetricNameLabel, func(lp pipeline.LabelPair, target string) int {
		return strings.Compare(lp.Name, target)
	})
	if !ok {
		return ""
	}
	return ls[idx].Value
}

// sortSeriesInputs sorts series in place into canonical .csg v1 order:
// (__name__ asc, labels.Compare asc).
func sortSeriesInputs(series []csgSeriesInput) {
	slices.SortFunc(series, func(a, b csgSeriesInput) int {
		if c := strings.Compare(metricNameFromLabels(a.Labels), metricNameFromLabels(b.Labels)); c != 0 {
			return c
		}
		return compareLabelPairs(a.Labels, b.Labels)
	})
}

func isSupportedCSGEncoding(enc chunkenc.Encoding) bool {
	switch enc {
	case chunkenc.EncXOR,
		chunkenc.EncXOR2,
		chunkenc.EncHistogram,
		chunkenc.EncHistogramST,
		chunkenc.EncFloatHistogram,
		chunkenc.EncFloatHistogramST:
		return true
	default:
		return false
	}
}

func minChunkHeaderBytes(enc chunkenc.Encoding) int {
	switch enc {
	case chunkenc.EncXOR:
		return 2
	case chunkenc.EncXOR2,
		chunkenc.EncHistogram,
		chunkenc.EncHistogramST,
		chunkenc.EncFloatHistogram,
		chunkenc.EncFloatHistogramST:
		return 3
	default:
		return math.MaxInt
	}
}

// decodeCSGChunk constructs a Prometheus chunkenc.Chunk from verified raw bytes.
func decodeCSGChunk(enc chunkenc.Encoding, raw []byte) (chunkenc.Chunk, error) {
	if !isSupportedCSGEncoding(enc) {
		return nil, fmt.Errorf("%w: unsupported chunk encoding %d", errCorruptSegment, enc)
	}
	if len(raw) < minChunkHeaderBytes(enc) {
		return nil, fmt.Errorf("%w: truncated chunk header for encoding %d", errCorruptSegment, enc)
	}
	chk, err := chunkenc.FromData(enc, raw)
	if err != nil {
		return nil, fmt.Errorf("%w: decode chunk: %w", errCorruptSegment, err)
	}
	return chk, nil
}

// encodeSeriesObservations encodes strictly timestamp-ordered observations of
// one series into <= config.HistoryChunkMaxSamples (120) chunkenc payloads,
// preserving mixed float/histogram order, start timestamps, StaleNaN/NaN/Inf/-0.0,
// and native histogram schema/bucket/reset transitions.
func encodeSeriesObservations(obs []csgObservation) ([]encodedChunk, int64, int64, error) {
	if len(obs) == 0 {
		return nil, 0, 0, nil
	}
	for i := 1; i < len(obs); i++ {
		if obs[i].TimestampMs <= obs[i-1].TimestampMs {
			return nil, 0, 0, fmt.Errorf("history: observations not in strictly increasing timestamp order at index %d", i)
		}
	}

	var chunks []encodedChunk
	i := 0
	for i < len(obs) {
		switch obs[i].Kind {
		case csgObsFloat:
			j := i
			hasST := false
			for j < len(obs) && obs[j].Kind == csgObsFloat && j-i < config.HistoryChunkMaxSamples {
				if obs[j].StartTimestampMs != 0 {
					hasST = true
				}
				j++
			}
			var chk chunkenc.Chunk
			if hasST {
				chk = chunkenc.NewXOR2Chunk()
			} else {
				chk = chunkenc.NewXORChunk()
			}
			app, err := chk.Appender()
			if err != nil {
				return nil, 0, 0, fmt.Errorf("history: create float chunk appender: %w", err)
			}
			for k := i; k < j; k++ {
				app.Append(obs[k].StartTimestampMs, obs[k].TimestampMs, obs[k].Value)
			}
			chk.Compact()
			raw := append([]byte(nil), chk.Bytes()...)
			chunks = append(chunks, encodedChunk{
				enc:   chk.Encoding(),
				data:  raw,
				minTS: obs[i].TimestampMs,
				maxTS: obs[j-1].TimestampMs,
			})
			i = j

		case csgObsHistogram:
			var err error
			chunks, i, err = encodeIntHistogramRun(obs, i, chunks)
			if err != nil {
				return nil, 0, 0, err
			}

		case csgObsFloatHistogram:
			var err error
			chunks, i, err = encodeFloatHistogramRun(obs, i, chunks)
			if err != nil {
				return nil, 0, 0, err
			}

		default:
			return nil, 0, 0, fmt.Errorf("history: unknown observation kind %d", obs[i].Kind)
		}
	}

	return chunks, obs[0].TimestampMs, obs[len(obs)-1].TimestampMs, nil
}

func encodeIntHistogramRun(obs []csgObservation, start int, dst []encodedChunk) ([]encodedChunk, int, error) {
	var (
		curChunk chunkenc.Chunk
		curApp   chunkenc.Appender
		prevApp  chunkenc.Appender
		curMinTS int64
		curMaxTS int64
		curCount int
		curHasST bool
	)

	flush := func() {
		if curChunk == nil {
			return
		}
		curChunk.Compact()
		raw := append([]byte(nil), curChunk.Bytes()...)
		dst = append(dst, encodedChunk{
			enc:   curChunk.Encoding(),
			data:  raw,
			minTS: curMinTS,
			maxTS: curMaxTS,
		})
		prevApp = curApp
		curChunk = nil
		curApp = nil
		curCount = 0
		curHasST = false
	}

	i := start
	for i < len(obs) && obs[i].Kind == csgObsHistogram {
		o := obs[i]
		if o.Histogram == nil {
			return nil, i, errors.New("history: nil integer histogram observation")
		}
		// Copy before passing to chunkenc because backward-insert recoding
		// mutates span and bucket slices on the passed histogram in place.
		hCopy := o.Histogram.Copy()

		needNew := curChunk == nil ||
			curCount >= config.HistoryChunkMaxSamples ||
			(!curHasST && o.StartTimestampMs != 0)
		if needNew {
			flush()
			if o.StartTimestampMs != 0 {
				curChunk = chunkenc.NewHistogramSTChunk()
				curHasST = true
			} else {
				curChunk = chunkenc.NewHistogramChunk()
				curHasST = false
			}
			var err error
			curApp, err = curChunk.Appender()
			if err != nil {
				return nil, i, fmt.Errorf("history: create histogram appender: %w", err)
			}
			newChk, _, nextApp, err := curApp.AppendHistogram(prevApp, o.StartTimestampMs, o.TimestampMs, hCopy, false)
			if err != nil {
				return nil, i, fmt.Errorf("history: append integer histogram: %w", err)
			}
			if newChk != nil {
				curChunk = newChk
				curHasST = newChk.Encoding() == chunkenc.EncHistogramST
			}
			curApp = nextApp
			curMinTS = o.TimestampMs
			curMaxTS = o.TimestampMs
			curCount = 1
			i++
			continue
		}

		newChk, isRecoded, nextApp, err := curApp.AppendHistogram(nil, o.StartTimestampMs, o.TimestampMs, hCopy, false)
		if err != nil {
			return nil, i, fmt.Errorf("history: append integer histogram: %w", err)
		}
		switch {
		case newChk == nil:
			curApp = nextApp
			curMaxTS = o.TimestampMs
			curCount++
		case isRecoded:
			curChunk = newChk
			curApp = nextApp
			curMaxTS = o.TimestampMs
			curCount++
		default:
			flush()
			curChunk = newChk
			curApp = nextApp
			curHasST = newChk.Encoding() == chunkenc.EncHistogramST
			curMinTS = o.TimestampMs
			curMaxTS = o.TimestampMs
			curCount = 1
		}
		i++
	}
	flush()
	return dst, i, nil
}

func encodeFloatHistogramRun(obs []csgObservation, start int, dst []encodedChunk) ([]encodedChunk, int, error) {
	var (
		curChunk chunkenc.Chunk
		curApp   chunkenc.Appender
		prevApp  chunkenc.Appender
		curMinTS int64
		curMaxTS int64
		curCount int
		curHasST bool
	)

	flush := func() {
		if curChunk == nil {
			return
		}
		curChunk.Compact()
		raw := append([]byte(nil), curChunk.Bytes()...)
		dst = append(dst, encodedChunk{
			enc:   curChunk.Encoding(),
			data:  raw,
			minTS: curMinTS,
			maxTS: curMaxTS,
		})
		prevApp = curApp
		curChunk = nil
		curApp = nil
		curCount = 0
		curHasST = false
	}

	i := start
	for i < len(obs) && obs[i].Kind == csgObsFloatHistogram {
		o := obs[i]
		if o.FloatHistogram == nil {
			return nil, i, errors.New("history: nil float histogram observation")
		}
		fhCopy := o.FloatHistogram.Copy()

		needNew := curChunk == nil ||
			curCount >= config.HistoryChunkMaxSamples ||
			(!curHasST && o.StartTimestampMs != 0)
		if needNew {
			flush()
			if o.StartTimestampMs != 0 {
				curChunk = chunkenc.NewFloatHistogramSTChunk()
				curHasST = true
			} else {
				curChunk = chunkenc.NewFloatHistogramChunk()
				curHasST = false
			}
			var err error
			curApp, err = curChunk.Appender()
			if err != nil {
				return nil, i, fmt.Errorf("history: create float histogram appender: %w", err)
			}
			newChk, _, nextApp, err := curApp.AppendFloatHistogram(prevApp, o.StartTimestampMs, o.TimestampMs, fhCopy, false)
			if err != nil {
				return nil, i, fmt.Errorf("history: append float histogram: %w", err)
			}
			if newChk != nil {
				curChunk = newChk
				curHasST = newChk.Encoding() == chunkenc.EncFloatHistogramST
			}
			curApp = nextApp
			curMinTS = o.TimestampMs
			curMaxTS = o.TimestampMs
			curCount = 1
			i++
			continue
		}

		newChk, isRecoded, nextApp, err := curApp.AppendFloatHistogram(nil, o.StartTimestampMs, o.TimestampMs, fhCopy, false)
		if err != nil {
			return nil, i, fmt.Errorf("history: append float histogram: %w", err)
		}
		switch {
		case newChk == nil:
			curApp = nextApp
			curMaxTS = o.TimestampMs
			curCount++
		case isRecoded:
			curChunk = newChk
			curApp = nextApp
			curMaxTS = o.TimestampMs
			curCount++
		default:
			flush()
			curChunk = newChk
			curApp = nextApp
			curHasST = newChk.Encoding() == chunkenc.EncFloatHistogramST
			curMinTS = o.TimestampMs
			curMaxTS = o.TimestampMs
			curCount = 1
		}
		i++
	}
	flush()
	return dst, i, nil
}
