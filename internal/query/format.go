// SPDX-License-Identifier: Apache-2.0

package query

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"

	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

// JSONFloat marshals finite float64 as a JSON string ("12.34") and NaN/+Inf/-Inf
// as "NaN", "+Inf", "-Inf", matching Prometheus HTTP API v1 conventions and
// preventing encoding/json errors on non-finite values.
type JSONFloat float64

// MarshalJSON encodes f as a quoted Prometheus float string.
func (f JSONFloat) MarshalJSON() ([]byte, error) {
	return strconv.AppendQuote(nil, formatPromFloat(float64(f))), nil
}

// PromTimestamp encodes a Unix millisecond timestamp as a Prometheus HTTP API
// v1 JSON floating-point seconds number (e.g. 1700000000.123) without float64
// precision loss.
type PromTimestamp int64

// MarshalJSON encodes t as Unix seconds with optional millisecond fractional digits.
func (t PromTimestamp) MarshalJSON() ([]byte, error) {
	return appendPromTimestamp(nil, int64(t)), nil
}

func formatPromFloat(f float64) string {
	if math.IsNaN(f) {
		return "NaN"
	}
	if math.IsInf(f, 1) {
		return "+Inf"
	}
	if math.IsInf(f, -1) {
		return "-Inf"
	}
	abs := math.Abs(f)
	fmtByte := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		fmtByte = 'e'
	}
	return strconv.FormatFloat(f, fmtByte, -1, 64)
}

func appendPromFloatJSON(dst []byte, f float64) []byte {
	dst = append(dst, '"')
	dst = append(dst, formatPromFloat(f)...)
	dst = append(dst, '"')
	return dst
}

func appendPromTimestamp(dst []byte, t int64) []byte {
	if t < 0 {
		dst = append(dst, '-')
		// Handle math.MinInt64 safely using uint64 magnitude.
		mag := uint64(-t) //nolint:gosec // intentional two's complement magnitude
		sec := mag / 1000
		ms := mag % 1000
		dst = strconv.AppendUint(dst, sec, 10)
		return appendTimestampFraction(dst, ms)
	}
	sec := uint64(t) / 1000
	ms := uint64(t) % 1000
	dst = strconv.AppendUint(dst, sec, 10)
	return appendTimestampFraction(dst, ms)
}

func appendTimestampFraction(dst []byte, ms uint64) []byte {
	if ms == 0 {
		return dst
	}
	dst = append(dst, '.')
	if ms < 100 {
		dst = append(dst, '0')
	}
	if ms < 10 {
		dst = append(dst, '0')
	}
	dst = strconv.AppendUint(dst, ms, 10)
	return dst
}

// FloatPoint is a single float sample at TimestampMs.
type FloatPoint struct {
	TimestampMs int64
	Value       float64
}

// StringPoint is a single string value at TimestampMs.
type StringPoint struct {
	TimestampMs int64
	Value       string
}

// HistogramBucket represents one non-empty native histogram bucket tuple
// [BoundaryRule, Lower, Upper, Count] matching Prometheus HTTP API v1.
type HistogramBucket struct {
	BoundaryRule int32 // 0: (l,u], 1: [l,u), 2: (l,u), 3: [l,u]
	Lower        float64
	Upper        float64
	Count        float64
}

// HistogramValue holds a decoded native histogram point free of prometheus/* types.
type HistogramValue struct {
	Schema  int32
	Count   float64
	Sum     float64
	Buckets []HistogramBucket
}

// HistogramPoint is a single native histogram sample at TimestampMs.
type HistogramPoint struct {
	TimestampMs int64
	Histogram   HistogramValue
}

// VectorSample is one element of a PromQL instant vector result.
type VectorSample struct {
	Metric    []pipeline.LabelPair
	Float     *FloatPoint
	Histogram *HistogramPoint
}

// MatrixSeries is one series in a PromQL matrix result.
type MatrixSeries struct {
	Metric     []pipeline.LabelPair
	Floats     []FloatPoint
	Histograms []HistogramPoint
}

// InstantQueryResult holds the evaluated PromQL instant query output and
// pre-validated Prometheus HTTP API v1 data JSON.
type InstantQueryResult struct {
	ResultType string // "vector" | "matrix" | "scalar" | "string"
	Vector     []VectorSample
	Matrix     []MatrixSeries
	Scalar     *FloatPoint
	StringVal  *StringPoint
	DataJSON   json.RawMessage
	Warnings   []string
}

// RangeQueryResult holds the evaluated PromQL range query matrix output and
// pre-validated Prometheus HTTP API v1 data JSON.
type RangeQueryResult struct {
	ResultType string // "matrix"
	Matrix     []MatrixSeries
	DataJSON   json.RawMessage
	Warnings   []string
}

// SeriesResult holds the sorted unique label maps for /prom/api/v1/series.
type SeriesResult struct {
	Series   []map[string]string
	Warnings []string
}

// LabelNamesResult holds the sorted unique label names for /prom/api/v1/labels.
type LabelNamesResult struct {
	Names    []string
	Warnings []string
}

// LabelValuesResult holds the sorted unique label values for
// /prom/api/v1/label/{name}/values.
type LabelValuesResult struct {
	Values   []string
	Warnings []string
}

// ExemplarPoint is one exemplar observation formatted for Prometheus
// /prom/api/v1/query_exemplars.
type ExemplarPoint struct {
	Labels      map[string]string `json:"labels"`
	Value       JSONFloat         `json:"value"`
	Timestamp   PromTimestamp     `json:"timestamp"`
	TimestampMs int64             `json:"-"`
}

// ExemplarSeries groups exemplars for one series matching Prometheus
// /prom/api/v1/query_exemplars JSON output.
type ExemplarSeries struct {
	SeriesLabels map[string]string `json:"seriesLabels"`
	Exemplars    []ExemplarPoint   `json:"exemplars"`
}

// ExemplarsResult holds the result of /prom/api/v1/query_exemplars.
type ExemplarsResult struct {
	Series   []ExemplarSeries
	Warnings []string
}

// ExemplarView is the latest exemplar payload for POST /history/series.
type ExemplarView struct {
	Labels      map[string]string `json:"labels"`
	Value       JSONFloat         `json:"value"`
	TimestampMs int64             `json:"timestamp_ms"`
}

// HistogramSummaryView is the latest native histogram payload for
// POST /history/series.
type HistogramSummaryView struct {
	TimestampMs int64     `json:"timestamp_ms"`
	Schema      int32     `json:"schema"`
	Count       JSONFloat `json:"count"`
	Sum         JSONFloat `json:"sum"`
	Buckets     [][4]any  `json:"buckets,omitempty"`
}

// HistorySeriesItem is one paginated series entry returned by
// POST /history/series.
type HistorySeriesItem struct {
	Labels            map[string]string     `json:"labels"`
	ActiveInCatalogue bool                  `json:"active_in_catalogue"`
	RuleOutcome       string                `json:"rule_outcome"`
	LastTimestampMs   int64                 `json:"last_timestamp_ms"`
	LatestValue       *JSONFloat            `json:"latest_value,omitempty"`
	LatestHistogram   *HistogramSummaryView `json:"latest_histogram,omitempty"`
	BucketsTruncated  bool                  `json:"buckets_truncated,omitempty"`
	LatestExemplar    *ExemplarView         `json:"latest_exemplar,omitempty"`
}

// HistorySeriesResult holds the paginated series slice and metadata computed
// by Engine.HistorySeries.
type HistorySeriesResult struct {
	Total                int
	Page                 int
	Limit                int
	RulesRevision        uint64
	CollapsedSeriesCount int
	Items                []HistorySeriesItem
	Warnings             []string
}

// limitedBuffer accumulates JSON bytes up to limit (when limit > 0), aborting
// immediately with ErrLimitExceeded before allocating unbounded memory.
type limitedBuffer struct {
	buf      bytes.Buffer
	limit    int
	exceeded bool
}

func (b *limitedBuffer) checkAdd(n int) bool {
	if b.exceeded {
		return false
	}
	if b.limit > 0 && b.buf.Len()+n > b.limit {
		b.exceeded = true
		return false
	}
	return true
}

func (b *limitedBuffer) writeString(s string) {
	if !b.checkAdd(len(s)) {
		return
	}
	b.buf.WriteString(s)
}

func (b *limitedBuffer) writeByte(c byte) {
	if !b.checkAdd(1) {
		return
	}
	b.buf.WriteByte(c)
}

func (b *limitedBuffer) writeBytes(p []byte) {
	if !b.checkAdd(len(p)) {
		return
	}
	b.buf.Write(p)
}

func (b *limitedBuffer) writeJSONString(s string) {
	if b.exceeded {
		return
	}
	enc, err := json.Marshal(s)
	if err != nil {
		b.exceeded = true
		return
	}
	b.writeBytes(enc)
}

func (b *limitedBuffer) writeLabels(ls labels.Labels) {
	b.writeByte('{')
	first := true
	ls.Range(func(l labels.Label) {
		if b.exceeded {
			return
		}
		if !first {
			b.writeByte(',')
		}
		first = false
		b.writeJSONString(l.Name)
		b.writeByte(':')
		b.writeJSONString(l.Value)
	})
	b.writeByte('}')
}

func (b *limitedBuffer) writeFloatPoint(ts int64, f float64, scratch []byte) []byte {
	scratch = append(scratch[:0], '[')
	scratch = appendPromTimestamp(scratch, ts)
	scratch = append(scratch, ',')
	scratch = appendPromFloatJSON(scratch, f)
	scratch = append(scratch, ']')
	b.writeBytes(scratch)
	return scratch
}

func (b *limitedBuffer) writeHistogramPoint(ts int64, h *histogram.FloatHistogram, scratch []byte) []byte {
	scratch = append(scratch[:0], '[')
	scratch = appendPromTimestamp(scratch, ts)
	scratch = append(scratch, `,{"count":`...)
	scratch = appendPromFloatJSON(scratch, h.Count)
	scratch = append(scratch, `,"sum":`...)
	scratch = appendPromFloatJSON(scratch, h.Sum)
	b.writeBytes(scratch)

	it := h.AllBucketIterator()
	firstBucket := true
	for it.Next() {
		if b.exceeded {
			return scratch
		}
		bkt := it.At()
		if bkt.Count == 0 {
			continue
		}
		if firstBucket {
			b.writeString(`,"buckets":[`)
			firstBucket = false
		} else {
			b.writeByte(',')
		}
		scratch = append(scratch[:0], '[')
		scratch = strconv.AppendInt(scratch, int64(bucketBoundaryRule(bkt.LowerInclusive, bkt.UpperInclusive)), 10)
		scratch = append(scratch, ',')
		scratch = appendPromFloatJSON(scratch, bkt.Lower)
		scratch = append(scratch, ',')
		scratch = appendPromFloatJSON(scratch, bkt.Upper)
		scratch = append(scratch, ',')
		scratch = appendPromFloatJSON(scratch, bkt.Count)
		scratch = append(scratch, ']')
		b.writeBytes(scratch)
	}
	if !firstBucket {
		b.writeByte(']')
	}
	b.writeString("}]")
	return scratch
}

func bucketBoundaryRule(lowerInclusive, upperInclusive bool) int32 {
	switch {
	case lowerInclusive && upperInclusive:
		return 3
	case lowerInclusive && !upperInclusive:
		return 1
	case !lowerInclusive && upperInclusive:
		return 0
	default:
		return 2
	}
}

func marshalVectorDataJSON(vec promql.Vector, maxBytes int) (json.RawMessage, error) {
	var b limitedBuffer
	b.limit = maxBytes
	var scratch []byte

	b.writeString(`{"resultType":"vector","result":[`)
	for i, s := range vec {
		if b.exceeded {
			return nil, newError(ErrLimitExceeded, "raw native histogram JSON response exceeds size limit; use histogram_quantile() or narrower label filters")
		}
		if i > 0 {
			b.writeByte(',')
		}
		b.writeString(`{"metric":`)
		b.writeLabels(effectiveMetricLabels(s.Metric, s.DropName))
		if s.H == nil {
			b.writeString(`,"value":`)
			scratch = b.writeFloatPoint(s.T, s.F, scratch)
		} else {
			b.writeString(`,"histogram":`)
			scratch = b.writeHistogramPoint(s.T, s.H, scratch)
		}
		b.writeByte('}')
	}
	b.writeString(`]}`)
	if b.exceeded {
		return nil, newError(ErrLimitExceeded, "raw native histogram JSON response exceeds size limit; use histogram_quantile() or narrower label filters")
	}
	return json.RawMessage(b.buf.Bytes()), nil
}

func marshalMatrixDataJSON(mat promql.Matrix, maxBytes int) (json.RawMessage, error) {
	var b limitedBuffer
	b.limit = maxBytes
	var scratch []byte

	b.writeString(`{"resultType":"matrix","result":[`)
	for i, s := range mat {
		if b.exceeded {
			return nil, newError(ErrLimitExceeded, "raw native histogram JSON response exceeds size limit; use histogram_quantile() or narrower label filters")
		}
		if i > 0 {
			b.writeByte(',')
		}
		b.writeString(`{"metric":`)
		b.writeLabels(effectiveMetricLabels(s.Metric, s.DropName))
		if len(s.Floats) > 0 {
			b.writeString(`,"values":[`)
			for j, fp := range s.Floats {
				if b.exceeded {
					return nil, newError(ErrLimitExceeded, "raw native histogram JSON response exceeds size limit; use histogram_quantile() or narrower label filters")
				}
				if j > 0 {
					b.writeByte(',')
				}
				scratch = b.writeFloatPoint(fp.T, fp.F, scratch)
			}
			b.writeByte(']')
		}
		if len(s.Histograms) > 0 {
			b.writeString(`,"histograms":[`)
			for j, hp := range s.Histograms {
				if b.exceeded {
					return nil, newError(ErrLimitExceeded, "raw native histogram JSON response exceeds size limit; use histogram_quantile() or narrower label filters")
				}
				if j > 0 {
					b.writeByte(',')
				}
				scratch = b.writeHistogramPoint(hp.T, hp.H, scratch)
			}
			b.writeByte(']')
		}
		b.writeByte('}')
	}
	b.writeString(`]}`)
	if b.exceeded {
		return nil, newError(ErrLimitExceeded, "raw native histogram JSON response exceeds size limit; use histogram_quantile() or narrower label filters")
	}
	return json.RawMessage(b.buf.Bytes()), nil
}

func marshalScalarDataJSON(sc promql.Scalar) json.RawMessage {
	var b limitedBuffer
	b.writeString(`{"resultType":"scalar","result":`)
	_ = b.writeFloatPoint(sc.T, sc.V, nil)
	b.writeByte('}')
	return json.RawMessage(b.buf.Bytes())
}

func marshalStringDataJSON(st promql.String) json.RawMessage {
	var b limitedBuffer
	b.writeString(`{"resultType":"string","result":[`)
	b.writeBytes(appendPromTimestamp(nil, st.T))
	b.writeByte(',')
	b.writeJSONString(st.V)
	b.writeString(`]}`)
	return json.RawMessage(b.buf.Bytes())
}

func effectiveMetricLabels(ls labels.Labels, dropName bool) labels.Labels {
	if !dropName {
		return ls
	}
	return labels.NewBuilder(ls).Del(rules.MetricNameLabel).Labels()
}

func promLabelsToPairs(ls labels.Labels) []pipeline.LabelPair {
	if ls.IsEmpty() {
		return nil
	}
	out := make([]pipeline.LabelPair, 0, ls.Len())
	ls.Range(func(l labels.Label) {
		out = append(out, pipeline.LabelPair{Name: l.Name, Value: l.Value})
	})
	return out
}

func labelPairsToMap(pairs []pipeline.LabelPair) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, lp := range pairs {
		m[lp.Name] = lp.Value
	}
	return m
}

func floatHistogramToValue(h *histogram.FloatHistogram) HistogramValue {
	if h == nil {
		return HistogramValue{}
	}
	val := HistogramValue{
		Schema: h.Schema,
		Count:  h.Count,
		Sum:    h.Sum,
	}
	it := h.AllBucketIterator()
	for it.Next() {
		bkt := it.At()
		if bkt.Count == 0 {
			continue
		}
		val.Buckets = append(val.Buckets, HistogramBucket{
			BoundaryRule: bucketBoundaryRule(bkt.LowerInclusive, bkt.UpperInclusive),
			Lower:        bkt.Lower,
			Upper:        bkt.Upper,
			Count:        bkt.Count,
		})
	}
	return val
}

func floatHistogramBucketTuples(h *histogram.FloatHistogram) [][4]any {
	if h == nil {
		return nil
	}
	var out [][4]any
	it := h.AllBucketIterator()
	for it.Next() {
		bkt := it.At()
		if bkt.Count == 0 {
			continue
		}
		out = append(out, [4]any{
			bucketBoundaryRule(bkt.LowerInclusive, bkt.UpperInclusive),
			formatPromFloat(bkt.Lower),
			formatPromFloat(bkt.Upper),
			formatPromFloat(bkt.Count),
		})
	}
	return out
}
