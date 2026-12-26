// SPDX-License-Identifier: Apache-2.0

// Package prw2 provides a Prometheus Remote-Write 2.0 protobuf and Snappy
// encoder for internal testing and demo tools.
package prw2

import (
	"cmp"
	"math"
	"slices"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// ContentType is the Prometheus Remote-Write 2.0 media type accepted by cardiscope.
	ContentType = "application/x-protobuf;proto=io.prometheus.write.v2.Request"
	// StaleNaNBits is the IEEE-754 quiet NaN bit pattern for Prometheus staleness markers.
	StaleNaNBits uint64 = 0x7ff0000000000002
)

// StaleNaN returns the exact Prometheus StaleNaN float64 value.
func StaleNaN() float64 {
	return math.Float64frombits(StaleNaNBits)
}

// MetricType matches io.prometheus.write.v2.Metadata.MetricType wire enum values.
type MetricType int32

const (
	MetricTypeUnspecified MetricType = 0
	MetricTypeCounter     MetricType = 1
	MetricTypeGauge       MetricType = 2
	MetricTypeHistogram   MetricType = 3
)

// LabelPair is a single Prometheus label name/value pair.
type LabelPair struct {
	Name  string
	Value string
}

// BucketSpan matches io.prometheus.write.v2.BucketSpan.
type BucketSpan struct {
	Offset int32
	Length uint32
}

// NativeHistSample encodes one io.prometheus.write.v2.Histogram observation.
type NativeHistSample struct {
	TimestampMs    int64
	StartTimestamp int64
	Schema         int32
	ZeroThreshold  float64
	CountInt       uint64
	ZeroCountInt   uint64
	Sum            float64
	PositiveSpans  []BucketSpan
	PositiveDeltas []int64
	CustomValues   []float64
	ResetHint      int32
}

// ExemplarSample encodes one io.prometheus.write.v2.Exemplar observation.
type ExemplarSample struct {
	Labels      []LabelPair
	Value       float64
	TimestampMs int64
}

// FloatSample encodes one io.prometheus.write.v2.Sample observation.
type FloatSample struct {
	Value          float64
	TimestampMs    int64
	StartTimestamp int64
}

// Series is one time series payload for PRW 2.0 encoding.
type Series struct {
	Labels     []LabelPair
	Type       MetricType
	Help       string
	Unit       string
	Samples    []FloatSample
	Histograms []NativeHistSample
	Exemplars  []ExemplarSample
}

type symbolTable struct {
	idx  map[string]uint32
	syms []string
}

func newSymbolTable() *symbolTable {
	return &symbolTable{
		idx:  map[string]uint32{"": 0},
		syms: []string{""},
	}
}

func (st *symbolTable) intern(s string) uint32 {
	if i, ok := st.idx[s]; ok {
		return i
	}
	i := uint32(len(st.syms)) //nolint:gosec // symbol count stays well below MaxSymbols
	st.idx[s] = i
	st.syms = append(st.syms, s)
	return i
}

// EncodeSnappy encodes series into a Snappy-compressed io.prometheus.write.v2.Request.
func EncodeSnappy(series []Series) []byte {
	raw := EncodeRaw(series)
	return snappy.Encode(nil, raw)
}

// EncodeRaw encodes series into an uncompressed io.prometheus.write.v2.Request protobuf.
func EncodeRaw(series []Series) []byte {
	st := newSymbolTable()
	tsPayloads := make([][]byte, 0, len(series))

	for i := range series {
		tsPayloads = append(tsPayloads, encodeTimeSeries(st, &series[i]))
	}

	var out []byte
	// Field 4: repeated string symbols
	for _, sym := range st.syms {
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendString(out, sym)
	}
	// Field 5: repeated TimeSeries timeseries
	for _, ts := range tsPayloads {
		out = protowire.AppendTag(out, 5, protowire.BytesType)
		out = protowire.AppendBytes(out, ts)
	}
	return out
}

func encodeTimeSeries(st *symbolTable, s *Series) []byte {
	var out []byte

	// Field 1: repeated uint32 labels_refs (packed, sorted by label name).
	sorted := slices.Clone(s.Labels)
	slices.SortFunc(sorted, func(a, b LabelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})
	var refs []byte
	for _, lp := range sorted {
		refs = protowire.AppendVarint(refs, uint64(st.intern(lp.Name)))
		refs = protowire.AppendVarint(refs, uint64(st.intern(lp.Value)))
	}
	if len(refs) > 0 {
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, refs)
	}

	// Field 2: repeated Sample samples
	for _, smp := range s.Samples {
		var sb []byte
		if smp.Value != 0 || math.IsNaN(smp.Value) || math.Signbit(smp.Value) {
			sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
			sb = protowire.AppendFixed64(sb, math.Float64bits(smp.Value))
		}
		if smp.TimestampMs != 0 {
			sb = protowire.AppendTag(sb, 2, protowire.VarintType)
			sb = protowire.AppendVarint(sb, uint64(smp.TimestampMs)) //nolint:gosec // protobuf int64 wire encoding
		}
		if smp.StartTimestamp != 0 {
			sb = protowire.AppendTag(sb, 3, protowire.VarintType)
			sb = protowire.AppendVarint(sb, uint64(smp.StartTimestamp)) //nolint:gosec // protobuf int64 wire encoding
		}
		out = protowire.AppendTag(out, 2, protowire.BytesType)
		out = protowire.AppendBytes(out, sb)
	}

	// Field 3: repeated Histogram histograms
	for i := range s.Histograms {
		hb := encodeHistogram(&s.Histograms[i])
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendBytes(out, hb)
	}

	// Field 4: repeated Exemplar exemplars
	for i := range s.Exemplars {
		eb := encodeExemplar(st, &s.Exemplars[i])
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendBytes(out, eb)
	}

	// Field 5: Metadata metadata
	if s.Type != MetricTypeUnspecified || s.Help != "" || s.Unit != "" {
		var mb []byte
		if s.Type != MetricTypeUnspecified {
			mb = protowire.AppendTag(mb, 1, protowire.VarintType)
			mb = protowire.AppendVarint(mb, uint64(s.Type)) //nolint:gosec // small positive enum value
		}
		if s.Help != "" {
			mb = protowire.AppendTag(mb, 3, protowire.VarintType)
			mb = protowire.AppendVarint(mb, uint64(st.intern(s.Help)))
		}
		if s.Unit != "" {
			mb = protowire.AppendTag(mb, 4, protowire.VarintType)
			mb = protowire.AppendVarint(mb, uint64(st.intern(s.Unit)))
		}
		out = protowire.AppendTag(out, 5, protowire.BytesType)
		out = protowire.AppendBytes(out, mb)
	}

	return out
}

func encodeHistogram(h *NativeHistSample) []byte {
	var out []byte
	// Field 1: count_int (uint64)
	out = protowire.AppendTag(out, 1, protowire.VarintType)
	out = protowire.AppendVarint(out, h.CountInt)
	// Field 3: sum (double)
	out = protowire.AppendTag(out, 3, protowire.Fixed64Type)
	out = protowire.AppendFixed64(out, math.Float64bits(h.Sum))
	// Field 4: schema (sint32)
	if h.Schema != 0 {
		out = protowire.AppendTag(out, 4, protowire.VarintType)
		out = protowire.AppendVarint(out, protowire.EncodeZigZag(int64(h.Schema)))
	}
	// Field 5: zero_threshold (double)
	if h.ZeroThreshold != 0 {
		out = protowire.AppendTag(out, 5, protowire.Fixed64Type)
		out = protowire.AppendFixed64(out, math.Float64bits(h.ZeroThreshold))
	}
	// Field 6: zero_count_int (uint64)
	if h.ZeroCountInt != 0 {
		out = protowire.AppendTag(out, 6, protowire.VarintType)
		out = protowire.AppendVarint(out, h.ZeroCountInt)
	}
	// Field 11: repeated BucketSpan positive_spans
	for _, sp := range h.PositiveSpans {
		var sb []byte
		if sp.Offset != 0 {
			sb = protowire.AppendTag(sb, 1, protowire.VarintType)
			sb = protowire.AppendVarint(sb, protowire.EncodeZigZag(int64(sp.Offset)))
		}
		if sp.Length != 0 {
			sb = protowire.AppendTag(sb, 2, protowire.VarintType)
			sb = protowire.AppendVarint(sb, uint64(sp.Length))
		}
		out = protowire.AppendTag(out, 11, protowire.BytesType)
		out = protowire.AppendBytes(out, sb)
	}
	// Field 12: repeated sint64 positive_deltas (packed)
	if len(h.PositiveDeltas) > 0 {
		var db []byte
		for _, d := range h.PositiveDeltas {
			db = protowire.AppendVarint(db, protowire.EncodeZigZag(d))
		}
		out = protowire.AppendTag(out, 12, protowire.BytesType)
		out = protowire.AppendBytes(out, db)
	}
	// Field 14: reset_hint
	if h.ResetHint != 0 {
		out = protowire.AppendTag(out, 14, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(h.ResetHint)) //nolint:gosec // enum 0..3
	}
	// Field 15: timestamp (int64)
	if h.TimestampMs != 0 {
		out = protowire.AppendTag(out, 15, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(h.TimestampMs)) //nolint:gosec // protobuf int64 wire encoding
	}
	// Field 16: repeated double custom_values (packed fixed64)
	if len(h.CustomValues) > 0 {
		var cb []byte
		for _, v := range h.CustomValues {
			cb = protowire.AppendFixed64(cb, math.Float64bits(v))
		}
		out = protowire.AppendTag(out, 16, protowire.BytesType)
		out = protowire.AppendBytes(out, cb)
	}
	// Field 17: start_timestamp (int64)
	if h.StartTimestamp != 0 {
		out = protowire.AppendTag(out, 17, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(h.StartTimestamp)) //nolint:gosec // protobuf int64 wire encoding
	}
	return out
}

func encodeExemplar(st *symbolTable, ex *ExemplarSample) []byte {
	var out []byte
	sorted := slices.Clone(ex.Labels)
	slices.SortFunc(sorted, func(a, b LabelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})
	var refs []byte
	for _, lp := range sorted {
		refs = protowire.AppendVarint(refs, uint64(st.intern(lp.Name)))
		refs = protowire.AppendVarint(refs, uint64(st.intern(lp.Value)))
	}
	if len(refs) > 0 {
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, refs)
	}
	out = protowire.AppendTag(out, 2, protowire.Fixed64Type)
	out = protowire.AppendFixed64(out, math.Float64bits(ex.Value))
	if ex.TimestampMs != 0 {
		out = protowire.AppendTag(out, 3, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(ex.TimestampMs)) //nolint:gosec // protobuf int64 wire encoding
	}
	return out
}
