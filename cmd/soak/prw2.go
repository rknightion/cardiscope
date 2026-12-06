// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"math"
	"slices"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// prw2ContentType is the Prometheus Remote-Write 2.0 media type accepted by cardiscope.
	prw2ContentType = "application/x-protobuf;proto=io.prometheus.write.v2.Request"
	// staleNaNBits is the IEEE-754 quiet NaN bit pattern for Prometheus staleness markers.
	staleNaNBits uint64 = 0x7ff0000000000002
)

// staleNaN returns the exact Prometheus StaleNaN float64 value.
func staleNaN() float64 {
	return math.Float64frombits(staleNaNBits)
}

// metricType matches io.prometheus.write.v2.Metadata.MetricType wire enum values.
type metricType int32

const (
	metricTypeUnspecified metricType = 0
	metricTypeCounter     metricType = 1
	metricTypeGauge       metricType = 2
	metricTypeHistogram   metricType = 3
)

// labelPair is a single Prometheus label name/value pair.
type labelPair struct {
	Name  string
	Value string
}

// bucketSpan matches io.prometheus.write.v2.BucketSpan.
type bucketSpan struct {
	Offset int32
	Length uint32
}

// nativeHistSample encodes one io.prometheus.write.v2.Histogram observation.
type nativeHistSample struct {
	TimestampMs    int64
	StartTimestamp int64
	Schema         int32
	ZeroThreshold  float64
	CountInt       uint64
	ZeroCountInt   uint64
	Sum            float64
	PositiveSpans  []bucketSpan
	PositiveDeltas []int64
	CustomValues   []float64
	ResetHint      int32
}

// exemplarSample encodes one io.prometheus.write.v2.Exemplar observation.
type exemplarSample struct {
	Labels      []labelPair
	Value       float64
	TimestampMs int64
}

// floatSample encodes one io.prometheus.write.v2.Sample observation.
type floatSample struct {
	Value          float64
	TimestampMs    int64
	StartTimestamp int64
}

// prw2Series is one time series payload for PRW 2.0 encoding.
type prw2Series struct {
	Labels     []labelPair
	Type       metricType
	Samples    []floatSample
	Histograms []nativeHistSample
	Exemplars  []exemplarSample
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
	i := uint32(len(st.syms)) // #nosec G115 -- symbol count is bounded well below MaxSymbols (200k)
	st.idx[s] = i
	st.syms = append(st.syms, s)
	return i
}

// encodePRW2Snappy encodes series into a Snappy-compressed io.prometheus.write.v2.Request.
func encodePRW2Snappy(series []prw2Series) []byte {
	raw := encodePRW2Raw(series)
	return snappy.Encode(nil, raw)
}

// encodePRW2Raw encodes series into an uncompressed io.prometheus.write.v2.Request protobuf.
func encodePRW2Raw(series []prw2Series) []byte {
	st := newSymbolTable()
	var tsPayloads [][]byte
	tsPayloads = make([][]byte, 0, len(series))

	for i := range series {
		tsPayloads = append(tsPayloads, encodePRW2TimeSeries(st, &series[i]))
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

func encodePRW2TimeSeries(st *symbolTable, s *prw2Series) []byte {
	var out []byte

	// Field 1: repeated uint32 labels_refs (packed, sorted by label name).
	sorted := slices.Clone(s.Labels)
	slices.SortFunc(sorted, func(a, b labelPair) int {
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
			sb = protowire.AppendVarint(sb, uint64(smp.TimestampMs)) // #nosec G115 -- Unix millisecond timestamp
		}
		if smp.StartTimestamp != 0 {
			sb = protowire.AppendTag(sb, 4, protowire.VarintType)
			sb = protowire.AppendVarint(sb, uint64(smp.StartTimestamp)) // #nosec G115 -- Unix millisecond timestamp
		}
		out = protowire.AppendTag(out, 2, protowire.BytesType)
		out = protowire.AppendBytes(out, sb)
	}

	// Field 3: repeated Histogram histograms
	for i := range s.Histograms {
		hb := encodePRW2Histogram(&s.Histograms[i])
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendBytes(out, hb)
	}

	// Field 4: repeated Exemplar exemplars
	for i := range s.Exemplars {
		eb := encodePRW2Exemplar(st, &s.Exemplars[i])
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendBytes(out, eb)
	}

	// Field 5: Metadata metadata
	if s.Type != metricTypeUnspecified {
		var mb []byte
		mb = protowire.AppendTag(mb, 1, protowire.VarintType)
		mb = protowire.AppendVarint(mb, uint64(s.Type)) // #nosec G115 -- small positive enum value
		out = protowire.AppendTag(out, 5, protowire.BytesType)
		out = protowire.AppendBytes(out, mb)
	}

	return out
}

func encodePRW2Histogram(h *nativeHistSample) []byte {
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
		out = protowire.AppendVarint(out, uint64(h.ResetHint)) // #nosec G115 -- enum 0..3
	}
	// Field 15: timestamp (int64)
	if h.TimestampMs != 0 {
		out = protowire.AppendTag(out, 15, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(h.TimestampMs)) // #nosec G115 -- Unix millisecond timestamp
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
		out = protowire.AppendVarint(out, uint64(h.StartTimestamp)) // #nosec G115 -- Unix millisecond timestamp
	}
	return out
}

func encodePRW2Exemplar(st *symbolTable, ex *exemplarSample) []byte {
	var out []byte
	sorted := slices.Clone(ex.Labels)
	slices.SortFunc(sorted, func(a, b labelPair) int {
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
		out = protowire.AppendVarint(out, uint64(ex.TimestampMs)) // #nosec G115 -- Unix millisecond timestamp
	}
	return out
}
