// SPDX-License-Identifier: Apache-2.0

// Package forward implements Stage 4 synchronous Prometheus Remote-Write 2.0
// and 1.0 re-encoding and downstream forwarding behind pipeline.Forwarder.
package forward

import (
	"errors"
	"math"

	"github.com/prometheus/prometheus/model/histogram"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// ErrEncodedTooLarge indicates that the post-rule protobuf payload exceeded
// config.MaxForwardDecodedBytes before Snappy compression.
var ErrEncodedTooLarge = errors.New("forward: encoded protobuf payload exceeds max decoded bytes")

// EncodePRW2 encodes surviving series from eval into an uncompressed
// io.prometheus.write.v2.Request protobuf payload bounded by
// config.MaxForwardDecodedBytes.
func EncodePRW2(eval *pipeline.EvaluatedBatch) ([]byte, error) {
	if eval == nil || eval.Input == nil {
		return nil, nil
	}
	return encodePRW2(eval, config.MaxForwardDecodedBytes)
}

type prw2SymbolTable struct {
	syms []string
	idx  map[string]uint32
}

func newPRW2SymbolTable() *prw2SymbolTable {
	return &prw2SymbolTable{
		syms: []string{""},
		idx:  map[string]uint32{"": 0},
	}
}

func (st *prw2SymbolTable) intern(s string) uint32 {
	if id, ok := st.idx[s]; ok {
		return id
	}
	id := uint32(len(st.syms)) //nolint:gosec // bounded by MaxForwardDecodedBytes
	st.syms = append(st.syms, s)
	st.idx[s] = id
	return id
}

// encodePRW2 encodes surviving series from eval into an uncompressed
// io.prometheus.write.v2.Request protobuf payload using a two-pass symbol-table
// layout (Pass 1 encodes TimeSeries into tsBuf while interning strings; Pass 2
// emits field 4 symbols followed by field 5 timeseries and drops tsBuf before
// returning).
func encodePRW2(eval *pipeline.EvaluatedBatch, maxDecodedBytes int) ([]byte, error) {
	batch := eval.Input
	verdicts := eval.Verdicts
	st := newPRW2SymbolTable()

	var (
		tsBuf     []byte
		seriesBuf []byte
		subBuf    []byte
		packBuf   []byte
	)

	for i := range batch.Series {
		var v pipeline.SeriesVerdict
		if i < len(verdicts) {
			v = verdicts[i]
		}
		if v.Dropped {
			continue
		}
		s := &batch.Series[i]
		labels := s.Labels
		if v.Mutated {
			labels = v.OutLabels
		}

		seriesBuf = seriesBuf[:0]

		// Field 1: packed repeated uint32 labels_refs.
		if len(labels) > 0 {
			packBuf = packBuf[:0]
			for j := range labels {
				packBuf = protowire.AppendVarint(packBuf, uint64(st.intern(labels[j].Name)))
				packBuf = protowire.AppendVarint(packBuf, uint64(st.intern(labels[j].Value)))
			}
			seriesBuf = protowire.AppendTag(seriesBuf, 1, protowire.BytesType)
			seriesBuf = protowire.AppendBytes(seriesBuf, packBuf)
		}

		// Field 2: repeated Sample samples.
		if s.SamplesLen > 0 {
			samples := batch.FloatSamples[s.SamplesOff : s.SamplesOff+s.SamplesLen]
			for j := range samples {
				subBuf = appendSample(subBuf[:0], &samples[j], true)
				seriesBuf = protowire.AppendTag(seriesBuf, 2, protowire.BytesType)
				seriesBuf = protowire.AppendBytes(seriesBuf, subBuf)
			}
		}

		// Field 3: repeated Histogram histograms.
		if s.HistogramsLen > 0 {
			hists := batch.Histograms[s.HistogramsOff : s.HistogramsOff+s.HistogramsLen]
			for j := range hists {
				subBuf = appendHistogram(subBuf[:0], &hists[j], true, &packBuf)
				seriesBuf = protowire.AppendTag(seriesBuf, 3, protowire.BytesType)
				seriesBuf = protowire.AppendBytes(seriesBuf, subBuf)
			}
		}

		// Field 4: repeated Exemplar exemplars.
		if s.ExemplarsLen > 0 {
			exs := batch.Exemplars[s.ExemplarsOff : s.ExemplarsOff+s.ExemplarsLen]
			for j := range exs {
				ex := &exs[j]
				exLabels := batch.ExemplarLabels[ex.LabelsOff : ex.LabelsOff+ex.LabelsLen]
				subBuf = appendPRW2Exemplar(subBuf[:0], ex, exLabels, st, &packBuf)
				seriesBuf = protowire.AppendTag(seriesBuf, 4, protowire.BytesType)
				seriesBuf = protowire.AppendBytes(seriesBuf, subBuf)
			}
		}

		// Field 5: Metadata metadata.
		if s.Metadata != nil {
			subBuf = appendPRW2Metadata(subBuf[:0], s.Metadata, st)
			seriesBuf = protowire.AppendTag(seriesBuf, 5, protowire.BytesType)
			seriesBuf = protowire.AppendBytes(seriesBuf, subBuf)
		}

		tsBuf = protowire.AppendTag(tsBuf, 5, protowire.BytesType)
		tsBuf = protowire.AppendBytes(tsBuf, seriesBuf)
		if maxDecodedBytes > 0 && len(tsBuf) > maxDecodedBytes {
			return nil, ErrEncodedTooLarge
		}
	}

	// Compute exact Pass 2 size for field 4 (symbols) + field 5 (tsBuf).
	symWireLen := 0
	for _, sym := range st.syms {
		symWireLen += protowire.SizeTag(4) + protowire.SizeBytes(len(sym))
		if maxDecodedBytes > 0 && symWireLen+len(tsBuf) > maxDecodedBytes {
			return nil, ErrEncodedTooLarge
		}
	}
	totalLen := symWireLen + len(tsBuf)
	if maxDecodedBytes > 0 && totalLen > maxDecodedBytes {
		return nil, ErrEncodedTooLarge
	}

	out := make([]byte, 0, totalLen)
	for _, sym := range st.syms {
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendString(out, sym)
	}
	out = append(out, tsBuf...)
	// Drop Pass 1 buffer explicitly before returning so Snappy compression
	// never overlaps with tsBuf on the heap.
	tsBuf = nil
	_ = tsBuf
	return out, nil
}

func appendSample(dst []byte, s *pipeline.FloatSample, writeStartTS bool) []byte {
	if bits := math.Float64bits(s.Value); bits != 0 {
		dst = protowire.AppendTag(dst, 1, protowire.Fixed64Type)
		dst = protowire.AppendFixed64(dst, bits)
	}
	if s.TimestampMs != 0 {
		dst = protowire.AppendTag(dst, 2, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(s.TimestampMs)) //nolint:gosec // standard protobuf two's-complement int64 varint
	}
	if writeStartTS && s.StartTimestampMs != 0 {
		dst = protowire.AppendTag(dst, 3, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(s.StartTimestampMs)) //nolint:gosec // standard protobuf two's-complement int64 varint
	}
	return dst
}

func appendPRW2Exemplar(
	dst []byte,
	ex *pipeline.Exemplar,
	exLabels []pipeline.LabelPair,
	st *prw2SymbolTable,
	packBuf *[]byte,
) []byte {
	if len(exLabels) > 0 {
		pb := (*packBuf)[:0]
		for i := range exLabels {
			pb = protowire.AppendVarint(pb, uint64(st.intern(exLabels[i].Name)))
			pb = protowire.AppendVarint(pb, uint64(st.intern(exLabels[i].Value)))
		}
		*packBuf = pb
		dst = protowire.AppendTag(dst, 1, protowire.BytesType)
		dst = protowire.AppendBytes(dst, pb)
	}
	if bits := math.Float64bits(ex.Value); bits != 0 {
		dst = protowire.AppendTag(dst, 2, protowire.Fixed64Type)
		dst = protowire.AppendFixed64(dst, bits)
	}
	if ex.TimestampMs != 0 {
		dst = protowire.AppendTag(dst, 3, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(ex.TimestampMs)) //nolint:gosec // standard protobuf two's-complement int64 varint
	}
	return dst
}

func appendPRW2Metadata(dst []byte, meta *pipeline.MetricMetadata, st *prw2SymbolTable) []byte {
	if meta.Type != pipeline.MetricTypeUnknown {
		dst = protowire.AppendTag(dst, 1, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(meta.Type))
	}
	if meta.Help != "" {
		dst = protowire.AppendTag(dst, 3, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(st.intern(meta.Help)))
	}
	if meta.Unit != "" {
		dst = protowire.AppendTag(dst, 4, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(st.intern(meta.Unit)))
	}
	return dst
}

func appendHistogram(dst []byte, hs *pipeline.HistogramSample, writeStartTS bool, packBuf *[]byte) []byte {
	if hs.Float != nil {
		fh := hs.Float
		// Always emit count_float (tag 2) to preserve the protobuf oneof mode
		// even on zero-count StaleNaN histograms.
		dst = protowire.AppendTag(dst, 2, protowire.Fixed64Type)
		dst = protowire.AppendFixed64(dst, math.Float64bits(fh.Count))
		if bits := math.Float64bits(fh.Sum); bits != 0 {
			dst = protowire.AppendTag(dst, 3, protowire.Fixed64Type)
			dst = protowire.AppendFixed64(dst, bits)
		}
		if fh.Schema != 0 {
			dst = protowire.AppendTag(dst, 4, protowire.VarintType)
			dst = protowire.AppendVarint(dst, protowire.EncodeZigZag(int64(fh.Schema)))
		}
		if bits := math.Float64bits(fh.ZeroThreshold); bits != 0 {
			dst = protowire.AppendTag(dst, 5, protowire.Fixed64Type)
			dst = protowire.AppendFixed64(dst, bits)
		}
		if bits := math.Float64bits(fh.ZeroCount); bits != 0 {
			dst = protowire.AppendTag(dst, 7, protowire.Fixed64Type)
			dst = protowire.AppendFixed64(dst, bits)
		}
		dst = appendBucketSpans(dst, 8, fh.NegativeSpans, packBuf)
		dst = appendPackedDoubles(dst, 10, fh.NegativeBuckets, packBuf)
		dst = appendBucketSpans(dst, 11, fh.PositiveSpans, packBuf)
		dst = appendPackedDoubles(dst, 13, fh.PositiveBuckets, packBuf)
		if fh.CounterResetHint != histogram.UnknownCounterReset {
			dst = protowire.AppendTag(dst, 14, protowire.VarintType)
			dst = protowire.AppendVarint(dst, uint64(fh.CounterResetHint))
		}
		if hs.TimestampMs != 0 {
			dst = protowire.AppendTag(dst, 15, protowire.VarintType)
			dst = protowire.AppendVarint(dst, uint64(hs.TimestampMs)) //nolint:gosec // standard protobuf two's-complement int64 varint
		}
		dst = appendPackedDoubles(dst, 16, fh.CustomValues, packBuf)
		if writeStartTS && hs.StartTimestampMs != 0 {
			dst = protowire.AppendTag(dst, 17, protowire.VarintType)
			dst = protowire.AppendVarint(dst, uint64(hs.StartTimestampMs)) //nolint:gosec // standard protobuf two's-complement int64 varint
		}
		return dst
	}

	h := hs.Int
	if h == nil {
		return dst
	}
	// Always emit count_int (tag 1) to preserve the protobuf oneof mode even on
	// zero-count StaleNaN histograms.
	dst = protowire.AppendTag(dst, 1, protowire.VarintType)
	dst = protowire.AppendVarint(dst, h.Count)
	if bits := math.Float64bits(h.Sum); bits != 0 {
		dst = protowire.AppendTag(dst, 3, protowire.Fixed64Type)
		dst = protowire.AppendFixed64(dst, bits)
	}
	if h.Schema != 0 {
		dst = protowire.AppendTag(dst, 4, protowire.VarintType)
		dst = protowire.AppendVarint(dst, protowire.EncodeZigZag(int64(h.Schema)))
	}
	if bits := math.Float64bits(h.ZeroThreshold); bits != 0 {
		dst = protowire.AppendTag(dst, 5, protowire.Fixed64Type)
		dst = protowire.AppendFixed64(dst, bits)
	}
	if h.ZeroCount != 0 {
		dst = protowire.AppendTag(dst, 6, protowire.VarintType)
		dst = protowire.AppendVarint(dst, h.ZeroCount)
	}
	dst = appendBucketSpans(dst, 8, h.NegativeSpans, packBuf)
	dst = appendPackedSint64(dst, 9, h.NegativeBuckets, packBuf)
	dst = appendBucketSpans(dst, 11, h.PositiveSpans, packBuf)
	dst = appendPackedSint64(dst, 12, h.PositiveBuckets, packBuf)
	if h.CounterResetHint != histogram.UnknownCounterReset {
		dst = protowire.AppendTag(dst, 14, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(h.CounterResetHint))
	}
	if hs.TimestampMs != 0 {
		dst = protowire.AppendTag(dst, 15, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(hs.TimestampMs)) //nolint:gosec // standard protobuf two's-complement int64 varint
	}
	dst = appendPackedDoubles(dst, 16, h.CustomValues, packBuf)
	if writeStartTS && hs.StartTimestampMs != 0 {
		dst = protowire.AppendTag(dst, 17, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(hs.StartTimestampMs)) //nolint:gosec // standard protobuf two's-complement int64 varint
	}
	return dst
}

func appendBucketSpans(dst []byte, fieldNum protowire.Number, spans []histogram.Span, scratch *[]byte) []byte {
	for _, sp := range spans {
		sb := (*scratch)[:0]
		if sp.Offset != 0 {
			sb = protowire.AppendTag(sb, 1, protowire.VarintType)
			sb = protowire.AppendVarint(sb, protowire.EncodeZigZag(int64(sp.Offset)))
		}
		if sp.Length != 0 {
			sb = protowire.AppendTag(sb, 2, protowire.VarintType)
			sb = protowire.AppendVarint(sb, uint64(sp.Length))
		}
		*scratch = sb
		dst = protowire.AppendTag(dst, fieldNum, protowire.BytesType)
		dst = protowire.AppendBytes(dst, sb)
	}
	return dst
}

func appendPackedSint64(dst []byte, fieldNum protowire.Number, vals []int64, scratch *[]byte) []byte {
	if len(vals) == 0 {
		return dst
	}
	pb := (*scratch)[:0]
	for _, v := range vals {
		pb = protowire.AppendVarint(pb, protowire.EncodeZigZag(v))
	}
	*scratch = pb
	dst = protowire.AppendTag(dst, fieldNum, protowire.BytesType)
	return protowire.AppendBytes(dst, pb)
}

func appendPackedDoubles(dst []byte, fieldNum protowire.Number, vals []float64, scratch *[]byte) []byte {
	if len(vals) == 0 {
		return dst
	}
	pb := (*scratch)[:0]
	for _, v := range vals {
		pb = protowire.AppendFixed64(pb, math.Float64bits(v))
	}
	*scratch = pb
	dst = protowire.AppendTag(dst, fieldNum, protowire.BytesType)
	return protowire.AppendBytes(dst, pb)
}
