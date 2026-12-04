// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"math"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func assertFuzzBatchInvariants(t *testing.T, batch *pipeline.Batch, wantProto pipeline.Protocol, retainSamples bool) {
	t.Helper()
	if batch == nil {
		t.Fatal("decoded nil batch with nil error")
	}
	if batch.Protocol != wantProto {
		t.Fatalf("batch.Protocol = %v, want %v", batch.Protocol, wantProto)
	}
	if len(batch.Series) > config.MaxTimeSeriesPerRequest {
		t.Fatalf("series count %d exceeds MaxTimeSeriesPerRequest %d", len(batch.Series), config.MaxTimeSeriesPerRequest)
	}
	if len(batch.Metadata) > config.MaxMetadataPerRequest {
		t.Fatalf("metadata count %d exceeds MaxMetadataPerRequest %d", len(batch.Metadata), config.MaxMetadataPerRequest)
	}

	if !retainSamples {
		if batch.FloatSamples != nil || batch.Histograms != nil || batch.Exemplars != nil || batch.ExemplarLabels != nil {
			t.Fatalf("retainSamples=false must leave payload slices nil")
		}
	}

	for i, rec := range batch.Series {
		if len(rec.Labels) == 0 || len(rec.Labels) > config.MaxLabelsPerSeries {
			t.Fatalf("series[%d] label count %d out of range [1, %d]", i, len(rec.Labels), config.MaxLabelsPerSeries)
		}
		var hasName bool
		for j, lp := range rec.Labels {
			if lp.Name == "" || lp.Value == "" {
				t.Fatalf("series[%d].Labels[%d] has empty name or value", i, j)
			}
			if len(lp.Name) > config.MaxLabelNameBytes || len(lp.Value) > config.MaxLabelValueBytes {
				t.Fatalf("series[%d].Labels[%d] exceeds byte caps", i, j)
			}
			if !utf8.ValidString(lp.Name) || !utf8.ValidString(lp.Value) {
				t.Fatalf("series[%d].Labels[%d] contains invalid UTF-8", i, j)
			}
			if j > 0 && lp.Name <= rec.Labels[j-1].Name {
				t.Fatalf("series[%d] labels not strictly sorted at index %d: %q <= %q", i, j, lp.Name, rec.Labels[j-1].Name)
			}
			if lp.Name == "__name__" {
				hasName = true
			}
		}
		if !hasName {
			t.Fatalf("series[%d] missing __name__", i)
		}
		if rec.Metadata != nil {
			if len(rec.Metadata.Help) > config.MaxHelpBytes {
				t.Fatalf("series[%d] metadata Help length %d exceeds MaxHelpBytes", i, len(rec.Metadata.Help))
			}
			if len(rec.Metadata.Unit) > config.MaxUnitBytes {
				t.Fatalf("series[%d] metadata Unit length %d exceeds MaxUnitBytes", i, len(rec.Metadata.Unit))
			}
		}

		if !retainSamples {
			if rec.SamplesOff != 0 || rec.SamplesLen != 0 || rec.HistogramsOff != 0 || rec.HistogramsLen != 0 || rec.ExemplarsOff != 0 || rec.ExemplarsLen != 0 {
				t.Fatalf("series[%d] has non-zero payload refs when retainSamples=false: %+v", i, rec)
			}
			continue
		}

		if rec.SamplesLen != rec.SampleCount {
			t.Fatalf("series[%d] SamplesLen=%d != SampleCount=%d", i, rec.SamplesLen, rec.SampleCount)
		}
		if int(rec.SamplesOff)+int(rec.SamplesLen) > len(batch.FloatSamples) {
			t.Fatalf("series[%d] float samples slice out of bounds", i)
		}
		if rec.HistogramsLen != rec.HistogramCount {
			t.Fatalf("series[%d] HistogramsLen=%d != HistogramCount=%d", i, rec.HistogramsLen, rec.HistogramCount)
		}
		if int(rec.HistogramsOff)+int(rec.HistogramsLen) > len(batch.Histograms) {
			t.Fatalf("series[%d] histograms slice out of bounds", i)
		}
		for _, hs := range batch.Histograms[rec.HistogramsOff : rec.HistogramsOff+rec.HistogramsLen] {
			if (hs.Int == nil) == (hs.Float == nil) {
				t.Fatalf("series[%d] retained histogram must set exactly one of Int or Float", i)
			}
			if hs.Int != nil {
				if err := hs.Int.Validate(); err != nil {
					t.Fatalf("series[%d] retained invalid int histogram: %v", i, err)
				}
			}
			if hs.Float != nil {
				if err := hs.Float.Validate(); err != nil {
					t.Fatalf("series[%d] retained invalid float histogram: %v", i, err)
				}
			}
		}
		if rec.ExemplarsLen != rec.ExemplarCount {
			t.Fatalf("series[%d] ExemplarsLen=%d != ExemplarCount=%d", i, rec.ExemplarsLen, rec.ExemplarCount)
		}
		if int(rec.ExemplarsOff)+int(rec.ExemplarsLen) > len(batch.Exemplars) {
			t.Fatalf("series[%d] exemplars slice out of bounds", i)
		}
		for _, ex := range batch.Exemplars[rec.ExemplarsOff : rec.ExemplarsOff+rec.ExemplarsLen] {
			if int(ex.LabelsOff)+int(ex.LabelsLen) > len(batch.ExemplarLabels) {
				t.Fatalf("series[%d] exemplar labels slice out of bounds", i)
			}
			if int(ex.LabelsLen) > config.MaxExemplarLabels {
				t.Fatalf("series[%d] exemplar label count %d exceeds cap", i, ex.LabelsLen)
			}
			var exBytes int
			for _, elp := range batch.ExemplarLabels[ex.LabelsOff : ex.LabelsOff+ex.LabelsLen] {
				if elp.Name == "" || elp.Value == "" || !utf8.ValidString(elp.Name) || !utf8.ValidString(elp.Value) {
					t.Fatalf("series[%d] retained invalid exemplar label %+v", i, elp)
				}
				exBytes += len(elp.Name) + len(elp.Value)
			}
			if exBytes > config.MaxExemplarLabelBytes {
				t.Fatalf("series[%d] exemplar label bytes %d exceeds cap", i, exBytes)
			}
		}
	}

	for i, m := range batch.Metadata {
		if len(m.FamilyName) > config.MaxLabelValueBytes {
			t.Fatalf("metadata[%d] FamilyName length %d exceeds MaxLabelValueBytes", i, len(m.FamilyName))
		}
		if len(m.Help) > config.MaxHelpBytes {
			t.Fatalf("metadata[%d] Help length %d exceeds MaxHelpBytes", i, len(m.Help))
		}
		if len(m.Unit) > config.MaxUnitBytes {
			t.Fatalf("metadata[%d] Unit length %d exceeds MaxUnitBytes", i, len(m.Unit))
		}
	}
}

func buildFuzzPRW2HistSeed() []byte {
	var raw []byte
	for _, sym := range []string{"", "__name__", "http_latency", "trace_id", "abc"} {
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, sym)
	}
	var refs []byte
	refs = protowire.AppendVarint(refs, 1)
	refs = protowire.AppendVarint(refs, 2)

	var exRefs []byte
	exRefs = protowire.AppendVarint(exRefs, 3)
	exRefs = protowire.AppendVarint(exRefs, 4)
	var eb []byte
	eb = protowire.AppendTag(eb, 1, protowire.BytesType)
	eb = protowire.AppendBytes(eb, exRefs)
	eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
	eb = protowire.AppendFixed64(eb, math.Float64bits(0.42))
	eb = protowire.AppendTag(eb, 3, protowire.VarintType)
	eb = protowire.AppendVarint(eb, 1000)

	var tsb []byte
	tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, refs)
	tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, encodeRawValidIntHist(5, 2.5, 1000))
	tsb = protowire.AppendTag(tsb, 4, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, eb)

	raw = protowire.AppendTag(raw, 5, protowire.BytesType)
	return protowire.AppendBytes(raw, tsb)
}

func buildFuzzPRW1HistSeed() []byte {
	var lb []byte
	lb = protowire.AppendTag(lb, 1, protowire.BytesType)
	lb = protowire.AppendString(lb, "__name__")
	lb = protowire.AppendTag(lb, 2, protowire.BytesType)
	lb = protowire.AppendString(lb, "http_latency")

	var elb []byte
	elb = protowire.AppendTag(elb, 1, protowire.BytesType)
	elb = protowire.AppendString(elb, "trace_id")
	elb = protowire.AppendTag(elb, 2, protowire.BytesType)
	elb = protowire.AppendString(elb, "abc")
	var eb []byte
	eb = protowire.AppendTag(eb, 1, protowire.BytesType)
	eb = protowire.AppendBytes(eb, elb)
	eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
	eb = protowire.AppendFixed64(eb, math.Float64bits(0.42))
	eb = protowire.AppendTag(eb, 3, protowire.VarintType)
	eb = protowire.AppendVarint(eb, 1000)

	var tsb []byte
	tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, lb)
	tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, eb)
	tsb = protowire.AppendTag(tsb, 4, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, encodeRawValidIntHist(5, 2.5, 1000))

	var raw []byte
	raw = protowire.AppendTag(raw, 1, protowire.BytesType)
	return protowire.AppendBytes(raw, tsb)
}

func FuzzDecodePRW2(f *testing.F) {
	f.Add(buildFuzzPRW2HistSeed())
	modes := [...]PRW2Mode{PRW2ModeNone, PRW2ModeStateless, PRW2ModeStatelessST}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > config.MaxDecodedBytes {
			return
		}
		for _, mode := range modes {
			for _, retain := range [...]bool{true, false} {
				res, err := DecodePRW2WithOptions(data, mode, DecodeOptions{
					RetainSamples: retain,
					MaxBatchBytes: config.MaxBatchBytes,
				})
				if err != nil {
					continue
				}
				assertFuzzBatchInvariants(t, res.Batch, pipeline.ProtocolPRW2, retain)
			}
		}
	})
}

func FuzzDecodePRW1(f *testing.F) {
	f.Add(buildFuzzPRW1HistSeed())
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > config.MaxDecodedBytes {
			return
		}
		for _, retain := range [...]bool{true, false} {
			res, err := DecodePRW1WithOptions(data, DecodeOptions{
				RetainSamples: retain,
				MaxBatchBytes: config.MaxBatchBytes,
			})
			if err != nil {
				continue
			}
			assertFuzzBatchInvariants(t, res.Batch, pipeline.ProtocolPRW1, retain)
		}
	})
}

func FuzzParseExposition(f *testing.F) {
	f.Add([]byte("# TYPE app_events counter\napp_events_total{env=\"prod\"} 99 1700000000.250 # {trace_id=\"t1\"} 1.0 1700000000.500\n# EOF\n"))
	f.Add([]byte("http_requests_total{method=\"GET\"} 42 1700000000123\n"))
	receivedAt := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	contentTypes := [...]string{
		"text/plain; version=0.0.4; charset=utf-8",
		"application/openmetrics-text; version=1.0.0; charset=utf-8",
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > config.MaxRequestBytes {
			return
		}
		for _, ct := range contentTypes {
			for _, retain := range [...]bool{true, false} {
				batch, _, err := ParseExpositionWithOptions(data, ct, receivedAt, DecodeOptions{
					RetainSamples: retain,
					MaxBatchBytes: config.MaxBatchBytes,
				})
				if err != nil {
					if err.Error() == "" {
						t.Fatal("expected non-empty error string")
					}
					continue
				}
				assertFuzzBatchInvariants(t, batch, pipeline.ProtocolExposition, retain)
			}
		}
	})
}
