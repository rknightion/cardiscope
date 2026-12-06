// SPDX-License-Identifier: Apache-2.0

package relabeldiff_test

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"github.com/rknightion/cardiscope/internal/forward"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

func TestForwardEncodePRW2RoundTripAgainstUpstream(t *testing.T) {
	staleVal := math.Float64frombits(ingest.StaleNaNBits)
	negZero := math.Copysign(0, -1)

	batch := &pipeline.Batch{
		SessionID: "diff-prw2",
		Protocol:  pipeline.ProtocolPRW2,
		Series: []pipeline.SeriesRecord{
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "float_edge_cases"},
					{Name: "job", Value: "demo"},
					{Name: "utf8.label", Value: "αβγ"},
				},
				Metadata: &pipeline.MetricMetadata{
					FamilyName: "float_edge_cases",
					Type:       pipeline.MetricTypeGauge,
					Help:       "Float edge cases",
					Unit:       "1",
				},
				SampleCount:   6,
				ExemplarCount: 1,
				SamplesOff:    0,
				SamplesLen:    6,
				ExemplarsOff:  0,
				ExemplarsLen:  1,
			},
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "int_native_hist"},
					{Name: "job", Value: "demo"},
				},
				Metadata: &pipeline.MetricMetadata{
					FamilyName: "int_native_hist",
					Type:       pipeline.MetricTypeHistogram,
					Help:       "Integer native histogram",
					Unit:       "s",
				},
				HistogramCount: 3,
				HistogramsOff:  0,
				HistogramsLen:  3,
			},
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "float_native_hist"},
					{Name: "job", Value: "demo"},
				},
				Metadata: &pipeline.MetricMetadata{
					FamilyName: "float_native_hist",
					Type:       pipeline.MetricTypeGaugeHistogram,
					Help:       "Float native histogram",
					Unit:       "bytes",
				},
				HistogramCount: 2,
				HistogramsOff:  3,
				HistogramsLen:  2,
			},
		},
		FloatSamples: []pipeline.FloatSample{
			{TimestampMs: -5000, StartTimestampMs: -10000, Value: negZero},
			{TimestampMs: 1000, StartTimestampMs: 500, Value: 0.0},
			{TimestampMs: 2000, Value: math.Inf(1)},
			{TimestampMs: 3000, Value: math.Inf(-1)},
			{TimestampMs: 4000, Value: math.NaN()},
			{TimestampMs: 5000, Value: staleVal},
		},
		Histograms: []pipeline.HistogramSample{
			{
				TimestampMs:      10_000,
				StartTimestampMs: 9_000,
				Int: &histogram.Histogram{
					CounterResetHint: histogram.CounterReset,
					Schema:           -4,
					ZeroThreshold:    0.001,
					ZeroCount:        2,
					Count:            14,
					Sum:              25.5,
					NegativeSpans:    []histogram.Span{{Offset: 0, Length: 1}},
					NegativeBuckets:  []int64{3},
					PositiveSpans:    []histogram.Span{{Offset: 1, Length: 2}},
					PositiveBuckets:  []int64{5, -1},
				},
			},
			{
				// Custom buckets schema (-53).
				TimestampMs: 11_000,
				Int: &histogram.Histogram{
					CounterResetHint: histogram.NotCounterReset,
					Schema:           histogram.CustomBucketsSchema,
					Count:            6,
					Sum:              12.0,
					PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
					PositiveBuckets:  []int64{2, 2},
					CustomValues:     []float64{0.1, 0.5, 1.0},
				},
			},
			{
				// Zero-count StaleNaN integer histogram (must preserve count_int oneof).
				TimestampMs: 12_000,
				Int: &histogram.Histogram{
					CounterResetHint: histogram.GaugeType,
					Schema:           8,
					Count:            0,
					Sum:              staleVal,
				},
			},
			{
				TimestampMs:      13_000,
				StartTimestampMs: 12_500,
				Float: &histogram.FloatHistogram{
					CounterResetHint: histogram.UnknownCounterReset,
					Schema:           3,
					ZeroThreshold:    0.01,
					ZeroCount:        1.5,
					Count:            7.5,
					Sum:              19.25,
					PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
					PositiveBuckets:  []float64{2.5, 3.5},
				},
			},
			{
				// Zero-count StaleNaN float histogram (must preserve count_float oneof).
				TimestampMs: 14_000,
				Float: &histogram.FloatHistogram{
					CounterResetHint: histogram.GaugeType,
					Schema:           0,
					Count:            0,
					Sum:              staleVal,
				},
			},
		},
		Exemplars: []pipeline.Exemplar{
			{TimestampMs: 1000, Value: negZero, LabelsOff: 0, LabelsLen: 2},
		},
		ExemplarLabels: []pipeline.LabelPair{
			{Name: "trace_id", Value: "0123456789abcdef"},
			{Name: "utf8.key", Value: "日本語"},
		},
	}

	ev := pipeline.EvaluatedBatch{Input: batch}
	wireBytes, err := forward.EncodePRW2(&ev)
	if err != nil {
		t.Fatalf("EncodePRW2: %v", err)
	}

	// 1. Upstream writev2.Request.Unmarshal must decode cleanly.
	var upReq writev2.Request
	if err := upReq.Unmarshal(wireBytes); err != nil {
		t.Fatalf("upstream writev2.Request.Unmarshal failed: %v", err)
	}
	if len(upReq.Symbols) == 0 || upReq.Symbols[0] != "" {
		t.Fatalf("upstream symbols[0] = %q, want empty", upReq.Symbols)
	}
	if len(upReq.Timeseries) != 3 {
		t.Fatalf("upstream timeseries = %d, want 3", len(upReq.Timeseries))
	}

	// Verify bit-exact float samples and start_timestamp in upstream message.
	gotSamples := upReq.Timeseries[0].Samples
	if len(gotSamples) != len(batch.FloatSamples) {
		t.Fatalf("samples = %d, want %d", len(gotSamples), len(batch.FloatSamples))
	}
	for i, want := range batch.FloatSamples {
		assertFloat64BitEqual(t, "prw2 sample value", gotSamples[i].Value, want.Value)
		if gotSamples[i].Timestamp != want.TimestampMs || gotSamples[i].StartTimestamp != want.StartTimestampMs {
			t.Fatalf("sample[%d] ts=(%d,%d), want (%d,%d)", i, gotSamples[i].Timestamp, gotSamples[i].StartTimestamp, want.TimestampMs, want.StartTimestampMs)
		}
	}

	// Verify zero-count StaleNaN oneof preservation on both int and float histograms.
	if !upReq.Timeseries[1].Histograms[2].IsFloatHistogram() == false {
		t.Fatal("zero-count int StaleNaN histogram decoded as float histogram")
	}
	if !upReq.Timeseries[2].Histograms[1].IsFloatHistogram() {
		t.Fatal("zero-count float StaleNaN histogram lost count_float oneof")
	}

	// 2. Round-trip back through cardiscope DecodePRW2WithOptions and verify exact equality.
	dec, err := ingest.DecodePRW2WithOptions(wireBytes, ingest.PRW2ModeNone, ingest.DecodeOptions{RetainSamples: true})
	if err != nil {
		t.Fatalf("DecodePRW2WithOptions round-trip failed: %v", err)
	}
	if dec.InvalidSeries != 0 || len(dec.Batch.Series) != 3 {
		t.Fatalf("round-trip decoded series=%d invalid=%d (%s)", len(dec.Batch.Series), dec.InvalidSeries, dec.FirstInvalidReason)
	}
	for i, want := range batch.FloatSamples {
		assertFloat64BitEqual(t, "round-trip float sample", dec.Batch.FloatSamples[i].Value, want.Value)
		if dec.Batch.FloatSamples[i].TimestampMs != want.TimestampMs || dec.Batch.FloatSamples[i].StartTimestampMs != want.StartTimestampMs {
			t.Fatalf("round-trip sample[%d] ts mismatch", i)
		}
	}
	for i, want := range batch.Histograms {
		got := dec.Batch.Histograms[i]
		if got.TimestampMs != want.TimestampMs || got.StartTimestampMs != want.StartTimestampMs {
			t.Fatalf("round-trip hist[%d] ts mismatch", i)
		}
		assertIntHistogramEqual(t, "round-trip int hist", got.Int, want.Int)
		assertFloatHistogramEqual(t, "round-trip float hist", got.Float, want.Float)
	}
	if len(dec.Batch.Exemplars) != 1 {
		t.Fatalf("round-trip exemplars = %d, want 1", len(dec.Batch.Exemplars))
	}
	assertFloat64BitEqual(t, "round-trip exemplar value", dec.Batch.Exemplars[0].Value, negZero)
	if !slices.Equal(dec.Batch.ExemplarLabels, batch.ExemplarLabels) {
		t.Fatalf("round-trip exemplar labels = %+v, want %+v", dec.Batch.ExemplarLabels, batch.ExemplarLabels)
	}
}

func TestForwardEncodePRW1RoundTripAndDowngradeAgainstUpstream(t *testing.T) {
	staleVal := math.Float64frombits(ingest.StaleNaNBits)
	negZero := math.Copysign(0, -1)

	batch := &pipeline.Batch{
		SessionID: "diff-prw1",
		Protocol:  pipeline.ProtocolPRW2, // test PRW 2.0 -> PRW 1.0 downgrade + metadata dedup
		Series: []pipeline.SeriesRecord{
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "requests_total"},
					{Name: "env", Value: "prod"},
				},
				Metadata: &pipeline.MetricMetadata{
					FamilyName: "requests_total",
					Type:       pipeline.MetricTypeCounter,
					Help:       "Total requests",
					Unit:       "1",
				},
				SampleCount:   2,
				ExemplarCount: 1,
				SamplesOff:    0,
				SamplesLen:    2,
				ExemplarsOff:  0,
				ExemplarsLen:  1,
			},
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "requests_total"},
					{Name: "env", Value: "staging"},
				},
				Metadata: &pipeline.MetricMetadata{
					FamilyName: "requests_total",
					Type:       pipeline.MetricTypeCounter,
					Help:       "Total requests",
					Unit:       "1",
				},
				SampleCount: 1,
				SamplesOff:  2,
				SamplesLen:  1,
			},
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "latency_hist"},
					{Name: "env", Value: "prod"},
				},
				HistogramCount: 2,
				HistogramsOff:  0,
				HistogramsLen:  2,
			},
		},
		FloatSamples: []pipeline.FloatSample{
			{TimestampMs: 1000, StartTimestampMs: 500, Value: negZero},
			{TimestampMs: 2000, StartTimestampMs: 500, Value: staleVal},
			{TimestampMs: 3000, Value: 99.5},
		},
		Histograms: []pipeline.HistogramSample{
			{
				TimestampMs:      4000,
				StartTimestampMs: 3000,
				Int: &histogram.Histogram{
					CounterResetHint: histogram.CounterReset,
					Schema:           2,
					Count:            0,
					Sum:              staleVal,
				},
			},
			{
				TimestampMs:      5000,
				StartTimestampMs: 3000,
				Float: &histogram.FloatHistogram{
					CounterResetHint: histogram.GaugeType,
					Schema:           1,
					Count:            0,
					Sum:              staleVal,
				},
			},
		},
		Exemplars: []pipeline.Exemplar{
			{TimestampMs: 1000, Value: 0.42, LabelsOff: 0, LabelsLen: 1},
		},
		ExemplarLabels: []pipeline.LabelPair{
			{Name: "trace_id", Value: "deadbeef"},
		},
	}

	ev := pipeline.EvaluatedBatch{Input: batch}
	wireBytes, err := forward.EncodePRW1(&ev)
	if err != nil {
		t.Fatalf("EncodePRW1: %v", err)
	}

	var upReq prompb.WriteRequest
	if err := upReq.Unmarshal(wireBytes); err != nil {
		t.Fatalf("upstream prompb.WriteRequest.Unmarshal failed: %v", err)
	}
	if len(upReq.Timeseries) != 3 {
		t.Fatalf("upstream PRW1 timeseries = %d, want 3", len(upReq.Timeseries))
	}
	if len(upReq.Metadata) != 1 || upReq.Metadata[0].MetricFamilyName != "requests_total" || upReq.Metadata[0].Type != prompb.MetricMetadata_COUNTER {
		t.Fatalf("expected 1 deduplicated MetricMetadata, got %+v", upReq.Metadata)
	}
	assertFloat64BitEqual(t, "prw1 sample[0]", upReq.Timeseries[0].Samples[0].Value, negZero)
	assertFloat64BitEqual(t, "prw1 sample[1]", upReq.Timeseries[0].Samples[1].Value, staleVal)
	if upReq.Timeseries[2].Histograms[0].IsFloatHistogram() {
		t.Fatal("PRW1 zero-count int StaleNaN histogram decoded as float")
	}
	if !upReq.Timeseries[2].Histograms[1].IsFloatHistogram() {
		t.Fatal("PRW1 zero-count float StaleNaN histogram lost count_float oneof")
	}

	// Round-trip through cardiscope DecodePRW1WithOptions.
	dec, err := ingest.DecodePRW1WithOptions(wireBytes, ingest.DecodeOptions{RetainSamples: true})
	if err != nil {
		t.Fatalf("DecodePRW1WithOptions round-trip failed: %v", err)
	}
	if dec.InvalidSeries != 0 || len(dec.Batch.Series) != 3 || len(dec.Batch.Metadata) != 1 {
		t.Fatalf("PRW1 round-trip mismatch: series=%d meta=%d invalid=%d", len(dec.Batch.Series), len(dec.Batch.Metadata), dec.InvalidSeries)
	}
}

func TestModeEnforceDifferentialParityAgainstUpstreamRelabel(t *testing.T) {
	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "drop_metric", MatchType: rules.MatchExact},
			{ID: "r2", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
			{ID: "r3", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev|test"},
			{ID: "r4", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__", "service"}, Separator: strPtr(":"), Regex: "(.*):(.*)", TargetLabel: "fqn", Replacement: strPtr("$2/$1")},
			{ID: "r5", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "legacy_(.*)", TargetLabel: "__name__", Replacement: strPtr("v2_$1")},
		},
	}
	compiled, err := rules.Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	upCfgs := toUpstreamConfigs(t, compiled.Steps())

	batch := &pipeline.Batch{
		SessionID: "diff-enforce",
		Protocol:  pipeline.ProtocolPRW2,
		Series: []pipeline.SeriesRecord{
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "drop_metric"}, {Name: "service", Value: "web"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "ok_metric"}, {Name: "env", Value: "prod"}, {Name: "service", Value: "api"}, {Name: "tmp_pod", Value: "p1"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "ok_metric"}, {Name: "env", Value: "dev"}, {Name: "service", Value: "api"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "legacy_calls"}, {Name: "env", Value: "prod"}, {Name: "service", Value: "billing"}}},
		},
	}

	eval := rules.NewEvaluator(func() *rules.CompiledRuleSet { return compiled })
	ev, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, batch)
	if err != nil {
		t.Fatalf("ModeEnforce Evaluate: %v", err)
	}
	defer ev.ReleaseVerdicts()

	wireBytes, err := forward.EncodePRW2(&ev)
	if err != nil {
		t.Fatalf("EncodePRW2: %v", err)
	}
	var upReq writev2.Request
	if err := upReq.Unmarshal(wireBytes); err != nil {
		t.Fatalf("writev2.Request.Unmarshal: %v", err)
	}

	var wantSeries [][]pipeline.LabelPair
	for _, s := range batch.Series {
		keep, lbls := runUpstream(s.Labels, upCfgs)
		if keep {
			wantSeries = append(wantSeries, lbls)
		}
	}
	if len(upReq.Timeseries) != len(wantSeries) {
		t.Fatalf("forwarded timeseries = %d, want %d", len(upReq.Timeseries), len(wantSeries))
	}

	var sb labels.ScratchBuilder
	for i, ts := range upReq.Timeseries {
		gotLabels, err := ts.ToLabels(&sb, upReq.Symbols)
		if err != nil {
			t.Fatalf("ts[%d].ToLabels: %v", i, err)
		}
		var gotPairs []pipeline.LabelPair
		gotLabels.Range(func(l labels.Label) {
			gotPairs = append(gotPairs, pipeline.LabelPair{Name: l.Name, Value: l.Value})
		})
		if !slices.Equal(gotPairs, wantSeries[i]) {
			t.Fatalf("ts[%d] labels = %+v, want upstream %+v", i, gotPairs, wantSeries[i])
		}
	}
}
