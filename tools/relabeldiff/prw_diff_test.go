// SPDX-License-Identifier: Apache-2.0

package relabeldiff_test

import (
	"math"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func assertFloat64BitEqual(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("%s = %v (0x%016x), want %v (0x%016x)", label, got, math.Float64bits(got), want, math.Float64bits(want))
	}
}

func assertIntHistogramEqual(t *testing.T, label string, got, want *histogram.Histogram) {
	t.Helper()
	if got == nil || want == nil {
		if got != want {
			t.Fatalf("%s: got=%v want=%v", label, got, want)
		}
		return
	}
	if got.CounterResetHint != want.CounterResetHint {
		t.Fatalf("%s.CounterResetHint = %v, want %v", label, got.CounterResetHint, want.CounterResetHint)
	}
	if got.Schema != want.Schema {
		t.Fatalf("%s.Schema = %d, want %d", label, got.Schema, want.Schema)
	}
	assertFloat64BitEqual(t, label+".ZeroThreshold", got.ZeroThreshold, want.ZeroThreshold)
	if got.ZeroCount != want.ZeroCount {
		t.Fatalf("%s.ZeroCount = %d, want %d", label, got.ZeroCount, want.ZeroCount)
	}
	if got.Count != want.Count {
		t.Fatalf("%s.Count = %d, want %d", label, got.Count, want.Count)
	}
	assertFloat64BitEqual(t, label+".Sum", got.Sum, want.Sum)
	if !slices.Equal(got.PositiveSpans, want.PositiveSpans) {
		t.Fatalf("%s.PositiveSpans = %+v, want %+v", label, got.PositiveSpans, want.PositiveSpans)
	}
	if !slices.Equal(got.NegativeSpans, want.NegativeSpans) {
		t.Fatalf("%s.NegativeSpans = %+v, want %+v", label, got.NegativeSpans, want.NegativeSpans)
	}
	if !slices.Equal(got.PositiveBuckets, want.PositiveBuckets) {
		t.Fatalf("%s.PositiveBuckets = %+v, want %+v", label, got.PositiveBuckets, want.PositiveBuckets)
	}
	if !slices.Equal(got.NegativeBuckets, want.NegativeBuckets) {
		t.Fatalf("%s.NegativeBuckets = %+v, want %+v", label, got.NegativeBuckets, want.NegativeBuckets)
	}
	if !slices.Equal(got.CustomValues, want.CustomValues) {
		t.Fatalf("%s.CustomValues = %+v, want %+v", label, got.CustomValues, want.CustomValues)
	}
}

func assertFloatHistogramEqual(t *testing.T, label string, got, want *histogram.FloatHistogram) {
	t.Helper()
	if got == nil || want == nil {
		if got != want {
			t.Fatalf("%s: got=%v want=%v", label, got, want)
		}
		return
	}
	if got.CounterResetHint != want.CounterResetHint {
		t.Fatalf("%s.CounterResetHint = %v, want %v", label, got.CounterResetHint, want.CounterResetHint)
	}
	if got.Schema != want.Schema {
		t.Fatalf("%s.Schema = %d, want %d", label, got.Schema, want.Schema)
	}
	assertFloat64BitEqual(t, label+".ZeroThreshold", got.ZeroThreshold, want.ZeroThreshold)
	assertFloat64BitEqual(t, label+".ZeroCount", got.ZeroCount, want.ZeroCount)
	assertFloat64BitEqual(t, label+".Count", got.Count, want.Count)
	assertFloat64BitEqual(t, label+".Sum", got.Sum, want.Sum)
	if !slices.Equal(got.PositiveSpans, want.PositiveSpans) {
		t.Fatalf("%s.PositiveSpans = %+v, want %+v", label, got.PositiveSpans, want.PositiveSpans)
	}
	if !slices.Equal(got.NegativeSpans, want.NegativeSpans) {
		t.Fatalf("%s.NegativeSpans = %+v, want %+v", label, got.NegativeSpans, want.NegativeSpans)
	}
	if !slices.Equal(got.PositiveBuckets, want.PositiveBuckets) {
		t.Fatalf("%s.PositiveBuckets = %+v, want %+v", label, got.PositiveBuckets, want.PositiveBuckets)
	}
	if !slices.Equal(got.NegativeBuckets, want.NegativeBuckets) {
		t.Fatalf("%s.NegativeBuckets = %+v, want %+v", label, got.NegativeBuckets, want.NegativeBuckets)
	}
	if !slices.Equal(got.CustomValues, want.CustomValues) {
		t.Fatalf("%s.CustomValues = %+v, want %+v", label, got.CustomValues, want.CustomValues)
	}
}

func TestPRW2PayloadParityAgainstUpstreamPrompb(t *testing.T) {
	staleVal := math.Float64frombits(ingest.StaleNaNBits)
	sym := writev2.NewSymbolTable()
	symLabels := func(kv ...string) []uint32 {
		return sym.SymbolizeLabels(labels.FromStrings(kv...), nil)
	}

	// Build integer histograms across every valid exponential schema (-4..8),
	// custom buckets (-53), all 4 reset hints, negative & positive spans, and StaleNaN.
	var intHists []writev2.Histogram
	resetHints := []writev2.Histogram_ResetHint{
		writev2.Histogram_RESET_HINT_UNSPECIFIED,
		writev2.Histogram_RESET_HINT_YES,
		writev2.Histogram_RESET_HINT_NO,
		writev2.Histogram_RESET_HINT_GAUGE,
	}
	tsCursor := int64(10_000)
	for schema := histogram.ExponentialSchemaMin; schema <= histogram.ExponentialSchemaMax; schema++ {
		h := writev2.Histogram{
			Count:          &writev2.Histogram_CountInt{CountInt: 14},
			Sum:            -1.25 + float64(schema),
			Schema:         schema,
			ZeroThreshold:  0.001,
			ZeroCount:      &writev2.Histogram_ZeroCountInt{ZeroCountInt: 2},
			NegativeSpans:  []writev2.BucketSpan{{Offset: -2, Length: 2}, {Offset: 1, Length: 1}},
			NegativeDeltas: []int64{1, 1, -1}, // counts: 1, 2, 1 => sum 4
			PositiveSpans:  []writev2.BucketSpan{{Offset: -1, Length: 2}, {Offset: 2, Length: 1}},
			PositiveDeltas: []int64{3, -1, 1}, // counts: 3, 2, 3 => sum 8; 4+8+2 = 14
			ResetHint:      resetHints[int(schema-histogram.ExponentialSchemaMin)%len(resetHints)],
			Timestamp:      tsCursor,
			StartTimestamp: 5_000,
		}
		if err := h.ToIntHistogram().Validate(); err != nil {
			t.Fatalf("test fixture int histogram schema %d invalid: %v", schema, err)
		}
		intHists = append(intHists, h)
		tsCursor += 1000
	}
	// Custom buckets integer histogram (-53).
	customInt := writev2.Histogram{
		Count:          &writev2.Histogram_CountInt{CountInt: 9},
		Sum:            3.75,
		Schema:         histogram.CustomBucketsSchema,
		PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 2}, {Offset: 1, Length: 1}},
		PositiveDeltas: []int64{2, 1, 1}, // counts: 2, 3, 4 => sum 9
		CustomValues:   []float64{-0.5, 0.1, 1.0, 5.0},
		ResetHint:      writev2.Histogram_RESET_HINT_YES,
		Timestamp:      tsCursor,
		StartTimestamp: 5_000,
	}
	if err := customInt.ToIntHistogram().Validate(); err != nil {
		t.Fatalf("custom int fixture invalid: %v", err)
	}
	intHists = append(intHists, customInt)
	tsCursor += 1000
	// StaleNaN integer histogram.
	staleInt := writev2.Histogram{
		Count:          &writev2.Histogram_CountInt{CountInt: 0},
		Sum:            staleVal,
		Schema:         0,
		Timestamp:      tsCursor,
		StartTimestamp: 0,
	}
	if err := staleInt.ToIntHistogram().Validate(); err != nil {
		t.Fatalf("stale int fixture invalid: %v", err)
	}
	intHists = append(intHists, staleInt)

	// Build float histograms (exponential, custom -53, all reset hints, and StaleNaN).
	floatHists := []writev2.Histogram{
		{
			Count:          &writev2.Histogram_CountFloat{CountFloat: 7.5},
			Sum:            12.25,
			Schema:         3,
			ZeroThreshold:  0.002,
			ZeroCount:      &writev2.Histogram_ZeroCountFloat{ZeroCountFloat: 1.5},
			NegativeSpans:  []writev2.BucketSpan{{Offset: -1, Length: 2}},
			NegativeCounts: []float64{0.5, 1.5},
			PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 2}},
			PositiveCounts: []float64{2.5, 1.5},
			ResetHint:      writev2.Histogram_RESET_HINT_NO,
			Timestamp:      30_000,
			StartTimestamp: 25_000,
		},
		{
			Count:          &writev2.Histogram_CountFloat{CountFloat: 4.25},
			Sum:            9.5,
			Schema:         histogram.CustomBucketsSchema,
			PositiveSpans:  []writev2.BucketSpan{{Offset: 1, Length: 2}},
			PositiveCounts: []float64{1.25, 3.0},
			CustomValues:   []float64{0.25, 0.5, 2.0},
			ResetHint:      writev2.Histogram_RESET_HINT_GAUGE,
			Timestamp:      31_000,
			StartTimestamp: 25_000,
		},
		{
			Count:          &writev2.Histogram_CountFloat{CountFloat: 0},
			Sum:            staleVal,
			Schema:         0,
			ResetHint:      writev2.Histogram_RESET_HINT_UNSPECIFIED,
			Timestamp:      32_000,
			StartTimestamp: 0,
		},
	}
	for i, fh := range floatHists {
		if err := fh.ToFloatHistogram().Validate(); err != nil {
			t.Fatalf("float fixture[%d] invalid: %v", i, err)
		}
	}

	floatSamples := []writev2.Sample{
		{Value: -42.5, Timestamp: -1000, StartTimestamp: -2000},
		{Value: math.Inf(1), Timestamp: 1000, StartTimestamp: 500},
		{Value: math.Inf(-1), Timestamp: 2000, StartTimestamp: 500},
		{Value: math.NaN(), Timestamp: 3000, StartTimestamp: 500},
		{Value: staleVal, Timestamp: 4000, StartTimestamp: 0},
	}
	exemplars := []writev2.Exemplar{
		{
			LabelsRefs: symLabels("span.id/日本語", "sp-1", "trace_id", "abc123"),
			Value:      0.125,
			Timestamp:  1000,
		},
		{
			LabelsRefs: nil, // empty exemplar labels are valid
			Value:      2.5,
			Timestamp:  2000,
		},
	}

	req := &writev2.Request{
		Timeseries: []writev2.TimeSeries{
			{
				LabelsRefs: symLabels("__name__", "http_latency_int", "job", "api"),
				Histograms: intHists,
				Exemplars:  exemplars,
				Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_HISTOGRAM},
			},
			{
				LabelsRefs: symLabels("__name__", "http_latency_float", "job", "api"),
				Histograms: floatHists,
				Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_GAUGEHISTOGRAM},
			},
			{
				LabelsRefs: symLabels("__name__", "http_requests_total", "job", "api"),
				Samples:    floatSamples,
				Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_COUNTER},
			},
		},
	}
	req.Symbols = sym.Symbols()

	wireStd, err := req.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	wireOpt, err := req.OptimizedMarshal(nil)
	if err != nil {
		t.Fatalf("OptimizedMarshal: %v", err)
	}

	for _, wireCase := range []struct {
		name string
		data []byte
	}{
		{"Marshal", wireStd},
		{"OptimizedMarshal", wireOpt},
	} {
		t.Run(wireCase.name+"/RetainSamples=true", func(t *testing.T) {
			res, err := ingest.DecodePRW2WithOptions(wireCase.data, ingest.PRW2ModeStatelessST, ingest.DecodeOptions{
				RetainSamples: true,
			})
			if err != nil {
				t.Fatalf("DecodePRW2WithOptions failed: %v", err)
			}
			if res.InvalidSeries != 0 {
				t.Fatalf("InvalidSeries = %d (%s), want 0", res.InvalidSeries, res.FirstInvalidReason)
			}
			if res.EstBatchBytes <= 0 {
				t.Fatalf("EstBatchBytes = %d, want > 0", res.EstBatchBytes)
			}
			b := res.Batch
			if len(b.Series) != 3 {
				t.Fatalf("len(Series) = %d, want 3", len(b.Series))
			}

			// Series 0: integer histograms + exemplars.
			s0 := b.Series[0]
			if int(s0.HistogramsLen) != len(intHists) {
				t.Fatalf("s0 HistogramsLen = %d, want %d", s0.HistogramsLen, len(intHists))
			}
			gotIntHists := b.Histograms[s0.HistogramsOff : s0.HistogramsOff+s0.HistogramsLen]
			for i, wantPB := range intHists {
				got := gotIntHists[i]
				if got.TimestampMs != wantPB.Timestamp || got.StartTimestampMs != wantPB.StartTimestamp {
					t.Fatalf("intHist[%d] ts=(%d,%d), want (%d,%d)", i, got.TimestampMs, got.StartTimestampMs, wantPB.Timestamp, wantPB.StartTimestamp)
				}
				if got.Float != nil || got.Int == nil {
					t.Fatalf("intHist[%d] expected Int non-nil and Float nil, got Int=%v Float=%v", i, got.Int, got.Float)
				}
				assertIntHistogramEqual(t, "intHist", got.Int, wantPB.ToIntHistogram())
			}

			if int(s0.ExemplarsLen) != len(exemplars) {
				t.Fatalf("s0 ExemplarsLen = %d, want %d", s0.ExemplarsLen, len(exemplars))
			}
			gotEx := b.Exemplars[s0.ExemplarsOff : s0.ExemplarsOff+s0.ExemplarsLen]
			var sb labels.ScratchBuilder
			for i, wantPB := range exemplars {
				wantEx, err := wantPB.ToExemplar(&sb, req.Symbols)
				if err != nil {
					t.Fatalf("upstream ToExemplar[%d]: %v", i, err)
				}
				if gotEx[i].TimestampMs != wantEx.Ts {
					t.Fatalf("ex[%d] ts = %d, want %d", i, gotEx[i].TimestampMs, wantEx.Ts)
				}
				assertFloat64BitEqual(t, "ex.Value", gotEx[i].Value, wantEx.Value)
				gotExLabels := b.ExemplarLabels[gotEx[i].LabelsOff : gotEx[i].LabelsOff+gotEx[i].LabelsLen]
				var wantExLabels []pipeline.LabelPair
				wantEx.Labels.Range(func(l labels.Label) {
					wantExLabels = append(wantExLabels, pipeline.LabelPair{Name: l.Name, Value: l.Value})
				})
				if !slices.Equal(gotExLabels, wantExLabels) {
					t.Fatalf("ex[%d] labels = %+v, want %+v", i, gotExLabels, wantExLabels)
				}
			}

			// Series 1: float histograms.
			s1 := b.Series[1]
			if int(s1.HistogramsLen) != len(floatHists) {
				t.Fatalf("s1 HistogramsLen = %d, want %d", s1.HistogramsLen, len(floatHists))
			}
			gotFloatHists := b.Histograms[s1.HistogramsOff : s1.HistogramsOff+s1.HistogramsLen]
			for i, wantPB := range floatHists {
				got := gotFloatHists[i]
				if got.TimestampMs != wantPB.Timestamp || got.StartTimestampMs != wantPB.StartTimestamp {
					t.Fatalf("floatHist[%d] ts=(%d,%d), want (%d,%d)", i, got.TimestampMs, got.StartTimestampMs, wantPB.Timestamp, wantPB.StartTimestamp)
				}
				if got.Int != nil || got.Float == nil {
					t.Fatalf("floatHist[%d] expected Float non-nil and Int nil, got Int=%v Float=%v", i, got.Int, got.Float)
				}
				assertFloatHistogramEqual(t, "floatHist", got.Float, wantPB.ToFloatHistogram())
			}

			// Series 2: float samples.
			s2 := b.Series[2]
			if int(s2.SamplesLen) != len(floatSamples) {
				t.Fatalf("s2 SamplesLen = %d, want %d", s2.SamplesLen, len(floatSamples))
			}
			gotSamples := b.FloatSamples[s2.SamplesOff : s2.SamplesOff+s2.SamplesLen]
			for i, wantPB := range floatSamples {
				got := gotSamples[i]
				if got.TimestampMs != wantPB.Timestamp || got.StartTimestampMs != wantPB.StartTimestamp {
					t.Fatalf("sample[%d] ts=(%d,%d), want (%d,%d)", i, got.TimestampMs, got.StartTimestampMs, wantPB.Timestamp, wantPB.StartTimestamp)
				}
				assertFloat64BitEqual(t, "sample.Value", got.Value, wantPB.Value)
			}
		})

		t.Run(wireCase.name+"/RetainSamples=false", func(t *testing.T) {
			res, err := ingest.DecodePRW2WithOptions(wireCase.data, ingest.PRW2ModeStatelessST, ingest.DecodeOptions{
				RetainSamples: false,
			})
			if err != nil {
				t.Fatalf("DecodePRW2WithOptions failed: %v", err)
			}
			if res.InvalidSeries != 0 || len(res.Batch.Series) != 3 {
				t.Fatalf("unexpected series=%d invalid=%d (%s)", len(res.Batch.Series), res.InvalidSeries, res.FirstInvalidReason)
			}
			b := res.Batch
			if b.FloatSamples != nil || b.Histograms != nil || b.Exemplars != nil || b.ExemplarLabels != nil {
				t.Fatalf("expected nil payload slices when RetainSamples=false, got samples=%v hists=%v ex=%v exL=%v",
					b.FloatSamples, b.Histograms, b.Exemplars, b.ExemplarLabels)
			}
			if int(b.Series[0].HistogramCount) != len(intHists) || int(b.Series[0].ExemplarCount) != len(exemplars) {
				t.Fatalf("s0 summary counts mismatch: %+v", b.Series[0])
			}
			if int(b.Series[1].HistogramCount) != len(floatHists) {
				t.Fatalf("s1 summary counts mismatch: %+v", b.Series[1])
			}
			if int(b.Series[2].SampleCount) != len(floatSamples) {
				t.Fatalf("s2 summary counts mismatch: %+v", b.Series[2])
			}
		})
	}
}

func TestPRW1PayloadParityAgainstUpstreamPrompb(t *testing.T) {
	staleVal := math.Float64frombits(ingest.StaleNaNBits)

	intHist := prompb.Histogram{
		Count:          &prompb.Histogram_CountInt{CountInt: 11},
		Sum:            6.5,
		Schema:         2,
		ZeroThreshold:  0.01,
		ZeroCount:      &prompb.Histogram_ZeroCountInt{ZeroCountInt: 1},
		NegativeSpans:  []prompb.BucketSpan{{Offset: -1, Length: 1}},
		NegativeDeltas: []int64{2},
		PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 2}},
		PositiveDeltas: []int64{3, 2}, // 3 + 5 = 8; 1+2+8 = 11
		ResetHint:      prompb.Histogram_YES,
		Timestamp:      1000,
	}
	floatHist := prompb.Histogram{
		Count:          &prompb.Histogram_CountFloat{CountFloat: 5.5},
		Sum:            11.0,
		Schema:         histogram.CustomBucketsSchema,
		PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 2}},
		PositiveCounts: []float64{2.0, 3.5},
		CustomValues:   []float64{0.5, 2.0},
		ResetHint:      prompb.Histogram_GAUGE,
		Timestamp:      2000,
	}
	staleHist := prompb.Histogram{
		Count:     &prompb.Histogram_CountFloat{CountFloat: 0},
		Sum:       staleVal,
		Schema:    0,
		Timestamp: 3000,
	}
	ex := prompb.Exemplar{
		Labels:    []prompb.Label{{Name: "k8s/日本語", Value: "v1"}, {Name: "trace_id", Value: "t-99"}},
		Value:     1.25,
		Timestamp: 2000,
	}

	req := &prompb.WriteRequest{
		Timeseries: []prompb.TimeSeries{
			{
				Labels:     []prompb.Label{{Name: "__name__", Value: "rpc_hist"}},
				Histograms: []prompb.Histogram{intHist, floatHist, staleHist},
				Exemplars:  []prompb.Exemplar{ex},
			},
			{
				Labels: []prompb.Label{{Name: "__name__", Value: "rpc_count"}},
				Samples: []prompb.Sample{
					{Value: 12.5, Timestamp: 1000},
					{Value: staleVal, Timestamp: 2000},
				},
			},
		},
	}

	raw, err := req.Marshal()
	if err != nil {
		t.Fatalf("prompb Marshal: %v", err)
	}

	res, err := ingest.DecodePRW1WithOptions(raw, ingest.DecodeOptions{RetainSamples: true})
	if err != nil {
		t.Fatalf("DecodePRW1WithOptions: %v", err)
	}
	if res.InvalidSeries != 0 || len(res.Batch.Series) != 2 {
		t.Fatalf("got series=%d invalid=%d (%s)", len(res.Batch.Series), res.InvalidSeries, res.FirstInvalidReason)
	}

	b := res.Batch
	s0 := b.Series[0]
	if s0.HistogramsLen != 3 || s0.ExemplarsLen != 1 {
		t.Fatalf("s0 payload lens: hist=%d ex=%d", s0.HistogramsLen, s0.ExemplarsLen)
	}
	hists := b.Histograms[s0.HistogramsOff : s0.HistogramsOff+s0.HistogramsLen]
	assertIntHistogramEqual(t, "prw1.intHist", hists[0].Int, intHist.ToIntHistogram())
	assertFloatHistogramEqual(t, "prw1.floatHist", hists[1].Float, floatHist.ToFloatHistogram())
	assertFloatHistogramEqual(t, "prw1.staleHist", hists[2].Float, staleHist.ToFloatHistogram())

	gotEx := b.Exemplars[s0.ExemplarsOff]
	if gotEx.TimestampMs != ex.Timestamp {
		t.Fatalf("ex ts = %d, want %d", gotEx.TimestampMs, ex.Timestamp)
	}
	assertFloat64BitEqual(t, "prw1.ex.Value", gotEx.Value, ex.Value)
	gotExLabels := b.ExemplarLabels[gotEx.LabelsOff : gotEx.LabelsOff+gotEx.LabelsLen]
	wantExLabels := []pipeline.LabelPair{
		{Name: "k8s/日本語", Value: "v1"},
		{Name: "trace_id", Value: "t-99"},
	}
	if !slices.Equal(gotExLabels, wantExLabels) {
		t.Fatalf("prw1 ex labels = %+v, want %+v", gotExLabels, wantExLabels)
	}

	s1 := b.Series[1]
	if s1.SamplesLen != 2 {
		t.Fatalf("s1 SamplesLen = %d, want 2", s1.SamplesLen)
	}
	samples := b.FloatSamples[s1.SamplesOff : s1.SamplesOff+s1.SamplesLen]
	assertFloat64BitEqual(t, "prw1.s0", samples[0].Value, 12.5)
	assertFloat64BitEqual(t, "prw1.s1", samples[1].Value, staleVal)

	// RetainSamples=false allocates zero payload slices.
	resNoRetain, err := ingest.DecodePRW1WithOptions(raw, ingest.DecodeOptions{RetainSamples: false})
	if err != nil {
		t.Fatalf("DecodePRW1WithOptions(RetainSamples=false): %v", err)
	}
	if resNoRetain.Batch.FloatSamples != nil || resNoRetain.Batch.Histograms != nil ||
		resNoRetain.Batch.Exemplars != nil || resNoRetain.Batch.ExemplarLabels != nil {
		t.Fatalf("expected nil payload slices when RetainSamples=false")
	}
}

func TestPRWHistogramValidationParity(t *testing.T) {
	invalidHists := []struct {
		name string
		h    writev2.Histogram
		p1   prompb.Histogram
	}{
		{
			name: "schema out of range (+9)",
			h:    writev2.Histogram{Count: &writev2.Histogram_CountInt{CountInt: 0}, Schema: 9, Timestamp: 1000},
			p1:   prompb.Histogram{Count: &prompb.Histogram_CountInt{CountInt: 0}, Schema: 9, Timestamp: 1000},
		},
		{
			name: "schema out of range (-5)",
			h:    writev2.Histogram{Count: &writev2.Histogram_CountInt{CountInt: 0}, Schema: -5, Timestamp: 1000},
			p1:   prompb.Histogram{Count: &prompb.Histogram_CountInt{CountInt: 0}, Schema: -5, Timestamp: 1000},
		},
		{
			name: "negative second span offset",
			h: writev2.Histogram{
				Count:          &writev2.Histogram_CountInt{CountInt: 2},
				Schema:         0,
				PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 1}, {Offset: -1, Length: 1}},
				PositiveDeltas: []int64{1, 0},
				Timestamp:      1000,
			},
			p1: prompb.Histogram{
				Count:          &prompb.Histogram_CountInt{CountInt: 2},
				Schema:         0,
				PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 1}, {Offset: -1, Length: 1}},
				PositiveDeltas: []int64{1, 0},
				Timestamp:      1000,
			},
		},
		{
			name: "spans buckets mismatch",
			h: writev2.Histogram{
				Count:          &writev2.Histogram_CountInt{CountInt: 3},
				Schema:         0,
				PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 2}},
				PositiveDeltas: []int64{3},
				Timestamp:      1000,
			},
			p1: prompb.Histogram{
				Count:          &prompb.Histogram_CountInt{CountInt: 3},
				Schema:         0,
				PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 2}},
				PositiveDeltas: []int64{3},
				Timestamp:      1000,
			},
		},
		{
			name: "accumulated negative integer bucket delta",
			h: writev2.Histogram{
				Count:          &writev2.Histogram_CountInt{CountInt: 1},
				Schema:         0,
				PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 2}},
				PositiveDeltas: []int64{2, -3},
				Timestamp:      1000,
			},
			p1: prompb.Histogram{
				Count:          &prompb.Histogram_CountInt{CountInt: 1},
				Schema:         0,
				PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 2}},
				PositiveDeltas: []int64{2, -3},
				Timestamp:      1000,
			},
		},
		{
			name: "count mismatch against buckets",
			h: writev2.Histogram{
				Count:          &writev2.Histogram_CountInt{CountInt: 5},
				Sum:            1.0,
				Schema:         0,
				PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 1}},
				PositiveDeltas: []int64{4},
				Timestamp:      1000,
			},
			p1: prompb.Histogram{
				Count:          &prompb.Histogram_CountInt{CountInt: 5},
				Sum:            1.0,
				Schema:         0,
				PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 1}},
				PositiveDeltas: []int64{4},
				Timestamp:      1000,
			},
		},
		{
			name: "custom buckets non-increasing bounds",
			h: writev2.Histogram{
				Count:          &writev2.Histogram_CountInt{CountInt: 1},
				Schema:         histogram.CustomBucketsSchema,
				PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 1}},
				PositiveDeltas: []int64{1},
				CustomValues:   []float64{1.0, 1.0},
				Timestamp:      1000,
			},
			p1: prompb.Histogram{
				Count:          &prompb.Histogram_CountInt{CountInt: 1},
				Schema:         histogram.CustomBucketsSchema,
				PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 1}},
				PositiveDeltas: []int64{1},
				CustomValues:   []float64{1.0, 1.0},
				Timestamp:      1000,
			},
		},
		{
			name: "exponential schema with custom values",
			h: writev2.Histogram{
				Count:        &writev2.Histogram_CountInt{CountInt: 0},
				Schema:       0,
				CustomValues: []float64{0.5},
				Timestamp:    1000,
			},
			p1: prompb.Histogram{
				Count:        &prompb.Histogram_CountInt{CountInt: 0},
				Schema:       0,
				CustomValues: []float64{0.5},
				Timestamp:    1000,
			},
		},
		{
			name: "negative zero_threshold",
			h: writev2.Histogram{
				Count:         &writev2.Histogram_CountInt{CountInt: 0},
				Schema:        0,
				ZeroThreshold: -0.01,
				Timestamp:     1000,
			},
			p1: prompb.Histogram{
				Count:         &prompb.Histogram_CountInt{CountInt: 0},
				Schema:        0,
				ZeroThreshold: -0.01,
				Timestamp:     1000,
			},
		},
		{
			name: "float histogram with NaN bucket count",
			h: writev2.Histogram{
				Count:          &writev2.Histogram_CountFloat{CountFloat: 1.0},
				Schema:         0,
				PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 1}},
				PositiveCounts: []float64{math.NaN()},
				Timestamp:      1000,
			},
			p1: prompb.Histogram{
				Count:          &prompb.Histogram_CountFloat{CountFloat: 1.0},
				Schema:         0,
				PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 1}},
				PositiveCounts: []float64{math.NaN()},
				Timestamp:      1000,
			},
		},
		{
			name: "float histogram with negative count",
			h: writev2.Histogram{
				Count:     &writev2.Histogram_CountFloat{CountFloat: -1.0},
				Schema:    0,
				Timestamp: 1000,
			},
			p1: prompb.Histogram{
				Count:     &prompb.Histogram_CountFloat{CountFloat: -1.0},
				Schema:    0,
				Timestamp: 1000,
			},
		},
		{
			name: "invalid reset_hint enum value",
			h: writev2.Histogram{
				Count:     &writev2.Histogram_CountInt{CountInt: 0},
				Schema:    0,
				ResetHint: writev2.Histogram_ResetHint(4),
				Timestamp: 1000,
			},
			p1: prompb.Histogram{
				Count:     &prompb.Histogram_CountInt{CountInt: 0},
				Schema:    0,
				ResetHint: prompb.Histogram_ResetHint(4),
				Timestamp: 1000,
			},
		},
	}

	for _, tc := range invalidHists {
		t.Run(tc.name, func(t *testing.T) {
			st := writev2.NewSymbolTable()
			req2 := &writev2.Request{
				Timeseries: []writev2.TimeSeries{{
					LabelsRefs: st.SymbolizeLabels(labels.FromStrings("__name__", "bad_hist"), nil),
					Histograms: []writev2.Histogram{tc.h},
				}},
			}
			req2.Symbols = st.Symbols()
			raw2, err := req2.Marshal()
			if err != nil {
				t.Fatalf("PRW2 marshal: %v", err)
			}

			req1 := &prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{{
					Labels:     []prompb.Label{{Name: "__name__", Value: "bad_hist"}},
					Histograms: []prompb.Histogram{tc.p1},
				}},
			}
			raw1, err := req1.Marshal()
			if err != nil {
				t.Fatalf("PRW1 marshal: %v", err)
			}

			for _, retain := range []bool{false, true} {
				res2, err := ingest.DecodePRW2WithOptions(raw2, ingest.PRW2ModeNone, ingest.DecodeOptions{RetainSamples: retain})
				if err != nil {
					t.Fatalf("PRW2 retain=%v unexpected whole-batch error: %v", retain, err)
				}
				if res2.InvalidSeries != 1 || len(res2.Batch.Series) != 0 {
					t.Fatalf("PRW2 retain=%v expected 1 invalid/0 valid, got invalid=%d valid=%d", retain, res2.InvalidSeries, len(res2.Batch.Series))
				}
				if len(res2.Batch.Histograms) != 0 {
					t.Fatalf("PRW2 retain=%v leaked %d histograms on rollback", retain, len(res2.Batch.Histograms))
				}

				res1, err := ingest.DecodePRW1WithOptions(raw1, ingest.DecodeOptions{RetainSamples: retain})
				if err != nil {
					t.Fatalf("PRW1 retain=%v unexpected whole-batch error: %v", retain, err)
				}
				if res1.InvalidSeries != 1 || len(res1.Batch.Series) != 0 {
					t.Fatalf("PRW1 retain=%v expected 1 invalid/0 valid, got invalid=%d valid=%d", retain, res1.InvalidSeries, len(res1.Batch.Series))
				}
				if len(res1.Batch.Histograms) != 0 {
					t.Fatalf("PRW1 retain=%v leaked %d histograms on rollback", retain, len(res1.Batch.Histograms))
				}
			}
		})
	}

	t.Run("mixed integer and float histogram wire tags rejected in PRW2 and PRW1", func(t *testing.T) {
		// Craft raw Histogram message with count_float (tag 2) AND positive_deltas (tag 12).
		var span []byte
		span = protowire.AppendTag(span, 1, protowire.VarintType)
		span = protowire.AppendVarint(span, protowire.EncodeZigZag(0))
		span = protowire.AppendTag(span, 2, protowire.VarintType)
		span = protowire.AppendVarint(span, 1)

		var hb []byte
		hb = protowire.AppendTag(hb, 2, protowire.Fixed64Type) // count_float -> isFloat
		hb = protowire.AppendFixed64(hb, math.Float64bits(5))
		hb = protowire.AppendTag(hb, 11, protowire.BytesType) // positive_spans
		hb = protowire.AppendBytes(hb, span)
		hb = protowire.AppendTag(hb, 12, protowire.VarintType) // positive_deltas -> isInt
		hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(5))
		hb = protowire.AppendTag(hb, 15, protowire.VarintType)
		hb = protowire.AppendVarint(hb, 1000)

		// PRW 2.0 wrapper.
		var ts2 []byte
		var packedRefs []byte
		packedRefs = protowire.AppendVarint(packedRefs, 1)
		packedRefs = protowire.AppendVarint(packedRefs, 2)
		ts2 = protowire.AppendTag(ts2, 1, protowire.BytesType)
		ts2 = protowire.AppendBytes(ts2, packedRefs)
		ts2 = protowire.AppendTag(ts2, 3, protowire.BytesType)
		ts2 = protowire.AppendBytes(ts2, hb)

		var raw2 []byte
		for _, sym := range []string{"", "__name__", "mixed_hist"} {
			raw2 = protowire.AppendTag(raw2, 4, protowire.BytesType)
			raw2 = protowire.AppendString(raw2, sym)
		}
		raw2 = protowire.AppendTag(raw2, 5, protowire.BytesType)
		raw2 = protowire.AppendBytes(raw2, ts2)

		// PRW 1.0 wrapper.
		var lb []byte
		lb = protowire.AppendTag(lb, 1, protowire.BytesType)
		lb = protowire.AppendString(lb, "__name__")
		lb = protowire.AppendTag(lb, 2, protowire.BytesType)
		lb = protowire.AppendString(lb, "mixed_hist")
		var ts1 []byte
		ts1 = protowire.AppendTag(ts1, 1, protowire.BytesType)
		ts1 = protowire.AppendBytes(ts1, lb)
		ts1 = protowire.AppendTag(ts1, 4, protowire.BytesType)
		ts1 = protowire.AppendBytes(ts1, hb)
		var raw1 []byte
		raw1 = protowire.AppendTag(raw1, 1, protowire.BytesType)
		raw1 = protowire.AppendBytes(raw1, ts1)

		for _, retain := range []bool{false, true} {
			res2, err := ingest.DecodePRW2WithOptions(raw2, ingest.PRW2ModeNone, ingest.DecodeOptions{RetainSamples: retain})
			if err != nil {
				t.Fatalf("PRW2 mixed retain=%v err: %v", retain, err)
			}
			if res2.InvalidSeries != 1 || res2.FirstInvalidReason != "mixed_histogram_counts" {
				t.Fatalf("PRW2 mixed retain=%v got invalid=%d reason=%q", retain, res2.InvalidSeries, res2.FirstInvalidReason)
			}

			res1, err := ingest.DecodePRW1WithOptions(raw1, ingest.DecodeOptions{RetainSamples: retain})
			if err != nil {
				t.Fatalf("PRW1 mixed retain=%v err: %v", retain, err)
			}
			if res1.InvalidSeries != 1 || res1.FirstInvalidReason != "mixed_histogram_counts" {
				t.Fatalf("PRW1 mixed retain=%v got invalid=%d reason=%q", retain, res1.InvalidSeries, res1.FirstInvalidReason)
			}
		}
	})

	t.Run("unpacked repeated deltas, counts, and custom_values decode identically to packed", func(t *testing.T) {
		var span []byte
		span = protowire.AppendTag(span, 1, protowire.VarintType)
		span = protowire.AppendVarint(span, protowire.EncodeZigZag(0))
		span = protowire.AppendTag(span, 2, protowire.VarintType)
		span = protowire.AppendVarint(span, 2)

		// Unpacked custom-bucket float histogram.
		var hb []byte
		hb = protowire.AppendTag(hb, 2, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(3.5))
		hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(4.0))
		hb = protowire.AppendTag(hb, 4, protowire.VarintType)
		hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(int64(histogram.CustomBucketsSchema)))
		hb = protowire.AppendTag(hb, 11, protowire.BytesType)
		hb = protowire.AppendBytes(hb, span)
		// Unpacked positive_counts (two Fixed64 tags).
		hb = protowire.AppendTag(hb, 13, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(1.5))
		hb = protowire.AppendTag(hb, 13, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(2.0))
		// Unpacked custom_values (two Fixed64 tags).
		hb = protowire.AppendTag(hb, 16, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(0.1))
		hb = protowire.AppendTag(hb, 16, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(1.0))
		hb = protowire.AppendTag(hb, 15, protowire.VarintType)
		hb = protowire.AppendVarint(hb, 5000)

		var ts []byte
		ts = protowire.AppendTag(ts, 1, protowire.VarintType)
		ts = protowire.AppendVarint(ts, 1)
		ts = protowire.AppendTag(ts, 1, protowire.VarintType)
		ts = protowire.AppendVarint(ts, 2)
		ts = protowire.AppendTag(ts, 3, protowire.BytesType)
		ts = protowire.AppendBytes(ts, hb)

		var raw []byte
		for _, sym := range []string{"", "__name__", "unpacked_hist"} {
			raw = protowire.AppendTag(raw, 4, protowire.BytesType)
			raw = protowire.AppendString(raw, sym)
		}
		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		raw = protowire.AppendBytes(raw, ts)

		// Verify upstream writev2 unmarshals the same unpacked wire bytes and matches field-for-field.
		var upReq writev2.Request
		if err := upReq.Unmarshal(raw); err != nil {
			t.Fatalf("upstream Unmarshal unpacked: %v", err)
		}
		res, err := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeNone, ingest.DecodeOptions{RetainSamples: true})
		if err != nil {
			t.Fatalf("DecodePRW2WithOptions unpacked: %v", err)
		}
		if res.InvalidSeries != 0 || len(res.Batch.Histograms) != 1 {
			t.Fatalf("unpacked decode invalid=%d hists=%d", res.InvalidSeries, len(res.Batch.Histograms))
		}
		assertFloatHistogramEqual(t, "unpacked", res.Batch.Histograms[0].Float, upReq.Timeseries[0].Histograms[0].ToFloatHistogram())
	})
}
