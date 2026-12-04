// SPDX-License-Identifier: Apache-2.0

package relabeldiff_test

import (
	"context"
	"log/slog"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/query"
	"github.com/rknightion/cardiscope/internal/rules"
)

type queryDiffObs struct {
	ts   int64
	st   int64
	val  float64
	hist *histogram.Histogram
	fh   *histogram.FloatHistogram
}

type queryDiffSeries struct {
	labels []pipeline.LabelPair
	obs    []queryDiffObs
}

func openReferenceTSDB(t *testing.T) *tsdb.DB {
	t.Helper()
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = -1
	opts.EnableSTStorage = true
	opts.EnableHistogramSTEncoding = true
	opts.FloatChunkEncoding = chunkenc.EncXOR2
	opts.OutOfOrderTimeWindow = int64((30 * time.Minute).Milliseconds())

	db, err := tsdb.Open(t.TempDir(), slog.New(slog.DiscardHandler), nil, opts, nil)
	if err != nil {
		t.Fatalf("tsdb.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newReferencePromEngine(t *testing.T) *promql.Engine {
	t.Helper()
	pe := promql.NewEngine(promql.EngineOpts{
		Logger:               slog.New(slog.DiscardHandler),
		MaxSamples:           config.QueryMaxSamples,
		Timeout:              config.QueryTimeout,
		LookbackDelta:        config.QueryLookbackDelta,
		EnableAtModifier:     true,
		EnableNegativeOffset: true,
		UseStartTimestamps:   true,
		Parser:               parser.NewParser(parser.Options{}),
		NoStepSubqueryIntervalFn: func(int64) int64 {
			return 60_000
		},
	})
	t.Cleanup(func() { _ = pe.Close() })
	return pe
}

func openCardiscopeStore(t *testing.T, now time.Time) *history.SessionStore {
	t.Helper()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour

	mgr, err := history.NewManager(history.ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("history.NewManager: %v", err)
	}
	store, err := mgr.OpenSession("diff-sess")
	if err != nil {
		_ = mgr.Close()
		t.Fatalf("OpenSession: %v", err)
	}
	t.Cleanup(func() {
		store.Close()
		_ = mgr.Close()
	})
	return store
}

func toPromLabels(pairs []pipeline.LabelPair) labels.Labels {
	var sb labels.ScratchBuilder
	for _, lp := range pairs {
		if lp.Value != "" {
			sb.Add(lp.Name, lp.Value)
		}
	}
	sb.Sort()
	return sb.Labels()
}

func ingestIntoCardiscope(store *history.SessionStore, now time.Time, dataset []queryDiffSeries) {
	for _, ds := range dataset {
		var floats []pipeline.FloatSample
		var hists []pipeline.HistogramSample
		for _, o := range ds.obs {
			if o.hist != nil || o.fh != nil {
				var hi *histogram.Histogram
				var hf *histogram.FloatHistogram
				if o.hist != nil {
					hi = o.hist.Copy()
				}
				if o.fh != nil {
					hf = o.fh.Copy()
				}
				hists = append(hists, pipeline.HistogramSample{
					TimestampMs:      o.ts,
					StartTimestampMs: o.st,
					Int:              hi,
					Float:            hf,
				})
			} else {
				floats = append(floats, pipeline.FloatSample{
					TimestampMs:      o.ts,
					StartTimestampMs: o.st,
					Value:            o.val,
				})
			}
		}
		batch := &pipeline.Batch{
			SessionID:  "diff-sess",
			Protocol:   pipeline.ProtocolPRW2,
			ReceivedAt: now,
			Series: []pipeline.SeriesRecord{
				{
					Labels:         ds.labels,
					SampleCount:    uint32(len(floats)),
					SamplesOff:     0,
					SamplesLen:     uint32(len(floats)),
					HistogramCount: uint32(len(hists)),
					HistogramsOff:  0,
					HistogramsLen:  uint32(len(hists)),
				},
			},
			FloatSamples: floats,
			Histograms:   hists,
		}
		store.Record(context.Background(), pipeline.EvaluatedBatch{Input: batch}, pipeline.ForwardResult{Accepted: true}, nil)
	}
}

func ingestIntoTSDB(t *testing.T, db *tsdb.DB, dataset []queryDiffSeries) {
	t.Helper()
	app := db.AppenderV2(context.Background())
	for _, ds := range dataset {
		ls := toPromLabels(ds.labels)
		for _, o := range ds.obs {
			var hi *histogram.Histogram
			var hf *histogram.FloatHistogram
			if o.hist != nil {
				hi = o.hist.Copy()
			}
			if o.fh != nil {
				hf = o.fh.Copy()
			}
			if _, err := app.Append(0, ls, o.st, o.ts, o.val, hi, hf, storage.AppendV2Options{}); err != nil {
				_ = app.Rollback()
				t.Fatalf("tsdb Append(%s, ts=%d): %v", ls, o.ts, err)
			}
		}
	}
	if err := app.Commit(); err != nil {
		t.Fatalf("tsdb Commit: %v", err)
	}
}

func floatsMatch(a, b float64) bool {
	if math.IsNaN(a) && math.IsNaN(b) {
		return true
	}
	if math.IsInf(a, 1) && math.IsInf(b, 1) {
		return true
	}
	if math.IsInf(a, -1) && math.IsInf(b, -1) {
		return true
	}
	if math.IsNaN(a) || math.IsNaN(b) || math.IsInf(a, 0) || math.IsInf(b, 0) {
		return false
	}
	diff := math.Abs(a - b)
	scale := max(1.0, math.Abs(a), math.Abs(b))
	return diff <= 1e-9*scale
}

func assertVectorParity(t *testing.T, desc string, got *query.InstantQueryResult, want promql.Vector) {
	t.Helper()
	slices.SortFunc(want, func(a, b promql.Sample) int {
		return labels.Compare(a.Metric, b.Metric)
	})
	if got.ResultType != "vector" {
		t.Fatalf("%s: ResultType = %q, want vector", desc, got.ResultType)
	}
	if len(got.Vector) != len(want) {
		t.Fatalf("%s: vector len = %d, want %d\n  got:  %+v\n  want: %+v", desc, len(got.Vector), len(want), got.Vector, want)
	}
	for i := range want {
		g := got.Vector[i]
		w := want[i]
		gLbl := toPromLabels(g.Metric)
		if labels.Compare(gLbl, w.Metric) != 0 {
			t.Fatalf("%s[%d]: metric = %s, want %s", desc, i, gLbl, w.Metric)
		}
		if w.H == nil {
			if g.Float == nil {
				t.Fatalf("%s[%d]: got histogram, want float", desc, i)
			}
			if g.Float.TimestampMs != w.T || !floatsMatch(g.Float.Value, w.F) {
				t.Fatalf("%s[%d] %s: got (%d, %v), want (%d, %v)", desc, i, gLbl, g.Float.TimestampMs, g.Float.Value, w.T, w.F)
			}
		} else {
			if g.Histogram == nil {
				t.Fatalf("%s[%d]: got float, want histogram", desc, i)
			}
			if g.Histogram.TimestampMs != w.T || !floatsMatch(g.Histogram.Histogram.Count, w.H.Count) || !floatsMatch(g.Histogram.Histogram.Sum, w.H.Sum) {
				t.Fatalf("%s[%d] %s: hist mismatch got=(ts=%d count=%v sum=%v) want=(ts=%d count=%v sum=%v)",
					desc, i, gLbl, g.Histogram.TimestampMs, g.Histogram.Histogram.Count, g.Histogram.Histogram.Sum, w.T, w.H.Count, w.H.Sum)
			}
		}
	}
}

func assertMatrixParity(t *testing.T, desc string, got *query.RangeQueryResult, want promql.Matrix) {
	t.Helper()
	slices.SortFunc(want, func(a, b promql.Series) int {
		return labels.Compare(a.Metric, b.Metric)
	})
	if len(got.Matrix) != len(want) {
		t.Fatalf("%s: matrix len = %d, want %d\n  got:  %+v\n  want: %+v", desc, len(got.Matrix), len(want), got.Matrix, want)
	}
	for i := range want {
		g := got.Matrix[i]
		w := want[i]
		gLbl := toPromLabels(g.Metric)
		if labels.Compare(gLbl, w.Metric) != 0 {
			t.Fatalf("%s[%d]: metric = %s, want %s", desc, i, gLbl, w.Metric)
		}
		if len(g.Floats) != len(w.Floats) {
			t.Fatalf("%s[%d] %s: float points len = %d, want %d", desc, i, gLbl, len(g.Floats), len(w.Floats))
		}
		for j := range w.Floats {
			if g.Floats[j].TimestampMs != w.Floats[j].T || !floatsMatch(g.Floats[j].Value, w.Floats[j].F) {
				t.Fatalf("%s[%d][%d] %s: got (%d, %v), want (%d, %v)",
					desc, i, j, gLbl, g.Floats[j].TimestampMs, g.Floats[j].Value, w.Floats[j].T, w.Floats[j].F)
			}
		}
		if len(g.Histograms) != len(w.Histograms) {
			t.Fatalf("%s[%d] %s: hist points len = %d, want %d", desc, i, gLbl, len(g.Histograms), len(w.Histograms))
		}
		for j := range w.Histograms {
			gh := g.Histograms[j]
			wh := w.Histograms[j]
			if gh.TimestampMs != wh.T || !floatsMatch(gh.Histogram.Count, wh.H.Count) || !floatsMatch(gh.Histogram.Sum, wh.H.Sum) {
				t.Fatalf("%s[%d][%d] %s: hist mismatch got=(%d, count=%v, sum=%v) want=(%d, count=%v, sum=%v)",
					desc, i, j, gLbl, gh.TimestampMs, gh.Histogram.Count, gh.Histogram.Sum, wh.T, wh.H.Count, wh.H.Sum)
			}
		}
	}
}

func makeExpHist(schema int32, scale uint64) *histogram.Histogram {
	return &histogram.Histogram{
		Schema:          schema,
		ZeroThreshold:   0.001,
		ZeroCount:       scale,
		Count:           scale * 6,
		Sum:             float64(scale) * 12.5,
		PositiveSpans:   []histogram.Span{{Offset: -1, Length: 4}},
		PositiveBuckets: []int64{int64(scale), int64(scale), -int64(scale), 0}, // abs: s, 2s, s, s -> total pos = 5s + zero s = 6s
	}
}

func makeCustomHist(scale uint64) *histogram.Histogram {
	return &histogram.Histogram{
		Schema:          histogram.CustomBucketsSchema, // -53
		Count:           scale * 4,
		Sum:             float64(scale) * 6.0,
		CustomValues:    []float64{0.1, 0.5, 1.0, 5.0},
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 4}},
		PositiveBuckets: []int64{int64(scale), 0, 0, 0}, // abs: s, s, s, s
	}
}

func TestPromQLDifferentialFloatsCounterResetsAndSpecials(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	base := now.Add(-10 * time.Minute).UnixMilli()
	stepMs := int64(15_000)

	dataset := []queryDiffSeries{
		// Regular counter with a reset and explicit StartTimestampMs (UseStartTimestamps: true).
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "http_requests_total"},
				{Name: "env", Value: "prod"},
				{Name: "service", Value: "api"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, st: base - 5000, val: 100},
				{ts: base + 1*stepMs, st: base - 5000, val: 160},
				{ts: base + 2*stepMs, st: base + 2*stepMs - 5000, val: 25}, // counter reset with ST!
				{ts: base + 3*stepMs, st: base + 2*stepMs - 5000, val: 85},
				{ts: base + 4*stepMs, st: base + 2*stepMs - 5000, val: 145},
			},
		},
		// Error counter for binary arithmetic rate(errors)/rate(requests).
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "http_errors_total"},
				{Name: "env", Value: "prod"},
				{Name: "service", Value: "api"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: 10},
				{ts: base + 1*stepMs, val: 16},
				{ts: base + 2*stepMs, val: 22},
				{ts: base + 3*stepMs, val: 28},
				{ts: base + 4*stepMs, val: 34},
			},
		},
		// UTF-8 metric & label names + pre-'_' label name `Zone` across multiple metrics.
		{
			labels: []pipeline.LabelPair{
				{Name: "Zone", Value: "eu-west"},
				{Name: "__name__", Value: "http.req"},
				{Name: "a/b", Value: "c"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: 5},
				{ts: base + 1*stepMs, val: 15},
				{ts: base + 2*stepMs, val: 25},
				{ts: base + 3*stepMs, val: 35},
				{ts: base + 4*stepMs, val: 45},
			},
		},
		{
			labels: []pipeline.LabelPair{
				{Name: "0_rank", Value: "first"},
				{Name: "__name__", Value: "z_multi_metric"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: 1},
				{ts: base + 4*stepMs, val: 9},
			},
		},
		// Special floats: NaN, +Inf, -Inf, and StaleNaN terminating lookback.
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "special_vals"},
				{Name: "kind", Value: "nan"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: math.NaN()},
				{ts: base + 4*stepMs, val: math.NaN()},
			},
		},
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "special_vals"},
				{Name: "kind", Value: "pinf"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: math.Inf(1)},
				{ts: base + 4*stepMs, val: math.Inf(1)},
			},
		},
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "special_vals"},
				{Name: "kind", Value: "ninf"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: math.Inf(-1)},
				{ts: base + 4*stepMs, val: math.Inf(-1)},
			},
		},
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "special_vals"},
				{Name: "kind", Value: "stale"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: 42},
				{ts: base + 2*stepMs, val: math.Float64frombits(value.StaleNaN)},
			},
		},
	}

	db := openReferenceTSDB(t)
	ingestIntoTSDB(t, db, dataset)
	refEng := newReferencePromEngine(t)

	store := openCardiscopeStore(t, now)
	ingestIntoCardiscope(store, now, dataset)
	ourEng := query.NewEngine(nil)
	defer func() { _ = ourEng.Close() }()

	queries := []string{
		`http_requests_total`,
		`rate(http_requests_total[1m])`,
		`increase(http_requests_total[1m])`,
		`irate(http_requests_total[1m])`,
		`sum by (env) (rate(http_errors_total[1m]) / rate(http_requests_total[1m]))`,
		`avg_over_time({"http.req", "a/b"="c"}[1m])`,
		`{__name__=~"http.*|z_multi_metric"}`,
		`special_vals`,
	}

	evalTime := time.UnixMilli(base + 4*stepMs)
	rangeStart := time.UnixMilli(base)
	rangeEnd := time.UnixMilli(base + 4*stepMs)
	rangeStep := 15 * time.Second

	runAll := func(phase string) {
		for _, expr := range queries {
			// Instant query parity.
			refQ, err := refEng.NewInstantQuery(context.Background(), db, nil, expr, evalTime)
			if err != nil {
				t.Fatalf("[%s] ref instant %q: %v", phase, expr, err)
			}
			refRes := refQ.Exec(context.Background())
			if refRes.Err != nil {
				refQ.Close()
				t.Fatalf("[%s] ref instant exec %q: %v", phase, expr, refRes.Err)
			}
			refVec, err := refRes.Vector()
			if err != nil {
				refQ.Close()
				t.Fatalf("[%s] ref instant Vector %q: %v", phase, expr, err)
			}

			gotRes, err := ourEng.InstantQuery(context.Background(), query.InstantQueryRequest{
				SessionID: "diff-sess",
				Store:     store,
				Query:     expr,
				Time:      evalTime,
			})
			if err != nil {
				refQ.Close()
				t.Fatalf("[%s] cardiscope instant %q: %v", phase, expr, err)
			}
			assertVectorParity(t, phase+" instant "+expr, gotRes, refVec)
			refQ.Close()

			// Range query parity.
			refRQ, err := refEng.NewRangeQuery(context.Background(), db, nil, expr, rangeStart, rangeEnd, rangeStep)
			if err != nil {
				t.Fatalf("[%s] ref range %q: %v", phase, expr, err)
			}
			refRRes := refRQ.Exec(context.Background())
			if refRRes.Err != nil {
				refRQ.Close()
				t.Fatalf("[%s] ref range exec %q: %v", phase, expr, refRRes.Err)
			}
			refMat, err := refRRes.Matrix()
			if err != nil {
				refRQ.Close()
				t.Fatalf("[%s] ref range Matrix %q: %v", phase, expr, err)
			}

			gotRRes, err := ourEng.RangeQuery(context.Background(), query.RangeQueryRequest{
				SessionID: "diff-sess",
				Store:     store,
				Query:     expr,
				Start:     rangeStart,
				End:       rangeEnd,
				Step:      rangeStep,
			})
			if err != nil {
				refRQ.Close()
				t.Fatalf("[%s] cardiscope range %q: %v", phase, expr, err)
			}
			assertMatrixParity(t, phase+" range "+expr, gotRRes, refMat)
			refRQ.Close()
		}
	}

	// Verify on live ActiveSpool first, then seal into .csg and verify again!
	runAll("spool")
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}
	runAll("csg")
}

func TestPromQLDifferentialNativeHistogramsAndMixedSeries(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	base := now.Add(-10 * time.Minute).UnixMilli()
	stepMs := int64(15_000)

	dataset := []queryDiffSeries{
		// Exponential native histogram with counter reset + StartTimestampMs + schema transitions.
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "rpc_duration_seconds"},
				{Name: "service", Value: "checkout"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, st: base - 5000, hist: makeExpHist(3, 10)},
				{ts: base + 1*stepMs, st: base - 5000, hist: makeExpHist(3, 25)},
				{ts: base + 2*stepMs, st: base + 2*stepMs - 5000, hist: makeExpHist(1, 15)}, // reset + schema reduction 3 -> 1
				{ts: base + 3*stepMs, st: base + 2*stepMs - 5000, hist: makeExpHist(1, 35)},
				{ts: base + 4*stepMs, st: base + 2*stepMs - 5000, hist: makeExpHist(0, 60)}, // schema reduction 1 -> 0
			},
		},
		// Second series traversing wide schema range 8 -> 2 -> -4 for cross-series schema-reducing sum().
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "rpc_duration_seconds"},
				{Name: "service", Value: "billing"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, hist: makeExpHist(8, 5)},
				{ts: base + 1*stepMs, hist: makeExpHist(4, 15)},
				{ts: base + 2*stepMs, hist: makeExpHist(2, 25)},
				{ts: base + 3*stepMs, hist: makeExpHist(-2, 35)},
				{ts: base + 4*stepMs, hist: makeExpHist(-4, 45)},
			},
		},
		// Custom -53 explicit bounds native histogram.
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "custom_latency_seconds"},
				{Name: "service", Value: "edge"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, hist: makeCustomHist(5)},
				{ts: base + 1*stepMs, hist: makeCustomHist(10)},
				{ts: base + 2*stepMs, hist: makeCustomHist(20)},
				{ts: base + 3*stepMs, hist: makeCustomHist(35)},
				{ts: base + 4*stepMs, hist: makeCustomHist(50)},
			},
		},
		// Mixed float + native histogram series.
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "mixed_metric"},
				{Name: "env", Value: "prod"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: 12.5},
				{ts: base + 1*stepMs, val: 25.0},
				{ts: base + 2*stepMs, hist: makeExpHist(0, 4)},
				{ts: base + 3*stepMs, hist: makeExpHist(0, 8)},
				{ts: base + 4*stepMs, val: 50.0},
			},
		},
	}

	db := openReferenceTSDB(t)
	ingestIntoTSDB(t, db, dataset)
	refEng := newReferencePromEngine(t)

	store := openCardiscopeStore(t, now)
	ingestIntoCardiscope(store, now, dataset)
	ourEng := query.NewEngine(nil)
	defer func() { _ = ourEng.Close() }()

	queries := []string{
		`histogram_quantile(0.95, rate(rpc_duration_seconds[1m]))`,
		`histogram_quantile(0.5, sum(rate(rpc_duration_seconds[1m])))`,
		`histogram_sum(rate(rpc_duration_seconds[1m]))`,
		`histogram_count(rate(rpc_duration_seconds[1m]))`,
		`histogram_fraction(0.25, 2.0, rpc_duration_seconds)`,
		`histogram_quantile(0.9, rate(custom_latency_seconds[1m]))`,
		`histogram_sum(custom_latency_seconds)`,
		`histogram_count(custom_latency_seconds)`,
		`mixed_metric`,
	}

	evalTime := time.UnixMilli(base + 4*stepMs)
	rangeStart := time.UnixMilli(base)
	rangeEnd := time.UnixMilli(base + 4*stepMs)
	rangeStep := 15 * time.Second

	runAll := func(phase string) {
		for _, expr := range queries {
			refQ, err := refEng.NewInstantQuery(context.Background(), db, nil, expr, evalTime)
			if err != nil {
				t.Fatalf("[%s] ref instant %q: %v", phase, expr, err)
			}
			refRes := refQ.Exec(context.Background())
			if refRes.Err != nil {
				refQ.Close()
				t.Fatalf("[%s] ref instant exec %q: %v", phase, expr, refRes.Err)
			}
			refVec, err := refRes.Vector()
			if err != nil {
				refQ.Close()
				t.Fatalf("[%s] ref instant Vector %q: %v", phase, expr, err)
			}

			gotRes, err := ourEng.InstantQuery(context.Background(), query.InstantQueryRequest{
				SessionID: "diff-sess",
				Store:     store,
				Query:     expr,
				Time:      evalTime,
			})
			if err != nil {
				refQ.Close()
				t.Fatalf("[%s] cardiscope instant %q: %v", phase, expr, err)
			}
			assertVectorParity(t, phase+" instant "+expr, gotRes, refVec)
			refQ.Close()

			refRQ, err := refEng.NewRangeQuery(context.Background(), db, nil, expr, rangeStart, rangeEnd, rangeStep)
			if err != nil {
				t.Fatalf("[%s] ref range %q: %v", phase, expr, err)
			}
			refRRes := refRQ.Exec(context.Background())
			if refRRes.Err != nil {
				refRQ.Close()
				t.Fatalf("[%s] ref range exec %q: %v", phase, expr, refRRes.Err)
			}
			refMat, err := refRRes.Matrix()
			if err != nil {
				refRQ.Close()
				t.Fatalf("[%s] ref range Matrix %q: %v", phase, expr, err)
			}

			gotRRes, err := ourEng.RangeQuery(context.Background(), query.RangeQueryRequest{
				SessionID: "diff-sess",
				Store:     store,
				Query:     expr,
				Start:     rangeStart,
				End:       rangeEnd,
				Step:      rangeStep,
			})
			if err != nil {
				refRQ.Close()
				t.Fatalf("[%s] cardiscope range %q: %v", phase, expr, err)
			}
			assertMatrixParity(t, phase+" range "+expr, gotRRes, refMat)
			refRQ.Close()
		}
	}

	runAll("spool")
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}
	runAll("csg")
}

// applyUpstreamRelabelAndCollapse projects dataset through upstream
// prometheus/model/relabel and collapses identical post-rule labelsets using
// the same deterministic rule (lexicographically smallest pre-rule canonical
// label string wins on identical timestamps).
func applyUpstreamRelabelAndCollapse(t *testing.T, dataset []queryDiffSeries, cfgs []*relabel.Config) []queryDiffSeries {
	t.Helper()

	type taggedSeries struct {
		preKey string
		post   labels.Labels
		obs    []queryDiffObs
	}
	var surviving []taggedSeries
	for _, ds := range dataset {
		preLbl := toPromLabels(ds.labels)
		lb := labels.NewBuilder(preLbl)
		keep := relabel.ProcessBuilder(lb, cfgs...)
		if !keep {
			continue
		}
		postLbl := lb.Labels()
		if postLbl.Get(rules.MetricNameLabel) == "" {
			continue
		}
		surviving = append(surviving, taggedSeries{
			preKey: preLbl.String(),
			post:   postLbl,
			obs:    ds.obs,
		})
	}

	// Sort surviving by ascending pre-rule canonical string so earlier entries win ties.
	slices.SortFunc(surviving, func(a, b taggedSeries) int {
		return strings.Compare(a.preKey, b.preKey)
	})

	type group struct {
		post labels.Labels
		byTS map[int64]queryDiffObs
	}
	groups := make(map[string]*group)
	var keys []string
	for _, s := range surviving {
		k := s.post.String()
		g, ok := groups[k]
		if !ok {
			g = &group{post: s.post, byTS: make(map[int64]queryDiffObs)}
			groups[k] = g
			keys = append(keys, k)
		}
		for _, o := range s.obs {
			if _, exists := g.byTS[o.ts]; !exists {
				g.byTS[o.ts] = o
			}
		}
	}
	slices.Sort(keys)

	out := make([]queryDiffSeries, 0, len(keys))
	for _, k := range keys {
		g := groups[k]
		var pairs []pipeline.LabelPair
		g.post.Range(func(l labels.Label) {
			pairs = append(pairs, pipeline.LabelPair{Name: l.Name, Value: l.Value})
		})
		tsList := make([]int64, 0, len(g.byTS))
		for ts := range g.byTS {
			tsList = append(tsList, ts)
		}
		slices.Sort(tsList)
		obs := make([]queryDiffObs, len(tsList))
		for i, ts := range tsList {
			obs[i] = g.byTS[ts]
		}
		out = append(out, queryDiffSeries{labels: pairs, obs: obs})
	}
	return out
}

func TestPromQLDifferentialRuleModeAfter(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	base := now.Add(-10 * time.Minute).UnixMilli()
	stepMs := int64(15_000)

	rawDataset := []queryDiffSeries{
		// Two series that collapse when `pod` is dropped.
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "app_jobs_total"},
				{Name: "env", Value: "prod"},
				{Name: "pod", Value: "pod-b"},
				{Name: "tier", Value: "web"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: 50},
				{ts: base + 1*stepMs, val: 70},
				{ts: base + 2*stepMs, val: 90},
			},
		},
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "app_jobs_total"},
				{Name: "env", Value: "prod"},
				{Name: "pod", Value: "pod-a"},
				{Name: "tier", Value: "web"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: 10},
				{ts: base + 2*stepMs, val: 30},
			},
		},
		// Series dropped by drop_metric.
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "debug_internal_total"},
				{Name: "env", Value: "prod"},
			},
			obs: []queryDiffObs{{ts: base + 0*stepMs, val: 999}},
		},
		// Series whose __name__ is rewritten by multi-label replace, plus dynamic $1 TargetLabel.
		{
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "legacy_cpu"},
				{Name: "env", Value: "stage"},
				{Name: "region", Value: "eu"},
			},
			obs: []queryDiffObs{
				{ts: base + 0*stepMs, val: 0.4},
				{ts: base + 1*stepMs, val: 0.6},
				{ts: base + 2*stepMs, val: 0.8},
			},
		},
	}

	ruleSetCases := []struct {
		name    string
		rs      rules.RuleSet
		queries []string
	}{
		{
			name: "drop_keep_labeldrop_collapse_and_negative_matchers",
			rs: rules.RuleSet{
				SchemaVersion: rules.SchemaVersion,
				Rules: []rules.Rule{
					{Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_internal_total", MatchType: rules.MatchExact},
					{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_jobs_total", MatchType: rules.MatchExact, Label: "pod"},
					{
						Kind:         rules.KindReplace,
						Enabled:      true,
						SourceLabels: []string{"__name__", "region"},
						Regex:        "legacy_cpu;(.+)",
						TargetLabel:  "__name__",
						Replacement:  strPtr("renamed_cpu_$1"),
					},
				},
			},
			queries: []string{
				`app_jobs_total{pod=""}`,
				`app_jobs_total{pod!="pod-a"}`,
				`app_jobs_total{tier!~"db.*"}`,
				`renamed_cpu_eu`,
				`{__name__=~".+"}`,
			},
		},
		{
			name: "dynamic_target_label_mutates_all_labels",
			rs: rules.RuleSet{
				SchemaVersion: rules.SchemaVersion,
				Rules: []rules.Rule{
					{
						Kind:         rules.KindReplace,
						Enabled:      true,
						SourceLabels: []string{"env"},
						Regex:        "(.+)",
						TargetLabel:  "dyn_$1",
						Replacement:  strPtr("active"),
					},
					{Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "stage"},
				},
			},
			queries: []string{
				`{dyn_prod="active"}`,
				`app_jobs_total{dyn_stage!="active"}`,
				`sum by (dyn_prod) (app_jobs_total)`,
			},
		},
	}

	store := openCardiscopeStore(t, now)
	ingestIntoCardiscope(store, now, rawDataset)
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	ourEng := query.NewEngine(nil)
	defer func() { _ = ourEng.Close() }()
	refEng := newReferencePromEngine(t)

	evalTime := time.UnixMilli(base + 2*stepMs)
	rangeStart := time.UnixMilli(base)
	rangeEnd := time.UnixMilli(base + 2*stepMs)
	rangeStep := 15 * time.Second

	for _, tc := range ruleSetCases {
		t.Run(tc.name, func(t *testing.T) {
			rs := tc.rs
			if err := rules.EnsureIDs(&rs); err != nil {
				t.Fatalf("EnsureIDs: %v", err)
			}
			compiled, err := rules.Compile(rs)
			if err != nil {
				t.Fatalf("rules.Compile: %v", err)
			}
			upCfgs := toUpstreamConfigs(t, compiled.Steps())
			relabelled := applyUpstreamRelabelAndCollapse(t, rawDataset, upCfgs)

			db := openReferenceTSDB(t)
			ingestIntoTSDB(t, db, relabelled)

			for _, expr := range tc.queries {
				refQ, err := refEng.NewInstantQuery(context.Background(), db, nil, expr, evalTime)
				if err != nil {
					t.Fatalf("ref instant %q: %v", expr, err)
				}
				refRes := refQ.Exec(context.Background())
				if refRes.Err != nil {
					refQ.Close()
					t.Fatalf("ref instant exec %q: %v", expr, refRes.Err)
				}
				refVec, err := refRes.Vector()
				if err != nil {
					refQ.Close()
					t.Fatalf("ref instant Vector %q: %v", expr, err)
				}

				gotRes, err := ourEng.InstantQuery(context.Background(), query.InstantQueryRequest{
					SessionID:     "diff-sess",
					Store:         store,
					RuleMode:      query.RuleModeAfter,
					CompiledRules: compiled,
					Query:         expr,
					Time:          evalTime,
				})
				if err != nil {
					refQ.Close()
					t.Fatalf("cardiscope after instant %q: %v", expr, err)
				}
				assertVectorParity(t, tc.name+" instant "+expr, gotRes, refVec)
				refQ.Close()

				refRQ, err := refEng.NewRangeQuery(context.Background(), db, nil, expr, rangeStart, rangeEnd, rangeStep)
				if err != nil {
					t.Fatalf("ref range %q: %v", expr, err)
				}
				refRRes := refRQ.Exec(context.Background())
				if refRRes.Err != nil {
					refRQ.Close()
					t.Fatalf("ref range exec %q: %v", expr, refRRes.Err)
				}
				refMat, err := refRRes.Matrix()
				if err != nil {
					refRQ.Close()
					t.Fatalf("ref range Matrix %q: %v", expr, err)
				}

				gotRRes, err := ourEng.RangeQuery(context.Background(), query.RangeQueryRequest{
					SessionID:     "diff-sess",
					Store:         store,
					RuleMode:      query.RuleModeAfter,
					CompiledRules: compiled,
					Query:         expr,
					Start:         rangeStart,
					End:           rangeEnd,
					Step:          rangeStep,
				})
				if err != nil {
					refRQ.Close()
					t.Fatalf("cardiscope after range %q: %v", expr, err)
				}
				assertMatrixParity(t, tc.name+" range "+expr, gotRRes, refMat)
				refRQ.Close()
			}
		})
	}
}
