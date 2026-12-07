// SPDX-License-Identifier: Apache-2.0

//go:build loadbudget

package rules_test

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

const (
	budgetStandardSeriesCount = 100_000
	budgetStandardMetricCount = 200
	budgetMaxHeapInuse100k    = 100 << 20 // 100 MiB
	budgetMaxP95Predict       = 250 * time.Millisecond

	// The 1M gate (owner ruling, #117): p95 < 500 ms over 20 passes with
	// GOMAXPROCS=4. Run by the owner-run 1M recipe, not by bench-load.
	budget1MSeriesCount   = 1_000_000
	budget1MGOMAXPROCS    = 4
	budget1MMaxP95Predict = 500 * time.Millisecond
	budget1MPredictRuns   = 20
)

func buildStandard100kCatalogue(tb testing.TB, now time.Time) *catalogue.Catalogue {
	tb.Helper()
	return buildStandardCatalogue(tb, now, budgetStandardSeriesCount)
}

// buildStandardCatalogue builds the standard shape (200 metrics, 20 of them
// debug metrics, ten labels per series) at seriesCount series, which must be a
// multiple of budgetStandardMetricCount.
func buildStandardCatalogue(tb testing.TB, now time.Time, seriesCount int) *catalogue.Catalogue {
	tb.Helper()

	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSeriesGlobal = seriesCount
	budget := catalogue.NewGlobalBudget(cfg)

	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 20 * time.Minute,
		MaxSeries:    seriesCount,
		Budget:       budget,
	})
	seriesPerMetric := seriesCount / budgetStandardMetricCount

	metricNames := make([]string, budgetStandardMetricCount)
	for m := range budgetStandardMetricCount {
		if m < 20 {
			metricNames[m] = fmt.Sprintf("debug_metric_%03d_total", m)
		} else {
			metricNames[m] = fmt.Sprintf("svc_metric_%03d_total", m)
		}
	}

	pods := make([]string, seriesPerMetric)
	for s := range seriesPerMetric {
		pods[s] = fmt.Sprintf("pod-%03d", s)
	}
	instances := make([]string, 200)
	for i := range 200 {
		instances[i] = fmt.Sprintf("192.0.2.%d:8080", i+1)
	}
	jobs := make([]string, 20)
	for j := range 20 {
		jobs[j] = fmt.Sprintf("svc-%02d", j)
	}

	clusters := [...]string{"eu-west-1", "us-east-1"}
	envs := [...]string{"prod", "staging", "dev"}
	methods := [...]string{"GET", "POST", "PUT", "DELETE", "PATCH"}
	namespaces := [...]string{"payments", "checkout", "edge", "batch"}
	regions := [...]string{"eu-west", "us-east", "ap-south"}
	statuses := [...]string{"200", "204", "400", "500"}

	ctx := context.Background()
	fwd := pipeline.ForwardResult{Accepted: true}
	tsMs := now.UnixMilli()

	const batchSize = 1_000
	batchSeries := make([]pipeline.SeriesRecord, 0, batchSize)

	flush := func() {
		if len(batchSeries) == 0 {
			return
		}
		eval := pipeline.EvaluatedBatch{
			Input: &pipeline.Batch{
				Protocol:   pipeline.ProtocolPRW2,
				ReceivedAt: now,
				Series:     batchSeries,
			},
		}
		if _, err := cat.Record(ctx, eval, fwd); err != nil {
			tb.Fatalf("cat.Record failed: %v", err)
		}
		batchSeries = batchSeries[:0]
	}

	for m := range budgetStandardMetricCount {
		mName := metricNames[m]
		job := jobs[m%len(jobs)]
		for s := range seriesPerMetric {
			// Labels strictly sorted lexicographically by Name so normaliseLabels
			// takes the zero-allocation fast path.
			labels := []pipeline.LabelPair{
				{Name: "__name__", Value: mName},
				{Name: "cluster", Value: clusters[s%len(clusters)]},
				{Name: "env", Value: envs[s%len(envs)]},
				{Name: "instance", Value: instances[s%len(instances)]},
				{Name: "job", Value: job},
				{Name: "method", Value: methods[s%len(methods)]},
				{Name: "namespace", Value: namespaces[s%len(namespaces)]},
				{Name: "pod", Value: pods[s]},
				{Name: "region", Value: regions[s%len(regions)]},
				{Name: "status", Value: statuses[s%len(statuses)]},
			}
			batchSeries = append(batchSeries, pipeline.SeriesRecord{
				Labels:         labels,
				SampleCount:    1,
				MinTimestampMs: tsMs,
				MaxTimestampMs: tsMs,
				HasTimestamp:   true,
				HasNonStale:    true,
			})
			if len(batchSeries) == batchSize {
				flush()
			}
		}
	}
	flush()
	return cat
}

func realisticBudgetRuleSet() rules.RuleSet {
	sep := "/"
	repl := "$1-$2"
	return rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{
				ID:        "r-drop-debug",
				Kind:      rules.KindDropMetric,
				Enabled:   true,
				Metric:    "debug_metric_",
				MatchType: rules.MatchPrefix,
			},
			{
				ID:        "r-drop-pod-on-svc020",
				Kind:      rules.KindDropMetricLabel,
				Enabled:   true,
				Metric:    "svc_metric_020_total",
				MatchType: rules.MatchExact,
				Label:     "pod",
			},
			{
				ID:      "r-drop-instance",
				Kind:    rules.KindDropLabel,
				Enabled: true,
				Regex:   "instance",
			},
			{
				ID:           "r-replace-region-env",
				Kind:         rules.KindReplace,
				Enabled:      true,
				SourceLabels: []string{"region", "env"},
				Separator:    &sep,
				Regex:        "(.*)/(.*)",
				TargetLabel:  "zone_env",
				Replacement:  &repl,
			},
		},
	}
}

func TestBudget100k(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

	t.Run("standard_100k_heap_p95_predict_and_label_list_cache", func(t *testing.T) {
		cat := buildStandard100kCatalogue(t, now)
		defer cat.Close()

		summary := cat.Summary(now)
		if summary.CapturedSeries != budgetStandardSeriesCount {
			t.Fatalf("CapturedSeries = %d, want %d", summary.CapturedSeries, budgetStandardSeriesCount)
		}
		if summary.MetricCount != budgetStandardMetricCount {
			t.Fatalf("MetricCount = %d, want %d", summary.MetricCount, budgetStandardMetricCount)
		}
		if summary.CapReached {
			t.Fatalf("unexpected cap reached: reason=%q", summary.CapReason)
		}

		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		t.Logf("100k series post-GC HeapInuse = %.2f MiB (%d bytes), HeapAlloc = %.2f MiB",
			float64(ms.HeapInuse)/(1024*1024), ms.HeapInuse, float64(ms.HeapAlloc)/(1024*1024))
		if ms.HeapInuse >= budgetMaxHeapInuse100k {
			t.Fatalf("post-GC HeapInuse = %.2f MiB, want < %.2f MiB",
				float64(ms.HeapInuse)/(1024*1024), float64(budgetMaxHeapInuse100k)/(1024*1024))
		}

		// Verify catalogue.LabelList() polling hits the generation cache with
		// near-zero allocations and flat heap.
		warmList := cat.LabelList(now)
		if len(warmList) != 9 {
			t.Fatalf("LabelList len = %d, want 9", len(warmList))
		}
		var polledCount int
		allocs := testing.AllocsPerRun(50, func() {
			got := cat.LabelList(now)
			polledCount = len(got)
		})
		if polledCount != 9 {
			t.Fatalf("polled LabelList len = %d, want 9", polledCount)
		}
		t.Logf("LabelList cached poll allocs/call = %.1f", allocs)
		if allocs > 2 {
			t.Fatalf("LabelList cached poll allocs/call = %.1f, want <= 2", allocs)
		}

		runtime.GC()
		var msAfterPoll runtime.MemStats
		runtime.ReadMemStats(&msAfterPoll)
		t.Logf("100k post-LabelList-poll HeapInuse = %.2f MiB",
			float64(msAfterPoll.HeapInuse)/(1024*1024))
		if msAfterPoll.HeapInuse >= budgetMaxHeapInuse100k {
			t.Fatalf("post-poll HeapInuse = %.2f MiB, want < %.2f MiB",
				float64(msAfterPoll.HeapInuse)/(1024*1024), float64(budgetMaxHeapInuse100k)/(1024*1024))
		}

		// Run repeated Predict calls and assert p95 < 250 ms.
		rs := realisticBudgetRuleSet()
		const runs = 20
		durations := make([]time.Duration, runs)
		var lastPred rules.Prediction
		for i := range runs {
			start := time.Now()
			pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
			durations[i] = time.Since(start)
			if err != nil {
				t.Fatalf("rules.Predict run %d failed: %v", i, err)
			}
			lastPred = pred
		}

		if lastPred.BeforeSeries != budgetStandardSeriesCount {
			t.Fatalf("Predict BeforeSeries = %d, want %d", lastPred.BeforeSeries, budgetStandardSeriesCount)
		}
		if lastPred.DroppedSeries != 10_000 {
			t.Fatalf("Predict DroppedSeries = %d, want 10000", lastPred.DroppedSeries)
		}
		if lastPred.CollapsedSeries == 0 {
			t.Fatal("expected CollapsedSeries > 0 from drop_metric_label and drop_label rules")
		}

		slices.SortFunc(durations, cmp.Compare)
		p50 := durations[len(durations)/2]
		p95Idx := int(math.Ceil(0.95*float64(len(durations)))) - 1
		p95 := durations[p95Idx]
		maxDur := durations[len(durations)-1]
		t.Logf("100k Predict (%d runs): p50=%v p95=%v max=%v (before=%d dropped=%d collapsed=%d after=%d)",
			runs, p50, p95, maxDur, lastPred.BeforeSeries, lastPred.DroppedSeries, lastPred.CollapsedSeries, lastPred.AfterSeries)
		if p95 >= budgetMaxP95Predict {
			t.Fatalf("100k Predict p95 = %v, want < %v", p95, budgetMaxP95Predict)
		}
	})

	t.Run("adversarial_128_label_max_label_pairs_global", func(t *testing.T) {
		// max_series=250,000 gives the 4,000,000-pair cap (16 per series)
		// this adversarial shape was sized for; the series cap does not bind.
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxSeriesGlobal = 250_000
		budget := catalogue.NewGlobalBudget(cfg)

		cat := catalogue.New(catalogue.Options{
			ActiveWindow: 20 * time.Minute,
			Budget:       budget,
		})
		defer cat.Close()

		const labelsPerSeries = config.MaxLabelsPerSeries // 128 including __name__
		labelNames := make([]string, labelsPerSeries)
		labelNames[0] = "__name__"
		for i := 1; i < labelsPerSeries; i++ {
			labelNames[i] = fmt.Sprintf("l%03d", i)
		}

		const valuePoolSize = 4_000
		valuePool := make([]string, valuePoolSize)
		for i := range valuePoolSize {
			valuePool[i] = fmt.Sprintf("v_%04d", i)
		}

		const totalToSend = 33_000 // 4,000,000 / 128 = 31,250 series cap
		const batchSize = 500
		ctx := context.Background()
		fwd := pipeline.ForwardResult{Accepted: true}
		tsMs := now.UnixMilli()

		batchSeries := make([]pipeline.SeriesRecord, 0, batchSize)
		for s := range totalToSend {
			pairs := make([]pipeline.LabelPair, labelsPerSeries)
			pairs[0] = pipeline.LabelPair{Name: "__name__", Value: fmt.Sprintf("adv_wide_%02d", s%10)}
			// Encode s uniquely across the first two non-name labels, and vary
			// remaining labels across the bounded pool to stay under string cap.
			pairs[1] = pipeline.LabelPair{Name: labelNames[1], Value: valuePool[s%valuePoolSize]}
			pairs[2] = pipeline.LabelPair{Name: labelNames[2], Value: valuePool[(s/valuePoolSize)%valuePoolSize]}
			for l := 3; l < labelsPerSeries; l++ {
				pairs[l] = pipeline.LabelPair{Name: labelNames[l], Value: valuePool[(s+l*17)%valuePoolSize]}
			}
			batchSeries = append(batchSeries, pipeline.SeriesRecord{
				Labels:         pairs,
				SampleCount:    1,
				MinTimestampMs: tsMs,
				MaxTimestampMs: tsMs,
				HasTimestamp:   true,
				HasNonStale:    true,
			})
			if len(batchSeries) == batchSize {
				eval := pipeline.EvaluatedBatch{
					Input: &pipeline.Batch{
						Protocol:   pipeline.ProtocolPRW2,
						ReceivedAt: now,
						Series:     batchSeries,
					},
				}
				if _, err := cat.Record(ctx, eval, fwd); err != nil {
					t.Fatalf("cat.Record failed: %v", err)
				}
				batchSeries = batchSeries[:0]
			}
		}

		summary := cat.Summary(now)
		stats := budget.Stats()
		maxLabelPairs := config.LabelPairsPerSeries * int64(cfg.MaxSeriesGlobal)
		wantCaptured := maxLabelPairs / int64(labelsPerSeries)
		if summary.CapturedSeries != wantCaptured {
			t.Fatalf("CapturedSeries = %d, want %d (CapReason=%q)", summary.CapturedSeries, wantCaptured, summary.CapReason)
		}
		if !summary.CapReached || summary.CapReason != "label_pair_limit" {
			t.Fatalf("CapReached=%v CapReason=%q, want true / label_pair_limit", summary.CapReached, summary.CapReason)
		}
		if stats.LabelPairsUsed != maxLabelPairs {
			t.Fatalf("LabelPairsUsed = %d, want %d", stats.LabelPairsUsed, maxLabelPairs)
		}
		if summary.OverflowEstimatedSeries == 0 {
			t.Fatal("expected OverflowEstimatedSeries > 0 after label_pair_limit cap")
		}

		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		t.Logf("adversarial 128-label post-GC HeapInuse = %.2f MiB (captured=%d label_pairs=%d overflow_est=%d)",
			float64(ms.HeapInuse)/(1024*1024), summary.CapturedSeries, stats.LabelPairsUsed, summary.OverflowEstimatedSeries)
		if ms.HeapInuse >= 160<<20 {
			t.Fatalf("adversarial 128-label HeapInuse = %.2f MiB, want < 160 MiB",
				float64(ms.HeapInuse)/(1024*1024))
		}
	})

	t.Run("adversarial_10k_metrics_cap", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxSeriesGlobal = 100_000
		budget := catalogue.NewGlobalBudget(cfg)

		cat := catalogue.New(catalogue.Options{
			ActiveWindow: 20 * time.Minute,
			MaxSeries:    100_000,
			Budget:       budget,
		})
		defer cat.Close()

		const totalMetrics = config.MaxMetricsGlobal + 2_000
		const batchSize = 500
		ctx := context.Background()
		fwd := pipeline.ForwardResult{Accepted: true}
		tsMs := now.UnixMilli()

		batchSeries := make([]pipeline.SeriesRecord, 0, batchSize)
		for m := range totalMetrics {
			batchSeries = append(batchSeries, pipeline.SeriesRecord{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: fmt.Sprintf("adv_metric_%05d", m)},
					{Name: "env", Value: "prod"},
				},
				SampleCount:    1,
				MinTimestampMs: tsMs,
				MaxTimestampMs: tsMs,
				HasTimestamp:   true,
				HasNonStale:    true,
			})
			if len(batchSeries) == batchSize {
				eval := pipeline.EvaluatedBatch{
					Input: &pipeline.Batch{
						Protocol:   pipeline.ProtocolPRW2,
						ReceivedAt: now,
						Series:     batchSeries,
					},
				}
				if _, err := cat.Record(ctx, eval, fwd); err != nil {
					t.Fatalf("cat.Record failed: %v", err)
				}
				batchSeries = batchSeries[:0]
			}
		}

		summary := cat.Summary(now)
		if summary.MetricCount != config.MaxMetricsGlobal {
			t.Fatalf("MetricCount = %d, want %d", summary.MetricCount, config.MaxMetricsGlobal)
		}
		if summary.CapturedSeries != config.MaxMetricsGlobal {
			t.Fatalf("CapturedSeries = %d, want %d", summary.CapturedSeries, config.MaxMetricsGlobal)
		}
		if !summary.CapReached || summary.CapReason != "metric_limit" {
			t.Fatalf("CapReached=%v CapReason=%q, want true / metric_limit", summary.CapReached, summary.CapReason)
		}
		if summary.OverflowEstimatedSeries == 0 {
			t.Fatal("expected OverflowEstimatedSeries > 0 after metric_limit cap")
		}

		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		t.Logf("adversarial 10k-metric post-GC HeapInuse = %.2f MiB (metrics=%d overflow_est=%d)",
			float64(ms.HeapInuse)/(1024*1024), summary.MetricCount, summary.OverflowEstimatedSeries)
		if ms.HeapInuse >= budgetMaxHeapInuse100k {
			t.Fatalf("adversarial 10k-metric HeapInuse = %.2f MiB, want < %.2f MiB",
				float64(ms.HeapInuse)/(1024*1024), float64(budgetMaxHeapInuse100k)/(1024*1024))
		}
	})
}

// TestPredict1M is the #117 1M Predict gate: p95 < 500 ms over 20 passes on
// the standard shape at 1,000,000 series with GOMAXPROCS=4. It takes minutes
// and several GiB, so it runs in the owner-run 1M recipe rather than in
// bench-load; the 100k gate (TestBudget100k) stays at p95 < 250 ms.
func TestPredict1M(t *testing.T) {
	prev := runtime.GOMAXPROCS(budget1MGOMAXPROCS)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	cat := buildStandardCatalogue(t, now, budget1MSeriesCount)
	defer cat.Close()

	summary := cat.Summary(now)
	if summary.CapturedSeries != budget1MSeriesCount || summary.CapReached {
		t.Fatalf("CapturedSeries = %d (cap reached %v, reason %q), want %d and no cap",
			summary.CapturedSeries, summary.CapReached, summary.CapReason, budget1MSeriesCount)
	}

	rs := realisticBudgetRuleSet()
	durations := make([]time.Duration, budget1MPredictRuns)
	var lastPred rules.Prediction
	for i := range budget1MPredictRuns {
		start := time.Now()
		pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
		durations[i] = time.Since(start)
		if err != nil {
			t.Fatalf("rules.Predict run %d failed: %v", i, err)
		}
		lastPred = pred
	}

	wantDropped := int64(budget1MSeriesCount / 10) // 20 of 200 metrics are debug metrics
	if lastPred.BeforeSeries != budget1MSeriesCount || lastPred.DroppedSeries != wantDropped || lastPred.CollapsedSeries == 0 {
		t.Fatalf("Predict before=%d dropped=%d collapsed=%d, want %d, %d, and > 0",
			lastPred.BeforeSeries, lastPred.DroppedSeries, lastPred.CollapsedSeries, budget1MSeriesCount, wantDropped)
	}

	slices.SortFunc(durations, cmp.Compare)
	p50 := durations[len(durations)/2]
	p95 := durations[int(math.Ceil(0.95*float64(len(durations))))-1]
	maxDur := durations[len(durations)-1]
	t.Logf("1M Predict (%d runs, GOMAXPROCS=%d, NumCPU=%d, %s/%s): p50=%v p95=%v max=%v (before=%d dropped=%d collapsed=%d after=%d)",
		budget1MPredictRuns, runtime.GOMAXPROCS(0), runtime.NumCPU(), runtime.GOOS, runtime.GOARCH,
		p50, p95, maxDur, lastPred.BeforeSeries, lastPred.DroppedSeries, lastPred.CollapsedSeries, lastPred.AfterSeries)
	if p95 >= budget1MMaxP95Predict {
		t.Fatalf("1M Predict p95 = %v, want < %v", p95, budget1MMaxP95Predict)
	}
}

func BenchmarkPredict100k(b *testing.B) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	cat := buildStandard100kCatalogue(b, now)
	defer cat.Close()

	rs := realisticBudgetRuleSet()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			b.Fatalf("rules.Predict failed: %v", err)
		}
		if pred.BeforeSeries != budgetStandardSeriesCount {
			b.Fatalf("BeforeSeries = %d, want %d", pred.BeforeSeries, budgetStandardSeriesCount)
		}
	}
}
