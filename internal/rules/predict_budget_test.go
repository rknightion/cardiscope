// SPDX-License-Identifier: Apache-2.0

package rules_test

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

const (
	budgetStandardMetricCount = 200

	// Per-pass allocation gates for parallel Predict over a real 16-shard
	// *catalogue.Catalogue (#144). Unlike the unsharded mock test in
	// rules_test.go, these run with GOMAXPROCS=PredictMaxWorkers and bound both
	// allocation count (catching O(series) heap churn) and allocated bytes
	// (catching O(shard) buffer bloat such as reverting chunked copies or
	// record-buffer recycling). They run in standard CI (`go test -race`) and
	// depend on deterministic runtime.MemStats counters rather than wall time.
	predictAllocSeriesCount          = 40_000
	predictAllocSteadyRuns           = 5
	predictAllocMaxColdBytesPerSer   = 200.0
	predictAllocMaxSteadyBytesPerSer = 120.0
	predictAllocMaxAllocsPerSer      = 0.15
)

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

// TestPredictAllocBudget gates per-pass bytes and allocation count for parallel
// Predict over a real sharded *catalogue.Catalogue in standard CI (including
// under -race), catching both O(series) heap churn and O(shard) buffer bloat.
func TestPredictAllocBudget(t *testing.T) {
	prev := runtime.GOMAXPROCS(config.PredictMaxWorkers)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	cat := buildStandardCatalogue(t, now, predictAllocSeriesCount)
	defer cat.Close()

	rs := realisticBudgetRuleSet()
	wantDropped := int64(predictAllocSeriesCount / 10)

	// Cold pass: two GCs flush sync.Pools so chunk scratch and seenTable are
	// allocated fresh, matching a pass after pool eviction or above the pool cap.
	runtime.GC()
	runtime.GC()
	var coldBefore, coldAfter runtime.MemStats
	runtime.ReadMemStats(&coldBefore)
	coldPred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
	runtime.ReadMemStats(&coldAfter)
	if err != nil {
		t.Fatalf("cold rules.Predict failed: %v", err)
	}
	if coldPred.BeforeSeries != predictAllocSeriesCount || coldPred.DroppedSeries != wantDropped || coldPred.CollapsedSeries == 0 {
		t.Fatalf("cold Predict before=%d dropped=%d collapsed=%d, want %d, %d, and > 0",
			coldPred.BeforeSeries, coldPred.DroppedSeries, coldPred.CollapsedSeries, predictAllocSeriesCount, wantDropped)
	}

	coldBytes := coldAfter.TotalAlloc - coldBefore.TotalAlloc
	coldAllocs := coldAfter.Mallocs - coldBefore.Mallocs
	coldBytesPerSer := float64(coldBytes) / float64(predictAllocSeriesCount)
	coldAllocsPerSer := float64(coldAllocs) / float64(predictAllocSeriesCount)
	t.Logf("cold parallel Predict (%d series, GOMAXPROCS=%d): %d B (%.1f B/series), %d allocs (%.4f allocs/series)",
		predictAllocSeriesCount, runtime.GOMAXPROCS(0), coldBytes, coldBytesPerSer, coldAllocs, coldAllocsPerSer)
	if coldBytesPerSer > predictAllocMaxColdBytesPerSer {
		t.Fatalf("cold parallel Predict allocated %.1f B/series (%d B), want <= %.1f B/series",
			coldBytesPerSer, coldBytes, predictAllocMaxColdBytesPerSer)
	}
	if coldAllocsPerSer > predictAllocMaxAllocsPerSer {
		t.Fatalf("cold parallel Predict performed %.4f allocs/series (%d allocs), want <= %.2f allocs/series",
			coldAllocsPerSer, coldAllocs, predictAllocMaxAllocsPerSer)
	}

	// Steady-state passes: reuse warm pools across predictAllocSteadyRuns passes.
	var steadyBefore, steadyAfter runtime.MemStats
	runtime.ReadMemStats(&steadyBefore)
	for i := range predictAllocSteadyRuns {
		pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("steady rules.Predict run %d failed: %v", i, err)
		}
		if pred.BeforeSeries != predictAllocSeriesCount || pred.DroppedSeries != wantDropped || pred.CollapsedSeries == 0 {
			t.Fatalf("steady Predict run %d before=%d dropped=%d collapsed=%d, want %d, %d, and > 0",
				i, pred.BeforeSeries, pred.DroppedSeries, pred.CollapsedSeries, predictAllocSeriesCount, wantDropped)
		}
	}
	runtime.ReadMemStats(&steadyAfter)

	steadyBytesPerPass := float64(steadyAfter.TotalAlloc-steadyBefore.TotalAlloc) / float64(predictAllocSteadyRuns)
	steadyAllocsPerPass := float64(steadyAfter.Mallocs-steadyBefore.Mallocs) / float64(predictAllocSteadyRuns)
	steadyBytesPerSer := steadyBytesPerPass / float64(predictAllocSeriesCount)
	steadyAllocsPerSer := steadyAllocsPerPass / float64(predictAllocSeriesCount)
	t.Logf("steady parallel Predict (%d series, %d runs): %.0f B/pass (%.1f B/series), %.1f allocs/pass (%.4f allocs/series)",
		predictAllocSeriesCount, predictAllocSteadyRuns, steadyBytesPerPass, steadyBytesPerSer, steadyAllocsPerPass, steadyAllocsPerSer)
	if steadyBytesPerSer > predictAllocMaxSteadyBytesPerSer {
		t.Fatalf("steady parallel Predict allocated %.1f B/series (%.0f B/pass), want <= %.1f B/series",
			steadyBytesPerSer, steadyBytesPerPass, predictAllocMaxSteadyBytesPerSer)
	}
	if steadyAllocsPerSer > predictAllocMaxAllocsPerSer {
		t.Fatalf("steady parallel Predict performed %.4f allocs/series (%.1f allocs/pass), want <= %.2f allocs/series",
			steadyAllocsPerSer, steadyAllocsPerPass, predictAllocMaxAllocsPerSer)
	}
}
