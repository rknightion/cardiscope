// SPDX-License-Identifier: Apache-2.0

//go:build loadbudget

package emit_test

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

const (
	emit1MSeriesCount     = 1_000_000
	emit1MMetricCount     = 200
	emit1MGOMAXPROCS      = 4
	emit1MRuns            = 20
	emit1MMaxP95Selective = 50 * time.Millisecond
	emit1MMaxP95Broad     = 250 * time.Millisecond
)

// serialOnlyCatalogueReader wraps a CatalogueReader so it exposes only
// VisitSeries (hiding ShardedCatalogueReader and VisitShardsFiltered), forcing
// the single-goroutine serial pass for 1M byte-identical verification.
type serialOnlyCatalogueReader struct {
	rules.CatalogueReader
}

func buildEmit1MCatalogue(tb testing.TB, now time.Time, seriesCount int) *catalogue.Catalogue {
	tb.Helper()

	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSeriesGlobal = seriesCount
	budget := catalogue.NewGlobalBudget(cfg)

	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 20 * time.Minute,
		MaxSeries:    seriesCount,
		Budget:       budget,
	})
	seriesPerMetric := seriesCount / emit1MMetricCount

	metricNames := make([]string, emit1MMetricCount)
	for m := range emit1MMetricCount {
		if m < 20 {
			metricNames[m] = fmt.Sprintf("debug_metric_%03d_total", m)
		} else {
			metricNames[m] = fmt.Sprintf("svc_metric_%03d_total", m)
		}
	}

	pods := make([]string, seriesPerMetric)
	for s := range seriesPerMetric {
		pods[s] = fmt.Sprintf("pod-%04d", s)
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

	for m := range emit1MMetricCount {
		mName := metricNames[m]
		job := jobs[m%len(jobs)]
		for s := range seriesPerMetric {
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
			rec := pipeline.SeriesRecord{
				Labels:         labels,
				SampleCount:    1,
				MinTimestampMs: tsMs,
				MaxTimestampMs: tsMs,
				HasTimestamp:   true,
				HasNonStale:    true,
			}
			if s == 0 {
				rec.Metadata = &pipeline.MetricMetadata{
					FamilyName: mName,
					Type:       pipeline.MetricTypeCounter,
				}
			}
			batchSeries = append(batchSeries, rec)
			if len(batchSeries) == batchSize {
				flush()
			}
		}
	}
	flush()
	return cat
}

func selectiveDMLRuleSet() rules.RuleSet {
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
		},
	}
}

func broadDMLRuleSet() rules.RuleSet {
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
				ID:        "r-drop-pod-on-svc",
				Kind:      rules.KindDropMetricLabel,
				Enabled:   true,
				Metric:    "svc_metric_",
				MatchType: rules.MatchPrefix,
				Label:     "pod",
			},
		},
	}
}

// TestAdaptiveMetrics1M is the #142 1M Adaptive Metrics drop_metric_label
// latency gate: 20 passes at 1,000,000 series with GOMAXPROCS=4 for both a
// selective exact drop_metric_label rule (p95 < 50 ms) and a broad prefix
// drop_metric_label rule matching 900,000 series (p95 < 250 ms), plus a
// byte-identical check against a serial VisitSeries pass on the same 1M
// catalogue.
func TestAdaptiveMetrics1M(t *testing.T) {
	prev := runtime.GOMAXPROCS(emit1MGOMAXPROCS)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	cat := buildEmit1MCatalogue(t, now, emit1MSeriesCount)
	defer cat.Close()

	summary := cat.Summary(now)
	if summary.CapturedSeries != emit1MSeriesCount || summary.CapReached {
		t.Fatalf("CapturedSeries = %d (cap reached %v, reason %q), want %d and no cap",
			summary.CapturedSeries, summary.CapReached, summary.CapReason, emit1MSeriesCount)
	}

	cases := []struct {
		name      string
		rs        rules.RuleSet
		maxP95    time.Duration
		wantRules int
	}{
		{
			name:      "selective_drop_metric_label",
			rs:        selectiveDMLRuleSet(),
			maxP95:    emit1MMaxP95Selective,
			wantRules: 2,
		},
		{
			name:      "broad_drop_metric_label",
			rs:        broadDMLRuleSet(),
			maxP95:    emit1MMaxP95Broad,
			wantRules: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			durations := make([]time.Duration, emit1MRuns)
			var (
				lastRules []emit.AggregationRule
				lastRep   emit.ExpressibilityReport
				lastProj  emit.AMProjection
			)
			for i := range emit1MRuns {
				start := time.Now()
				gotRules, rep, proj := emit.EmitAdaptiveMetrics(tc.rs, cat, config.DefaultIncludedDPM, now)
				durations[i] = time.Since(start)
				lastRules = gotRules
				lastRep = rep
				lastProj = proj
			}
			if len(lastRules) != tc.wantRules {
				t.Fatalf("emitted rules = %d, want %d", len(lastRules), tc.wantRules)
			}
			if lastProj.ProjectedSeries <= 0 || lastProj.ProjectedSeries >= emit1MSeriesCount {
				t.Fatalf("ProjectedSeries = %d, want in (0, %d)", lastProj.ProjectedSeries, emit1MSeriesCount)
			}

			// Verify byte-identical output against single-goroutine VisitSeries on the 1M catalogue.
			serRules, serRep, serProj := emit.EmitAdaptiveMetrics(tc.rs, serialOnlyCatalogueReader{cat}, config.DefaultIncludedDPM, now)
			gotJSON, err := json.Marshal(struct {
				Rules          []emit.AggregationRule    `json:"rules"`
				Expressibility emit.ExpressibilityReport `json:"expressibility"`
				Projection     emit.AMProjection         `json:"projection"`
			}{lastRules, lastRep, lastProj})
			if err != nil {
				t.Fatalf("marshal parallel output: %v", err)
			}
			wantJSON, err := json.Marshal(struct {
				Rules          []emit.AggregationRule    `json:"rules"`
				Expressibility emit.ExpressibilityReport `json:"expressibility"`
				Projection     emit.AMProjection         `json:"projection"`
			}{serRules, serRep, serProj})
			if err != nil {
				t.Fatalf("marshal serial output: %v", err)
			}
			if string(gotJSON) != string(wantJSON) {
				t.Fatalf("1M parallel output differs from serial:\ngot:  %s\nwant: %s", gotJSON, wantJSON)
			}

			slices.SortFunc(durations, cmp.Compare)
			p50 := durations[len(durations)/2]
			p95 := durations[int(math.Ceil(0.95*float64(len(durations))))-1]
			maxDur := durations[len(durations)-1]
			t.Logf("1M EmitAdaptiveMetrics %s (%d runs, GOMAXPROCS=%d, NumCPU=%d, %s/%s): p50=%v p95=%v max=%v (projected_series=%d)",
				tc.name, emit1MRuns, runtime.GOMAXPROCS(0), runtime.NumCPU(), runtime.GOOS, runtime.GOARCH,
				p50, p95, maxDur, lastProj.ProjectedSeries)
			if p95 >= tc.maxP95 {
				t.Fatalf("1M EmitAdaptiveMetrics %s p95 = %v, want < %v", tc.name, p95, tc.maxP95)
			}
		})
	}
}

func BenchmarkEmitAdaptiveMetrics1M(b *testing.B) {
	prev := runtime.GOMAXPROCS(emit1MGOMAXPROCS)
	b.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	cat := buildEmit1MCatalogue(b, now, emit1MSeriesCount)
	defer cat.Close()

	for _, tc := range []struct {
		name string
		rs   rules.RuleSet
	}{
		{"selective", selectiveDMLRuleSet()},
		{"broad", broadDMLRuleSet()},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				gotRules, _, proj := emit.EmitAdaptiveMetrics(tc.rs, cat, config.DefaultIncludedDPM, now)
				if len(gotRules) != 2 || proj.ProjectedSeries == 0 {
					b.Fatalf("unexpected result: rules=%d proj=%+v", len(gotRules), proj)
				}
			}
		})
	}
}
