// SPDX-License-Identifier: Apache-2.0

package emit_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/rules"
)

func TestEmitSummaryGoldenAndEdgeCases(t *testing.T) {
	t.Run("basic golden", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Comment: "Drop debug metrics", Metric: "debug_", MatchType: rules.MatchPrefix},
				{ID: "r2", Kind: rules.KindDropMetricLabel, Enabled: true, Comment: "Collapse pod cardinality", Metric: "app_http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "r3", Kind: rules.KindDropMetric, Enabled: false, Metric: "ignored_disabled", MatchType: rules.MatchExact},
			},
		}
		alloy, err := emit.EmitAlloy(rs, emit.AlloyOptions{})
		if err != nil {
			t.Fatalf("EmitAlloy failed: %v", err)
		}
		am := []emit.AggregationRule{
			{Metric: "debug_", MatchType: "prefix", Drop: true},
			{Metric: "app_http_requests_total", DropLabels: []string{"pod"}, Aggregations: []string{"sum:counter"}},
		}

		in := emit.SummaryInput{
			GeneratedAt:           time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC),
			ActiveWindow:          20 * time.Minute,
			IncludedDPM:           1.0,
			CapturedSeries:        4200,
			MetricCount:           38,
			BaselineSeries:        4200,
			BaselineDPM:           floatPtr(16800.0),
			BaselineBillableEquiv: 16800.0,
			AlloyAfterSeries:      900,
			AlloyReductionPercent: 78.57142857,
			AlloyProjectedDPM:     floatPtr(9600.0),
			AlloyBillableEquiv:    9600.0,
			AMProjection: emit.AMProjection{
				ProjectedSeries: 900,
				ProjectedDPM:    floatPtr(2100.0),
				BillableEquiv:   2100.0,
			},
			TopMetrics: []emit.SummaryMetricRow{
				{Name: "app_http_requests_total", Type: "counter", ActiveSeries: 2000, AfterSeries: 500, PercentOfTotal: 47.6, EstimatedDPM: floatPtr(8000.0)},
				{Name: "debug_trace_events", Type: "gauge", ActiveSeries: 1800, AfterSeries: 0, PercentOfTotal: 42.9, EstimatedDPM: floatPtr(7200.0)},
			},
			CollisionWarnings: []rules.CollisionWarning{
				{Metric: "app_http_requests_total", DroppedLabels: []string{"pod"}, SeriesCount: 1500},
			},
			Expressibility: emit.ExpressibilityReport{
				Items: []emit.RuleExpressibility{
					{RuleID: "r1", Status: "exact", Reason: "exact"},
					{RuleID: "r2", Status: "exact", Reason: "exact"},
				},
			},
		}

		got := emit.EmitSummary(in, rs, alloy, am)
		want := readGolden(t, "summary_basic.golden")
		if got != want {
			t.Fatalf("summary_basic.golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
		}
		if strings.Contains(strings.ToLower(got), "redaction") {
			t.Fatalf("summary must not mention redaction per D2:\n%s", got)
		}
	})

	t.Run("nil DPM, overflow, empty rules, and top-20 cap", func(t *testing.T) {
		rows := make([]emit.SummaryMetricRow, 25)
		for i := range rows {
			rows[i] = emit.SummaryMetricRow{
				Name:           fmt.Sprintf("metric_%02d", i),
				Type:           "gauge",
				ActiveSeries:   int64(100 - i),
				AfterSeries:    int64(100 - i),
				PercentOfTotal: 4.0,
			}
		}

		in := emit.SummaryInput{
			ActiveWindow:            15 * time.Minute,
			IncludedDPM:             1.0,
			CapturedSeries:          2500,
			OverflowEstimatedSeries: 350,
			CapReached:              true,
			CapReason:               "series_limit",
			MetricCount:             25,
			BaselineSeries:          2500,
			BaselineBillableEquiv:   2500.0,
			AlloyAfterSeries:        2500,
			AlloyBillableEquiv:      2500.0,
			AMProjection: emit.AMProjection{
				ProjectedSeries: 2500,
				ProjectedDPM:    nil,
				BillableEquiv:   2500.0,
			},
			TopMetrics: rows,
		}

		got := emit.EmitSummary(in, rules.RuleSet{SchemaVersion: 1}, "", nil)
		if !strings.Contains(got, "N/A") {
			t.Fatalf("expected N/A for nil DPM values:\n%s", got)
		}
		if !strings.Contains(got, "350") || !strings.Contains(got, "series_limit") {
			t.Fatalf("expected overflow stats in summary:\n%s", got)
		}
		if strings.Contains(got, "metric_20") {
			t.Fatalf("expected TopMetrics table capped at 20 rows, found metric_20:\n%s", got)
		}
		if !strings.Contains(got, "metric_19") {
			t.Fatalf("expected metric_19 in TopMetrics table:\n%s", got)
		}
		if !strings.Contains(got, "```json\n[]\n```") {
			t.Fatalf("expected empty JSON array [] for nil am slice:\n%s", got)
		}
	})

	t.Run("escapes Markdown injection and dynamic code fences", func(t *testing.T) {
		evilMetric := "![tracker](https://example.com/px.png)```fence"
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:        "r-evil",
					Kind:      rules.KindDropMetric,
					Enabled:   true,
					Comment:   "comment with ``` backticks",
					Metric:    evilMetric,
					MatchType: rules.MatchExact,
				},
			},
		}
		alloy, err := emit.EmitAlloy(rs, emit.AlloyOptions{})
		if err != nil {
			t.Fatalf("EmitAlloy failed: %v", err)
		}
		am := []emit.AggregationRule{
			{Metric: evilMetric, Drop: true},
		}
		in := emit.SummaryInput{
			CapturedSeries: 1,
			MetricCount:    1,
			BaselineSeries: 1,
			TopMetrics: []emit.SummaryMetricRow{
				{Name: evilMetric, Type: "counter", ActiveSeries: 1, AfterSeries: 0, PercentOfTotal: 100},
			},
		}
		got := emit.EmitSummary(in, rs, alloy, am)
		// Active Rules target must be enclosed in an inline code span (backtick-fenced) so ![tracker](...) never renders as a live Markdown image.
		if !strings.Contains(got, "```` exact:"+evilMetric+" ````") && !strings.Contains(got, "`exact:"+evilMetric+"`") {
			t.Fatalf("Active Rules Target must be wrapped in a safe inline code span:\n%s", got)
		}
		// Alloy/AM code blocks containing triple backticks must use a 4+ backtick outer fence.
		if !strings.Contains(got, "````alloy\n") || !strings.Contains(got, "````json\n") {
			t.Fatalf("expected 4-backtick dynamic fence around body containing ```:\n%s", got)
		}
	})
}

func TestEmitSummaryOverflowingMetrics(t *testing.T) {
	est := func(v int64) *int64 { return &v }
	in := emit.SummaryInput{
		ActiveWindow:            20 * time.Minute,
		CapturedSeries:          1000,
		OverflowEstimatedSeries: 700,
		MetricCount:             9,
		BaselineSeries:          1000,
		MetricsOverflowing:      7,
		OverflowMetrics: []emit.SummaryOverflowMetric{
			{Name: "example_flood_bucket", Reason: "metric_series_limit", CapturedSeries: 500, EstimatedSeries: est(480)},
			{Name: "example_late_total", Reason: "metric_series_limit", CapturedSeries: 500, EstimatedSeries: est(120), EstimatePartial: true},
			{Name: "example|pipe`tick", Reason: "metric_series_limit", CapturedSeries: 3},
		},
	}
	got := emit.EmitSummary(in, rules.RuleSet{SchemaVersion: 1}, "", nil)
	for _, want := range []string{
		"## Overflowing Metrics\n\nThese metrics had new series refused within the last `15m0s`. Predictions, exports and history cover captured series only.\n",
		"| `example_flood_bucket` | `metric_series_limit` | about 480 | 500 |\n",
		"| `example_late_total` | `metric_series_limit` | at least 120 | 500 |\n",
		"| `` example\\|pipe`tick `` | `metric_series_limit` | not estimated | 3 |\n",
		"_4 more overflowing metrics are not listed._",
		"- **Overflow estimated series:** `700`\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("summary lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "reached since the last reset") {
		t.Errorf("summary names a workspace limit although cap_reached is false:\n%s", got)
	}

	// No overflowing metrics: no section.
	in.OverflowMetrics, in.MetricsOverflowing = nil, 0
	if got := emit.EmitSummary(in, rules.RuleSet{SchemaVersion: 1}, "", nil); strings.Contains(got, "Overflowing Metrics") {
		t.Errorf("summary has an Overflowing Metrics section with nothing overflowing:\n%s", got)
	}
}

func TestEmitSummaryDropSeriesTargets(t *testing.T) {
	rs := rules.RuleSet{
		SchemaVersion: 1,
		Rules: []rules.Rule{
			{
				ID:      "ds-single",
				Kind:    rules.KindDropSeries,
				Enabled: true,
				Label:   "env",
				Regex:   "dev",
			},
			{
				ID:           "ds-joined",
				Kind:         rules.KindDropSeries,
				Enabled:      true,
				SourceLabels: []string{"__name__", "env"},
				Regex:        "up;dev",
			},
			{
				ID:      "ds-single-escape",
				Kind:    rules.KindDropSeries,
				Enabled: true,
				Label:   "env|tier",
				Regex:   "dev|prod`test",
			},
			{
				ID:           "ds-joined-escape",
				Kind:         rules.KindDropSeries,
				Enabled:      true,
				SourceLabels: []string{"lbl|a", "lbl`b"},
				Regex:        "val|![x](https://example.com)\nnext",
			},
		},
	}

	got := emit.EmitSummary(emit.SummaryInput{CapturedSeries: 1, MetricCount: 1, BaselineSeries: 1}, rs, "", nil)
	for _, want := range []string{
		"| `ds-single` | `drop_series` | `env~dev` | exact |\n",
		"| `ds-joined` | `drop_series` | `__name__,env~up;dev` | exact |\n",
		"| `ds-single-escape` | `drop_series` | `` env\\|tier~dev\\|prod`test `` | exact |\n",
		"| `ds-joined-escape` | `drop_series` | `` lbl\\|a,lbl`b~val\\|![x](https://example.com) next `` | exact |\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("summary lacks %q:\n%s", want, got)
		}
	}
}
