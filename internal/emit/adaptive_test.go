// SPDX-License-Identifier: Apache-2.0

package emit_test

import (
	"encoding/json"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

type fakeSeries struct {
	metricID   uint32
	metricName string
	labels     []pipeline.LabelPair
}

type fakeMetric struct {
	metricID     uint32
	name         string
	mtype        pipeline.MetricType
	activeSeries int64
	estimatedDPM *float64
}

type fakeCatalogue struct {
	series          []fakeSeries
	metrics         []fakeMetric
	total           int64
	estDPM          *float64
	visitSeriesHits int
}

func floatPtr(v float64) *float64 { return &v }

func (f *fakeCatalogue) Generation() uint64 { return 1 }

func (f *fakeCatalogue) IngestDPM(_ time.Time) (int64, *float64) {
	if f.total > 0 || f.estDPM != nil {
		return f.total, f.estDPM
	}
	var sumSeries int64
	var sumDPM float64
	hasDPM := false
	for _, m := range f.metrics {
		sumSeries += m.activeSeries
		if m.estimatedDPM != nil {
			hasDPM = true
			sumDPM += *m.estimatedDPM
		}
	}
	if !hasDPM {
		return sumSeries, nil
	}
	return sumSeries, &sumDPM
}

func (f *fakeCatalogue) VisitSeries(fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	f.visitSeriesHits++
	for _, s := range f.series {
		if !fn(s.metricID, s.metricName, s.labels, nil) {
			return
		}
	}
}

func (f *fakeCatalogue) VisitMetrics(_ time.Time, fn func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool) {
	for _, m := range f.metrics {
		if !fn(m.metricID, m.name, m.mtype, m.activeSeries, m.estimatedDPM) {
			return
		}
	}
}

func buildFakeCatalogue(specs []struct {
	name   string
	mtype  pipeline.MetricType
	series [][]pipeline.LabelPair
	dpm    *float64
}) *fakeCatalogue {
	cat := &fakeCatalogue{}
	for idx, sp := range specs {
		mid := uint32(idx + 1)
		for _, lbls := range sp.series {
			full := append([]pipeline.LabelPair{{Name: "__name__", Value: sp.name}}, lbls...)
			cat.series = append(cat.series, fakeSeries{
				metricID:   mid,
				metricName: sp.name,
				labels:     full,
			})
		}
		cat.metrics = append(cat.metrics, fakeMetric{
			metricID:     mid,
			name:         sp.name,
			mtype:        sp.mtype,
			activeSeries: int64(len(sp.series)),
			estimatedDPM: sp.dpm,
		})
	}
	return cat
}

func TestEmitAdaptiveMetricsGoldenAndCostShape(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)

	// Model the docs/design.md Section 7 example proportions at compact scale:
	// - app_http_requests_total (counter): 8 series across 2 pods x 2 routes x 2 methods -> drop pod => 4 groups, 32 DPM
	// - debug_trace_events (gauge): 4 series -> drop: true => 0 series, 0 DPM
	// - worker_queue_depth (gauge): 2 series unchanged => 2 series, 8 DPM
	var httpSeries [][]pipeline.LabelPair
	for _, method := range []string{"GET", "POST"} {
		for _, route := range []string{"/a", "/b"} {
			for _, pod := range []string{"p1", "p2"} {
				httpSeries = append(httpSeries, []pipeline.LabelPair{
					{Name: "method", Value: method},
					{Name: "pod", Value: pod},
					{Name: "route", Value: route},
				})
			}
		}
	}

	cat := buildFakeCatalogue([]struct {
		name   string
		mtype  pipeline.MetricType
		series [][]pipeline.LabelPair
		dpm    *float64
	}{
		{name: "app_http_requests_total", mtype: pipeline.MetricTypeCounter, series: httpSeries, dpm: floatPtr(32.0)},
		{
			name:  "debug_trace_events",
			mtype: pipeline.MetricTypeGauge,
			series: [][]pipeline.LabelPair{
				{{Name: "pod", Value: "p1"}},
				{{Name: "pod", Value: "p2"}},
				{{Name: "pod", Value: "p3"}},
				{{Name: "pod", Value: "p4"}},
			},
			dpm: floatPtr(16.0),
		},
		{
			name:  "worker_queue_depth",
			mtype: pipeline.MetricTypeGauge,
			series: [][]pipeline.LabelPair{
				{{Name: "queue", Value: "main"}},
				{{Name: "queue", Value: "dlq"}},
			},
			dpm: floatPtr(8.0),
		},
	})

	rs := rules.RuleSet{
		SchemaVersion: 1,
		Rules: []rules.Rule{
			{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_", MatchType: rules.MatchPrefix},
			{ID: "r2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
			{ID: "r3", Kind: rules.KindDropMetric, Enabled: false, Metric: "worker_queue_depth", MatchType: rules.MatchExact},
		},
	}

	gotRules, report, proj := emit.EmitAdaptiveMetrics(rs, cat, 1.0, now)

	payload := struct {
		Rules          []emit.AggregationRule    `json:"rules"`
		Expressibility emit.ExpressibilityReport `json:"expressibility"`
		Projection     emit.AMProjection         `json:"projection"`
	}{
		Rules:          gotRules,
		Expressibility: report,
		Projection:     proj,
	}
	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		t.Fatalf("marshal adaptive payload: %v", err)
	}
	got := string(raw) + "\n"
	want := readGolden(t, "adaptive_basic.golden")
	if got != want {
		t.Fatalf("adaptive_basic.golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
}

func TestEmitAdaptiveMetricsMergingAndShadowing(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	cat := buildFakeCatalogue([]struct {
		name   string
		mtype  pipeline.MetricType
		series [][]pipeline.LabelPair
		dpm    *float64
	}{
		{
			name:  "http_requests_total",
			mtype: pipeline.MetricTypeCounter,
			series: [][]pipeline.LabelPair{
				{{Name: "instance", Value: "i1"}, {Name: "pod", Value: "p1"}, {Name: "zone", Value: "a"}},
				{{Name: "instance", Value: "i2"}, {Name: "pod", Value: "p2"}, {Name: "zone", Value: "a"}},
			},
			dpm: floatPtr(10.0),
		},
		{
			name:  "dropped_metric",
			mtype: pipeline.MetricTypeGauge,
			series: [][]pipeline.LabelPair{
				{{Name: "pod", Value: "p1"}},
			},
			dpm: floatPtr(5.0),
		},
	})

	rs := rules.RuleSet{
		SchemaVersion: 1,
		Rules: []rules.Rule{
			{ID: "dml-pod", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
			{ID: "dml-inst-dup", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "http_requests_total", MatchType: rules.MatchExact, Label: "instance"},
			{ID: "dml-pod-dup", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
			{ID: "dm-drop", Kind: rules.KindDropMetric, Enabled: true, Metric: "dropped_metric", MatchType: rules.MatchExact},
			{ID: "dml-shadowed", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "dropped_metric", MatchType: rules.MatchExact, Label: "pod"},
		},
	}

	gotRules, report, proj := emit.EmitAdaptiveMetrics(rs, cat, 1.0, now)
	if len(gotRules) != 2 {
		t.Fatalf("expected 2 merged rules, got %d: %+v", len(gotRules), gotRules)
	}

	if gotRules[0].Metric != "http_requests_total" || gotRules[0].MatchType != "" {
		t.Fatalf("unexpected first rule: %+v", gotRules[0])
	}
	if !slices.Equal(gotRules[0].DropLabels, []string{"instance", "pod"}) {
		t.Fatalf("expected sorted deduplicated drop_labels [instance pod], got %v", gotRules[0].DropLabels)
	}
	if !slices.Equal(gotRules[0].Aggregations, []string{"sum:counter"}) {
		t.Fatalf("expected counter default sum:counter, got %v", gotRules[0].Aggregations)
	}
	if gotRules[1].Metric != "dropped_metric" || !gotRules[1].Drop {
		t.Fatalf("expected drop: true rule for dropped_metric, got %+v", gotRules[1])
	}

	// Verify shadowed rule is flagged as warning in ExpressibilityReport.
	byID := map[string]emit.RuleExpressibility{}
	for _, item := range report.Items {
		byID[item.RuleID] = item
	}
	if byID["dml-shadowed"].Status != "warning" {
		t.Fatalf("expected shadowed rule status=warning, got %+v", byID["dml-shadowed"])
	}
	if byID["dml-pod"].Status != "exact" || byID["dm-drop"].Status != "exact" {
		t.Fatalf("expected non-shadowed rules exact, got %+v", byID)
	}

	// http_requests_total collapsed to 1 group (zone=a) * 1 agg = 1 series, 1.0 DPM.
	// dropped_metric = 0 series, 0 DPM.
	if proj.ProjectedSeries != 1 || proj.ProjectedDPM == nil || *proj.ProjectedDPM != 1.0 {
		t.Fatalf("unexpected projection: %+v", proj)
	}
}

func TestEmitAdaptiveMetricsReplaceTargetOrder(t *testing.T) {
	for _, tc := range []struct {
		target, status, reason string
	}{
		{"cost$$center", "exact", "exact"},
		{"tier$$$$1", "exact", "exact"},
		{"$1", "warning", "order_dependent"},
		{"cost$$$1", "warning", "order_dependent"},
		{"cost$", "warning", "order_dependent"},
		{"__name__", "warning", "order_dependent"},
	} {
		t.Run(tc.target, func(t *testing.T) {
			rs := rules.RuleSet{SchemaVersion: 1, Rules: []rules.Rule{
				{ID: "replace", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, TargetLabel: tc.target, Regex: "(.*)"},
				{ID: "drop", Kind: rules.KindDropMetric, Enabled: true, Metric: "sample_total", MatchType: rules.MatchExact},
			}}
			_, report, _ := emit.EmitAdaptiveMetrics(rs, nil, 1, time.Time{})
			if got := report.Items[1]; got.RuleID != "drop" || got.Status != tc.status || got.Reason != tc.reason {
				t.Fatalf("want drop status %q reason %q, got %+v", tc.status, tc.reason, got)
			}
		})
	}
}

func TestEmitAdaptiveMetricsOrderOverlapAndAllTypes(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)

	t.Run("order_dependent and specificity_overlap warnings", func(t *testing.T) {
		cat := buildFakeCatalogue([]struct {
			name   string
			mtype  pipeline.MetricType
			series [][]pipeline.LabelPair
			dpm    *float64
		}{
			{
				name:  "app_requests_total",
				mtype: pipeline.MetricTypeCounter,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}, {Name: "zone", Value: "z1"}},
					{{Name: "pod", Value: "p2"}, {Name: "zone", Value: "z1"}},
				},
				dpm: floatPtr(12.0),
			},
		})

		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "keep-1", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"app_requests_total"}},
				{ID: "exact-dml", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_requests_total", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "prefix-drop", Kind: rules.KindDropMetric, Enabled: true, Metric: "app_", MatchType: rules.MatchPrefix},
			},
		}

		gotRules, report, proj := emit.EmitAdaptiveMetrics(rs, cat, 1.0, now)
		if len(gotRules) != 2 {
			t.Fatalf("expected 2 emitted AM rules, got %d", len(gotRules))
		}
		byID := map[string]emit.RuleExpressibility{}
		for _, item := range report.Items {
			byID[item.RuleID] = item
		}
		if byID["keep-1"].Status != "unsupported" {
			t.Fatalf("expected keep-1 unsupported, got %+v", byID["keep-1"])
		}
		if byID["exact-dml"].Status != "warning" ||
			!strings.Contains(byID["exact-dml"].Reason, "order_dependent") ||
			!strings.Contains(byID["exact-dml"].Reason, "specificity_overlap") {
			t.Fatalf("expected exact-dml order_dependent+specificity_overlap warnings, got %+v", byID["exact-dml"])
		}
		if byID["prefix-drop"].Status != "warning" ||
			!strings.Contains(byID["prefix-drop"].Reason, "order_dependent") ||
			!strings.Contains(byID["prefix-drop"].Reason, "specificity_overlap") {
			t.Fatalf("expected prefix-drop order_dependent+specificity_overlap warnings, got %+v", byID["prefix-drop"])
		}

		// Specificity precedence: exact-dml wins over prefix-drop for app_requests_total!
		// 2 series collapse on pod -> 1 group * 1 agg = 1 series, 1.0 DPM.
		if proj.ProjectedSeries != 1 || proj.ProjectedDPM == nil || *proj.ProjectedDPM != 1.0 {
			t.Fatalf("expected exact rule precedence projection (1 series, 1.0 DPM), got %+v", proj)
		}
	})

	t.Run("metric type defaults, le warning, summary quantile vs sum/count, and nil DPM", func(t *testing.T) {
		cat := buildFakeCatalogue([]struct {
			name   string
			mtype  pipeline.MetricType
			series [][]pipeline.LabelPair
			dpm    *float64
		}{
			{
				name:  "my_gauge",
				mtype: pipeline.MetricTypeGauge,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}},
					{{Name: "pod", Value: "p2"}},
				},
			},
			{
				name:  "my_hist_bucket",
				mtype: pipeline.MetricTypeHistogram,
				series: [][]pipeline.LabelPair{
					{{Name: "le", Value: "0.1"}, {Name: "pod", Value: "p1"}},
					{{Name: "le", Value: "+Inf"}, {Name: "pod", Value: "p1"}},
				},
			},
			{
				name:  "my_ghist",
				mtype: pipeline.MetricTypeGaugeHistogram,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}},
				},
			},
			{
				name:  "my_summary_sum",
				mtype: pipeline.MetricTypeSummary,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}},
					{{Name: "pod", Value: "p2"}},
				},
			},
			{
				name:  "my_summary",
				mtype: pipeline.MetricTypeSummary,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}, {Name: "quantile", Value: "0.9"}},
				},
			},
			{
				name:  "build_info",
				mtype: pipeline.MetricTypeInfo,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}},
				},
			},
			{
				name:  "feature_flag",
				mtype: pipeline.MetricTypeStateset,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}},
				},
			},
		})

		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "g", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "my_gauge", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "h", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "my_hist_bucket", MatchType: rules.MatchExact, Label: "le"},
				{ID: "gh", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "my_ghist", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "ssum", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "my_summary_sum", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "sq", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "my_summary", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "inf", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "build_info", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "st", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "feature_flag", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "re-drop", Kind: rules.KindDropMetric, Enabled: true, Metric: ".*_tmp", MatchType: rules.MatchRegex},
				{ID: "dl", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
				{ID: "kl", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|pod"},
				{ID: "ds", Kind: rules.KindDropSeries, Enabled: true, Label: "pod", Regex: "p1"},
				{ID: "ks", Kind: rules.KindKeepSeries, Enabled: true, Label: "pod", Regex: "p.*"},
				{ID: "rep", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"pod"}, Regex: "(.*)", TargetLabel: "node"},
			},
		}

		gotRules, report, proj := emit.EmitAdaptiveMetrics(rs, cat, 1.0, now)

		// Expect 4 emitted rules: g (["sum","count"]), h (["sum:counter"]), gh (["sum"]), ssum (["sum:counter"]).
		if len(gotRules) != 4 {
			t.Fatalf("expected 4 emitted rules, got %d: %+v", len(gotRules), gotRules)
		}
		ruleByMetric := map[string]emit.AggregationRule{}
		for _, r := range gotRules {
			ruleByMetric[r.Metric] = r
		}
		if !slices.Equal(ruleByMetric["my_gauge"].Aggregations, []string{"sum", "count"}) {
			t.Fatalf("gauge aggs = %v", ruleByMetric["my_gauge"].Aggregations)
		}
		if !slices.Equal(ruleByMetric["my_hist_bucket"].Aggregations, []string{"sum:counter"}) {
			t.Fatalf("hist aggs = %v", ruleByMetric["my_hist_bucket"].Aggregations)
		}
		if !slices.Equal(ruleByMetric["my_ghist"].Aggregations, []string{"sum"}) {
			t.Fatalf("ghist aggs = %v", ruleByMetric["my_ghist"].Aggregations)
		}
		if !slices.Equal(ruleByMetric["my_summary_sum"].Aggregations, []string{"sum:counter"}) {
			t.Fatalf("summary _sum aggs = %v", ruleByMetric["my_summary_sum"].Aggregations)
		}

		byID := map[string]emit.RuleExpressibility{}
		for _, item := range report.Items {
			byID[item.RuleID] = item
		}
		if byID["h"].Status != "warning" {
			t.Fatalf("expected le drop on histogram to warn, got %+v", byID["h"])
		}
		for _, id := range []string{"sq", "inf", "st"} {
			if byID[id].Status != "needs_aggregation_choice" {
				t.Fatalf("expected %s needs_aggregation_choice, got %+v", id, byID[id])
			}
		}
		for _, id := range []string{"re-drop", "dl", "kl", "ds", "ks", "rep"} {
			if byID[id].Status != "unsupported" {
				t.Fatalf("expected %s unsupported, got %+v", id, byID[id])
			}
		}

		// Series math with nil baseline DPM:
		// my_gauge: 1 group * 2 aggs = 2
		// my_hist_bucket: 1 group * 1 agg = 1
		// my_ghist: 1 group * 1 agg = 1
		// my_summary_sum: 1 group * 1 agg = 1
		// my_summary (needs_aggregation_choice, unchanged): 1
		// build_info (unchanged): 1
		// feature_flag (unchanged): 1
		// Total = 8 series, ProjectedDPM == nil, BillableEquiv == 8.0
		if proj.ProjectedSeries != 8 || proj.ProjectedDPM != nil || proj.BillableEquiv != 8.0 {
			t.Fatalf("unexpected nil-DPM projection: %+v", proj)
		}
	})

	t.Run("explicit aggregations override summary quantile and mixed types", func(t *testing.T) {
		cat := buildFakeCatalogue([]struct {
			name   string
			mtype  pipeline.MetricType
			series [][]pipeline.LabelPair
			dpm    *float64
		}{
			{
				name:  "mix_counter",
				mtype: pipeline.MetricTypeCounter,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}},
				},
				dpm: floatPtr(2.0),
			},
			{
				name:  "mix_gauge",
				mtype: pipeline.MetricTypeGauge,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}},
				},
				dpm: floatPtr(2.0),
			},
		})

		rsMixedNoAgg := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "mix-1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "mix_", MatchType: rules.MatchPrefix, Label: "pod"},
			},
		}
		gotRules, report, _ := emit.EmitAdaptiveMetrics(rsMixedNoAgg, cat, 1.0, now)
		if len(gotRules) != 0 || len(report.Items) != 1 || report.Items[0].Status != "needs_aggregation_choice" {
			t.Fatalf("expected mixed prefix without explicit aggs to need choice, got rules=%+v report=%+v", gotRules, report)
		}

		rsMixedExplicit := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "mix-2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "mix_", MatchType: rules.MatchPrefix, Label: "pod", Aggregations: []string{"sum", "max"}},
			},
		}
		gotRules, report, proj := emit.EmitAdaptiveMetrics(rsMixedExplicit, cat, 0.5, now)
		if len(gotRules) != 1 || !slices.Equal(gotRules[0].Aggregations, []string{"sum", "max"}) {
			t.Fatalf("expected explicit aggregations emitted, got %+v", gotRules)
		}
		if report.Items[0].Status != "exact" {
			t.Fatalf("expected exact status with explicit aggs, got %+v", report.Items[0])
		}
		// 2 metrics * (1 group * 2 aggs) = 4 series, 4.0 DPM, includedDPM=0.5 => billable=max(4, 4/0.5)=8
		if proj.ProjectedSeries != 4 || proj.ProjectedDPM == nil || *proj.ProjectedDPM != 4.0 || math.Abs(proj.BillableEquiv-8.0) > 1e-9 {
			t.Fatalf("unexpected projection with includedDPM=0.5: %+v", proj)
		}
	})

	t.Run("empty ruleset returns non-nil empty slices", func(t *testing.T) {
		gotRules, report, proj := emit.EmitAdaptiveMetrics(rules.RuleSet{SchemaVersion: 1}, nil, 1.0, now)
		if gotRules == nil || len(gotRules) != 0 {
			t.Fatalf("expected non-nil empty rules slice, got %#v", gotRules)
		}
		if report.Items == nil || len(report.Items) != 0 {
			t.Fatalf("expected non-nil empty expressibility items, got %#v", report.Items)
		}
		if proj.ProjectedSeries != 0 || proj.ProjectedDPM != nil || proj.BillableEquiv != 0 {
			t.Fatalf("unexpected empty projection: %+v", proj)
		}
	})

	t.Run("specificity_overlap without prior order hazard has clean reason without exact prefix", func(t *testing.T) {
		cat := buildFakeCatalogue([]struct {
			name   string
			mtype  pipeline.MetricType
			series [][]pipeline.LabelPair
			dpm    *float64
		}{
			{
				name:  "app_requests_total",
				mtype: pipeline.MetricTypeCounter,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}},
					{{Name: "pod", Value: "p2"}},
				},
				dpm: floatPtr(4.0),
			},
		})
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "exact-dml", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_requests_total", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "prefix-drop", Kind: rules.KindDropMetric, Enabled: true, Metric: "app_", MatchType: rules.MatchPrefix},
			},
		}
		_, report, _ := emit.EmitAdaptiveMetrics(rs, cat, 1.0, now)
		if len(report.Items) != 2 {
			t.Fatalf("expected 2 items, got %+v", report.Items)
		}
		for _, item := range report.Items {
			if item.Status != "warning" || item.Reason != "specificity_overlap" {
				t.Fatalf("rule %s: got status=%q reason=%q, want warning/specificity_overlap", item.RuleID, item.Status, item.Reason)
			}
		}
	})

	t.Run("skips VisitSeries when no enabled unshadowed drop_metric_label rules exist", func(t *testing.T) {
		cat := buildFakeCatalogue([]struct {
			name   string
			mtype  pipeline.MetricType
			series [][]pipeline.LabelPair
			dpm    *float64
		}{
			{
				name:   "up",
				mtype:  pipeline.MetricTypeGauge,
				series: [][]pipeline.LabelPair{{{Name: "job", Value: "a"}}},
				dpm:    floatPtr(2.0),
			},
		})
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "dm", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_", MatchType: rules.MatchPrefix},
			},
		}
		_, _, proj := emit.EmitAdaptiveMetrics(rs, cat, 1.0, now)
		if cat.visitSeriesHits != 0 {
			t.Fatalf("expected VisitSeries to be skipped when no drop_metric_label rules exist, got %d calls", cat.visitSeriesHits)
		}
		if proj.ProjectedSeries != 1 || proj.ProjectedDPM == nil || *proj.ProjectedDPM != 2.0 {
			t.Fatalf("unexpected projection when skipping VisitSeries: %+v", proj)
		}
	})

	t.Run("gauge_histogram warns when dropping le label", func(t *testing.T) {
		cat := buildFakeCatalogue([]struct {
			name   string
			mtype  pipeline.MetricType
			series [][]pipeline.LabelPair
			dpm    *float64
		}{
			{
				name:  "my_ghist_bucket",
				mtype: pipeline.MetricTypeGaugeHistogram,
				series: [][]pipeline.LabelPair{
					{{Name: "le", Value: "0.5"}, {Name: "pod", Value: "p1"}},
				},
			},
		})
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "gh-le", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "my_ghist_bucket", MatchType: rules.MatchExact, Label: "le"},
			},
		}
		_, report, _ := emit.EmitAdaptiveMetrics(rs, cat, 1.0, now)
		if len(report.Items) != 1 || report.Items[0].Status != "warning" || report.Items[0].Reason != "le_dropped_on_histogram" {
			t.Fatalf("expected le_dropped_on_histogram warning on gauge_histogram, got %+v", report.Items)
		}
	})
}

// TestEmitAdaptiveMetricsBaselineSplitsProjection checks that the baseline
// splits the projection from the same snapshot: the unchanged metrics are
// those no emitted rule drops or aggregates, and their DPM plus MatchedDPM is
// the projected DPM.
func TestEmitAdaptiveMetricsBaselineSplitsProjection(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cat := buildFakeCatalogue([]struct {
		name   string
		mtype  pipeline.MetricType
		series [][]pipeline.LabelPair
		dpm    *float64
	}{
		{name: "req_total", mtype: pipeline.MetricTypeCounter, series: [][]pipeline.LabelPair{{{Name: "pod", Value: "a"}}, {{Name: "pod", Value: "b"}}}, dpm: floatPtr(8.0)},
		{name: "debug_total", mtype: pipeline.MetricTypeCounter, series: [][]pipeline.LabelPair{{{Name: "pod", Value: "a"}}}, dpm: floatPtr(3.0)},
		{name: "up", mtype: pipeline.MetricTypeGauge, series: [][]pipeline.LabelPair{{{Name: "job", Value: "a"}}}, dpm: floatPtr(2.0)},
	})
	rs := rules.RuleSet{SchemaVersion: 1, Rules: []rules.Rule{
		{ID: "dml", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "req_total", MatchType: rules.MatchExact, Label: "pod"},
		{ID: "dm", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_total", MatchType: rules.MatchExact},
	}}

	_, _, proj, baseline := emit.EmitAdaptiveMetricsWithBaseline(rs, cat, 1.0, now)
	if proj.ProjectedSeries != 2 || proj.ProjectedDPM == nil || *proj.ProjectedDPM != 3.0 {
		t.Fatalf("projection = %d series, want 2 series and 3 DPM (req_total aggregated to 1, debug_total dropped, up 2 DPM)", proj.ProjectedSeries)
	}
	if len(baseline.UnchangedIDs) != 1 {
		t.Fatalf("unchanged metrics = %v, want only up", baseline.UnchangedIDs)
	}
	if _, ok := baseline.UnchangedIDs[3]; !ok {
		t.Fatalf("unchanged metrics = %v, want up (ID 3)", baseline.UnchangedIDs)
	}
	if baseline.MatchedDPM != 1.0 {
		t.Fatalf("MatchedDPM = %v, want 1 (one aggregated series, debug_total dropped)", baseline.MatchedDPM)
	}
}
