// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

func TestDraftPipelineProjectsFilteredCounter(t *testing.T) {
	ws, h := newTestAPI(t, snapT0.Add(time.Minute))
	for _, region := range []string{"west", "east"} {
		for _, replica := range []string{"a", "b"} {
			seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{
				capturedSeries("traffic_total", pipeline.MetricTypeCounter, "region", region, "replica", replica),
			})
		}
	}

	for _, tc := range []struct {
		name string
		aggs []string
		want int64
	}{
		{"one function", []string{"sum:counter"}, 1},
		{"multiple functions", []string{"sum:counter", "count"}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := pipelineDraft("traffic_total", "replica", tc.aggs)
			req.RuleSet.Rules = []rules.Rule{{ID: "collector", Kind: rules.KindKeepSeries, Enabled: true, Label: "region", Regex: "west"}}
			body := pipelineDraftJSON(t, req)
			preview := draftJSON[draftPreviewResponse](t, draftPost(h, t.Context(), previewPath, body))
			p := preview.Pipeline
			if p == nil || p.PostAggregation == nil || preview.Partial || len(p.WithheldReasons) != 0 {
				t.Fatalf("expected combined projection: %+v", p)
			}
			if p.Observed.Series != 4 || p.Sent.Series != 2 || p.PostAggregation.ProjectedSeries != tc.want {
				t.Errorf("combined series = %d observed, %d sent, %d stored", p.Observed.Series, p.Sent.Series, p.PostAggregation.ProjectedSeries)
			}
			if !draftDPMIs(p.Observed.EstimatedDPM, 16) || !draftDPMIs(p.Sent.EstimatedDPM, 8) || !draftDPMIs(p.PostAggregation.ProjectedDPM, float64(tc.want)) {
				t.Errorf("combined DPM: %+v %+v %+v", p.Observed, p.Sent, p.PostAggregation)
			}
			if len(p.Filters.Rules) != 1 || p.Filters.Rules[0].ID != "collector" || len(p.AggregationRules) != 1 || !slices.Equal(p.AggregationRules[0].DropLabels, []string{"replica"}) || !slices.Equal(p.AggregationRules[0].Aggregations, tc.aggs) {
				t.Errorf("rules of the two stages were not kept separate: %+v", p)
			}

			a := draftJSON[draftEmitResponse](t, draftPost(h, t.Context(), previewPath+"/emit/alloy?preview_id="+preview.PreviewID, body))
			if a.Content == nil || strings.Contains(*a.Content, "replica") || !strings.Contains(*a.Content, "region") {
				t.Errorf("Alloy did not export just the collector filter: %+v", a.Content)
			}
			am := draftJSON[draftEmitResponse](t, draftPost(h, t.Context(), previewPath+"/emit/adaptive-metrics?preview_id="+preview.PreviewID, body))
			if am.Rules == nil || am.Partial || !reflect.DeepEqual(*am.Rules, p.AggregationRules) {
				t.Errorf("Adaptive Metrics export differs from combined preview: %+v", am)
			}
			tf := draftJSON[draftEmitResponse](t, draftPost(h, t.Context(), previewPath+"/emit/terraform?preview_id="+preview.PreviewID, body))
			if tf.Content == nil || !strings.Contains(*tf.Content, "grafana-adaptive-metrics_ruleset on the same segment") || !strings.Contains(*tf.Content, "replica") || strings.Contains(*tf.Content, "region") {
				t.Errorf("Terraform did not preserve the resource warning and aggregation stage: %+v", tf.Content)
			}
		})
	}
}

func TestDraftPipelineCoverageAndSafety(t *testing.T) {
	for _, tc := range []struct {
		name      string
		typ       pipeline.MetricType
		native    bool
		short     bool
		cap       int
		backend   string
		filter    *rules.Rule
		withheld  string
		projected int64
	}{
		{name: "histogram buckets retained", typ: pipeline.MetricTypeHistogram, backend: "replica", short: true, projected: 2},
		{name: "classic bucket label removed", typ: pipeline.MetricTypeHistogram, backend: "le", withheld: "histogram_bucket_label_removed"},
		{name: "native histograms", typ: pipeline.MetricTypeHistogram, native: true, backend: "replica", withheld: "native_histogram_aggregation"},
		{name: "missing type even with explicit aggregation", typ: pipeline.MetricTypeUnknown, backend: "replica", withheld: "ambiguous_metric_type"},
		{name: "capture overflow", typ: pipeline.MetricTypeCounter, cap: 1, backend: "replica", withheld: "capture_truncated"},
		{name: "edge label removal collides", typ: pipeline.MetricTypeCounter, backend: "le", withheld: "collector_identity_collisions",
			filter: &rules.Rule{ID: "collapse-identities", Kind: rules.KindDropLabel, Enabled: true, Regex: "replica"}},
		{name: "metric name changed", typ: pipeline.MetricTypeCounter, backend: "replica", withheld: "collector_renamed_metric",
			filter: &rules.Rule{ID: "rename", Kind: rules.KindReplace, Enabled: true, Regex: ".*", SourceLabels: []string{"__name__"}, TargetLabel: "__name__", Replacement: new("renamed_total")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newSnapEnv(t, snapEnvOpts{maxSeries: tc.cap})
			const metric = "latency_bucket"
			proto := pipeline.ProtocolPRW2
			if tc.short {
				proto = pipeline.ProtocolExposition
			}
			for _, le := range []string{"1", "2"} {
				for _, replica := range []string{"a", "b"} {
					s := capturedSeries(metric, tc.typ, "le", le, "replica", replica)
					if tc.native {
						s.HistogramCount, s.SampleCount = 1, 0
					}
					seedBatch(t, e.ws, proto, snapT0, []pipeline.SeriesRecord{s})
				}
			}
			req := pipelineDraft(metric, tc.backend, []string{"sum:counter"})
			if tc.filter != nil {
				req.RuleSet.Rules = append(req.RuleSet.Rules, *tc.filter)
			}
			p := draftJSON[draftPreviewResponse](t, draftPost(e.h, t.Context(), previewPath, pipelineDraftJSON(t, req)))
			if p.Pipeline == nil {
				t.Fatal("missing pipeline results")
			}
			if tc.withheld != "" {
				if p.Pipeline.PostAggregation != nil || !slices.Contains(p.Pipeline.WithheldReasons, tc.withheld) || !p.Partial {
					t.Errorf("withheld projection missing %s: %+v", tc.withheld, p.Pipeline)
				}
			} else if p.Pipeline.PostAggregation == nil || p.Pipeline.PostAggregation.ProjectedSeries != tc.projected || p.Pipeline.PostAggregation.ProjectedDPM != nil {
				t.Errorf("expected histogram counts with unknown DPM: %+v", p.Pipeline)
			}
			if tc.withheld == "collector_identity_collisions" && (p.Pipeline.Sent.Series != 4 || p.Prediction.CollapsedSeries != 2) {
				t.Errorf("collector collision was counted as reducing wire traffic: %+v", p)
			}
		})
	}
}

func TestDraftPipelineWithholdsCollectorQuantileMutation(t *testing.T) {
	e := newSnapEnv(t, snapEnvOpts{})
	const metric = "latency_seconds"
	// Replica keeps the two identities distinct at the collector even when
	// quantile is removed. Dropping replica at the backend would then group
	// two different quantiles together.
	seedBatch(t, e.ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{
		capturedSeries(metric, pipeline.MetricTypeSummary, "quantile", "0.5", "replica", "a"),
		capturedSeries(metric, pipeline.MetricTypeSummary, "quantile", "0.9", "replica", "b"),
	})

	for _, tc := range []struct {
		name string
		drop bool
	}{
		{name: "quantiles_kept"},
		{name: "quantiles_removed", drop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := pipelineDraft(metric, "replica", []string{"max"})
			if tc.drop {
				req.RuleSet.Rules = []rules.Rule{{ID: "remove-quantile", Kind: rules.KindDropLabel, Enabled: true, Regex: "quantile"}}
			}
			body := pipelineDraftJSON(t, req)
			p := draftJSON[draftPreviewResponse](t, draftPost(e.h, t.Context(), previewPath, body))
			if p.Pipeline == nil || p.Pipeline.Sent.Series != 2 || p.Prediction.CollapsedSeries != 0 {
				t.Fatalf("collector should send two distinct inputs: %+v", p)
			}
			if !tc.drop {
				if p.Partial || p.Pipeline.PostAggregation == nil || p.Pipeline.PostAggregation.ProjectedSeries != 2 {
					t.Fatalf("summary with quantiles intact should retain both groups: %+v", p.Pipeline)
				}
				return
			}

			const warning = "collector_may_mutate_quantile_label"
			if p.Pipeline.PostAggregation != nil || !p.Partial {
				t.Fatalf("collector quantile removal returned a combined projection: %+v", p.Pipeline)
			}
			if !slices.Contains(p.Pipeline.WithheldReasons, warning) {
				t.Fatalf("missing quantile warning: %v", p.Pipeline.WithheldReasons)
			}
			for _, target := range []string{"adaptive-metrics", "terraform"} {
				out := draftJSON[draftEmitResponse](t, draftPost(e.h, t.Context(), previewPath+"/emit/"+target+"?preview_id="+p.PreviewID, body))
				if !out.Partial || !slices.Contains(out.WithheldReasons, warning) {
					t.Errorf("%s export is missing the partial quantile warning: %+v", target, out)
				}
			}
		})
	}
}

func pipelineDraft(metric, drop string, aggs []string) draftRequest {
	return draftRequest{
		RuleSet: rules.RuleSet{SchemaVersion: 1, Rules: []rules.Rule{}},
		AggregationRuleSet: &rules.RuleSet{SchemaVersion: 1, Rules: []rules.Rule{{
			ID: "backend", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: metric, Label: drop,
			MatchType: rules.MatchExact, Aggregations: aggs,
		}}},
	}
}

func pipelineDraftJSON(t *testing.T, req draftRequest) string {
	t.Helper()
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func draftDPMIs(value *float64, expected float64) bool {
	return value != nil && *value == expected
}
