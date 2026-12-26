// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/workspace"
)

func seedBenchSeries(b *testing.B, store *workspace.Workspace, now time.Time, metricCount, seriesPerMetric int) {
	b.Helper()
	pipe := &pipeline.Pipeline{}
	envs := [...]string{"prod", "staging", "dev", "qa"}
	regions := [...]string{"eu-west", "us-east", "ap-south", "eu-central"}
	clusters := [...]string{"c1", "c2", "c3"}
	statuses := [...]string{"200", "204", "400", "500"}
	methods := [...]string{"GET", "POST", "PUT", "DELETE"}

	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series:     make([]pipeline.SeriesRecord, 0, 1000),
	}
	for m := range metricCount {
		name := fmt.Sprintf("svc_metric_%03d_total", m)
		if m < metricCount/10 {
			name = fmt.Sprintf("debug_metric_%03d_total", m)
		}
		for s := range seriesPerMetric {
			batch.Series = append(batch.Series, pipeline.SeriesRecord{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: name},
					{Name: "cluster", Value: clusters[s%len(clusters)]},
					{Name: "env", Value: envs[s%len(envs)]},
					{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:8080", (s%250)+1)},
					{Name: "job", Value: fmt.Sprintf("svc-%02d", m%20)},
					{Name: "method", Value: methods[s%len(methods)]},
					{Name: "pod", Value: fmt.Sprintf("pod-%03d", s)},
					{Name: "region", Value: regions[s%len(regions)]},
					{Name: "status", Value: statuses[s%len(statuses)]},
					{Name: "tmp_trace", Value: fmt.Sprintf("t-%d", s%10)},
				},
				SampleCount:    1,
				MinTimestampMs: now.UnixMilli(),
				MaxTimestampMs: now.UnixMilli(),
				HasTimestamp:   true,
				HasNonStale:    true,
				Metadata:       &pipeline.MetricMetadata{FamilyName: name, Type: pipeline.MetricTypeCounter},
			})
			if len(batch.Series) == 1000 {
				if _, err := pipe.ProcessWithRecorder(context.Background(), batch, store.Catalogue); err != nil {
					b.Fatalf("seed batch: %v", err)
				}
				batch.Series = batch.Series[:0]
			}
		}
	}
	if len(batch.Series) > 0 {
		if _, err := pipe.ProcessWithRecorder(context.Background(), batch, store.Catalogue); err != nil {
			b.Fatalf("seed final batch: %v", err)
		}
	}
}

func BenchmarkTwoStageDraftPreview100k(b *testing.B) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	cfg := config.Defaults()
	cfg.MaxSeriesGlobal = 120_000
	store := workspace.New(workspace.Options{Config: cfg, Now: func() time.Time { return now }})
	b.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{Workspace: store, Now: func() time.Time { return now }}))

	seedBenchSeries(b, store, now, 500, 200) // 100,000 series across 500 metrics

	req := draftRequest{
		RuleSet: rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_.*", MatchType: rules.MatchRegex},
				{ID: "r2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "svc_metric_050_total", MatchType: rules.MatchExact, Label: "tmp_trace"},
				{ID: "r3", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
				{ID: "r4", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev|qa"},
				{ID: "r5", Kind: rules.KindKeepSeries, Enabled: true, Label: "region", Regex: "eu-.*|us-east"},
				{ID: "r6", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "(prod|staging)", TargetLabel: "tier", Replacement: new("t_$1")},
				{ID: "r7", Kind: rules.KindDropSeries, Enabled: true, Label: "status", Regex: "500"},
				{ID: "r8", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|cluster|env|instance|job|method|pod|region|status|tier"},
			},
		},
		AggregationRuleSet: &rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "am1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "svc_metric_", MatchType: rules.MatchPrefix, Label: "pod", Aggregations: []string{"sum:counter"}},
				{ID: "am2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "svc_metric_061_total", MatchType: rules.MatchExact, Label: "instance", Aggregations: []string{"sum:counter"}},
			},
		},
	}
	bodyBytes, err := json.Marshal(req)
	if err != nil {
		b.Fatal(err)
	}
	body := string(bodyBytes)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w := draftPost(h, context.Background(), previewPath, body)
		if w.Code != http.StatusOK {
			b.Fatalf("preview status = %d: %s", w.Code, w.Body.String())
		}
	}
}

func BenchmarkMetricLabelDropPreview50k(b *testing.B) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	cfg := config.Defaults()
	cfg.MaxSeriesGlobal = 60_000
	cfg.MaxSeriesPerMetricPercent = 100
	store := workspace.New(workspace.Options{Config: cfg, Now: func() time.Time { return now }})
	b.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{Workspace: store, Now: func() time.Time { return now }}))

	seedBenchSeries(b, store, now, 1, 50_000) // 50,000 series in 1 metric

	_, _, _, err := store.SetRules(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "unrelated_.*", MatchType: rules.MatchRegex},
			{ID: "r2", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
			{ID: "r3", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev"},
			{ID: "r4", Kind: rules.KindKeepSeries, Enabled: true, Label: "region", Regex: "eu-.*|us-east"},
			{ID: "r5", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "(prod|staging|qa)", TargetLabel: "tier", Replacement: new("t_$1")},
			{ID: "r6", Kind: rules.KindDropSeries, Enabled: true, Label: "status", Regex: "500"},
			{ID: "r7", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "debug_metric_000_total", MatchType: rules.MatchExact, Label: "cluster"},
			{ID: "r8", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|cluster|env|instance|job|method|pod|region|status|tier"},
		},
	}, now)
	if err != nil {
		b.Fatal(err)
	}
	metrics := store.Catalogue.Metrics(now)
	if len(metrics) != 1 {
		b.Fatalf("got %d metrics, want 1", len(metrics))
	}
	path := fmt.Sprintf("/api/v1/metrics/%d", metrics[0].MetricID)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("GET metric detail = %d: %s", rec.Code, rec.Body.String())
		}
	}
}
