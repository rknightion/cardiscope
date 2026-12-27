// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/workspace"
)

func TestMetricDetailLabelPreviewMatchesDryRun(t *testing.T) {
	now := time.Unix(1000, 0)
	store, handler := newTestAPI(t, now)
	const metric = "work_items_total"
	series := func(name, id, shard string) pipeline.SeriesRecord {
		labels := []pipeline.LabelPair{
			{Name: "__name__", Value: name},
			{Name: "region", Value: "test"},
			{Name: "shard", Value: shard},
		}
		if id != "" {
			labels = append(labels, pipeline.LabelPair{Name: "worker$id", Value: id})
		}
		return pipeline.SeriesRecord{Labels: labels, SampleCount: 1, HasNonStale: true}
	}
	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		series(metric, "a", "left"), series(metric, "a", "right"),
		series(metric, "b", "left"), series(metric, "", "left"),
		series(metric, "c", "discard"), series("unrelated_total", "a", "left"),
	})
	drop := func(label string) rules.Rule {
		return rules.Rule{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: metric, MatchType: rules.MatchExact, Label: label}
	}
	saved, _, _, err := store.SetRules(rules.RuleSet{SchemaVersion: 1, Rules: []rules.Rule{
		{Kind: rules.KindDropSeries, Enabled: true, Label: "shard", Regex: "discard"},
		drop("shard"),
	}}, now)
	if err != nil {
		t.Fatal(err)
	}

	var metricID uint32
	for _, m := range store.Catalogue.Metrics(now) {
		if m.Name == metric {
			metricID = m.MetricID
		}
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/metrics/%d", metricID), nil))
	var detail struct {
		Labels []struct {
			Name            string `json:"name"`
			SeriesAfterDrop *int64 `json:"series_after_drop"`
		} `json:"labels"`
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &detail) != nil {
		t.Fatalf("GET metric detail = %d %s", rec.Code, rec.Body)
	}
	preview := make(map[string]*int64)
	for _, label := range detail.Labels {
		preview[label.Name] = label.SeriesAfterDrop
	}
	for _, tc := range []struct {
		label string
		want  int64
	}{{"region", 3}, {"worker$id", 1}} {
		t.Run(tc.label, func(t *testing.T) {
			got := preview[tc.label]
			if got == nil {
				t.Fatalf("label %q missing series_after_drop", tc.label)
			}
			if *got != tc.want {
				t.Fatalf("series_after_drop for %q = %d, want %d", tc.label, *got, tc.want)
			}
			draft := saved
			draft.Rules = append(slices.Clone(saved.Rules), drop(tc.label))
			body, err := json.Marshal(draft)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/api/v1/rules/validate", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(workspace.HeaderCSRF, "1")
			check := httptest.NewRecorder()
			handler.ServeHTTP(check, req)
			var dryRun RulesValidateResponse
			if check.Code != http.StatusOK || json.Unmarshal(check.Body.Bytes(), &dryRun) != nil || !dryRun.Valid || dryRun.Prediction == nil {
				t.Fatalf("POST dry run = %d %s", check.Code, check.Body)
			}
			// The workspace-wide dry run includes one unaffected series of a
			// different metric; the detail preview does not.
			if dryRun.Prediction.AfterSeries != *got+1 {
				t.Fatalf("dry run left %d series, want %d plus one unaffected", dryRun.Prediction.AfterSeries, *got)
			}
		})
	}
}

func TestMetricLabelPreviewCollapseAndCancellation(t *testing.T) {
	now := time.Unix(2000, 0)
	store, handler := newTestAPI(t, now)
	const metric = "req_duration_seconds"
	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "env", Value: "prod"},
				{Name: "pod", Value: "pod-1"},
			},
			SampleCount: 1,
			HasNonStale: true,
		},
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "env", Value: "prod"},
				{Name: "pod", Value: "pod-2"},
			},
			SampleCount: 1,
			HasNonStale: true,
		},
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "env", Value: "prod"},
			},
			SampleCount: 1,
			HasNonStale: true,
		},
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "env", Value: "staging"},
				{Name: "pod", Value: "pod-3"},
			},
			SampleCount: 1,
			HasNonStale: true,
		},
	})

	var metricID uint32
	for _, m := range store.Catalogue.Metrics(now) {
		if m.Name == metric {
			metricID = m.MetricID
		}
	}

	detail, found := store.Catalogue.MetricDetail(metricID, 5, now)
	if !found {
		t.Fatal("MetricDetail not found")
	}
	compiled, _ := store.CompiledRules()

	// Pre-cancelled context must leave SeriesAfterDrop untouched and return promptly.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	cancelledLabels := make([]MetricLabelStat, 0, len(detail.Labels))
	for _, ls := range detail.Labels {
		cancelledLabels = append(cancelledLabels, MetricLabelStat{
			LabelID:         uint64(ls.LabelID),
			Name:            ls.Name,
			DistinctValues:  ls.DistinctValues,
			SeriesAfterDrop: -1,
		})
	}
	previewMetricLabelDrops(cancelledCtx, store.Catalogue, compiled, detail.Metric, cancelledLabels)
	for _, ls := range cancelledLabels {
		if ls.SeriesAfterDrop != -1 {
			t.Fatalf("cancelled preview modified SeriesAfterDrop for %q: got %d, want -1", ls.Name, ls.SeriesAfterDrop)
		}
	}

	// Live GET /api/v1/metrics/{id} verifies collapse into pre-existing label-less series
	// and exact parity with POST /api/v1/rules/validate.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/metrics/%d", metricID), nil))
	var resp MetricDetailResponse
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &resp) != nil {
		t.Fatalf("GET metric detail = %d %s", rec.Code, rec.Body.String())
	}
	preview := make(map[string]int64, len(resp.Labels))
	for _, ls := range resp.Labels {
		preview[ls.Name] = ls.SeriesAfterDrop
	}
	// Dropping "pod" collapses (env=prod, pod=pod-1/2) into existing (env=prod) -> 2 series total.
	if preview["pod"] != 2 {
		t.Fatalf("SeriesAfterDrop(pod) = %d, want 2", preview["pod"])
	}
	// Dropping "env" leaves pod-1, pod-2, {} (from prod without pod), pod-3 -> 4 series total.
	if preview["env"] != 4 {
		t.Fatalf("SeriesAfterDrop(env) = %d, want 4", preview["env"])
	}
	for _, label := range []string{"pod", "env"} {
		draft := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{{
				Kind:      rules.KindDropMetricLabel,
				Enabled:   true,
				Metric:    metric,
				MatchType: rules.MatchExact,
				Label:     label,
			}},
		}
		body, err := json.Marshal(draft)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/rules/validate", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		check := httptest.NewRecorder()
		handler.ServeHTTP(check, req)
		var dryRun RulesValidateResponse
		if check.Code != http.StatusOK || json.Unmarshal(check.Body.Bytes(), &dryRun) != nil || !dryRun.Valid || dryRun.Prediction == nil {
			t.Fatalf("POST dry run (%s) = %d %s", label, check.Code, check.Body.String())
		}
		if dryRun.Prediction.AfterSeries != preview[label] {
			t.Fatalf("dry run (%s) AfterSeries = %d, want %d", label, dryRun.Prediction.AfterSeries, preview[label])
		}
	}
}

func BenchmarkPreviewMetricLabelDrops50k20Labels(b *testing.B) {
	now := time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC)
	cfg := config.Defaults()
	cfg.MaxSeriesGlobal = 60_000
	cfg.MaxSeriesPerMetricPercent = 100
	store := workspace.New(workspace.Options{Config: cfg, Now: func() time.Time { return now }})
	b.Cleanup(store.Close)

	const metricName = "bench_preview_20labels_total"
	const totalSeries = 50_000
	pipe := &pipeline.Pipeline{}
	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series:     make([]pipeline.SeriesRecord, 0, 1000),
	}
	envs := [...]string{"prod", "staging", "dev", "qa"}
	regions := [...]string{"eu-west", "us-east", "ap-south", "eu-central"}
	clusters := [...]string{"c1", "c2", "c3"}
	statuses := [...]string{"200", "204", "400", "404", "500"}
	methods := [...]string{"GET", "POST", "PUT", "DELETE"}
	for s := range totalSeries {
		labels := []pipeline.LabelPair{
			{Name: "__name__", Value: metricName},
			{Name: "az", Value: fmt.Sprintf("az-%d", s%3)},
			{Name: "cluster", Value: clusters[s%len(clusters)]},
			{Name: "code", Value: statuses[s%len(statuses)]},
			{Name: "container", Value: fmt.Sprintf("ctr-%d", s%4)},
			{Name: "env", Value: envs[s%len(envs)]},
			{Name: "handler", Value: fmt.Sprintf("h-%02d", s%15)},
			{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:8080", (s%250)+1)},
			{Name: "job", Value: fmt.Sprintf("svc-%02d", s%10)},
			{Name: "le", Value: fmt.Sprintf("b-%02d", s%12)},
			{Name: "method", Value: methods[s%len(methods)]},
			{Name: "namespace", Value: fmt.Sprintf("ns-%d", s%5)},
			{Name: "node", Value: fmt.Sprintf("node-%03d", s%100)},
			{Name: "pod", Value: fmt.Sprintf("pod-%05d", s)},
			{Name: "region", Value: regions[s%len(regions)]},
			{Name: "route", Value: fmt.Sprintf("/v1/r%02d", s%20)},
			{Name: "service", Value: fmt.Sprintf("api-%d", s%8)},
			{Name: "status", Value: statuses[s%len(statuses)]},
			{Name: "team", Value: fmt.Sprintf("team-%d", s%6)},
			{Name: "version", Value: fmt.Sprintf("v%d", s%10)},
		}
		batch.Series = append(batch.Series, pipeline.SeriesRecord{
			Labels:      labels,
			SampleCount: 1,
			HasNonStale: true,
		})
		if len(batch.Series) == 1000 {
			if _, err := pipe.ProcessWithRecorder(context.Background(), batch, store.Catalogue); err != nil {
				b.Fatalf("seed batch: %v", err)
			}
			batch.Series = batch.Series[:0]
		}
	}

	metrics := store.Catalogue.Metrics(now)
	if len(metrics) != 1 {
		b.Fatalf("got %d metrics, want 1", len(metrics))
	}
	detail, found := store.Catalogue.MetricDetail(metrics[0].MetricID, 5, now)
	if !found {
		b.Fatal("MetricDetail not found")
	}
	if len(detail.Labels) != 19 {
		b.Fatalf("got %d candidate labels, want 19 (20 total with __name__)", len(detail.Labels))
	}
	compiled, _ := store.CompiledRules()
	labels := make([]MetricLabelStat, len(detail.Labels))
	for i, ls := range detail.Labels {
		labels[i] = MetricLabelStat{
			LabelID:        uint64(ls.LabelID),
			Name:           ls.Name,
			DistinctValues: ls.DistinctValues,
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		previewMetricLabelDrops(context.Background(), store.Catalogue, compiled, detail.Metric, labels)
	}
}

func TestPreviewFPSetZeroAndGrow(t *testing.T) {
	var set previewFPSet
	if set.len() != 0 || set.contains(0) || set.contains(42) {
		t.Fatalf("zero-value previewFPSet non-empty: len=%d", set.len())
	}
	if !set.insert(0) || set.insert(0) {
		t.Fatal("insert(0) must return true once and false on duplicate")
	}
	if !set.contains(0) || set.len() != 1 {
		t.Fatalf("after insert(0): contains(0)=%v len=%d", set.contains(0), set.len())
	}

	// Insert colliding keys across multiple grow() steps and negative-hint pre-sizing.
	for i := uint64(1); i <= 200; i++ {
		key := i << 4 // shares low 4 bits to exercise linear probing
		if !set.insert(key) {
			t.Fatalf("first insert(%d) returned false", key)
		}
		if set.insert(key) {
			t.Fatalf("duplicate insert(%d) returned true", key)
		}
	}
	if set.len() != 201 {
		t.Fatalf("len = %d, want 201", set.len())
	}
	if !set.contains(0) {
		t.Fatal("hasZero lost after grow")
	}
	for i := uint64(1); i <= 200; i++ {
		if !set.contains(i << 4) {
			t.Fatalf("missing key %d after grow", i<<4)
		}
	}
	if set.contains(99999) {
		t.Fatal("unexpected hit for absent key")
	}

	neg := newPreviewFPSet(-5)
	if neg.len() != 0 || len(neg.slots) != 0 {
		t.Fatalf("negative hint allocated slots: len=%d cap=%d", neg.len(), len(neg.slots))
	}
	presized := newPreviewFPSet(100)
	if len(presized.slots) == 0 || previewFPSetMaxLoad(len(presized.slots)) < 100 {
		t.Fatalf("presized(100) too small: cap=%d", len(presized.slots))
	}
}

func TestMetricLabelPreviewRepeatedAndPermutedValues(t *testing.T) {
	cases := []struct {
		name  string
		first [2]string
		other [2]string
	}{
		{
			name:  "repeated_values_do_not_cancel",
			first: [2]string{"x", "x"},
			other: [2]string{"y", "y"},
		},
		{
			name:  "permuted_values_stay_distinct",
			first: [2]string{"x", "y"},
			other: [2]string{"y", "x"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(3000, 0)
			store, handler := newTestAPI(t, now)
			const metric = "assoc_metric_total"
			seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
				{
					Labels: []pipeline.LabelPair{
						{Name: "__name__", Value: metric},
						{Name: "a", Value: tc.first[0]},
						{Name: "b", Value: tc.first[1]},
						{Name: "zone", Value: "test"},
					},
					SampleCount: 1,
					HasNonStale: true,
				},
				{
					Labels: []pipeline.LabelPair{
						{Name: "__name__", Value: metric},
						{Name: "a", Value: tc.other[0]},
						{Name: "b", Value: tc.other[1]},
						{Name: "zone", Value: "test"},
					},
					SampleCount: 1,
					HasNonStale: true,
				},
			})

			var metricID uint32
			for _, m := range store.Catalogue.Metrics(now) {
				if m.Name == metric {
					metricID = m.MetricID
				}
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/metrics/%d", metricID), nil))
			var resp MetricDetailResponse
			if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &resp) != nil {
				t.Fatalf("GET metric detail = %d %s", rec.Code, rec.Body.String())
			}
			for _, ls := range resp.Labels {
				if ls.Name == "zone" {
					if ls.SeriesAfterDrop != 2 {
						t.Fatalf("SeriesAfterDrop(zone) = %d, want 2", ls.SeriesAfterDrop)
					}
					return
				}
			}
			t.Fatal("label zone missing from metric detail response")
		})
	}
}
