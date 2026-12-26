// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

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
