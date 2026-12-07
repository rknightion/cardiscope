// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/workspace"
)

// TestMetricDetailReportsFrozenDPMOverAnAdvancingClock: on a frozen catalogue
// (an imported snapshot, #18) GET /api/v1/metrics/{metric_id} reports the DPM
// frozen at capture whatever the clock says, as the metrics list does, and
// never the live DPM the catalogue's own ingest would give.
func TestMetricDetailReportsFrozenDPMOverAnAdvancingClock(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)
	curNow := t0
	store := workspace.New(workspace.Options{Config: config.Defaults(), Now: func() time.Time { return curNow }})
	t.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{Workspace: store, Now: func() time.Time { return curNow }}))

	series := func(pod string) pipeline.SeriesRecord {
		return pipeline.SeriesRecord{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "frozen_demo_total"}, {Name: "pod", Value: pod}},
			SampleCount: 5, HasNonStale: true, HasTimestamp: true,
		}
	}
	seedBatch(t, store, pipeline.ProtocolPRW2, t0, []pipeline.SeriesRecord{series("p1"), series("p2")})
	seedBatch(t, store, pipeline.ProtocolPRW2, t0.Add(20*time.Second), []pipeline.SeriesRecord{series("p1")})

	const frozenDPM = 12.5
	store.Catalogue.Freeze(catalogue.FrozenState{
		ActiveWindow: 20 * time.Minute,
		DPMKnown:     true,
		Metrics:      []catalogue.FrozenMetric{{Name: "frozen_demo_total", EstimatedDPM: frozenDPM}},
	})
	var id uint32
	for _, m := range store.Catalogue.Metrics(t0) {
		id = m.MetricID
	}

	get := func(path string, v any) {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d (%s)", path, rec.Code, rec.Body.String())
		}
		if err := json.Unmarshal(rec.Body.Bytes(), v); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
	}
	for _, d := range []time.Duration{0, 30 * time.Second, 70 * time.Second, 4 * time.Minute, 10 * time.Minute, 2 * time.Hour, 48 * time.Hour} {
		curNow = t0.Add(d)
		var detail MetricDetailResponse
		get(fmt.Sprintf("/api/v1/metrics/%d", id), &detail)
		if dpm := detail.Metric.EstimatedDPM; dpm == nil || math.Float64bits(*dpm) != math.Float64bits(frozenDPM) {
			got := "null"
			if dpm != nil {
				got = fmt.Sprint(*dpm)
			}
			t.Fatalf("+%v: detail estimated_dpm = %s, want the frozen %v", d, got, frozenDPM)
		}
		if detail.Metric.ActiveSeries != 2 || len(detail.Labels) != 1 || detail.Labels[0].DistinctValues != 2 {
			t.Fatalf("+%v: detail = %+v", d, detail)
		}
		var list MetricsResponse
		get("/api/v1/metrics", &list)
		if len(list.Items) != 1 || list.Items[0].EstimatedDPM == nil || *list.Items[0].EstimatedDPM != *detail.Metric.EstimatedDPM {
			t.Fatalf("+%v: metrics list = %+v, want the detail's DPM", d, list.Items)
		}
	}
}
