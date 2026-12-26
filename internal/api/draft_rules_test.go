// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/workspace"
)

const previewPath = "/api/v1/rules/preview"

func draftPost(h http.Handler, ctx context.Context, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
	r.Host = snapHost
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set(workspace.HeaderCSRF, "1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func draftJSON[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	if w.Code != http.StatusOK {
		t.Fatalf("draft response = %d: %s", w.Code, w.Body.String())
	}
	var out T
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func capturedSeries(name string, typ pipeline.MetricType, attrs ...string) pipeline.SeriesRecord {
	labels := []pipeline.LabelPair{{Name: "__name__", Value: name}}
	for i := 0; i < len(attrs); i += 2 {
		labels = append(labels, pipeline.LabelPair{Name: attrs[i], Value: attrs[i+1]})
	}
	return pipeline.SeriesRecord{
		Labels: labels, SampleCount: 4, HasNonStale: true,
		Metadata: &pipeline.MetricMetadata{FamilyName: name, Type: typ},
	}
}

func TestDraftPreviewIsolationAndFreshness(t *testing.T) {
	ws, h := newTestAPI(t, snapT0)
	alpha := capturedSeries("alpha_total", pipeline.MetricTypeCounter, "region", "north")
	beta := capturedSeries("beta_total", pipeline.MetricTypeCounter, "region", "south")
	seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{alpha, beta})
	ws.SetEnforceForwarding(true)
	before, rev := ws.Rules()

	const first = `{"ruleset":{"schema_version":1,"rules":[{"id":"draft-a","kind":"drop_metric","enabled":true,"metric":"alpha_total","match_type":"exact"}]}}`
	const second = `{"ruleset":{"schema_version":1,"rules":[{"id":"draft-b","kind":"drop_metric","enabled":true,"metric":"beta_total","match_type":"exact"}]}}`
	var responses [2]*httptest.ResponseRecorder
	var wg sync.WaitGroup
	for i, candidate := range []string{first, second} {
		wg.Go(func() { responses[i] = draftPost(h, t.Context(), previewPath+"?limit=1", candidate) })
	}
	wg.Wait()
	a := draftJSON[draftPreviewResponse](t, responses[0])
	b := draftJSON[draftPreviewResponse](t, responses[1])
	if a.PreviewID == b.PreviewID || a.PreviewID == "" || a.Total != 2 || len(a.Metrics) != 1 || len(b.Metrics) != 1 {
		t.Fatalf("isolated pages = %+v / %+v", a, b)
	}
	if m := a.Metrics[0]; m.MetricName != "alpha_total" || m.DroppedSeries != 1 || len(m.AffectingRules) != 1 || m.AffectingRules[0].ID != "draft-a" || m.EstimatedDPM == nil || m.AlloyProjectedDPM == nil || *m.AlloyProjectedDPM != 0 {
		t.Errorf("draft A alpha row = %+v", m)
	}
	if m := b.Metrics[0]; m.MetricName != "alpha_total" || m.AfterSeries != 1 || len(m.AffectingRules) != 0 {
		t.Errorf("draft B alpha row = %+v", m)
	}
	page := draftJSON[draftPreviewResponse](t, draftPost(h, t.Context(), previewPath+"?limit=1&page=2&preview_id="+a.PreviewID, first))
	if page.PreviewID != a.PreviewID || len(page.Metrics) != 1 || page.Metrics[0].MetricName != "beta_total" {
		t.Errorf("second page = %+v", page)
	}

	emitPath := previewPath + "/emit/alloy?preview_id=" + a.PreviewID
	if w := draftPost(h, t.Context(), emitPath, second); w.Code != http.StatusConflict {
		t.Errorf("other draft status = %d, want 409", w.Code)
	}
	// New samples for the same series change DPM, even without a new series ID.
	seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{alpha})
	if w := draftPost(h, t.Context(), emitPath, first); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "stale_preview") {
		t.Errorf("stale draft = %d %s", w.Code, w.Body.String())
	}
	if w := draftPost(h, t.Context(), previewPath, `{"ruleset":{"schema_version":1,"rules":[{"kind":"drop_series","enabled":true,"label":"region","regex":"["}]}}`); w.Code != http.StatusUnprocessableEntity {
		t.Errorf("invalid draft = %d %s", w.Code, w.Body.String())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if w := draftPost(h, ctx, previewPath, first); w.Code != http.StatusServiceUnavailable {
		t.Errorf("cancelled draft = %d %s", w.Code, w.Body.String())
	}
	after, afterRev := ws.Rules()
	if !reflect.DeepEqual(before, after) || rev != afterRev || !ws.EnforceForwarding() {
		t.Fatalf("draft requests changed saved rules, revision or forwarding")
	}
}

func TestDraftExportParityOnImportedCappedCapture(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{maxSeries: 1})
	seedBatch(t, src.ws, pipeline.ProtocolExposition, snapT0, []pipeline.SeriesRecord{
		capturedSeries("alpha_total", pipeline.MetricTypeCounter, "region", "north"),
		capturedSeries("beta_total", pipeline.MetricTypeCounter, "region", "south"),
	})
	dst := newSnapEnv(t, snapEnvOpts{})
	if w := dst.importFile(src.exportOK(), "?rules=keep"); w.Code != http.StatusOK {
		t.Fatalf("import = %d %s", w.Code, w.Body.String())
	}
	const rs = `{"schema_version":1,"rules":[{"id":"aggregate","kind":"drop_metric_label","enabled":true,"metric":"alpha_total","match_type":"exact","label":"region","aggregations":["sum:counter"]},{"id":"edge-only","kind":"drop_series","enabled":true,"label":"region","regex":"south"}]}`
	candidate := `{"ruleset":` + rs + `}`
	preview := draftJSON[draftPreviewResponse](t, draftPost(dst.h, t.Context(), previewPath, candidate))
	if !preview.Coverage.Frozen || !preview.Coverage.Truncated || preview.Coverage.EstimatedDPM != nil || !preview.Partial || len(preview.Metrics) == 0 {
		t.Fatalf("imported draft coverage = %+v", preview)
	}
	if len(preview.Expressibility.Items) != 2 || preview.Expressibility.Items[1].Status != "unsupported" {
		t.Fatalf("expressibility = %+v", preview.Expressibility)
	}

	saved := dst.do(http.MethodGet, "/api/v1/rules", nil)
	put := dst.do(http.MethodPut, "/api/v1/rules", strings.NewReader(rs), csrf, header("Content-Type", "application/json"), header("If-Match", saved.Header().Get("ETag")))
	if put.Code != http.StatusOK {
		t.Fatalf("save = %d %s", put.Code, put.Body.String())
	}
	for _, target := range []string{"alloy", "adaptive-metrics", "terraform"} {
		t.Run(target, func(t *testing.T) {
			got := draftJSON[draftEmitResponse](t, draftPost(dst.h, t.Context(), previewPath+"/emit/"+target+"?preview_id="+preview.PreviewID, candidate))
			workbench := dst.do(http.MethodGet, "/api/v1/emit/"+target, nil)
			want := draftJSON[draftEmitResponse](t, workbench)
			if !reflect.DeepEqual(got.Content, want.Content) || !reflect.DeepEqual(got.Rules, want.Rules) || !reflect.DeepEqual(got.Expressibility, want.Expressibility) || (got.Content == nil && got.Rules == nil) {
				t.Errorf("draft differs from saved export: %s", workbench.Body.String())
			}
			if target != "alloy" && !got.Partial {
				t.Error("partial AM translation was not flagged")
			}
		})
	}
}
