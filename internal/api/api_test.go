// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/session"
)

func newTestAPI(t *testing.T, now time.Time) (*session.Store, http.Handler) {
	t.Helper()
	store := session.NewStore(session.StoreOptions{
		Config: config.Defaults(),
		Now:    func() time.Time { return now },
	})
	t.Cleanup(store.Close)
	h := session.CSRF(NewHandler(Options{
		Store: store,
		Now:   func() time.Time { return now },
	}))
	return store, h
}

func seedBatch(t *testing.T, store *session.Store, proto pipeline.Protocol, at time.Time, series []pipeline.SeriesRecord) {
	t.Helper()
	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}
	batch := &pipeline.Batch{
		SessionID:  sess.ID,
		Protocol:   proto,
		ReceivedAt: at,
		Series:     series,
	}
	pipe := &pipeline.Pipeline{}
	if _, err := pipe.ProcessWithRecorder(context.Background(), batch, sess.Catalogue); err != nil {
		t.Fatalf("seed batch error = %v", err)
	}
}

func TestAuthMeAndSessionsList(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	_, h := newTestAPI(t, now)

	// GET /api/v1/auth/me
	req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/auth/me status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var me AuthMeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatalf("decode AuthMeResponse: %v", err)
	}
	if me.AuthEnabled || me.Scope != "loopback" || me.SessionID != "default" {
		t.Errorf("AuthMeResponse = %+v, want {false loopback default}", me)
	}

	// GET /api/v1/sessions
	reqSess := httptest.NewRequest(http.MethodGet, "/api/v1/sessions", nil)
	recSess := httptest.NewRecorder()
	h.ServeHTTP(recSess, reqSess)
	if recSess.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/sessions status = %d, want 200", recSess.Code)
	}
	var raw map[string]any
	if err := json.Unmarshal(recSess.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode raw sessions: %v", err)
	}
	var list SessionsResponse
	if err := json.Unmarshal(recSess.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode SessionsResponse: %v", err)
	}
	if len(list.Sessions) != 1 || list.Sessions[0].ID != "default" || list.Sessions[0].ExpiresAt != nil || list.Sessions[0].IncludedDPM != 1.0 {
		t.Errorf("SessionsResponse = %+v, want single default session with expires_at=nil included_dpm=1.0", list)
	}
}

func TestPatchSessionValidationMediaTypeAndMaxBytes413(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	_, h := newTestAPI(t, now)

	doPatch := func(path, contentType, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPatch, path, strings.NewReader(body))
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Valid patch
	rec := doPatch("/api/v1/sessions/default", "application/json; charset=utf-8", `{"included_dpm": 2.5}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid PATCH status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var sum SessionSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &sum); err != nil {
		t.Fatalf("decode SessionSummary: %v", err)
	}
	if sum.IncludedDPM != 2.5 {
		t.Errorf("IncludedDPM = %v, want 2.5", sum.IncludedDPM)
	}

	// Out-of-range -> 422 ValidationErrorResponse
	for _, body := range []string{`{"included_dpm": 0.005}`, `{"included_dpm": 1000.5}`} {
		rec := doPatch("/api/v1/sessions/default", "application/json", body)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("PATCH %s status = %d, want 422", body, rec.Code)
		}
		var verr ValidationErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &verr); err != nil {
			t.Fatalf("decode ValidationErrorResponse: %v", err)
		}
		if verr.Error.Code != "validation_failed" || len(verr.FieldErrors) != 1 || verr.FieldErrors[0].Field != "included_dpm" {
			t.Errorf("ValidationErrorResponse = %+v", verr)
		}
	}

	// Unknown field -> 400
	recUnk := doPatch("/api/v1/sessions/default", "application/json", `{"included_dpm": 1.0, "extra": true}`)
	if recUnk.Code != http.StatusBadRequest {
		t.Errorf("unknown field PATCH status = %d, want 400", recUnk.Code)
	}

	// Wrong Content-Type -> 415
	recCT := doPatch("/api/v1/sessions/default", "text/plain", `{"included_dpm": 1.0}`)
	if recCT.Code != http.StatusUnsupportedMediaType {
		t.Errorf("wrong Content-Type PATCH status = %d, want 415", recCT.Code)
	}

	// > 64 KiB body -> 413 payload_too_large
	oversize := `{"included_dpm": 1.0` + strings.Repeat(" ", config.MaxSessionBodyBytes+16) + `}`
	rec413 := doPatch("/api/v1/sessions/default", "application/json", oversize)
	if rec413.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversize PATCH status = %d, want 413 (%s)", rec413.Code, rec413.Body.String())
	}
	var err413 ErrorResponse
	if err := json.Unmarshal(rec413.Body.Bytes(), &err413); err != nil {
		t.Fatalf("decode 413 error: %v", err)
	}
	if err413.Error.Code != "payload_too_large" {
		t.Errorf("413 error code = %q, want payload_too_large", err413.Error.Code)
	}

	// Unknown session -> 404
	rec404 := doPatch("/api/v1/sessions/missing", "application/json", `{"included_dpm": 1.0}`)
	if rec404.Code != http.StatusNotFound {
		t.Errorf("unknown session PATCH status = %d, want 404", rec404.Code)
	}
}

func TestSummaryMetricsLabelsOpaqueUTF8AndRawValues(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)

	utf8Metric := "http/requests?v=1#frag%20total"
	utf8Label := "k8s/pod?tier#a%b"
	rawHostVal := "192.0.2.10:9100"
	rawEmailVal := "alice@example.com"
	rawSlashVal := "ns/team-alpha?x=1#2"

	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "app_http_requests_total"},
				{Name: "instance", Value: rawHostVal},
				{Name: "pod", Value: "svc-alpha-1"},
			},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter, Help: "Total HTTP requests", Unit: "requests"},
			SampleCount: 4,
			HasNonStale: true,
		},
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "app_http_requests_total"},
				{Name: "instance", Value: rawHostVal},
				{Name: "pod", Value: "svc-alpha-2"},
			},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter, Help: "Total HTTP requests", Unit: "requests"},
			SampleCount: 4,
			HasNonStale: true,
		},
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: utf8Metric},
				{Name: utf8Label, Value: rawSlashVal},
				{Name: "owner", Value: rawEmailVal},
			},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeGauge, Help: "UTF-8 slash metric"},
			SampleCount: 2,
			HasNonStale: true,
		},
	})

	// 1. Summary check including M6 AM cost-shape fields.
	recSum := httptest.NewRecorder()
	h.ServeHTTP(recSum, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/summary", nil))
	if recSum.Code != http.StatusOK {
		t.Fatalf("GET /summary status = %d, want 200 (%s)", recSum.Code, recSum.Body.String())
	}
	var sum SummaryResponse
	if err := json.Unmarshal(recSum.Body.Bytes(), &sum); err != nil {
		t.Fatalf("decode SummaryResponse: %v", err)
	}
	if sum.Ingest.CapturedSeries != 3 || sum.Ingest.MetricCount != 2 || sum.Ingest.EstimatedDPM == nil {
		t.Errorf("Ingest summary = %+v", sum.Ingest)
	}
	if sum.Prediction.BeforeSeries != 3 || sum.Prediction.AfterSeries != 3 {
		t.Errorf("Prediction summary = %+v", sum.Prediction)
	}
	if sum.Prediction.AMProjectedSeries == nil || *sum.Prediction.AMProjectedSeries != 3 ||
		sum.Prediction.AMProjectedDPM == nil || *sum.Prediction.AMProjectedDPM != *sum.Ingest.EstimatedDPM ||
		sum.Prediction.AMBillableEquiv == nil || *sum.Prediction.AMBillableEquiv != *sum.Ingest.EstimatedDPM {
		t.Errorf("unexpected M6 AM baseline summary = %+v", sum.Prediction)
	}

	// 2. List metrics with sorting, filtering, pagination.
	recMetrics := httptest.NewRecorder()
	h.ServeHTTP(recMetrics, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/metrics?sort=series_desc&page=1&limit=50", nil))
	if recMetrics.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", recMetrics.Code)
	}
	var metricsResp MetricsResponse
	if err := json.Unmarshal(recMetrics.Body.Bytes(), &metricsResp); err != nil {
		t.Fatalf("decode MetricsResponse: %v", err)
	}
	if metricsResp.Total != 2 || len(metricsResp.Items) != 2 {
		t.Fatalf("MetricsResponse = %+v, want 2 items", metricsResp)
	}
	if metricsResp.Items[0].Name != "app_http_requests_total" || metricsResp.Items[0].ActiveSeries != 2 {
		t.Errorf("first metric = %+v, want app_http_requests_total with 2 series", metricsResp.Items[0])
	}

	var utf8MetricID uint64
	for _, item := range metricsResp.Items {
		if item.Name == utf8Metric {
			utf8MetricID = item.MetricID
		}
	}
	if utf8MetricID == 0 {
		t.Fatalf("did not find UTF-8 metric %q in metrics list", utf8Metric)
	}

	// Filter by type=gauge and q=frag
	recFiltered := httptest.NewRecorder()
	h.ServeHTTP(recFiltered, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/metrics?type=gauge&q=frag", nil))
	if recFiltered.Code != http.StatusOK {
		t.Fatalf("filtered GET /metrics status = %d", recFiltered.Code)
	}
	var filteredResp MetricsResponse
	if err := json.Unmarshal(recFiltered.Body.Bytes(), &filteredResp); err != nil {
		t.Fatalf("decode filtered MetricsResponse: %v", err)
	}
	if filteredResp.Total != 1 || filteredResp.Items[0].Name != utf8Metric {
		t.Errorf("filtered metrics = %+v, want only %q", filteredResp, utf8Metric)
	}

	// 3. Opaque metric_id detail route for UTF-8 metric containing /, ?, #, % and raw values (D2).
	recMDetail := httptest.NewRecorder()
	h.ServeHTTP(recMDetail, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/sessions/default/metrics/%d?top_k=10", utf8MetricID), nil))
	if recMDetail.Code != http.StatusOK {
		t.Fatalf("GET /metrics/%d status = %d (%s)", utf8MetricID, recMDetail.Code, recMDetail.Body.String())
	}
	var mDetail MetricDetailResponse
	if err := json.Unmarshal(recMDetail.Body.Bytes(), &mDetail); err != nil {
		t.Fatalf("decode MetricDetailResponse: %v", err)
	}
	if mDetail.Metric.Name != utf8Metric {
		t.Errorf("detail metric name = %q, want %q", mDetail.Metric.Name, utf8Metric)
	}
	var utf8LabelID uint64
	var sawRawSlash, sawRawEmail bool
	for _, ls := range mDetail.Labels {
		if ls.Name == "__name__" {
			t.Error("MetricDetailResponse.Labels must exclude __name__")
		}
		if ls.Name == utf8Label {
			utf8LabelID = ls.LabelID
			for _, tv := range ls.TopValues {
				if tv.Value == rawSlashVal && tv.SeriesCount == 1 {
					sawRawSlash = true
				}
			}
		}
		if ls.Name == "owner" {
			for _, tv := range ls.TopValues {
				if tv.Value == rawEmailVal && tv.SeriesCount == 1 {
					sawRawEmail = true
				}
			}
		}
	}
	if utf8LabelID == 0 || !sawRawSlash || !sawRawEmail {
		t.Errorf("UTF-8/raw label values missing in metric detail: labelID=%d slash=%v email=%v detail=%+v", utf8LabelID, sawRawSlash, sawRawEmail, mDetail.Labels)
	}

	// 4. List labels excludes __name__ and routes opaque label_id for UTF-8 label containing /, ?, #, %.
	recLabels := httptest.NewRecorder()
	h.ServeHTTP(recLabels, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/labels?sort=values_desc", nil))
	if recLabels.Code != http.StatusOK {
		t.Fatalf("GET /labels status = %d", recLabels.Code)
	}
	var labelsResp LabelsResponse
	if err := json.Unmarshal(recLabels.Body.Bytes(), &labelsResp); err != nil {
		t.Fatalf("decode LabelsResponse: %v", err)
	}
	for _, lr := range labelsResp.Items {
		if lr.Name == "__name__" {
			t.Error("GET /labels must exclude __name__")
		}
	}

	recLDetail := httptest.NewRecorder()
	h.ServeHTTP(recLDetail, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/sessions/default/labels/%d?top_k=10", utf8LabelID), nil))
	if recLDetail.Code != http.StatusOK {
		t.Fatalf("GET /labels/%d status = %d (%s)", utf8LabelID, recLDetail.Code, recLDetail.Body.String())
	}
	var lDetail LabelDetailResponse
	if err := json.Unmarshal(recLDetail.Body.Bytes(), &lDetail); err != nil {
		t.Fatalf("decode LabelDetailResponse: %v", err)
	}
	if lDetail.Label.Name != utf8Label || len(lDetail.TopValues) != 1 || lDetail.TopValues[0].Value != rawSlashVal {
		t.Errorf("LabelDetailResponse = %+v", lDetail)
	}
	if len(lDetail.Metrics) != 1 || lDetail.Metrics[0] != utf8Metric {
		t.Errorf("LabelDetailResponse.Metrics = %v, want [%q]", lDetail.Metrics, utf8Metric)
	}

	// 5. Invalid IDs and query parameters -> 400 / 404.
	badQueries := []string{
		"/api/v1/sessions/default/metrics?page=0",
		"/api/v1/sessions/default/metrics?limit=0",
		"/api/v1/sessions/default/metrics?limit=201",
		"/api/v1/sessions/default/metrics?sort=bogus",
		"/api/v1/sessions/default/metrics?type=bogus",
		"/api/v1/sessions/default/metrics/0",
		"/api/v1/sessions/default/metrics/notanid",
		fmt.Sprintf("/api/v1/sessions/default/metrics/%d?top_k=0", utf8MetricID),
		fmt.Sprintf("/api/v1/sessions/default/metrics/%d?top_k=101", utf8MetricID),
		"/api/v1/sessions/default/labels?sort=bogus",
		"/api/v1/sessions/default/labels/0",
		fmt.Sprintf("/api/v1/sessions/default/labels/%d?top_k=101", utf8LabelID),
	}
	for _, u := range badQueries {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, u, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("GET %s status = %d, want 400", u, rec.Code)
		}
	}

	// > uint32 max ID does not truncate/alias ID 1 -> 404.
	recBig := httptest.NewRecorder()
	h.ServeHTTP(recBig, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/sessions/default/metrics/%d", uint64(1)<<32+utf8MetricID), nil))
	if recBig.Code != http.StatusNotFound {
		t.Errorf("overflow uint64 metric_id status = %d, want 404", recBig.Code)
	}
}

func TestRulesValidatePutDownloadEmitAndPurge(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)

	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "app_http_requests_total"},
				{Name: "pod", Value: "web-1"},
			},
			SampleCount: 4,
			HasNonStale: true,
		},
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "app_http_requests_total"},
				{Name: "pod", Value: "web-2"},
			},
			SampleCount: 4,
			HasNonStale: true,
		},
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "app_debug_total"},
				{Name: "pod", Value: "web-1"},
			},
			SampleCount: 4,
			HasNonStale: true,
		},
	})

	candidate := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetric, Enabled: true, Metric: "app_debug_total", MatchType: rules.MatchExact, Comment: "Drop debug"},
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
		},
	}
	candidateJSON, _ := json.Marshal(candidate)

	// 1. Dry-run POST /rules/validate -> 200 valid=true with prediction, does not mutate rules.
	reqVal := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/rules/validate", bytes.NewReader(candidateJSON))
	reqVal.Header.Set("Content-Type", "application/json")
	reqVal.Header.Set(session.HeaderCSRF, "1")
	recVal := httptest.NewRecorder()
	h.ServeHTTP(recVal, reqVal)
	if recVal.Code != http.StatusOK {
		t.Fatalf("POST /rules/validate status = %d (%s)", recVal.Code, recVal.Body.String())
	}
	var valResp RulesValidateResponse
	if err := json.Unmarshal(recVal.Body.Bytes(), &valResp); err != nil {
		t.Fatalf("decode RulesValidateResponse: %v", err)
	}
	if !valResp.Valid || len(valResp.FieldErrors) != 0 || valResp.Prediction == nil {
		t.Fatalf("RulesValidateResponse = %+v", valResp)
	}
	if valResp.Prediction.BeforeSeries != 3 || valResp.Prediction.DroppedSeries != 1 || valResp.Prediction.CollapsedSeries != 1 || valResp.Prediction.AfterSeries != 1 {
		t.Errorf("dry-run prediction = %+v, want before=3 dropped=1 collapsed=1 after=1", valResp.Prediction)
	}

	// Confirm rules still at revision 0.
	recGet0 := httptest.NewRecorder()
	h.ServeHTTP(recGet0, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/rules", nil))
	var rules0 RulesResponse
	_ = json.Unmarshal(recGet0.Body.Bytes(), &rules0)
	if rules0.Revision != 0 || len(rules0.RuleSet.Rules) != 0 {
		t.Fatalf("dry-run mutated rules: %+v", rules0)
	}

	// 2. Invalid ruleset on validate -> 200 valid=false; on PUT -> 422 ValidationErrorResponse.
	badRules := `{"schema_version":1,"rules":[{"kind":"drop_metric_label","enabled":true,"metric":"app_http_requests_total","match_type":"exact","label":"__name__"}]}`
	reqBadVal := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/rules/validate", strings.NewReader(badRules))
	reqBadVal.Header.Set("Content-Type", "application/json")
	reqBadVal.Header.Set(session.HeaderCSRF, "1")
	recBadVal := httptest.NewRecorder()
	h.ServeHTTP(recBadVal, reqBadVal)
	if recBadVal.Code != http.StatusOK {
		t.Fatalf("invalid POST /rules/validate status = %d, want 200", recBadVal.Code)
	}
	var badValResp RulesValidateResponse
	_ = json.Unmarshal(recBadVal.Body.Bytes(), &badValResp)
	if badValResp.Valid || len(badValResp.FieldErrors) == 0 || badValResp.Prediction != nil {
		t.Errorf("invalid RulesValidateResponse = %+v", badValResp)
	}

	reqBadPut := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", strings.NewReader(badRules))
	reqBadPut.Header.Set("Content-Type", "application/json")
	reqBadPut.Header.Set(session.HeaderCSRF, "1")
	recBadPut := httptest.NewRecorder()
	h.ServeHTTP(recBadPut, reqBadPut)
	if recBadPut.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid PUT /rules status = %d, want 422", recBadPut.Code)
	}
	var badPutResp ValidationErrorResponse
	_ = json.Unmarshal(recBadPut.Body.Bytes(), &badPutResp)
	if badPutResp.Error.Code != "validation_failed" || len(badPutResp.FieldErrors) == 0 {
		t.Errorf("422 ValidationErrorResponse = %+v", badPutResp)
	}

	// 3. Oversize > 1 MiB on PUT /rules and POST /rules/validate -> 413 payload_too_large.
	hugeBody := `{"schema_version":1,"rules":[` + strings.Repeat(" ", config.MaxRulesBodyBytes+32) + `]}`
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPut, "/api/v1/sessions/default/rules"},
		{http.MethodPost, "/api/v1/sessions/default/rules/validate"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(hugeBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%s %s oversize status = %d, want 413", tc.method, tc.path, rec.Code)
		}
	}

	// 4. Valid PUT /rules -> 200 with generated IDs, revision=1, fresh prediction.
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", bytes.NewReader(candidateJSON))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set(session.HeaderCSRF, "1")
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d (%s)", recPut.Code, recPut.Body.String())
	}
	var putResp RulesPutResponse
	if err := json.Unmarshal(recPut.Body.Bytes(), &putResp); err != nil {
		t.Fatalf("decode RulesPutResponse: %v", err)
	}
	if putResp.Revision != 1 || len(putResp.RuleSet.Rules) != 2 || putResp.RuleSet.Rules[0].ID == "" || putResp.RuleSet.Rules[1].ID == "" {
		t.Fatalf("PUT response rules/revision unexpected: %+v", putResp)
	}
	if putResp.Prediction.DroppedSeries != 1 || putResp.Prediction.CollapsedSeries != 1 || len(putResp.Prediction.CollisionWarnings) != 1 {
		t.Errorf("PUT prediction = %+v", putResp.Prediction)
	}

	// 5. GET /rules?download=true returns unwrapped RuleSet JSON that round-trips into PUT /rules.
	recDL := httptest.NewRecorder()
	h.ServeHTTP(recDL, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/rules?download=true", nil))
	if recDL.Code != http.StatusOK {
		t.Fatalf("GET /rules?download=true status = %d", recDL.Code)
	}
	if got := recDL.Header().Get("Content-Disposition"); got != `attachment; filename="cardiscope-rules.v1.json"` {
		t.Errorf("Content-Disposition = %q", got)
	}
	reqRT := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", bytes.NewReader(recDL.Body.Bytes()))
	reqRT.Header.Set("Content-Type", "application/json")
	reqRT.Header.Set(session.HeaderCSRF, "1")
	recRT := httptest.NewRecorder()
	h.ServeHTTP(recRT, reqRT)
	if recRT.Code != http.StatusOK {
		t.Fatalf("round-trip PUT /rules status = %d (%s)", recRT.Code, recRT.Body.String())
	}

	// 6. GET /emit/alloy (JSON and ?download=true with Fleet options, plus 400 on invalid options).
	recAlloyJSON := httptest.NewRecorder()
	h.ServeHTTP(recAlloyJSON, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/alloy", nil))
	if recAlloyJSON.Code != http.StatusOK {
		t.Fatalf("GET /emit/alloy status = %d", recAlloyJSON.Code)
	}
	var alloyResp AlloyEmitResponse
	if err := json.Unmarshal(recAlloyJSON.Body.Bytes(), &alloyResp); err != nil {
		t.Fatalf("decode AlloyEmitResponse: %v", err)
	}
	if !strings.Contains(alloyResp.Content, `prometheus.relabel "cardiscope_drop"`) || !strings.Contains(alloyResp.Content, `app_debug_total`) {
		t.Errorf("unexpected Alloy output: %q", alloyResp.Content)
	}

	recAlloyDL := httptest.NewRecorder()
	h.ServeHTTP(recAlloyDL, httptest.NewRequest(http.MethodGet, `/api/v1/sessions/default/emit/alloy?component_label=edge_filter&forward_to=prometheus.remote_write.prod.receiver&fleet_pipeline=true&pipeline_name=demo-pipe&matcher=env%3D%22staging%22&matcher=tier%3D%22web%22&download=true`, nil))
	if recAlloyDL.Code != http.StatusOK {
		t.Fatalf("GET /emit/alloy?download=true status = %d (%s)", recAlloyDL.Code, recAlloyDL.Body.String())
	}
	if ct := recAlloyDL.Header().Get("Content-Type"); ct != "text/plain; charset=utf-8" {
		t.Errorf("Alloy download Content-Type = %q", ct)
	}
	if cd := recAlloyDL.Header().Get("Content-Disposition"); cd != `attachment; filename="relabel.alloy"` {
		t.Errorf("Alloy download Content-Disposition = %q", cd)
	}
	if !strings.Contains(recAlloyDL.Body.String(), "// Fleet Management pipeline: demo-pipe") || !strings.Contains(recAlloyDL.Body.String(), `env="staging", tier="web"`) {
		t.Errorf("Alloy Fleet download body = %q", recAlloyDL.Body.String())
	}

	// Invalid Alloy option -> 400 without echoing arbitrary invalid value.
	recBadAlloy := httptest.NewRecorder()
	h.ServeHTTP(recBadAlloy, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/alloy?forward_to=bad_injection_token", nil))
	if recBadAlloy.Code != http.StatusBadRequest {
		t.Errorf("invalid Alloy emit status = %d, want 400", recBadAlloy.Code)
	}
	if strings.Contains(recBadAlloy.Body.String(), "bad_injection_token") {
		t.Errorf("400 error echoed untrusted query value: %s", recBadAlloy.Body.String())
	}

	// 7. Purge clears catalogue while preserving rules.
	reqPurge := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/purge", nil)
	reqPurge.Header.Set(session.HeaderCSRF, "1")
	recPurge := httptest.NewRecorder()
	h.ServeHTTP(recPurge, reqPurge)
	if recPurge.Code != http.StatusOK {
		t.Fatalf("POST /purge status = %d (%s)", recPurge.Code, recPurge.Body.String())
	}
	var purgeResp PurgeResponse
	if err := json.Unmarshal(recPurge.Body.Bytes(), &purgeResp); err != nil || !purgeResp.Purged {
		t.Errorf("PurgeResponse = %+v, err=%v", purgeResp, err)
	}
	recAfterPurge := httptest.NewRecorder()
	h.ServeHTTP(recAfterPurge, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/summary", nil))
	var sumAfterPurge SummaryResponse
	_ = json.Unmarshal(recAfterPurge.Body.Bytes(), &sumAfterPurge)
	if sumAfterPurge.Ingest.CapturedSeries != 0 {
		t.Errorf("CapturedSeries after purge = %d, want 0", sumAfterPurge.Ingest.CapturedSeries)
	}
}

func TestSingleExpositionNullDPMAndErrorEnvelopes(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)

	seedBatch(t, store, pipeline.ProtocolExposition, now, []pipeline.SeriesRecord{
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "demo_one_shot_total"}},
			SampleCount: 1,
			HasNonStale: true,
		},
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/summary", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /summary status = %d", rec.Code)
	}
	var sum SummaryResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &sum)
	if sum.Ingest.EstimatedDPM != nil || sum.Prediction.AlloyProjectedDPM != nil {
		t.Errorf("single exposition scrape should produce null DPM, got ingest=%v alloy=%v", sum.Ingest.EstimatedDPM, sum.Prediction.AlloyProjectedDPM)
	}

	// Unknown route -> 404 JSON ErrorResponse
	rec404 := httptest.NewRecorder()
	h.ServeHTTP(rec404, httptest.NewRequest(http.MethodGet, "/api/v1/unknown", nil))
	if rec404.Code != http.StatusNotFound {
		t.Errorf("unknown API route status = %d, want 404", rec404.Code)
	}
	var err404 ErrorResponse
	if err := json.Unmarshal(rec404.Body.Bytes(), &err404); err != nil || err404.Error.Code != "not_found" {
		t.Errorf("404 ErrorResponse = %+v, err=%v", err404, err)
	}

	// Wrong method -> 405 JSON ErrorResponse with Allow header
	req405 := httptest.NewRequest(http.MethodDelete, "/api/v1/sessions/default/summary", nil)
	req405.Header.Set(session.HeaderCSRF, "1")
	rec405 := httptest.NewRecorder()
	h.ServeHTTP(rec405, req405)
	if rec405.Code != http.StatusMethodNotAllowed {
		t.Errorf("DELETE /summary status = %d, want 405", rec405.Code)
	}
	if rec405.Header().Get("Allow") != http.MethodGet {
		t.Errorf("405 Allow header = %q, want GET", rec405.Header().Get("Allow"))
	}
	var err405 ErrorResponse
	if err := json.Unmarshal(rec405.Body.Bytes(), &err405); err != nil || err405.Error.Code != "method_not_allowed" {
		t.Errorf("405 ErrorResponse = %+v, err=%v", err405, err)
	}
}

func TestSortingPaginationEmptyArraysAndAfterSeries(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)

	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "z_high_series"}, {Name: "env", Value: "a"}, {Name: "host", Value: "h1"}},
			SampleCount: 1,
			HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "z_high_series"}, {Name: "env", Value: "a"}, {Name: "host", Value: "h2"}},
			SampleCount: 1,
			HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "a_high_dpm"}, {Name: "env", Value: "b"}},
			SampleCount: 20,
			HasNonStale: true,
		},
	})

	// Check every metrics sort order.
	sortFirst := map[string]string{
		"series_desc": "z_high_series",
		"series_asc":  "a_high_dpm",
		"name_asc":    "a_high_dpm",
		"dpm_desc":    "a_high_dpm",
	}
	for sortBy, wantFirst := range sortFirst {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/metrics?sort="+sortBy, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics?sort=%s status = %d", sortBy, rec.Code)
		}
		var resp MetricsResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		if len(resp.Items) != 2 || resp.Items[0].Name != wantFirst {
			t.Errorf("metrics sort=%s first=%q, want %q", sortBy, resp.Items[0].Name, wantFirst)
		}
	}

	// Out-of-range page must serialise items as JSON [] (never null).
	recPage := httptest.NewRecorder()
	h.ServeHTTP(recPage, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/metrics?page=99&limit=10", nil))
	if !strings.Contains(recPage.Body.String(), `"items":[]`) {
		t.Errorf("out-of-range metrics page did not encode empty array: %s", recPage.Body.String())
	}

	// Check every labels sort order: env has 2 distinct values across 2 metrics; host has 2 distinct values across 1 metric.
	labelSortFirst := map[string]string{
		"values_desc":  "env",
		"metrics_desc": "env",
		"name_asc":     "env",
	}
	for sortBy, wantFirst := range labelSortFirst {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/labels?sort="+sortBy, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /labels?sort=%s status = %d", sortBy, rec.Code)
		}
		var resp LabelsResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		if len(resp.Items) != 2 || resp.Items[0].Name != wantFirst {
			t.Errorf("labels sort=%s items=%+v, want first=%q", sortBy, resp.Items, wantFirst)
		}
	}

	// Apply drop_metric_label on z_high_series via Bearer token (without CSRF header) and verify AfterSeries updates.
	body := `{"schema_version":1,"rules":[{"kind":"drop_metric_label","enabled":true,"metric":"z_high_series","match_type":"exact","label":"host"}]}`
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", strings.NewReader(body))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set("Authorization", "Bearer synthetic-token-ok")
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules with Bearer status = %d (%s)", recPut.Code, recPut.Body.String())
	}

	recM := httptest.NewRecorder()
	h.ServeHTTP(recM, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/metrics?q=z_high", nil))
	var mResp MetricsResponse
	_ = json.Unmarshal(recM.Body.Bytes(), &mResp)
	if len(mResp.Items) != 1 || mResp.Items[0].ActiveSeries != 2 || mResp.Items[0].AfterSeries != 1 {
		t.Errorf("after rule MetricRow = %+v, want active=2 after=1", mResp.Items)
	}
}

func TestPaginationOverflowDoesNotPanic(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)

	paths := []string{
		"/api/v1/sessions/default/metrics?page=184467440737095518",
		"/api/v1/sessions/default/labels?page=184467440737095518",
		"/api/v1/sessions/default/metrics?page=9223372036854775807&limit=200",
		"/api/v1/sessions/default/labels?page=9223372036854775807&limit=200",
	}

	for _, populated := range []bool{false, true} {
		name := "empty_catalogue"
		if populated {
			name = "populated_catalogue"
		}
		t.Run(name, func(t *testing.T) {
			store, h := newTestAPI(t, now)
			if populated {
				seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
					{
						Labels: []pipeline.LabelPair{
							{Name: "__name__", Value: "demo_overflow_total"},
							{Name: "env", Value: "staging"},
						},
						SampleCount: 1,
						HasNonStale: true,
					},
				})
			}

			for _, path := range paths {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
				if rec.Code != http.StatusOK {
					t.Errorf("GET %s status = %d, want 200 (body=%s)", path, rec.Code, rec.Body.String())
				}
				if !strings.Contains(rec.Body.String(), `"items":[]`) {
					t.Errorf("GET %s body = %s, want empty items array", path, rec.Body.String())
				}
			}
		})
	}
}

func TestRulesValidationResponsesAreContentFree(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	_, h := newTestAPI(t, now)

	const (
		regexSentinel = "SENTINEL_REGEX_VAL_99"
		kindSentinel  = "kind_SENTINEL_99"
		aggSentinel   = "agg_SENTINEL_99"
		idSentinel    = "SENTINEL_CTRL_ID_99"
	)

	payload, err := json.Marshal(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{
				ID:      "rule-regex",
				Kind:    rules.KindDropSeries,
				Enabled: true,
				Label:   "env",
				Regex:   "[unclosed_" + regexSentinel,
			},
			{
				ID:      "rule-kind",
				Kind:    kindSentinel,
				Enabled: true,
			},
			{
				ID:           "rule-agg",
				Kind:         rules.KindDropMetricLabel,
				Enabled:      true,
				Metric:       "demo_requests_total",
				MatchType:    rules.MatchExact,
				Label:        "pod",
				Aggregations: []string{aggSentinel},
			},
			{
				ID:        "bad\x00_" + idSentinel,
				Kind:      rules.KindDropMetric,
				Enabled:   true,
				Metric:    "demo_requests_total",
				MatchType: rules.MatchExact,
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	sentinels := []string{regexSentinel, kindSentinel, aggSentinel, idSentinel}

	checkErrors := func(t *testing.T, body string, fieldErrs []FieldError) {
		t.Helper()
		for _, s := range sentinels {
			if strings.Contains(body, s) {
				t.Errorf("HTTP response body leaked sentinel %q: %s", s, body)
			}
		}
		var sawRegexCategory, sawKind, sawAgg, sawID bool
		for _, fe := range fieldErrs {
			switch fe.Field {
			case "regex":
				if strings.Contains(fe.Message, "missing closing ]") {
					sawRegexCategory = true
				}
			case "kind":
				if fe.Message == "unsupported rule kind" {
					sawKind = true
				}
			case "aggregations":
				if strings.Contains(fe.Message, "unsupported aggregation") {
					sawAgg = true
				}
			case "id":
				if fe.RuleID == "" {
					sawID = true
				}
			}
		}
		if !sawRegexCategory || !sawKind || !sawAgg || !sawID {
			t.Errorf("missing expected structured field errors (regex=%v kind=%v agg=%v id=%v): %+v",
				sawRegexCategory, sawKind, sawAgg, sawID, fieldErrs)
		}
	}

	t.Run("PUT /rules returns 422 without echoing sentinels", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("PUT /rules status = %d, want 422 (%s)", rec.Code, rec.Body.String())
		}
		var verr ValidationErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &verr); err != nil {
			t.Fatalf("decode ValidationErrorResponse: %v", err)
		}
		checkErrors(t, rec.Body.String(), verr.FieldErrors)
	})

	t.Run("POST /rules/validate returns 200 valid=false without echoing sentinels", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/rules/validate", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /rules/validate status = %d, want 200 (%s)", rec.Code, rec.Body.String())
		}
		var resp RulesValidateResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode RulesValidateResponse: %v", err)
		}
		if resp.Valid {
			t.Fatal("expected valid=false")
		}
		checkErrors(t, rec.Body.String(), resp.FieldErrors)
	})
}

func TestExpositionIngestEmitAdaptiveMetricsAndSummary(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	curNow := now
	readiness := selfobs.NewReadiness()
	limiter := ingest.NewLimiter()
	store := session.NewStore(session.StoreOptions{
		Config: config.Defaults(),
		Now:    func() time.Time { return curNow },
	})
	t.Cleanup(store.Close)
	h := session.CSRF(NewHandler(Options{
		Store:     store,
		Limiter:   limiter,
		Readiness: readiness,
		Now:       func() time.Time { return curNow },
	}))

	// 1. CSRF enforced (403 without header).
	reqNoCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader("up 1\n"))
	reqNoCSRF.Header.Set("Content-Type", "text/plain")
	recNoCSRF := httptest.NewRecorder()
	h.ServeHTTP(recNoCSRF, reqNoCSRF)
	if recNoCSRF.Code != http.StatusForbidden {
		t.Fatalf("missing CSRF status = %d, want 403", recNoCSRF.Code)
	}

	// 2. Wrong Content-Type -> 415 unsupported_media_type.
	reqBadCT := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader(`{}`))
	reqBadCT.Header.Set("Content-Type", "application/json")
	reqBadCT.Header.Set(session.HeaderCSRF, "1")
	recBadCT := httptest.NewRecorder()
	h.ServeHTTP(recBadCT, reqBadCT)
	if recBadCT.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("wrong Content-Type status = %d, want 415", recBadCT.Code)
	}

	// 3. Oversized payload > 8 MiB -> 413 payload_too_large.
	oversized := bytes.Repeat([]byte("a"), config.MaxRequestBytes+1)
	req413 := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", bytes.NewReader(oversized))
	req413.Header.Set("Content-Type", "text/plain")
	req413.Header.Set(session.HeaderCSRF, "1")
	rec413 := httptest.NewRecorder()
	h.ServeHTTP(rec413, req413)
	if rec413.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf(">8 MiB status = %d, want 413", rec413.Code)
	}

	// 4. Malformed payload -> 400 invalid_request without leaking raw label values.
	const secretVal = "do-not-echo-this-secret-label-value"
	badBody := fmt.Sprintf("demo_metric{k=%q} not_a_float\n", secretVal)
	req400 := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader(badBody))
	req400.Header.Set("Content-Type", "text/plain")
	req400.Header.Set(session.HeaderCSRF, "1")
	rec400 := httptest.NewRecorder()
	h.ServeHTTP(rec400, req400)
	if rec400.Code != http.StatusBadRequest {
		t.Fatalf("malformed exposition status = %d, want 400", rec400.Code)
	}
	if strings.Contains(rec400.Body.String(), secretVal) {
		t.Fatalf("400 error echoed raw label value: %s", rec400.Body.String())
	}
	var err400 ErrorResponse
	if err := json.Unmarshal(rec400.Body.Bytes(), &err400); err != nil || err400.Error.Code != "invalid_request" || !strings.Contains(err400.Error.Message, "line 1") {
		t.Fatalf("unexpected 400 envelope: %+v (%s)", err400, rec400.Body.String())
	}

	// 5. First exposition scrape (text/plain): single scrape -> estimated_dpm & am_projected_dpm are null.
	firstPayload := strings.Join([]string{
		"# HELP app_http_requests_total Total HTTP requests",
		"# TYPE app_http_requests_total counter",
		`app_http_requests_total{pod="p1",route="/a"} 10`,
		`app_http_requests_total{pod="p2",route="/a"} 15`,
		"# TYPE debug_events gauge",
		`debug_events{pod="p1"} 1`,
	}, "\n")
	reqIngest1 := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader(firstPayload))
	reqIngest1.Header.Set("Content-Type", "text/plain; version=0.0.4")
	reqIngest1.Header.Set(session.HeaderCSRF, "1")
	recIngest1 := httptest.NewRecorder()
	h.ServeHTTP(recIngest1, reqIngest1)
	if recIngest1.Code != http.StatusOK {
		t.Fatalf("first exposition ingest status = %d (%s)", recIngest1.Code, recIngest1.Body.String())
	}
	var ingResp1 ExpositionIngestResponse
	if err := json.Unmarshal(recIngest1.Body.Bytes(), &ingResp1); err != nil {
		t.Fatalf("decode ExpositionIngestResponse: %v", err)
	}
	if ingResp1.SeriesIngested != 3 || ingResp1.MetricsUpdated != 2 {
		t.Fatalf("first ingest resp = %+v, want {3 2}", ingResp1)
	}
	if got := limiter.PoolA.GlobalUsed(); got != 0 {
		t.Fatalf("PoolA leaked %d bytes after exposition ingest", got)
	}

	// Apply rules: drop debug_events, drop pod on app_http_requests_total.
	rulesBody := `{"schema_version":1,"rules":[{"kind":"drop_metric","enabled":true,"metric":"debug_events","match_type":"exact"},{"kind":"drop_metric_label","enabled":true,"metric":"app_http_requests_total","match_type":"exact","label":"pod"}]}`
	reqRules := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", strings.NewReader(rulesBody))
	reqRules.Header.Set("Content-Type", "application/json")
	reqRules.Header.Set(session.HeaderCSRF, "1")
	recRules := httptest.NewRecorder()
	h.ServeHTTP(recRules, reqRules)
	if recRules.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d (%s)", recRules.Code, recRules.Body.String())
	}

	recSum1 := httptest.NewRecorder()
	h.ServeHTTP(recSum1, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/summary", nil))
	var sum1 SummaryResponse
	_ = json.Unmarshal(recSum1.Body.Bytes(), &sum1)
	if sum1.Ingest.EstimatedDPM != nil || sum1.Prediction.AlloyProjectedDPM != nil || sum1.Prediction.AMProjectedDPM != nil {
		t.Fatalf("single exposition scrape should have null DPMs, got ingest=%v alloy=%v am=%v",
			sum1.Ingest.EstimatedDPM, sum1.Prediction.AlloyProjectedDPM, sum1.Prediction.AMProjectedDPM)
	}
	if sum1.Prediction.AMProjectedSeries == nil || *sum1.Prediction.AMProjectedSeries != 1 ||
		sum1.Prediction.AMBillableEquiv == nil || *sum1.Prediction.AMBillableEquiv != 1.0 {
		t.Fatalf("single scrape AM projection mismatch: %+v", sum1.Prediction)
	}

	// 6. Second exposition scrape 30s later (application/openmetrics-text) -> numeric DPM!
	curNow = now.Add(30 * time.Second)
	secondPayload := strings.Join([]string{
		"# TYPE app_http_requests counter",
		`app_http_requests_total{pod="p1",route="/a"} 20`,
		`app_http_requests_total{pod="p2",route="/a"} 25`,
		"# TYPE debug_events gauge",
		`debug_events{pod="p1"} 2`,
		"# EOF",
	}, "\n")
	reqIngest2 := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader(secondPayload))
	reqIngest2.Header.Set("Content-Type", "application/openmetrics-text; version=1.0.0")
	reqIngest2.Header.Set(session.HeaderCSRF, "1")
	recIngest2 := httptest.NewRecorder()
	h.ServeHTTP(recIngest2, reqIngest2)
	if recIngest2.Code != http.StatusOK {
		t.Fatalf("second exposition ingest status = %d (%s)", recIngest2.Code, recIngest2.Body.String())
	}

	recSum2 := httptest.NewRecorder()
	h.ServeHTTP(recSum2, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/summary", nil))
	var sum2 SummaryResponse
	_ = json.Unmarshal(recSum2.Body.Bytes(), &sum2)
	if sum2.Ingest.EstimatedDPM == nil || sum2.Prediction.AMProjectedDPM == nil || *sum2.Prediction.AMProjectedDPM != 1.0 {
		t.Fatalf("second scrape expected numeric AMProjectedDPM=1.0, got ingest=%v am=%v",
			sum2.Ingest.EstimatedDPM, sum2.Prediction.AMProjectedDPM)
	}

	// 7. GET /emit/adaptive-metrics (wrapped JSON and ?download=true unwrapped array).
	recAM := httptest.NewRecorder()
	h.ServeHTTP(recAM, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/adaptive-metrics", nil))
	if recAM.Code != http.StatusOK {
		t.Fatalf("GET /emit/adaptive-metrics status = %d (%s)", recAM.Code, recAM.Body.String())
	}
	var amResp AdaptiveMetricsEmitResponse
	if err := json.Unmarshal(recAM.Body.Bytes(), &amResp); err != nil {
		t.Fatalf("decode AdaptiveMetricsEmitResponse: %v", err)
	}
	if len(amResp.Rules) != 2 || len(amResp.Expressibility.Items) != 2 {
		t.Fatalf("unexpected AM response: %+v", amResp)
	}

	recAMDown := httptest.NewRecorder()
	h.ServeHTTP(recAMDown, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/adaptive-metrics?download=true", nil))
	if recAMDown.Code != http.StatusOK {
		t.Fatalf("GET /emit/adaptive-metrics?download=true status = %d", recAMDown.Code)
	}
	if got := recAMDown.Header().Get("Content-Disposition"); got != `attachment; filename="adaptive-metrics-rules.json"` {
		t.Errorf("AM download Content-Disposition = %q", got)
	}
	var unwrappedAM []emit.AggregationRule
	if err := json.Unmarshal(recAMDown.Body.Bytes(), &unwrappedAM); err != nil || len(unwrappedAM) != 2 {
		t.Fatalf("unwrapped AM download mismatch: err=%v body=%s", err, recAMDown.Body.String())
	}

	// 8. GET /emit/summary (wrapped JSON and ?download=true text/markdown).
	recMDSum := httptest.NewRecorder()
	h.ServeHTTP(recMDSum, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/summary", nil))
	if recMDSum.Code != http.StatusOK {
		t.Fatalf("GET /emit/summary status = %d", recMDSum.Code)
	}
	var sumEmit SummaryEmitResponse
	if err := json.Unmarshal(recMDSum.Body.Bytes(), &sumEmit); err != nil {
		t.Fatalf("decode SummaryEmitResponse: %v", err)
	}
	if !strings.Contains(sumEmit.Markdown, "# cardiscope Change Summary") ||
		!strings.Contains(sumEmit.Markdown, "app_http_requests_total") ||
		strings.Contains(strings.ToLower(sumEmit.Markdown), "redaction") {
		t.Fatalf("unexpected Markdown summary:\n%s", sumEmit.Markdown)
	}

	recMDSumDown := httptest.NewRecorder()
	h.ServeHTTP(recMDSumDown, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/summary?download=true", nil))
	if recMDSumDown.Code != http.StatusOK {
		t.Fatalf("GET /emit/summary?download=true status = %d", recMDSumDown.Code)
	}
	if got := recMDSumDown.Header().Get("Content-Type"); got != "text/markdown; charset=utf-8" {
		t.Errorf("summary download Content-Type = %q", got)
	}
	if got := recMDSumDown.Header().Get("Content-Disposition"); got != `attachment; filename="cardiscope-summary.md"` {
		t.Errorf("summary download Content-Disposition = %q", got)
	}
	if got := recMDSumDown.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("summary download missing nosniff: %q", got)
	}
	if recMDSumDown.Body.String() != sumEmit.Markdown {
		t.Errorf("summary download body mismatch against JSON markdown")
	}

	// 9. Drain check -> 503 draining.
	readiness.SetDraining()
	reqDrain := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader("up 1\n"))
	reqDrain.Header.Set("Content-Type", "text/plain")
	reqDrain.Header.Set(session.HeaderCSRF, "1")
	recDrain := httptest.NewRecorder()
	h.ServeHTTP(recDrain, reqDrain)
	if recDrain.Code != http.StatusServiceUnavailable || recDrain.Header().Get("Retry-After") != "5" {
		t.Fatalf("draining exposition status=%d retry=%q, want 503 Retry-After:5", recDrain.Code, recDrain.Header().Get("Retry-After"))
	}
}

func TestAuthEndpointsMultiSessionIsolationAndRateLimits(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	curNow := now
	adminTok := strings.Repeat("m", config.MinAdminTokenBytes)

	// 1. Loopback mode: POST /auth/login returns 400 invalid_request; DELETE /sessions/default returns 409 conflict.
	_, loopH := newTestAPI(t, curNow)
	reqLoopLogin := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"token":"anything"}`))
	reqLoopLogin.Header.Set("Content-Type", "application/json")
	reqLoopLogin.Header.Set(session.HeaderCSRF, "1")
	recLoopLogin := httptest.NewRecorder()
	loopH.ServeHTTP(recLoopLogin, reqLoopLogin)
	if recLoopLogin.Code != http.StatusBadRequest {
		t.Fatalf("loopback POST /auth/login status = %d, want 400 (%s)", recLoopLogin.Code, recLoopLogin.Body.String())
	}

	reqDelDef := httptest.NewRequest(http.MethodDelete, "/api/v1/sessions/default", nil)
	reqDelDef.Header.Set(session.HeaderCSRF, "1")
	recDelDef := httptest.NewRecorder()
	loopH.ServeHTTP(recDelDef, reqDelDef)
	if recDelDef.Code != http.StatusConflict {
		t.Fatalf("loopback DELETE /sessions/default status = %d, want 409 (%s)", recDelDef.Code, recDelDef.Body.String())
	}

	// 2. Auth-enabled store with max_sessions=2.
	cfg := config.Defaults()
	cfg.AdminToken = adminTok
	cfg.ResolvedAdminToken = adminTok
	cfg.MaxSessions = 2
	store := session.NewStore(session.StoreOptions{
		Config: cfg,
		Now:    func() time.Time { return curNow },
	})
	t.Cleanup(store.Close)
	h := session.CSRF(NewHandler(Options{
		Store: store,
		Now:   func() time.Time { return curNow },
	}))

	// Unauthenticated GET /api/v1/auth/me -> 401 unauthenticated.
	recMeUnauth := httptest.NewRecorder()
	h.ServeHTTP(recMeUnauth, httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil))
	if recMeUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /auth/me status = %d, want 401", recMeUnauth.Code)
	}

	// Oversized POST /api/v1/auth/login (> 4 KiB) -> 413 payload_too_large.
	hugeLogin := `{"token":"` + strings.Repeat("x", config.MaxLoginBodyBytes+32) + `"}`
	reqHuge := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(hugeLogin))
	reqHuge.Header.Set("Content-Type", "application/json")
	reqHuge.Header.Set(session.HeaderCSRF, "1")
	recHuge := httptest.NewRecorder()
	h.ServeHTTP(recHuge, reqHuge)
	if recHuge.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize login status = %d, want 413", recHuge.Code)
	}

	// Admin cookie login (sending X-Forwarded-Proto: https must NOT set Secure when -cookie-secure is false).
	loginAs := func(tok string) (*httptest.ResponseRecorder, *http.Cookie) {
		body, _ := json.Marshal(LoginRequest{Token: tok})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		req.Header.Set("X-Forwarded-Proto", "https")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var sid *http.Cookie
		for _, c := range rec.Result().Cookies() {
			if c.Name == session.CookieName {
				sid = c
			}
		}
		return rec, sid
	}

	recAdminLogin, adminCookie := loginAs(adminTok)
	if recAdminLogin.Code != http.StatusOK || adminCookie == nil {
		t.Fatalf("admin login status=%d cookie=%v body=%s", recAdminLogin.Code, adminCookie, recAdminLogin.Body.String())
	}
	if adminCookie.Secure {
		t.Errorf("login cookie set Secure=true from spoofable X-Forwarded-Proto when CookieSecure=false")
	}
	var adminMe AuthMeResponse
	if err := json.Unmarshal(recAdminLogin.Body.Bytes(), &adminMe); err != nil {
		t.Fatalf("decode admin AuthMeResponse: %v", err)
	}
	if !adminMe.AuthEnabled || adminMe.Scope != "admin" || adminMe.SessionID != "" {
		t.Errorf("admin AuthMeResponse = %+v", adminMe)
	}

	// Admin creates team-alpha and team-beta via cookie + CSRF.
	createSession := func(payload string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		req.AddCookie(adminCookie)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	recAlpha := createSession(`{"id":"team-alpha","ttl_seconds":3600,"included_dpm":2.0}`)
	if recAlpha.Code != http.StatusCreated {
		t.Fatalf("create team-alpha status=%d body=%s", recAlpha.Code, recAlpha.Body.String())
	}
	var alphaResp CreateSessionResponse
	if err := json.Unmarshal(recAlpha.Body.Bytes(), &alphaResp); err != nil {
		t.Fatalf("decode CreateSessionResponse: %v", err)
	}
	if alphaResp.Session.ID != "team-alpha" || alphaResp.IngestToken == "" || alphaResp.SessionToken == "" {
		t.Fatalf("unexpected alpha create resp: %+v", alphaResp)
	}

	// Validation errors -> 422 (reserved "default", huge overflow TTL, out-of-range DPM).
	for _, bad := range []string{
		`{"id":"default"}`,
		`{"id":"Bad_ID"}`,
		`{"id":"team-x","ttl_seconds":100}`,
		`{"id":"team-x","ttl_seconds":9223372036854775}`,
		`{"id":"team-x","included_dpm":0}`,
	} {
		recBad := createSession(bad)
		if recBad.Code != http.StatusUnprocessableEntity {
			t.Errorf("create %s status = %d, want 422 (%s)", bad, recBad.Code, recBad.Body.String())
		}
	}

	// Duplicate ID -> 409 conflict.
	if recDup := createSession(`{"id":"team-alpha"}`); recDup.Code != http.StatusConflict {
		t.Errorf("duplicate session status = %d, want 409", recDup.Code)
	}

	recBeta := createSession(`{"id":"team-beta"}`)
	if recBeta.Code != http.StatusCreated {
		t.Fatalf("create team-beta status=%d body=%s", recBeta.Code, recBeta.Body.String())
	}
	var betaResp CreateSessionResponse
	_ = json.Unmarshal(recBeta.Body.Bytes(), &betaResp)

	// Exceeding max_sessions=2 -> 429 limit_exceeded.
	recLimit := createSession(`{"id":"team-gamma"}`)
	if recLimit.Code != http.StatusTooManyRequests {
		t.Errorf("over max_sessions status = %d, want 429", recLimit.Code)
	}
	var errLimit ErrorResponse
	_ = json.Unmarshal(recLimit.Body.Bytes(), &errLimit)
	if errLimit.Error.Code != "limit_exceeded" {
		t.Errorf("over max_sessions error code = %q, want limit_exceeded", errLimit.Error.Code)
	}

	// 3. Write-only ingest_token privilege boundaries.
	recIngLogin, _ := loginAs(alphaResp.IngestToken)
	if recIngLogin.Code != http.StatusUnauthorized {
		t.Errorf("login with ingest_token status = %d, want 401", recIngLogin.Code)
	}

	reqIngMe := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqIngMe.Header.Set("Authorization", "Bearer "+alphaResp.IngestToken)
	recIngMe := httptest.NewRecorder()
	h.ServeHTTP(recIngMe, reqIngMe)
	if recIngMe.Code != http.StatusUnauthorized {
		t.Errorf("GET /auth/me with ingest_token status = %d, want 401", recIngMe.Code)
	}

	forbiddenIngestRoutes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/api/v1/sessions", ""},
		{http.MethodGet, "/api/v1/sessions/team-alpha/summary", ""},
		{http.MethodGet, "/api/v1/sessions/team-alpha/metrics", ""},
		{http.MethodGet, "/api/v1/sessions/team-alpha/labels", ""},
		{http.MethodGet, "/api/v1/sessions/team-alpha/rules", ""},
		{http.MethodPut, "/api/v1/sessions/team-alpha/rules", `{"schema_version":1,"rules":[]}`},
		{http.MethodPost, "/api/v1/sessions/team-alpha/purge", ""},
		{http.MethodGet, "/api/v1/sessions/team-alpha/emit/alloy", ""},
		{http.MethodGet, "/api/v1/sessions/team-alpha/emit/otel", ""},
		{http.MethodGet, "/api/v1/sessions/team-alpha/emit/terraform", ""},
		{http.MethodDelete, "/api/v1/sessions/team-alpha", ""},
		{http.MethodPost, "/api/v1/sessions/team-beta/ingest/exposition", "up 1\n"},
	}
	for _, tc := range forbiddenIngestRoutes {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+alphaResp.IngestToken)
		if tc.method == http.MethodPut {
			req.Header.Set("Content-Type", "application/json")
		} else if tc.body != "" {
			req.Header.Set("Content-Type", "text/plain")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("ingest_token %s %s status = %d, want 403 (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// Basic Auth rejected on exposition & management routes (401).
	reqBasicExp := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-alpha/ingest/exposition", strings.NewReader("up 1\n"))
	reqBasicExp.SetBasicAuth("team-alpha", alphaResp.IngestToken)
	reqBasicExp.Header.Set("Content-Type", "text/plain")
	recBasicExp := httptest.NewRecorder()
	h.ServeHTTP(recBasicExp, reqBasicExp)
	if recBasicExp.Code != http.StatusUnauthorized {
		t.Errorf("Basic Auth on /ingest/exposition status = %d, want 401", recBasicExp.Code)
	}

	// Valid Bearer ingest_token writes ONLY to team-alpha.
	reqIngExp := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-alpha/ingest/exposition", strings.NewReader("alpha_only_metric 1\n"))
	reqIngExp.Header.Set("Authorization", "Bearer "+alphaResp.IngestToken)
	reqIngExp.Header.Set("Content-Type", "text/plain")
	recIngExp := httptest.NewRecorder()
	h.ServeHTTP(recIngExp, reqIngExp)
	if recIngExp.Code != http.StatusOK {
		t.Fatalf("Bearer ingest_token on own exposition status = %d (%s)", recIngExp.Code, recIngExp.Body.String())
	}

	// 4. Session Access login, reload /auth/me, and cross-session isolation.
	recAlphaLogin, alphaCookie := loginAs(alphaResp.SessionToken)
	if recAlphaLogin.Code != http.StatusOK || alphaCookie == nil {
		t.Fatalf("alpha login status=%d cookie=%v", recAlphaLogin.Code, alphaCookie)
	}
	reqAlphaMe := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqAlphaMe.AddCookie(alphaCookie)
	recAlphaMe := httptest.NewRecorder()
	h.ServeHTTP(recAlphaMe, reqAlphaMe)
	var alphaMe AuthMeResponse
	_ = json.Unmarshal(recAlphaMe.Body.Bytes(), &alphaMe)
	if recAlphaMe.Code != http.StatusOK || alphaMe.Scope != "session" || alphaMe.SessionID != "team-alpha" {
		t.Fatalf("alpha /auth/me status=%d body=%+v", recAlphaMe.Code, alphaMe)
	}

	// Session Access CAN read own session and sees ingested metric.
	reqAlphaSum := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-alpha/summary", nil)
	reqAlphaSum.AddCookie(alphaCookie)
	recAlphaSum := httptest.NewRecorder()
	h.ServeHTTP(recAlphaSum, reqAlphaSum)
	var alphaSum SummaryResponse
	_ = json.Unmarshal(recAlphaSum.Body.Bytes(), &alphaSum)
	if recAlphaSum.Code != http.StatusOK || alphaSum.Ingest.CapturedSeries != 1 {
		t.Fatalf("alpha summary status=%d ingest=%+v", recAlphaSum.Code, alphaSum.Ingest)
	}
	for _, ownPath := range []string{
		"/api/v1/sessions/team-alpha/emit/otel",
		"/api/v1/sessions/team-alpha/emit/terraform",
	} {
		reqOwn := httptest.NewRequest(http.MethodGet, ownPath, nil)
		reqOwn.AddCookie(alphaCookie)
		recOwn := httptest.NewRecorder()
		h.ServeHTTP(recOwn, reqOwn)
		if recOwn.Code != http.StatusOK {
			t.Errorf("session_token GET %s status = %d, want 200 (%s)", ownPath, recOwn.Code, recOwn.Body.String())
		}
	}

	// Session Access CANNOT access team-beta, nonexistent sessions, or admin endpoints.
	forbiddenSessionRoutes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/sessions"},
		{http.MethodPost, "/api/v1/sessions"},
		{http.MethodDelete, "/api/v1/sessions/team-alpha"},
		{http.MethodGet, "/api/v1/sessions/team-beta/summary"},
		{http.MethodGet, "/api/v1/sessions/team-beta/emit/otel"},
		{http.MethodGet, "/api/v1/sessions/team-beta/emit/terraform"},
		{http.MethodGet, "/api/v1/sessions/does-not-exist/summary"},
		{http.MethodPost, "/api/v1/sessions/team-beta/purge"},
	}
	for _, tc := range forbiddenSessionRoutes {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.AddCookie(alphaCookie)
		if tc.method != http.MethodGet {
			req.Header.Set(session.HeaderCSRF, "1")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("session_token %s %s status = %d, want 403", tc.method, tc.path, rec.Code)
		}
	}

	// team-beta sees 0 series (full isolation from team-alpha).
	reqBetaSum := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-beta/summary", nil)
	reqBetaSum.Header.Set("Authorization", "Bearer "+betaResp.SessionToken)
	recBetaSum := httptest.NewRecorder()
	h.ServeHTTP(recBetaSum, reqBetaSum)
	var betaSum SummaryResponse
	_ = json.Unmarshal(recBetaSum.Body.Bytes(), &betaSum)
	if recBetaSum.Code != http.StatusOK || betaSum.Ingest.CapturedSeries != 0 {
		t.Fatalf("beta summary status=%d ingest=%+v, want 0 series", recBetaSum.Code, betaSum.Ingest)
	}

	// 5. Per-session rate limit on /ingest/exposition (burst 200; 1 already sent to team-alpha -> 199 more succeed, 201st returns 429).
	for i := 1; i < config.SessionRateBurst; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-alpha/ingest/exposition", strings.NewReader("alpha_only_metric 1\n"))
		req.Header.Set("Authorization", "Bearer "+alphaResp.IngestToken)
		req.Header.Set("Content-Type", "text/plain")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("exposition burst #%d status=%d, want 200", i+1, rec.Code)
		}
	}
	reqExpLimit := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-alpha/ingest/exposition", strings.NewReader("alpha_only_metric 1\n"))
	reqExpLimit.Header.Set("Authorization", "Bearer "+alphaResp.IngestToken)
	reqExpLimit.Header.Set("Content-Type", "text/plain")
	recExpLimit := httptest.NewRecorder()
	h.ServeHTTP(recExpLimit, reqExpLimit)
	if recExpLimit.Code != http.StatusTooManyRequests || recExpLimit.Header().Get("Retry-After") != "1" {
		t.Fatalf("exposition 201st status=%d retry=%q, want 429 Retry-After:1", recExpLimit.Code, recExpLimit.Header().Get("Retry-After"))
	}

	// 6. Admin DELETE revokes team-alpha cookie immediately.
	reqDelAlpha := httptest.NewRequest(http.MethodDelete, "/api/v1/sessions/team-alpha", nil)
	reqDelAlpha.Header.Set(session.HeaderCSRF, "1")
	reqDelAlpha.AddCookie(adminCookie)
	recDelAlpha := httptest.NewRecorder()
	h.ServeHTTP(recDelAlpha, reqDelAlpha)
	if recDelAlpha.Code != http.StatusNoContent {
		t.Fatalf("DELETE team-alpha status = %d, want 204", recDelAlpha.Code)
	}
	reqRevoked := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqRevoked.AddCookie(alphaCookie)
	recRevoked := httptest.NewRecorder()
	h.ServeHTTP(recRevoked, reqRevoked)
	if recRevoked.Code != http.StatusUnauthorized {
		t.Errorf("revoked alpha cookie /auth/me status = %d, want 401", recRevoked.Code)
	}

	// 7. Admin logout clears cookie (Max-Age=0) and invalidates it.
	reqLogout := httptest.NewRequest(http.MethodPost, "/api/v1/auth/logout", nil)
	reqLogout.Header.Set(session.HeaderCSRF, "1")
	reqLogout.AddCookie(adminCookie)
	recLogout := httptest.NewRecorder()
	h.ServeHTTP(recLogout, reqLogout)
	if recLogout.Code != http.StatusNoContent {
		t.Fatalf("POST /auth/logout status = %d, want 204", recLogout.Code)
	}
	if setCookie := recLogout.Header().Get("Set-Cookie"); !strings.Contains(setCookie, "Max-Age=0") {
		t.Errorf("logout Set-Cookie = %q, want Max-Age=0", setCookie)
	}
	reqAfterLogout := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqAfterLogout.AddCookie(adminCookie)
	recAfterLogout := httptest.NewRecorder()
	h.ServeHTTP(recAfterLogout, reqAfterLogout)
	if recAfterLogout.Code != http.StatusUnauthorized {
		t.Errorf("logged-out admin cookie /auth/me status = %d, want 401", recAfterLogout.Code)
	}

	// 8. Global login rate limit (burst 40; 4 login attempts already consumed above -> 36 more, then 429).
	for i := 4; i < config.LoginRateBurst; i++ {
		rec, _ := loginAs("wrong-token")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("login #%d status = %d, want 401", i+1, rec.Code)
		}
	}
	recLogin429, _ := loginAs("wrong-token")
	if recLogin429.Code != http.StatusTooManyRequests || recLogin429.Header().Get("Retry-After") != "1" {
		t.Fatalf("41st login status=%d retry=%q, want 429 Retry-After:1", recLogin429.Code, recLogin429.Header().Get("Retry-After"))
	}
}

func TestAPICacheControlNoStoreHeader(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	adminTok := strings.Repeat("c", config.MinAdminTokenBytes)
	cfg := config.Defaults()
	cfg.AdminToken = adminTok
	cfg.ResolvedAdminToken = adminTok
	store := session.NewStore(session.StoreOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	t.Cleanup(store.Close)
	h := session.CSRF(NewHandler(Options{
		Store: store,
		Now:   func() time.Time { return now },
	}))

	assertNoStore := func(name string, rec *httptest.ResponseRecorder, wantStatus int) {
		t.Helper()
		if rec.Code != wantStatus {
			t.Errorf("%s: status = %d, want %d (body=%s)", name, rec.Code, wantStatus, rec.Body.String())
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("%s: Cache-Control = %q, want %q", name, got, "no-store")
		}
	}

	// 1. CSRF 403 error response carries Cache-Control: no-store.
	reqCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"token":"x"}`))
	reqCSRF.Header.Set("Content-Type", "application/json")
	recCSRF := httptest.NewRecorder()
	h.ServeHTTP(recCSRF, reqCSRF)
	assertNoStore("CSRF 403", recCSRF, http.StatusForbidden)

	// 2. POST /api/v1/auth/login carries Cache-Control: no-store.
	loginBody, _ := json.Marshal(LoginRequest{Token: adminTok})
	reqLogin := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(loginBody))
	reqLogin.Header.Set("Content-Type", "application/json")
	reqLogin.Header.Set(session.HeaderCSRF, "1")
	recLogin := httptest.NewRecorder()
	h.ServeHTTP(recLogin, reqLogin)
	assertNoStore("POST /api/v1/auth/login", recLogin, http.StatusOK)

	var adminCookie *http.Cookie
	for _, c := range recLogin.Result().Cookies() {
		if c.Name == session.CookieName {
			adminCookie = c
		}
	}
	if adminCookie == nil {
		t.Fatal("missing admin cookie from login")
	}

	// 3. GET /api/v1/auth/me carries Cache-Control: no-store.
	reqMe := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqMe.AddCookie(adminCookie)
	recMe := httptest.NewRecorder()
	h.ServeHTTP(recMe, reqMe)
	assertNoStore("GET /api/v1/auth/me", recMe, http.StatusOK)

	// 4. POST /api/v1/sessions (one-time plaintext tokens) carries Cache-Control: no-store.
	reqCreate := httptest.NewRequest(http.MethodPost, "/api/v1/sessions", strings.NewReader(`{"id":"team-cache-test"}`))
	reqCreate.Header.Set("Content-Type", "application/json")
	reqCreate.Header.Set(session.HeaderCSRF, "1")
	reqCreate.AddCookie(adminCookie)
	recCreate := httptest.NewRecorder()
	h.ServeHTTP(recCreate, reqCreate)
	assertNoStore("POST /api/v1/sessions", recCreate, http.StatusCreated)

	// 5. GET /api/v1/sessions/{id}/summary carries Cache-Control: no-store.
	reqSum := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-cache-test/summary", nil)
	reqSum.AddCookie(adminCookie)
	recSum := httptest.NewRecorder()
	h.ServeHTTP(recSum, reqSum)
	assertNoStore("GET /api/v1/sessions/{id}/summary", recSum, http.StatusOK)
}

func TestResolveSessionRejectsStaleSessionUIDOnSlugReuse(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	adminTok := strings.Repeat("d", config.MinAdminTokenBytes)
	cfg := config.Defaults()
	cfg.AdminToken = adminTok
	cfg.ResolvedAdminToken = adminTok
	store := session.NewStore(session.StoreOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	t.Cleanup(store.Close)
	handler := NewHandler(Options{
		Store: store,
		Now:   func() time.Time { return now },
	})

	// Create first incarnation of "team-alpha" (UID 1) and authenticate all three
	// session-bound credential forms before deleting and recreating the slug.
	alpha1, err := store.Create(session.CreateSessionParams{ID: "team-alpha"})
	if err != nil {
		t.Fatalf("create team-alpha (1): %v", err)
	}
	uid1 := alpha1.Session.UID

	_, cookie1, err := store.Login(alpha1.SessionToken)
	if err != nil {
		t.Fatalf("login team-alpha (1): %v", err)
	}

	reqAccess1 := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-alpha/summary", nil)
	reqAccess1.Header.Set("Authorization", "Bearer "+alpha1.SessionToken)
	pAccess1, ok := store.AuthenticateRequest(reqAccess1)
	if !ok || pAccess1.SessionUID != uid1 {
		t.Fatalf("auth access1 = (%+v, %v), want SessionUID=%q", pAccess1, ok, uid1)
	}

	reqCookie1 := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-alpha/summary", nil)
	reqCookie1.AddCookie(cookie1)
	pCookie1, ok := store.AuthenticateRequest(reqCookie1)
	if !ok || pCookie1.SessionUID != uid1 {
		t.Fatalf("auth cookie1 = (%+v, %v), want SessionUID=%q", pCookie1, ok, uid1)
	}

	reqIngest1 := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-alpha/ingest/exposition", nil)
	reqIngest1.Header.Set("Authorization", "Bearer "+alpha1.IngestToken)
	pIngest1, ok := store.AuthenticateRequest(reqIngest1)
	if !ok || pIngest1.SessionUID != uid1 {
		t.Fatalf("auth ingest1 = (%+v, %v), want SessionUID=%q", pIngest1, ok, uid1)
	}

	// Simulate an admin deleting and recreating "team-alpha" (UID 2) in the
	// window between AuthenticateRequest and store.Get.
	if err := store.Delete("team-alpha"); err != nil {
		t.Fatalf("delete team-alpha (1): %v", err)
	}
	dpm2 := 42.0
	alpha2, err := store.Create(session.CreateSessionParams{ID: "team-alpha", IncludedDPM: &dpm2})
	if err != nil {
		t.Fatalf("create team-alpha (2): %v", err)
	}
	uid2 := alpha2.Session.UID
	if uid2 == "" || uid2 == uid1 {
		t.Fatalf("recreated team-alpha UID = %q, want distinct non-empty UID from %q", uid2, uid1)
	}

	// Seed a metric into UID 2 so we can verify old credentials never observe or mutate it.
	reqSeed := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-alpha/ingest/exposition", strings.NewReader("uid2_marker_total 1\n"))
	reqSeed.Header.Set("Content-Type", "text/plain")
	reqSeed.Header.Set("Authorization", "Bearer "+alpha2.IngestToken)
	recSeed := httptest.NewRecorder()
	handler.ServeHTTP(recSeed, reqSeed)
	if recSeed.Code != http.StatusOK {
		t.Fatalf("seed UID 2 status = %d body=%s, want 200", recSeed.Code, recSeed.Body.String())
	}

	assertRejected401 := func(label string, p session.Principal, allowIngest bool) {
		t.Helper()
		rec := httptest.NewRecorder()
		sess, status := handler.resolveSessionForPrincipal(rec, "team-alpha", p, allowIngest)
		if sess != nil {
			t.Errorf("%s: resolved session UID=%q, want nil (must reject stale UID %q)", label, sess.UID, p.SessionUID)
		}
		if status != http.StatusUnauthorized || rec.Code != http.StatusUnauthorized {
			t.Errorf("%s: status=(%d, http %d), want 401 (body=%s)", label, status, rec.Code, rec.Body.String())
		}
		var errResp ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp.Error.Code != "unauthenticated" {
			t.Errorf("%s: error body = %q, want code=unauthenticated", label, rec.Body.String())
		}
	}

	// Management path (lookupSession): stale access token and cookie must get 401.
	assertRejected401("management/stale-access-token", pAccess1, false)
	assertRejected401("management/stale-cookie", pCookie1, false)
	assertRejected401("management/empty-uid", session.Principal{Scope: session.ScopeSession, SessionID: "team-alpha"}, false)

	// Exposition path (lookupSessionForExposition): stale access token, cookie, and ingest token must get 401.
	assertRejected401("exposition/stale-access-token", pAccess1, true)
	assertRejected401("exposition/stale-cookie", pCookie1, true)
	assertRejected401("exposition/stale-ingest-token", pIngest1, true)
	assertRejected401("exposition/empty-uid-ingest", session.Principal{Scope: session.ScopeIngest, SessionID: "team-alpha"}, true)

	// ScopeAdmin principal must still resolve the recreated UID 2 session cleanly.
	recAdmin := httptest.NewRecorder()
	adminSess, adminStatus := handler.resolveSessionForPrincipal(recAdmin, "team-alpha", session.Principal{Scope: session.ScopeAdmin}, false)
	if adminStatus != 0 || adminSess == nil || adminSess.UID != uid2 {
		t.Fatalf("admin resolve = (uid=%v, status=%d), want uid=%q status=0", adminSess, adminStatus, uid2)
	}

	// Cross-session and write-only guards must still return 403.
	recCross := httptest.NewRecorder()
	if _, status := handler.resolveSessionForPrincipal(recCross, "team-other", pAccess1, false); status != http.StatusForbidden {
		t.Errorf("cross-session status = %d, want 403", status)
	}
	recIngestMgmt := httptest.NewRecorder()
	if _, status := handler.resolveSessionForPrincipal(recIngestMgmt, "team-alpha", pIngest1, false); status != http.StatusForbidden {
		t.Errorf("ingest-on-management status = %d, want 403", status)
	}

	// Deleted-without-recreate session-scoped principal returns 401 (consistent with revoked credentials).
	beta1, err := store.Create(session.CreateSessionParams{ID: "team-beta"})
	if err != nil {
		t.Fatalf("create team-beta: %v", err)
	}
	pBeta := session.Principal{Scope: session.ScopeSession, SessionID: "team-beta", SessionUID: beta1.Session.UID}
	if err := store.Delete("team-beta"); err != nil {
		t.Fatalf("delete team-beta: %v", err)
	}
	recMissing := httptest.NewRecorder()
	if sess, status := handler.resolveSessionForPrincipal(recMissing, "team-beta", pBeta, false); sess != nil || status != http.StatusUnauthorized {
		t.Errorf("deleted session-scoped principal = (%v, %d), want (nil, 401)", sess, status)
	}

	// End-to-end HTTP verification: old cookie, access token, and ingest token all
	// get 401 against recreated "team-alpha" across read, mutate, purge, and ingest.
	httpHandler := session.CSRF(handler)
	endpoints := []struct {
		method      string
		path        string
		contentType string
		body        string
	}{
		{http.MethodGet, "/api/v1/sessions/team-alpha/summary", "", ""},
		{http.MethodGet, "/api/v1/sessions/team-alpha/rules", "", ""},
		{http.MethodPut, "/api/v1/sessions/team-alpha/rules", "application/json", `{"schema_version":1,"rules":[]}`},
		{http.MethodPatch, "/api/v1/sessions/team-alpha", "application/json", `{"included_dpm":99}`},
		{http.MethodPost, "/api/v1/sessions/team-alpha/purge", "", ""},
		{http.MethodPost, "/api/v1/sessions/team-alpha/ingest/exposition", "text/plain", "stale_injected_total 1\n"},
		{http.MethodGet, "/api/v1/sessions", "", ""},
	}
	for _, ep := range endpoints {
		for _, cred := range []struct {
			name   string
			bearer string
			cookie *http.Cookie
		}{
			{"old-cookie", "", cookie1},
			{"old-access-token", alpha1.SessionToken, nil},
			{"old-ingest-token", alpha1.IngestToken, nil},
		} {
			req := httptest.NewRequest(ep.method, ep.path, strings.NewReader(ep.body))
			if ep.contentType != "" {
				req.Header.Set("Content-Type", ep.contentType)
			}
			if ep.method != http.MethodGet {
				req.Header.Set(session.HeaderCSRF, "1")
			}
			if cred.bearer != "" {
				req.Header.Set("Authorization", "Bearer "+cred.bearer)
			}
			if cred.cookie != nil {
				req.AddCookie(cred.cookie)
			}
			rec := httptest.NewRecorder()
			httpHandler.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("%s %s with %s: status = %d, want 401 (body=%s)", ep.method, ep.path, cred.name, rec.Code, rec.Body.String())
			}
		}
	}

	// Confirm GET /api/v1/sessions rejects valid UID 2 session token with 403 (Admin-only).
	reqList2 := httptest.NewRequest(http.MethodGet, "/api/v1/sessions", nil)
	reqList2.Header.Set("Authorization", "Bearer "+alpha2.SessionToken)
	recList2 := httptest.NewRecorder()
	httpHandler.ServeHTTP(recList2, reqList2)
	if recList2.Code != http.StatusForbidden {
		t.Errorf("GET /api/v1/sessions with UID 2 session token: status = %d, want 403", recList2.Code)
	}

	// Confirm UID 2's state (included_dpm and seeded series) is completely untouched.
	reqSum2 := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-alpha/summary", nil)
	reqSum2.Header.Set("Authorization", "Bearer "+alpha2.SessionToken)
	recSum2 := httptest.NewRecorder()
	httpHandler.ServeHTTP(recSum2, reqSum2)
	if recSum2.Code != http.StatusOK {
		t.Fatalf("UID 2 summary status = %d, want 200", recSum2.Code)
	}
	var sum2 SummaryResponse
	if err := json.Unmarshal(recSum2.Body.Bytes(), &sum2); err != nil {
		t.Fatalf("decode UID 2 summary: %v", err)
	}
	if sum2.Session.IncludedDPM != 42.0 || sum2.Ingest.CapturedSeries != 1 {
		t.Errorf("UID 2 mutated: included_dpm=%v captured_series=%d, want 42 and 1",
			sum2.Session.IncludedDPM, sum2.Ingest.CapturedSeries)
	}
}

func TestSummaryHistoryStatusAndExpositionRetainSamples(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	t.Run("history disabled reports disabled status and zero dropped OOW", func(t *testing.T) {
		_, h := newTestAPI(t, now)

		// Summary reports history disabled.
		recSum := httptest.NewRecorder()
		h.ServeHTTP(recSum, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/summary", nil))
		if recSum.Code != http.StatusOK {
			t.Fatalf("GET /summary status = %d, want 200", recSum.Code)
		}
		var sum SummaryResponse
		if err := json.Unmarshal(recSum.Body.Bytes(), &sum); err != nil {
			t.Fatalf("decode summary: %v", err)
		}
		if sum.History.Enabled || sum.History.StorageMode != "disabled" || sum.History.EffectiveRetentionStartMs != nil || sum.History.DiskUsedBytes != 0 {
			t.Errorf("disabled summary history = %+v, want disabled/nil/0", sum.History)
		}

		// Old timestamp in exposition still reports history_samples_dropped_out_of_window == 0 when disabled.
		oldMs := now.Add(-3 * time.Hour).UnixMilli()
		payload := fmt.Sprintf("exp_old_total 1 %d\n", oldMs)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader(payload))
		req.Header.Set("Content-Type", "text/plain; version=0.0.4")
		req.Header.Set(session.HeaderCSRF, "1")
		recExp := httptest.NewRecorder()
		h.ServeHTTP(recExp, req)
		if recExp.Code != http.StatusOK {
			t.Fatalf("POST /ingest/exposition status = %d, want 200 (%s)", recExp.Code, recExp.Body.String())
		}
		var expResp ExpositionIngestResponse
		if err := json.Unmarshal(recExp.Body.Bytes(), &expResp); err != nil {
			t.Fatalf("decode exposition response: %v", err)
		}
		if expResp.SeriesIngested != 1 || expResp.MetricsUpdated != 1 || expResp.HistorySamplesDroppedOutOfWindow != 0 {
			t.Errorf("disabled exposition response = %+v, want {1 1 0}", expResp)
		}
	})

	t.Run("history enabled retains exposition samples, counts OOW drops, and populates summary", func(t *testing.T) {
		cfg := config.Defaults()
		cfg.DataDir = t.TempDir()
		cfg.HistoryRetention = time.Hour

		metrics := selfobs.NewMetrics(selfobs.MetricsOptions{})
		mgr, err := history.NewManager(history.ManagerOptions{
			Config:   cfg,
			Observer: metrics,
			Now:      func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("history.NewManager error = %v", err)
		}
		t.Cleanup(func() { _ = mgr.Close() })

		store := session.NewStore(session.StoreOptions{
			Config:   cfg,
			History:  mgr,
			Observer: metrics,
			Now:      func() time.Time { return now },
		})
		t.Cleanup(store.Close)

		limiter := ingest.NewLimiter()
		h := session.CSRF(NewHandler(Options{
			Store:         store,
			Limiter:       limiter,
			History:       mgr,
			RetainSamples: mgr.Enabled(),
			Observer:      metrics,
			Now:           func() time.Time { return now },
		}))

		inWinMs := now.UnixMilli()
		oowMs := now.Add(-2 * time.Hour).UnixMilli()
		payload := fmt.Sprintf("# TYPE api_hist_total counter\napi_hist_total{pod=\"a\"} 42 %d\napi_hist_total{pod=\"b\"} 7 %d\n", inWinMs, oowMs)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader(payload))
		req.Header.Set("Content-Type", "text/plain; version=0.0.4")
		req.Header.Set(session.HeaderCSRF, "1")
		recExp := httptest.NewRecorder()
		h.ServeHTTP(recExp, req)
		if recExp.Code != http.StatusOK {
			t.Fatalf("POST /ingest/exposition status = %d, want 200 (%s)", recExp.Code, recExp.Body.String())
		}
		var expResp ExpositionIngestResponse
		if err := json.Unmarshal(recExp.Body.Bytes(), &expResp); err != nil {
			t.Fatalf("decode exposition response: %v", err)
		}
		if expResp.SeriesIngested != 2 || expResp.MetricsUpdated != 1 || expResp.HistorySamplesDroppedOutOfWindow != 1 {
			t.Fatalf("enabled exposition response = %+v, want {2 1 1}", expResp)
		}
		if got := limiter.PoolB.GlobalUsed(); got != 0 {
			t.Errorf("PoolB leaked %d bytes after exposition ingest", got)
		}

		recSum := httptest.NewRecorder()
		h.ServeHTTP(recSum, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/summary", nil))
		if recSum.Code != http.StatusOK {
			t.Fatalf("GET /summary status = %d, want 200", recSum.Code)
		}
		var sum SummaryResponse
		if err := json.Unmarshal(recSum.Body.Bytes(), &sum); err != nil {
			t.Fatalf("decode summary: %v", err)
		}
		if !sum.History.Enabled || sum.History.StorageMode != "disk" || sum.History.ConfiguredRetentionSeconds != 3600 {
			t.Errorf("unexpected summary history config: %+v", sum.History)
		}
		if sum.History.DiskUsedBytes <= 0 || sum.History.EffectiveRetentionStartMs == nil {
			t.Errorf("expected disk_used_bytes > 0 and effective_retention_start_ms != nil, got %+v", sum.History)
		}

		// Purge clears history and resets summary.
		reqPurge := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/purge", nil)
		reqPurge.Header.Set(session.HeaderCSRF, "1")
		recPurge := httptest.NewRecorder()
		h.ServeHTTP(recPurge, reqPurge)
		if recPurge.Code != http.StatusOK {
			t.Fatalf("POST /purge status = %d, want 200", recPurge.Code)
		}
		recSumAfter := httptest.NewRecorder()
		h.ServeHTTP(recSumAfter, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/summary", nil))
		var sumAfter SummaryResponse
		if err := json.Unmarshal(recSumAfter.Body.Bytes(), &sumAfter); err != nil {
			t.Fatalf("decode summary after purge: %v", err)
		}
		if sumAfter.History.DiskUsedBytes != 0 || sumAfter.History.EffectiveRetentionStartMs != nil {
			t.Errorf("summary history after purge = %+v, want 0 bytes and nil start", sumAfter.History)
		}
	})
}

func TestExpositionIngestBatchTooLarge413AndPoolBExhaustion429(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	t.Run("ErrBatchTooLarge maps to 413 payload_too_large and releases PoolB", func(t *testing.T) {
		store := session.NewStore(session.StoreOptions{
			Config: config.Defaults(),
			Now:    func() time.Time { return now },
		})
		t.Cleanup(store.Close)

		limiter := ingest.NewLimiter()
		handler := NewHandler(Options{
			Store:         store,
			Limiter:       limiter,
			RetainSamples: true,
			Now:           func() time.Time { return now },
		})
		handler.maxBatchBytes = 64
		h := session.CSRF(handler)

		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader("batch_limit_metric{a=\"1\",b=\"2\"} 10\n"))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413 (body=%s)", rec.Code, rec.Body.String())
		}
		var errResp ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp.Error.Code != "payload_too_large" {
			t.Errorf("413 error body = %q, want code=payload_too_large", rec.Body.String())
		}
		if got := limiter.PoolB.GlobalUsed(); got != 0 {
			t.Errorf("PoolB leaked %d bytes on 413", got)
		}
	})

	t.Run("PoolB exhaustion during ReserveExtra maps to 429 with Retry-After 1 and releases PoolB", func(t *testing.T) {
		store := session.NewStore(session.StoreOptions{
			Config: config.Defaults(),
			Now:    func() time.Time { return now },
		})
		t.Cleanup(store.Close)

		// Payload is ~36 bytes; PoolB cap of 128 bytes admits the raw payload
		// initially, then ReserveExtra fails when Go-heap estBytes exceeds 128.
		payload := "pool_b_metric{a=\"1\",b=\"2\",c=\"3\"} 10\n"
		limiter := &ingest.Limiter{
			Inflight:    limit.NewCountSemaphore(4),
			PoolA:       limit.NewBytePool(1<<20, 1<<20),
			PoolB:       limit.NewBytePool(128, 128),
			WaitTimeout: 5 * time.Millisecond,
		}
		h := session.CSRF(NewHandler(Options{
			Store:         store,
			Limiter:       limiter,
			RetainSamples: true,
			Now:           func() time.Time { return now },
		}))

		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader(payload))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429 (body=%s)", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Retry-After"); got != "1" {
			t.Errorf("Retry-After = %q, want 1", got)
		}
		if got := limiter.PoolB.GlobalUsed(); got != 0 {
			t.Errorf("PoolB leaked %d bytes on 429", got)
		}
	})
}

func TestMetricsOutcomeFilterAndAffectingRules(t *testing.T) {
	now := time.Date(2026, 12, 4, 22, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)

	// Seed 5 metrics totalling 10 active series so percent_of_total is exact multiples of 10%.
	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		// m_dropped (counter, 2 series -> 20%)
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_dropped"}, {Name: "job", Value: "a"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_dropped"}, {Name: "job", Value: "b"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
		// m_collapsed_label (counter, 3 series -> 30%, collapsed to 1 by drop_metric_label)
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_collapsed_label"}, {Name: "pod", Value: "p1"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_collapsed_label"}, {Name: "pod", Value: "p2"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_collapsed_label"}, {Name: "pod", Value: "p3"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
		// m_collapsed_partial_drop (gauge, 2 series -> 20%, partial drop_series 2 -> 1)
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_collapsed_partial_drop"}, {Name: "env", Value: "dev"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeGauge},
			SampleCount: 1, HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_collapsed_partial_drop"}, {Name: "env", Value: "prod"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeGauge},
			SampleCount: 1, HasNonStale: true,
		},
		// m_kept_mutated (gauge, 2 series -> 20%, 1-to-1 drop_label keeps 2 -> 2)
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_kept_mutated"}, {Name: "job", Value: "a"}, {Name: "tmp_tag", Value: "x"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeGauge},
			SampleCount: 1, HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_kept_mutated"}, {Name: "job", Value: "b"}, {Name: "tmp_tag", Value: "x"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeGauge},
			SampleCount: 1, HasNonStale: true,
		},
		// m_kept_untouched (gauge, 1 series -> 10%, untouched)
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_kept_untouched"}, {Name: "job", Value: "a"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeGauge},
			SampleCount: 1, HasNonStale: true,
		},
	})

	// Configure rules with a disabled leading rule so enabled rule orders start at 2.
	putBody := `{
		"schema_version": 1,
		"rules": [
			{"id": "r-disabled", "kind": "drop_metric", "enabled": false, "metric": "m_kept_untouched", "match_type": "exact"},
			{"id": "r-drop-m", "kind": "drop_metric", "enabled": true, "metric": "m_dropped", "match_type": "exact"},
			{"id": "r-dml-pod", "kind": "drop_metric_label", "enabled": true, "metric": "m_collapsed_label", "match_type": "exact", "label": "pod"},
			{"id": "r-drop-dev", "kind": "drop_series", "enabled": true, "label": "env", "regex": "dev"},
			{"id": "r-dl-tmp", "kind": "drop_label", "enabled": true, "regex": "tmp_.*"}
		]
	}`
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", strings.NewReader(putBody))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set(session.HeaderCSRF, "1")
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d, want 200 (body=%s)", recPut.Code, recPut.Body.String())
	}

	getMetrics := func(query string) (MetricsResponse, string) {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/metrics"+query, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics%s status = %d, want 200 (body=%s)", query, rec.Code, rec.Body.String())
		}
		var resp MetricsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode MetricsResponse for %s: %v", query, err)
		}
		return resp, rec.Body.String()
	}

	// 1. Omitted outcome and outcome=all return all 5 metrics with exact rule_outcome and affecting_rules.
	allDefault, rawAll := getMetrics("?sort=name_asc")
	allExplicit, _ := getMetrics("?outcome=all&sort=name_asc")
	if allDefault.Total != 5 || len(allDefault.Items) != 5 || allExplicit.Total != 5 || len(allExplicit.Items) != 5 {
		t.Fatalf("all totals = (%d, %d), want 5", allDefault.Total, allExplicit.Total)
	}
	if strings.Contains(rawAll, `"affecting_rules":null`) {
		t.Fatalf("response contains null affecting_rules: %s", rawAll)
	}
	if !strings.Contains(rawAll, `"affecting_rules":[]`) {
		t.Fatalf("expected non-nil empty affecting_rules [] for untouched metric: %s", rawAll)
	}

	byName := make(map[string]MetricRow, len(allDefault.Items))
	for _, row := range allDefault.Items {
		byName[row.Name] = row
	}

	checkRow := func(name, wantOutcome string, wantAfter int64, wantPct float64, wantRefs []rules.AffectingRuleRef) {
		t.Helper()
		row, ok := byName[name]
		if !ok {
			t.Fatalf("metric %q missing", name)
		}
		if row.RuleOutcome != wantOutcome || row.AfterSeries != wantAfter || row.PercentOfTotal != wantPct {
			t.Errorf("%s = (outcome=%q after=%d pct=%.1f), want (%q, %d, %.1f)",
				name, row.RuleOutcome, row.AfterSeries, row.PercentOfTotal, wantOutcome, wantAfter, wantPct)
		}
		if row.AffectingRules == nil {
			t.Errorf("%s AffectingRules is nil, want non-nil", name)
		}
		if len(row.AffectingRules) != len(wantRefs) {
			t.Fatalf("%s AffectingRules = %+v, want %+v", name, row.AffectingRules, wantRefs)
		}
		for i := range wantRefs {
			if row.AffectingRules[i] != wantRefs[i] {
				t.Errorf("%s AffectingRules[%d] = %+v, want %+v", name, i, row.AffectingRules[i], wantRefs[i])
			}
		}
	}

	checkRow("m_dropped", "dropped", 0, 20, []rules.AffectingRuleRef{
		{ID: "r-drop-m", Order: 2, Kind: rules.KindDropMetric, Action: "dropped"},
	})
	checkRow("m_collapsed_label", "collapsed", 1, 30, []rules.AffectingRuleRef{
		{ID: "r-dml-pod", Order: 3, Kind: rules.KindDropMetricLabel, Action: "collapsed"},
	})
	checkRow("m_collapsed_partial_drop", "collapsed", 1, 20, []rules.AffectingRuleRef{
		{ID: "r-drop-dev", Order: 4, Kind: rules.KindDropSeries, Action: "dropped"},
	})
	checkRow("m_kept_mutated", "kept", 2, 20, []rules.AffectingRuleRef{
		{ID: "r-dl-tmp", Order: 5, Kind: rules.KindDropLabel, Action: "mutated"},
	})
	checkRow("m_kept_untouched", "kept", 1, 10, []rules.AffectingRuleRef{})

	// 2. Outcome filter partitions cleanly and keeps percent_of_total invariant.
	keptResp, _ := getMetrics("?outcome=kept&sort=name_asc")
	collapsedResp, _ := getMetrics("?outcome=collapsed&sort=name_asc")
	droppedResp, _ := getMetrics("?outcome=dropped&sort=name_asc")
	if keptResp.Total+collapsedResp.Total+droppedResp.Total != allDefault.Total {
		t.Fatalf("partition sum %d+%d+%d != %d", keptResp.Total, collapsedResp.Total, droppedResp.Total, allDefault.Total)
	}
	if keptResp.Total != 2 || keptResp.Items[0].Name != "m_kept_mutated" || keptResp.Items[1].Name != "m_kept_untouched" {
		t.Errorf("outcome=kept = %+v", keptResp)
	}
	if keptResp.Items[0].PercentOfTotal != 20 || keptResp.Items[1].PercentOfTotal != 10 {
		t.Errorf("outcome=kept percent_of_total changed under filter: %.1f, %.1f (want 20, 10)",
			keptResp.Items[0].PercentOfTotal, keptResp.Items[1].PercentOfTotal)
	}
	if collapsedResp.Total != 2 || collapsedResp.Items[0].Name != "m_collapsed_label" || collapsedResp.Items[1].Name != "m_collapsed_partial_drop" {
		t.Errorf("outcome=collapsed = %+v", collapsedResp)
	}
	if droppedResp.Total != 1 || droppedResp.Items[0].Name != "m_dropped" || droppedResp.Items[0].PercentOfTotal != 20 {
		t.Errorf("outcome=dropped = %+v", droppedResp)
	}

	// 3. Outcome filter applies before pagination.
	page1, _ := getMetrics("?outcome=collapsed&sort=name_asc&page=1&limit=1")
	page2, _ := getMetrics("?outcome=collapsed&sort=name_asc&page=2&limit=1")
	if page1.Total != 2 || page1.Page != 1 || page1.Limit != 1 || len(page1.Items) != 1 || page1.Items[0].Name != "m_collapsed_label" {
		t.Errorf("page 1 filtered = %+v", page1)
	}
	if page2.Total != 2 || page2.Page != 2 || page2.Limit != 1 || len(page2.Items) != 1 || page2.Items[0].Name != "m_collapsed_partial_drop" {
		t.Errorf("page 2 filtered = %+v", page2)
	}

	// 4. Invalid outcome values return 400 invalid_request.
	for _, bad := range []string{"invalid", "KEPT", "mutated", "none"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/metrics?outcome="+bad, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("outcome=%s status = %d, want 400", bad, rec.Code)
			continue
		}
		var errResp ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp.Error.Code != "invalid_request" {
			t.Errorf("outcome=%s body = %s, want code=invalid_request", bad, rec.Body.String())
		}
	}

	// 5. GET /metrics/{metric_id} exposes identical rule_outcome and affecting_rules.
	for _, name := range []string{"m_dropped", "m_collapsed_label", "m_kept_mutated", "m_kept_untouched"} {
		expected := byName[name]
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/sessions/default/metrics/%d", expected.MetricID), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics/%d (%s) status = %d, want 200", expected.MetricID, name, rec.Code)
		}
		if strings.Contains(rec.Body.String(), `"affecting_rules":null`) {
			t.Errorf("GET /metrics/%d (%s) returned null affecting_rules: %s", expected.MetricID, name, rec.Body.String())
		}
		var detail MetricDetailResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
			t.Fatalf("decode MetricDetailResponse (%s): %v", name, err)
		}
		if detail.Metric.RuleOutcome != expected.RuleOutcome {
			t.Errorf("detail %s RuleOutcome = %q, want %q", name, detail.Metric.RuleOutcome, expected.RuleOutcome)
		}
		if len(detail.Metric.AffectingRules) != len(expected.AffectingRules) {
			t.Fatalf("detail %s AffectingRules = %+v, want %+v", name, detail.Metric.AffectingRules, expected.AffectingRules)
		}
		for i := range expected.AffectingRules {
			if detail.Metric.AffectingRules[i] != expected.AffectingRules[i] {
				t.Errorf("detail %s AffectingRules[%d] = %+v, want %+v", name, i, detail.Metric.AffectingRules[i], expected.AffectingRules[i])
			}
		}
	}

	// 6. Metric absent from pred.Metrics defaults to rule_outcome="kept" and non-nil [].
	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}
	snaps := sess.Catalogue.Metrics(now)
	if len(snaps) == 0 {
		t.Fatal("expected seeded metrics")
	}
	absentRow := buildMetricRow(snaps[0], 10, rules.MetricPrediction{}, false)
	if absentRow.RuleOutcome != rules.RuleOutcomeKept || absentRow.AffectingRules == nil || len(absentRow.AffectingRules) != 0 {
		t.Errorf("absent metric row = (%q, %#v), want (kept, [])", absentRow.RuleOutcome, absentRow.AffectingRules)
	}
	rawAbsent, err := json.Marshal(absentRow)
	if err != nil {
		t.Fatalf("marshal absentRow: %v", err)
	}
	if !strings.Contains(string(rawAbsent), `"affecting_rules":[]`) {
		t.Errorf("absentRow JSON = %s, want \"affecting_rules\":[]", rawAbsent)
	}
}

func TestMetricsOutcomeFilterCrossMetricRenameAndMerge(t *testing.T) {
	now := time.Date(2026, 12, 4, 22, 30, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)

	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		// Plain rename source (no collision): 2 series -> kept with action "mutated".
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_plain_old"}, {Name: "job", Value: "a"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_plain_old"}, {Name: "job", Value: "b"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
		// Cross-metric rename-merge pair: 1 series each so whichever metric is
		// visited second loses 100% of its post-rule slots to the collision
		// (AfterSeries == 0, SurvivingPreCollapse == 1 -> must be "collapsed",
		// never "dropped").
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_merge_a"}, {Name: "job", Value: "web"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m_merge_b"}, {Name: "job", Value: "web"}},
			Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
			SampleCount: 1, HasNonStale: true,
		},
	})

	putBody := `{
		"schema_version": 1,
		"rules": [
			{"id": "r-plain-rename", "kind": "replace", "enabled": true, "source_labels": ["__name__"], "regex": "m_plain_old", "target_label": "__name__", "replacement": "m_plain_new"},
			{"id": "r-rename-merge", "kind": "replace", "enabled": true, "source_labels": ["__name__"], "regex": "m_merge_b", "target_label": "__name__", "replacement": "m_merge_a"}
		]
	}`
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", strings.NewReader(putBody))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set(session.HeaderCSRF, "1")
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d, want 200 (body=%s)", recPut.Code, recPut.Body.String())
	}

	fetchOutcome := func(outcome string) MetricsResponse {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/metrics?outcome="+outcome+"&sort=name_asc", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics?outcome=%s status = %d (body=%s)", outcome, rec.Code, rec.Body.String())
		}
		var resp MetricsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode MetricsResponse (%s): %v", outcome, err)
		}
		return resp
	}

	dropped := fetchOutcome("dropped")
	if dropped.Total != 0 || len(dropped.Items) != 0 {
		t.Fatalf("outcome=dropped = %+v, want 0 items (rename-merge must never classify as dropped)", dropped)
	}

	collapsed := fetchOutcome("collapsed")
	if collapsed.Total != 1 || len(collapsed.Items) != 1 {
		t.Fatalf("outcome=collapsed = %+v, want 1 collapsed metric", collapsed)
	}
	colRow := collapsed.Items[0]
	if (colRow.Name != "m_merge_a" && colRow.Name != "m_merge_b") || colRow.AfterSeries != 0 || colRow.RuleOutcome != rules.RuleOutcomeCollapsed {
		t.Errorf("collapsed row = %+v, want m_merge_a or m_merge_b with after=0 outcome=collapsed", colRow)
	}
	wantColRef := rules.AffectingRuleRef{ID: "r-rename-merge", Order: 2, Kind: rules.KindReplace, Action: rules.AffectingActionCollapsed}
	if len(colRow.AffectingRules) != 1 || colRow.AffectingRules[0] != wantColRef {
		t.Errorf("collapsed row AffectingRules = %+v, want [%+v]", colRow.AffectingRules, wantColRef)
	}

	kept := fetchOutcome("kept")
	if kept.Total != 2 || len(kept.Items) != 2 {
		t.Fatalf("outcome=kept = %+v, want 2 kept metrics", kept)
	}
	var foundPlain bool
	wantPlainRef := rules.AffectingRuleRef{ID: "r-plain-rename", Order: 1, Kind: rules.KindReplace, Action: rules.AffectingActionMutated}
	for _, row := range kept.Items {
		if row.Name == "m_plain_old" {
			foundPlain = true
			if row.AfterSeries != 2 || row.RuleOutcome != rules.RuleOutcomeKept || len(row.AffectingRules) != 1 || row.AffectingRules[0] != wantPlainRef {
				t.Errorf("m_plain_old row = %+v, want kept after=2 refs=[%+v]", row, wantPlainRef)
			}
		}
	}
	if !foundPlain {
		t.Errorf("m_plain_old missing from outcome=kept: %+v", kept.Items)
	}
}

func TestEmitOTelAndTerraformEndpoints(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	store := session.NewStore(session.StoreOptions{
		Config: config.Defaults(),
		Now:    func() time.Time { return now },
	})
	t.Cleanup(store.Close)
	h := NewHandler(Options{
		Store: store,
		Now:   func() time.Time { return now },
	})

	// 1. Empty ruleset returns non-nil JSON arrays (never null).
	recEmptyOTel := httptest.NewRecorder()
	h.ServeHTTP(recEmptyOTel, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/otel", nil))
	if recEmptyOTel.Code != http.StatusOK {
		t.Fatalf("empty GET /emit/otel status = %d (%s)", recEmptyOTel.Code, recEmptyOTel.Body.String())
	}
	if strings.Contains(recEmptyOTel.Body.String(), `"processor_names":null`) || strings.Contains(recEmptyOTel.Body.String(), `"items":null`) {
		t.Fatalf("empty /emit/otel returned null array: %s", recEmptyOTel.Body.String())
	}
	var emptyOTelResp OTelEmitResponse
	if err := json.Unmarshal(recEmptyOTel.Body.Bytes(), &emptyOTelResp); err != nil {
		t.Fatalf("decode empty OTelEmitResponse: %v", err)
	}
	if len(emptyOTelResp.ProcessorNames) != 1 || emptyOTelResp.ProcessorNames[0] != "filter/cardiscope" {
		t.Errorf("empty ProcessorNames = %v, want [filter/cardiscope]", emptyOTelResp.ProcessorNames)
	}

	recEmptyTF := httptest.NewRecorder()
	h.ServeHTTP(recEmptyTF, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/terraform", nil))
	if recEmptyTF.Code != http.StatusOK {
		t.Fatalf("empty GET /emit/terraform status = %d (%s)", recEmptyTF.Code, recEmptyTF.Body.String())
	}
	if strings.Contains(recEmptyTF.Body.String(), `"items":null`) {
		t.Fatalf("empty /emit/terraform returned null expressibility items: %s", recEmptyTF.Body.String())
	}

	// 2. Populate catalogue and rules.
	ingestReq := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader(
		"# TYPE app_http_requests_total counter\n"+
			"app_http_requests_total{pod=\"p1\",route=\"/a\"} 10\n"+
			"app_http_requests_total{pod=\"p2\",route=\"/a\"} 20\n"+
			"# TYPE debug_events gauge\n"+
			"debug_events{pod=\"p1\"} 1\n",
	))
	ingestReq.Header.Set("Content-Type", "text/plain")
	ingestReq.Header.Set(session.HeaderCSRF, "1")
	recIng := httptest.NewRecorder()
	h.ServeHTTP(recIng, ingestReq)
	if recIng.Code != http.StatusOK {
		t.Fatalf("exposition ingest status = %d (%s)", recIng.Code, recIng.Body.String())
	}

	rulesBody := `{
		"schema_version": 1,
		"rules": [
			{"id": "r1", "kind": "drop_metric", "enabled": true, "metric": "debug_", "match_type": "prefix"},
			{"id": "r2", "kind": "drop_metric_label", "enabled": true, "metric": "app_http_requests_total", "match_type": "exact", "label": "pod"}
		]
	}`
	putReq := httptest.NewRequest(http.MethodPut, "/api/v1/sessions/default/rules", strings.NewReader(rulesBody))
	putReq.Header.Set("Content-Type", "application/json")
	putReq.Header.Set(session.HeaderCSRF, "1")
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, putReq)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d (%s)", recPut.Code, recPut.Body.String())
	}

	// 3. GET /emit/otel JSON and ?download=true.
	recOTel := httptest.NewRecorder()
	h.ServeHTTP(recOTel, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/otel?processor_name=edge_pipe", nil))
	if recOTel.Code != http.StatusOK {
		t.Fatalf("GET /emit/otel status = %d (%s)", recOTel.Code, recOTel.Body.String())
	}
	var otelResp OTelEmitResponse
	if err := json.Unmarshal(recOTel.Body.Bytes(), &otelResp); err != nil {
		t.Fatalf("decode OTelEmitResponse: %v", err)
	}
	if len(otelResp.ProcessorNames) != 2 || otelResp.ProcessorNames[0] != "filter/edge_pipe" || otelResp.ProcessorNames[1] != "transform/edge_pipe" {
		t.Errorf("otel ProcessorNames = %v", otelResp.ProcessorNames)
	}
	if len(otelResp.Expressibility.Items) != 2 {
		t.Errorf("otel Expressibility items = %+v", otelResp.Expressibility.Items)
	}

	recOTelDL := httptest.NewRecorder()
	h.ServeHTTP(recOTelDL, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/otel?processor_name=edge_pipe&download=true", nil))
	if recOTelDL.Code != http.StatusOK {
		t.Fatalf("GET /emit/otel?download=true status = %d", recOTelDL.Code)
	}
	if got := recOTelDL.Header().Get("Content-Type"); got != "application/yaml; charset=utf-8" {
		t.Errorf("otel download Content-Type = %q, want application/yaml; charset=utf-8", got)
	}
	if got := recOTelDL.Header().Get("Content-Disposition"); got != `attachment; filename="otel-collector-processors.yaml"` {
		t.Errorf("otel download Content-Disposition = %q", got)
	}
	if got := recOTelDL.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("otel download X-Content-Type-Options = %q, want nosniff", got)
	}
	if recOTelDL.Body.String() != otelResp.Content {
		t.Errorf("otel download body differs from JSON content")
	}

	// 4. GET /emit/terraform JSON and ?download=true.
	recTF := httptest.NewRecorder()
	h.ServeHTTP(recTF, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/terraform?segment=prod-seg&include_provider=true", nil))
	if recTF.Code != http.StatusOK {
		t.Fatalf("GET /emit/terraform status = %d (%s)", recTF.Code, recTF.Body.String())
	}
	var tfResp TerraformEmitResponse
	if err := json.Unmarshal(recTF.Body.Bytes(), &tfResp); err != nil {
		t.Fatalf("decode TerraformEmitResponse: %v", err)
	}
	if !strings.Contains(tfResp.Content, `required_providers`) || !strings.Contains(tfResp.Content, `segment      = "prod-seg"`) {
		t.Errorf("unexpected terraform content:\n%s", tfResp.Content)
	}
	if len(tfResp.Expressibility.Items) != 2 {
		t.Errorf("terraform Expressibility items = %+v", tfResp.Expressibility.Items)
	}

	recTFDL := httptest.NewRecorder()
	h.ServeHTTP(recTFDL, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/emit/terraform?segment=prod-seg&include_provider=true&download=true", nil))
	if recTFDL.Code != http.StatusOK {
		t.Fatalf("GET /emit/terraform?download=true status = %d", recTFDL.Code)
	}
	if got := recTFDL.Header().Get("Content-Type"); got != "text/plain; charset=utf-8" {
		t.Errorf("terraform download Content-Type = %q, want text/plain; charset=utf-8", got)
	}
	if got := recTFDL.Header().Get("Content-Disposition"); got != `attachment; filename="adaptive-metrics.tf"` {
		t.Errorf("terraform download Content-Disposition = %q", got)
	}
	if got := recTFDL.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("terraform download X-Content-Type-Options = %q, want nosniff", got)
	}
	if recTFDL.Body.String() != tfResp.Content {
		t.Errorf("terraform download body differs from JSON content")
	}

	// 5. Invalid options return 400 invalid_request with static content-free messages.
	badCases := []struct {
		path    string
		wantMsg string
		secret  string
	}{
		{"/api/v1/sessions/default/emit/otel?processor_name=1secret_bad_val", "invalid otel emit options", "1secret_bad_val"},
		{"/api/v1/sessions/default/emit/otel?download=notabool", "invalid download parameter", "notabool"},
		{"/api/v1/sessions/default/emit/terraform?segment=%20%20%20", "invalid terraform emit options", "   "},
		{"/api/v1/sessions/default/emit/terraform?segment=bad%0Asecret_seg", "invalid terraform emit options", "secret_seg"},
		{"/api/v1/sessions/default/emit/terraform?include_provider=notabool", "invalid include_provider parameter", "notabool"},
		{"/api/v1/sessions/default/emit/terraform?download=notabool", "invalid download parameter", "notabool"},
	}
	for _, tc := range badCases {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("GET %s status = %d, want 400 (body=%s)", tc.path, rec.Code, rec.Body.String())
			continue
		}
		var errResp ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
			t.Errorf("GET %s decode ErrorResponse: %v", tc.path, err)
			continue
		}
		if errResp.Error.Code != "invalid_request" || errResp.Error.Message != tc.wantMsg {
			t.Errorf("GET %s error = %+v, want invalid_request/%q", tc.path, errResp.Error, tc.wantMsg)
		}
		if strings.Contains(rec.Body.String(), tc.secret) {
			t.Errorf("GET %s echoed raw query value %q in error body: %s", tc.path, tc.secret, rec.Body.String())
		}
	}

	// 6. Method not allowed and unknown session.
	for _, path := range []string{"/api/v1/sessions/default/emit/otel", "/api/v1/sessions/default/emit/terraform"} {
		recPost := httptest.NewRecorder()
		h.ServeHTTP(recPost, httptest.NewRequest(http.MethodPost, path, nil))
		if recPost.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s status = %d, want 405", path, recPost.Code)
		}
	}
	for _, path := range []string{"/api/v1/sessions/missing/emit/otel", "/api/v1/sessions/missing/emit/terraform"} {
		recMissing := httptest.NewRecorder()
		h.ServeHTTP(recMissing, httptest.NewRequest(http.MethodGet, path, nil))
		if recMissing.Code != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", path, recMissing.Code)
		}
	}
}

func TestForwardingToggleAuthPrivacyAndExpositionNonForward(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	doJSON := func(t *testing.T, h http.Handler, method, path, body string, hdrs map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		var rdr *strings.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		} else {
			rdr = strings.NewReader("")
		}
		req := httptest.NewRequest(method, path, rdr)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Unconfigured forwarding -> PATCH enforce_forwarding: true returns 422, summary has configured=false.
	storeUnconf, hUnconf := newTestAPI(t, now)
	_ = storeUnconf

	recSum0 := doJSON(t, hUnconf, http.MethodGet, "/api/v1/sessions/default/summary", "", nil)
	if recSum0.Code != http.StatusOK {
		t.Fatalf("GET summary status = %d", recSum0.Code)
	}
	var sum0 SummaryResponse
	if err := json.Unmarshal(recSum0.Body.Bytes(), &sum0); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if sum0.Forwarding.Configured || sum0.Forwarding.Active || sum0.Forwarding.Mode != "preview" || sum0.Forwarding.Protocol != "" {
		t.Fatalf("unconfigured summary forwarding = %+v", sum0.Forwarding)
	}

	rec422 := doJSON(t, hUnconf, http.MethodPatch, "/api/v1/sessions/default", `{"enforce_forwarding":true}`, map[string]string{
		session.HeaderCSRF: "1",
	})
	if rec422.Code != http.StatusUnprocessableEntity {
		t.Fatalf("PATCH enforce_forwarding when unconfigured status = %d, want 422 (body=%s)", rec422.Code, rec422.Body.String())
	}

	// 2. Auth mode + configured forwarding: Session Access gets 403, Admin toggles cleanly,
	// summary never contains URLs/credentials, and exposition never invokes forwarding.
	cfg := config.Defaults()
	cfg.AdminToken = strings.Repeat("a", 32)
	cfg.ResolvedAdminToken = cfg.AdminToken
	authStore := session.NewStore(session.StoreOptions{Config: cfg, Now: func() time.Time { return now }})
	defer authStore.Close()

	created, err := authStore.Create(session.CreateSessionParams{ID: "team-fwd"})
	if err != nil {
		t.Fatalf("Create team-fwd: %v", err)
	}

	// Record one downstream-rejected batch on the catalogue to verify it surfaces in summary.
	_, err = created.Session.Catalogue.Record(context.Background(), pipeline.EvaluatedBatch{
		Input: &pipeline.Batch{
			SessionID:  "team-fwd",
			Protocol:   pipeline.ProtocolPRW2,
			ReceivedAt: now,
			Series: []pipeline.SeriesRecord{{
				Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "m1"}},
				SampleCount: 1,
			}},
		},
	}, pipeline.ForwardResult{Accepted: false, Retryable: true})
	if err != nil {
		t.Fatalf("Catalogue.Record: %v", err)
	}

	hAuth := session.CSRF(NewHandler(Options{
		Store: authStore,
		Now:   func() time.Time { return now },
		Forwarding: ForwardingStatus{
			Configured: true,
			Protocol:   "auto",
		},
	}))

	// Session Access token receives 403 Forbidden on enforce_forwarding PATCH.
	rec403 := doJSON(t, hAuth, http.MethodPatch, "/api/v1/sessions/team-fwd", `{"enforce_forwarding":true}`, map[string]string{
		"Authorization": "Bearer " + created.SessionToken,
	})
	if rec403.Code != http.StatusForbidden {
		t.Fatalf("Session Access PATCH enforce_forwarding status = %d, want 403 (body=%s)", rec403.Code, rec403.Body.String())
	}
	if created.Session.EnforceForwarding() {
		t.Fatal("Session Access toggle mutated EnforceForwarding")
	}

	// Admin token succeeds and flips enforce_forwarding to true.
	recOK := doJSON(t, hAuth, http.MethodPatch, "/api/v1/sessions/team-fwd", `{"enforce_forwarding":true}`, map[string]string{
		"Authorization": "Bearer " + cfg.AdminToken,
	})
	if recOK.Code != http.StatusOK {
		t.Fatalf("Admin PATCH enforce_forwarding status = %d, want 200 (body=%s)", recOK.Code, recOK.Body.String())
	}
	var sessSum SessionSummary
	if err := json.Unmarshal(recOK.Body.Bytes(), &sessSum); err != nil {
		t.Fatalf("decode session summary: %v", err)
	}
	if !sessSum.EnforceForwarding {
		t.Fatal("expected SessionSummary.EnforceForwarding = true")
	}

	recSum1 := doJSON(t, hAuth, http.MethodGet, "/api/v1/sessions/team-fwd/summary", "", map[string]string{
		"Authorization": "Bearer " + created.SessionToken,
	})
	if recSum1.Code != http.StatusOK {
		t.Fatalf("GET summary status = %d", recSum1.Code)
	}
	bodyStr := recSum1.Body.String()
	if strings.Contains(bodyStr, "http://") || strings.Contains(bodyStr, "https://") || strings.Contains(bodyStr, "password") || strings.Contains(bodyStr, "bearer") {
		t.Fatalf("summary leaked URL or credential keyword: %s", bodyStr)
	}
	var sum1 SummaryResponse
	if err := json.Unmarshal(recSum1.Body.Bytes(), &sum1); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if !sum1.Forwarding.Configured || !sum1.Forwarding.Active || sum1.Forwarding.Mode != "enforce" || sum1.Forwarding.Protocol != "auto" {
		t.Fatalf("active summary forwarding = %+v", sum1.Forwarding)
	}
	if sum1.Ingest.DownstreamRejectedBatches != 1 {
		t.Fatalf("DownstreamRejectedBatches = %d, want 1", sum1.Ingest.DownstreamRejectedBatches)
	}
}
