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
	"strings"
	"sync"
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
	"github.com/rknightion/cardiscope/internal/workspace"
)

func newTestAPI(t *testing.T, now time.Time) (*workspace.Workspace, http.Handler) {
	t.Helper()
	store := workspace.New(workspace.Options{
		Config: config.Defaults(),
		Now:    func() time.Time { return now },
	})
	t.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{
		Workspace: store,
		Now:       func() time.Time { return now },
	}))
	return store, h
}

func seedBatch(t *testing.T, store *workspace.Workspace, proto pipeline.Protocol, at time.Time, series []pipeline.SeriesRecord) {
	t.Helper()
	sess := store
	batch := &pipeline.Batch{
		Protocol:   proto,
		ReceivedAt: at,
		Series:     series,
	}
	pipe := &pipeline.Pipeline{}
	if _, err := pipe.ProcessWithRecorder(context.Background(), batch, sess.Catalogue); err != nil {
		t.Fatalf("seed batch error = %v", err)
	}
}

func TestAuthMeLoopback(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	_, h := newTestAPI(t, now)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/auth/me status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode auth/me: %v", err)
	}
	if len(raw) != 2 || raw["auth_enabled"] != false || raw["scrape_enabled"] != false {
		t.Errorf("auth/me = %v, want exactly {auth_enabled:false scrape_enabled:false}", raw)
	}

	// The sessions collection is gone.
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		reqSess := httptest.NewRequest(method, "/api/v1/sessions", nil)
		reqSess.Header.Set(workspace.HeaderCSRF, "1")
		recSess := httptest.NewRecorder()
		h.ServeHTTP(recSess, reqSess)
		if recSess.Code != http.StatusNotFound {
			t.Errorf("%s /api/v1/sessions status = %d, want 404", method, recSess.Code)
		}
	}
}

func TestPatchWorkspaceValidationMediaTypeAndMaxBytes413(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	_, h := newTestAPI(t, now)

	doPatch := func(path, contentType, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPatch, path, strings.NewReader(body))
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		req.Header.Set(workspace.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Valid patch
	rec := doPatch("/api/v1/workspace", "application/json; charset=utf-8", `{"included_dpm": 2.5}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid PATCH status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var sum WorkspaceSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &sum); err != nil {
		t.Fatalf("decode WorkspaceSummary: %v", err)
	}
	if sum.IncludedDPM != 2.5 {
		t.Errorf("IncludedDPM = %v, want 2.5", sum.IncludedDPM)
	}

	// Out-of-range -> 422 ValidationErrorResponse
	for _, body := range []string{`{"included_dpm": 0.005}`, `{"included_dpm": 1000.5}`} {
		rec := doPatch("/api/v1/workspace", "application/json", body)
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
	recUnk := doPatch("/api/v1/workspace", "application/json", `{"included_dpm": 1.0, "extra": true}`)
	if recUnk.Code != http.StatusBadRequest {
		t.Errorf("unknown field PATCH status = %d, want 400", recUnk.Code)
	}

	// Wrong Content-Type -> 415
	recCT := doPatch("/api/v1/workspace", "text/plain", `{"included_dpm": 1.0}`)
	if recCT.Code != http.StatusUnsupportedMediaType {
		t.Errorf("wrong Content-Type PATCH status = %d, want 415", recCT.Code)
	}

	// > 64 KiB body -> 413 payload_too_large
	oversize := `{"included_dpm": 1.0` + strings.Repeat(" ", config.MaxWorkspaceBodyBytes+16) + `}`
	rec413 := doPatch("/api/v1/workspace", "application/json", oversize)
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
	h.ServeHTTP(recSum, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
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
	h.ServeHTTP(recMetrics, httptest.NewRequest(http.MethodGet, "/api/v1/metrics?sort=series_desc&page=1&limit=50", nil))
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
	h.ServeHTTP(recFiltered, httptest.NewRequest(http.MethodGet, "/api/v1/metrics?type=gauge&q=frag", nil))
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
	h.ServeHTTP(recMDetail, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/metrics/%d?top_k=10", utf8MetricID), nil))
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
	h.ServeHTTP(recLabels, httptest.NewRequest(http.MethodGet, "/api/v1/labels?sort=values_desc", nil))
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
	h.ServeHTTP(recLDetail, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/labels/%d?top_k=10", utf8LabelID), nil))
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
		"/api/v1/metrics?page=0",
		"/api/v1/metrics?limit=0",
		"/api/v1/metrics?limit=201",
		"/api/v1/metrics?sort=bogus",
		"/api/v1/metrics?type=bogus",
		"/api/v1/metrics/0",
		"/api/v1/metrics/notanid",
		fmt.Sprintf("/api/v1/metrics/%d?top_k=0", utf8MetricID),
		fmt.Sprintf("/api/v1/metrics/%d?top_k=101", utf8MetricID),
		"/api/v1/labels?sort=bogus",
		"/api/v1/labels/0",
		fmt.Sprintf("/api/v1/labels/%d?top_k=101", utf8LabelID),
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
	h.ServeHTTP(recBig, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/metrics/%d", uint64(1)<<32+utf8MetricID), nil))
	if recBig.Code != http.StatusNotFound {
		t.Errorf("overflow uint64 metric_id status = %d, want 404", recBig.Code)
	}
}

func TestLabelDetailMetricIDs(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)
	wantNames := []string{"demo/α?x=#%", "demo_z_total"}
	// Admit the last name first so name order does not match metric ID order.
	for _, name := range slices.Backward(wantNames) {
		seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: name}, {Name: "zone", Value: "sample"}},
			SampleCount: 1,
			HasNonStale: true,
		}})
	}

	var labels LabelsResponse
	getJSON(t, h, "/api/v1/labels?q=zone", &labels)
	if len(labels.Items) != 1 {
		t.Fatalf("GET /labels?q=zone = %+v, want one label", labels.Items)
	}
	var detail struct {
		Metrics   []string `json:"metrics"`
		MetricIDs []uint64 `json:"metric_ids"`
	}
	getJSON(t, h, fmt.Sprintf("/api/v1/labels/%d", labels.Items[0].LabelID), &detail)
	if !slices.Equal(detail.Metrics, wantNames) {
		t.Errorf("metrics = %q, want %q", detail.Metrics, wantNames)
	}
	if len(detail.MetricIDs) != len(wantNames) {
		t.Fatalf("metric_ids = %v, want one ID per metric", detail.MetricIDs)
	}
	for i, id := range detail.MetricIDs {
		var metric MetricDetailResponse
		getJSON(t, h, fmt.Sprintf("/api/v1/metrics/%d", id), &metric)
		if metric.Metric.Name != wantNames[i] {
			t.Errorf("metric_ids[%d] points to %q, want %q", i, metric.Metric.Name, wantNames[i])
		}
	}
}

// TestRulesValidateWaitsForDryRunSlot checks that POST /api/v1/rules/validate
// waits while config.MaxConcurrentDryRuns dry runs hold every slot, answers
// once a slot frees, and gives up with 503 when the request ends first.
func TestRulesValidateWaitsForDryRunSlot(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)

	var releases []func()
	for range config.MaxConcurrentDryRuns {
		release, err := store.AcquireDryRun(context.Background())
		if err != nil {
			t.Fatalf("AcquireDryRun: %v", err)
		}
		releases = append(releases, release)
	}

	newReq := func(ctx context.Context) *http.Request {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/rules/validate", strings.NewReader(`{"schema_version":1,"rules":[]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		return req
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	recCancelled := httptest.NewRecorder()
	h.ServeHTTP(recCancelled, newReq(ctx))
	if recCancelled.Code != http.StatusServiceUnavailable {
		t.Fatalf("validate with every slot held and the request ended = %d, want 503", recCancelled.Code)
	}

	done := make(chan int, 1)
	go func() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newReq(context.Background()))
		done <- rec.Code
	}()
	select {
	case code := <-done:
		t.Fatalf("validate answered %d while every dry-run slot was held", code)
	case <-time.After(50 * time.Millisecond):
	}
	releases[0]()
	select {
	case code := <-done:
		if code != http.StatusOK {
			t.Fatalf("validate after a slot freed = %d, want 200", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("validate did not answer after a dry-run slot freed")
	}
	releases[1]()
}

// TestMetricDetailWaitsForDryRunSlot checks that GET /api/v1/metrics/{metric_id}
// validates parameters before acquiring a slot, waits while
// config.MaxConcurrentDryRuns slots are held, answers once a slot frees, and
// returns 503 unavailable when the request context ends while waiting.
func TestMetricDetailWaitsForDryRunSlot(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)

	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "app_http_requests_total"},
				{Name: "pod", Value: "web-1"},
			},
			SampleCount: 2,
			HasNonStale: true,
		},
	})

	metrics := store.Catalogue.Metrics(now)
	if len(metrics) != 1 {
		t.Fatalf("metrics len = %d, want 1", len(metrics))
	}
	metricID := metrics[0].MetricID
	detailPath := fmt.Sprintf("/api/v1/metrics/%d", metricID)

	releases := make([]func(), 0, config.MaxConcurrentDryRuns)
	for range config.MaxConcurrentDryRuns {
		release, err := store.AcquireDryRun(context.Background())
		if err != nil {
			t.Fatalf("AcquireDryRun: %v", err)
		}
		var once sync.Once
		releases = append(releases, func() { once.Do(release) })
	}
	t.Cleanup(func() {
		for _, release := range releases {
			release()
		}
	})

	// Invalid path or query parameters are rejected before waiting for a slot.
	for _, badPath := range []string{"/api/v1/metrics/notanid", detailPath + "?top_k=0"} {
		recBad := httptest.NewRecorder()
		h.ServeHTTP(recBad, httptest.NewRequest(http.MethodGet, badPath, nil))
		if recBad.Code != http.StatusBadRequest {
			t.Fatalf("GET %s while slots held = %d, want 400", badPath, recBad.Code)
		}
	}

	assertUnavailable := func(t *testing.T, rec *httptest.ResponseRecorder, label string) {
		t.Helper()
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s = %d, want 503 (%s)", label, rec.Code, rec.Body.String())
		}
		var errResp ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("%s decode ErrorResponse: %v (%s)", label, err, rec.Body.String())
		}
		if errResp.Error.Code != "unavailable" {
			t.Fatalf("%s error.code = %q, want %q", label, errResp.Error.Code, "unavailable")
		}
	}

	// Pre-cancelled context while every slot is held fails immediately with 503 unavailable.
	cancelledCtx, cancelImmediate := context.WithCancel(context.Background())
	cancelImmediate()
	recImmediate := httptest.NewRecorder()
	h.ServeHTTP(recImmediate, httptest.NewRequestWithContext(cancelledCtx, http.MethodGet, detailPath, nil))
	assertUnavailable(t, recImmediate, "metric detail with cancelled context")

	// Request cancelled while waiting for a slot stops waiting and returns 503 unavailable.
	waitCtx, cancelWait := context.WithCancel(context.Background())
	waitDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(waitCtx, http.MethodGet, detailPath, nil))
		waitDone <- rec
	}()
	select {
	case rec := <-waitDone:
		t.Fatalf("metric detail answered %d while every slot was held", rec.Code)
	case <-time.After(50 * time.Millisecond):
	}
	cancelWait()
	select {
	case rec := <-waitDone:
		assertUnavailable(t, rec, "metric detail cancelled while waiting")
	case <-time.After(5 * time.Second):
		t.Fatal("metric detail did not return after request context cancelled while waiting")
	}

	// Live request waits while every slot is held, then succeeds once a slot frees.
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, detailPath, nil))
		done <- rec
	}()
	select {
	case rec := <-done:
		t.Fatalf("metric detail answered %d while every slot was held", rec.Code)
	case <-time.After(50 * time.Millisecond):
	}
	releases[0]()
	select {
	case rec := <-done:
		if rec.Code != http.StatusOK {
			t.Fatalf("metric detail after a slot freed = %d, want 200 (%s)", rec.Code, rec.Body.String())
		}
		var detail MetricDetailResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
			t.Fatalf("decode MetricDetailResponse: %v", err)
		}
		if detail.Metric.Name != "app_http_requests_total" {
			t.Fatalf("MetricDetailResponse.Metric.Name = %q, want %q", detail.Metric.Name, "app_http_requests_total")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("metric detail did not answer after a dry-run slot freed")
	}

	// Slot acquired by metric detail was released on return.
	for i := 1; i < len(releases); i++ {
		releases[i]()
	}
	recAfter := httptest.NewRecorder()
	h.ServeHTTP(recAfter, httptest.NewRequest(http.MethodGet, detailPath, nil))
	if recAfter.Code != http.StatusOK {
		t.Fatalf("metric detail after all slots freed = %d, want 200", recAfter.Code)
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
	reqVal := httptest.NewRequest(http.MethodPost, "/api/v1/rules/validate", bytes.NewReader(candidateJSON))
	reqVal.Header.Set("Content-Type", "application/json")
	reqVal.Header.Set(workspace.HeaderCSRF, "1")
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
	h.ServeHTTP(recGet0, httptest.NewRequest(http.MethodGet, "/api/v1/rules", nil))
	var rules0 RulesResponse
	_ = json.Unmarshal(recGet0.Body.Bytes(), &rules0)
	if rules0.Revision != 0 || len(rules0.RuleSet.Rules) != 0 {
		t.Fatalf("dry-run mutated rules: %+v", rules0)
	}

	// 2. Invalid ruleset on validate -> 200 valid=false; on PUT -> 422 ValidationErrorResponse.
	badRules := `{"schema_version":1,"rules":[{"kind":"drop_metric_label","enabled":true,"metric":"app_http_requests_total","match_type":"exact","label":"__name__"}]}`
	reqBadVal := httptest.NewRequest(http.MethodPost, "/api/v1/rules/validate", strings.NewReader(badRules))
	reqBadVal.Header.Set("Content-Type", "application/json")
	reqBadVal.Header.Set(workspace.HeaderCSRF, "1")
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

	reqBadPut := httptest.NewRequest(http.MethodPut, "/api/v1/rules", strings.NewReader(badRules))
	reqBadPut.Header.Set("Content-Type", "application/json")
	reqBadPut.Header.Set(workspace.HeaderCSRF, "1")
	reqBadPut.Header.Set("If-Match", `"0"`)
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
		{http.MethodPut, "/api/v1/rules"},
		{http.MethodPost, "/api/v1/rules/validate"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(hugeBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		if tc.method == http.MethodPut {
			req.Header.Set("If-Match", `"0"`)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%s %s oversize status = %d, want 413", tc.method, tc.path, rec.Code)
		}
	}

	// 4. Valid PUT /rules -> 200 with generated IDs, revision=1, fresh prediction.
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/rules", bytes.NewReader(candidateJSON))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set(workspace.HeaderCSRF, "1")
	reqPut.Header.Set("If-Match", `"0"`)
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
	h.ServeHTTP(recDL, httptest.NewRequest(http.MethodGet, "/api/v1/rules?download=true", nil))
	if recDL.Code != http.StatusOK {
		t.Fatalf("GET /rules?download=true status = %d", recDL.Code)
	}
	if got := recDL.Header().Get("Content-Disposition"); got != `attachment; filename="cardiscope-rules.v1.json"` {
		t.Errorf("Content-Disposition = %q", got)
	}
	reqRT := httptest.NewRequest(http.MethodPut, "/api/v1/rules", bytes.NewReader(recDL.Body.Bytes()))
	reqRT.Header.Set("Content-Type", "application/json")
	reqRT.Header.Set(workspace.HeaderCSRF, "1")
	reqRT.Header.Set("If-Match", recDL.Header().Get("ETag"))
	recRT := httptest.NewRecorder()
	h.ServeHTTP(recRT, reqRT)
	if recRT.Code != http.StatusOK {
		t.Fatalf("round-trip PUT /rules status = %d (%s)", recRT.Code, recRT.Body.String())
	}

	// 6. GET /emit/alloy (JSON and ?download=true with Fleet options, plus 400 on invalid options).
	recAlloyJSON := httptest.NewRecorder()
	h.ServeHTTP(recAlloyJSON, httptest.NewRequest(http.MethodGet, "/api/v1/emit/alloy", nil))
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
	h.ServeHTTP(recAlloyDL, httptest.NewRequest(http.MethodGet, `/api/v1/emit/alloy?component_label=edge_filter&forward_to=prometheus.remote_write.prod.receiver&fleet_pipeline=true&pipeline_name=demo-pipe&matcher=env%3D%22staging%22&matcher=tier%3D%22web%22&download=true`, nil))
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
	h.ServeHTTP(recBadAlloy, httptest.NewRequest(http.MethodGet, "/api/v1/emit/alloy?forward_to=bad_injection_token", nil))
	if recBadAlloy.Code != http.StatusBadRequest {
		t.Errorf("invalid Alloy emit status = %d, want 400", recBadAlloy.Code)
	}
	if strings.Contains(recBadAlloy.Body.String(), "bad_injection_token") {
		t.Errorf("400 error echoed untrusted query value: %s", recBadAlloy.Body.String())
	}

	// 7. Purge clears catalogue while preserving rules.
	reqPurge := httptest.NewRequest(http.MethodPost, "/api/v1/workspace/reset", nil)
	reqPurge.Header.Set(workspace.HeaderCSRF, "1")
	recPurge := httptest.NewRecorder()
	h.ServeHTTP(recPurge, reqPurge)
	if recPurge.Code != http.StatusOK {
		t.Fatalf("POST /purge status = %d (%s)", recPurge.Code, recPurge.Body.String())
	}
	var purgeResp ResetResponse
	if err := json.Unmarshal(recPurge.Body.Bytes(), &purgeResp); err != nil || !purgeResp.Reset {
		t.Errorf("ResetResponse = %+v, err=%v", purgeResp, err)
	}
	recAfterPurge := httptest.NewRecorder()
	h.ServeHTTP(recAfterPurge, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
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
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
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
	req405 := httptest.NewRequest(http.MethodDelete, "/api/v1/summary", nil)
	req405.Header.Set(workspace.HeaderCSRF, "1")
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
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/metrics?sort="+sortBy, nil))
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
	h.ServeHTTP(recPage, httptest.NewRequest(http.MethodGet, "/api/v1/metrics?page=99&limit=10", nil))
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
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/labels?sort="+sortBy, nil))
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
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/rules", strings.NewReader(body))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set("Authorization", "Bearer synthetic-token-ok")
	reqPut.Header.Set("If-Match", `"0"`)
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules with Bearer status = %d (%s)", recPut.Code, recPut.Body.String())
	}

	recM := httptest.NewRecorder()
	h.ServeHTTP(recM, httptest.NewRequest(http.MethodGet, "/api/v1/metrics?q=z_high", nil))
	var mResp MetricsResponse
	_ = json.Unmarshal(recM.Body.Bytes(), &mResp)
	if len(mResp.Items) != 1 || mResp.Items[0].ActiveSeries != 2 || mResp.Items[0].AfterSeries != 1 {
		t.Errorf("after rule MetricRow = %+v, want active=2 after=1", mResp.Items)
	}
}

func TestPaginationOverflowDoesNotPanic(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)

	paths := []string{
		"/api/v1/metrics?page=184467440737095518",
		"/api/v1/labels?page=184467440737095518",
		"/api/v1/metrics?page=9223372036854775807&limit=200",
		"/api/v1/labels?page=9223372036854775807&limit=200",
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
		req := httptest.NewRequest(http.MethodPut, "/api/v1/rules", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		req.Header.Set("If-Match", `"0"`)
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
		req := httptest.NewRequest(http.MethodPost, "/api/v1/rules/validate", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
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
	store := workspace.New(workspace.Options{
		Config: config.Defaults(),
		Now:    func() time.Time { return curNow },
	})
	t.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{
		Workspace: store,
		Limiter:   limiter,
		Readiness: readiness,
		Now:       func() time.Time { return curNow },
	}))

	// 1. CSRF enforced (403 without header).
	reqNoCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader("up 1\n"))
	reqNoCSRF.Header.Set("Content-Type", "text/plain")
	recNoCSRF := httptest.NewRecorder()
	h.ServeHTTP(recNoCSRF, reqNoCSRF)
	if recNoCSRF.Code != http.StatusForbidden {
		t.Fatalf("missing CSRF status = %d, want 403", recNoCSRF.Code)
	}

	// 2. Wrong Content-Type -> 415 unsupported_media_type.
	reqBadCT := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(`{}`))
	reqBadCT.Header.Set("Content-Type", "application/json")
	reqBadCT.Header.Set(workspace.HeaderCSRF, "1")
	recBadCT := httptest.NewRecorder()
	h.ServeHTTP(recBadCT, reqBadCT)
	if recBadCT.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("wrong Content-Type status = %d, want 415", recBadCT.Code)
	}

	// 3. Oversized payload > 8 MiB -> 413 payload_too_large.
	oversized := bytes.Repeat([]byte("a"), config.MaxRequestBytes+1)
	req413 := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", bytes.NewReader(oversized))
	req413.Header.Set("Content-Type", "text/plain")
	req413.Header.Set(workspace.HeaderCSRF, "1")
	rec413 := httptest.NewRecorder()
	h.ServeHTTP(rec413, req413)
	if rec413.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf(">8 MiB status = %d, want 413", rec413.Code)
	}

	// 4. Malformed payload -> 400 invalid_request without leaking raw label values.
	const secretVal = "do-not-echo-this-secret-label-value"
	badBody := fmt.Sprintf("demo_metric{k=%q} not_a_float\n", secretVal)
	req400 := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(badBody))
	req400.Header.Set("Content-Type", "text/plain")
	req400.Header.Set(workspace.HeaderCSRF, "1")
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
	reqIngest1 := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(firstPayload))
	reqIngest1.Header.Set("Content-Type", "text/plain; version=0.0.4")
	reqIngest1.Header.Set(workspace.HeaderCSRF, "1")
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
	reqRules := httptest.NewRequest(http.MethodPut, "/api/v1/rules", strings.NewReader(rulesBody))
	reqRules.Header.Set("Content-Type", "application/json")
	reqRules.Header.Set(workspace.HeaderCSRF, "1")
	reqRules.Header.Set("If-Match", `"0"`)
	recRules := httptest.NewRecorder()
	h.ServeHTTP(recRules, reqRules)
	if recRules.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d (%s)", recRules.Code, recRules.Body.String())
	}

	recSum1 := httptest.NewRecorder()
	h.ServeHTTP(recSum1, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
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
	reqIngest2 := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(secondPayload))
	reqIngest2.Header.Set("Content-Type", "application/openmetrics-text; version=1.0.0")
	reqIngest2.Header.Set(workspace.HeaderCSRF, "1")
	recIngest2 := httptest.NewRecorder()
	h.ServeHTTP(recIngest2, reqIngest2)
	if recIngest2.Code != http.StatusOK {
		t.Fatalf("second exposition ingest status = %d (%s)", recIngest2.Code, recIngest2.Body.String())
	}

	recSum2 := httptest.NewRecorder()
	h.ServeHTTP(recSum2, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
	var sum2 SummaryResponse
	_ = json.Unmarshal(recSum2.Body.Bytes(), &sum2)
	if sum2.Ingest.EstimatedDPM == nil || sum2.Prediction.AMProjectedDPM == nil || *sum2.Prediction.AMProjectedDPM != 1.0 {
		t.Fatalf("second scrape expected numeric AMProjectedDPM=1.0, got ingest=%v am=%v",
			sum2.Ingest.EstimatedDPM, sum2.Prediction.AMProjectedDPM)
	}

	// 7. GET /emit/adaptive-metrics (wrapped JSON and ?download=true unwrapped array).
	recAM := httptest.NewRecorder()
	h.ServeHTTP(recAM, httptest.NewRequest(http.MethodGet, "/api/v1/emit/adaptive-metrics", nil))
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
	h.ServeHTTP(recAMDown, httptest.NewRequest(http.MethodGet, "/api/v1/emit/adaptive-metrics?download=true", nil))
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
	h.ServeHTTP(recMDSum, httptest.NewRequest(http.MethodGet, "/api/v1/emit/summary", nil))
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
	h.ServeHTTP(recMDSumDown, httptest.NewRequest(http.MethodGet, "/api/v1/emit/summary?download=true", nil))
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
	reqDrain := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader("up 1\n"))
	reqDrain.Header.Set("Content-Type", "text/plain")
	reqDrain.Header.Set(workspace.HeaderCSRF, "1")
	recDrain := httptest.NewRecorder()
	h.ServeHTTP(recDrain, reqDrain)
	if recDrain.Code != http.StatusServiceUnavailable || recDrain.Header().Get("Retry-After") != "5" {
		t.Fatalf("draining exposition status=%d retry=%q, want 503 Retry-After:5", recDrain.Code, recDrain.Header().Get("Retry-After"))
	}
}

func TestAuthEndpointsSharedTokenAndRateLimits(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	curNow := now
	token := strings.Repeat("m", config.MinAuthTokenBytes)

	// 1. Auth disabled: POST /auth/login returns 400 invalid_request.
	_, loopH := newTestAPI(t, curNow)
	reqLoopLogin := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"token":"anything"}`))
	reqLoopLogin.Header.Set("Content-Type", "application/json")
	reqLoopLogin.Header.Set(workspace.HeaderCSRF, "1")
	recLoopLogin := httptest.NewRecorder()
	loopH.ServeHTTP(recLoopLogin, reqLoopLogin)
	if recLoopLogin.Code != http.StatusBadRequest {
		t.Fatalf("auth-disabled POST /auth/login status = %d, want 400 (%s)", recLoopLogin.Code, recLoopLogin.Body.String())
	}

	// 2. Auth enabled with the one shared token.
	cfg := config.Defaults()
	cfg.AuthToken = token
	cfg.ResolvedAuthToken = token
	store := workspace.New(workspace.Options{
		Config: cfg,
		Now:    func() time.Time { return curNow },
	})
	t.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{
		Workspace: store,
		Now:       func() time.Time { return curNow },
	}))

	recMeUnauth := httptest.NewRecorder()
	h.ServeHTTP(recMeUnauth, httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil))
	if recMeUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /auth/me status = %d, want 401", recMeUnauth.Code)
	}

	// Oversized POST /api/v1/auth/login (> 4 KiB) -> 413 payload_too_large.
	hugeLogin := `{"token":"` + strings.Repeat("x", config.MaxLoginBodyBytes+32) + `"}`
	reqHuge := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(hugeLogin))
	reqHuge.Header.Set("Content-Type", "application/json")
	reqHuge.Header.Set(workspace.HeaderCSRF, "1")
	recHuge := httptest.NewRecorder()
	h.ServeHTTP(recHuge, reqHuge)
	if recHuge.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize login status = %d, want 413", recHuge.Code)
	}

	// Cookie login (X-Forwarded-Proto: https must NOT set Secure when -cookie-secure is false).
	loginAs := func(tok string) (*httptest.ResponseRecorder, *http.Cookie) {
		body, _ := json.Marshal(LoginRequest{Token: tok})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		req.Header.Set("X-Forwarded-Proto", "https")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var sid *http.Cookie
		for _, c := range rec.Result().Cookies() {
			if c.Name == workspace.CookieName {
				sid = c
			}
		}
		return rec, sid
	}

	recLogin, cookie := loginAs(token)
	if recLogin.Code != http.StatusOK || cookie == nil {
		t.Fatalf("login status=%d cookie=%v body=%s", recLogin.Code, cookie, recLogin.Body.String())
	}
	if cookie.Secure {
		t.Errorf("login cookie set Secure=true from spoofable X-Forwarded-Proto when CookieSecure=false")
	}
	if strings.Contains(recLogin.Body.String(), token) || cookie.Value == token {
		t.Error("login response or cookie echoes the token")
	}
	var me AuthMeResponse
	if err := json.Unmarshal(recLogin.Body.Bytes(), &me); err != nil {
		t.Fatalf("decode AuthMeResponse: %v", err)
	}
	if !me.AuthEnabled {
		t.Errorf("login AuthMeResponse = %+v, want auth_enabled", me)
	}

	// The cookie and the Bearer token both reach every workbench route.
	for _, cred := range []struct {
		name  string
		apply func(*http.Request)
	}{
		{"cookie", func(r *http.Request) { r.AddCookie(cookie) }},
		{"bearer", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) }},
	} {
		for _, path := range []string{"/api/v1/auth/me", "/api/v1/summary", "/api/v1/metrics", "/api/v1/labels", "/api/v1/rules", "/api/v1/emit/alloy", "/api/v1/emit/otel", "/api/v1/emit/terraform"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			cred.apply(req)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("%s GET %s status = %d, want 200 (%s)", cred.name, path, rec.Code, rec.Body.String())
			}
		}
	}

	// Without credentials, or with a wrong token, every workbench route is 401.
	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodGet, "/api/v1/summary", ""},
		{http.MethodGet, "/api/v1/metrics", ""},
		{http.MethodPut, "/api/v1/rules", `{"schema_version":1,"rules":[]}`},
		{http.MethodPatch, "/api/v1/workspace", `{"included_dpm":2}`},
		{http.MethodPost, "/api/v1/workspace/reset", ""},
		{http.MethodPost, "/api/v1/ingest/exposition", "up 1\n"},
	} {
		for _, auth := range []string{"", "Bearer wrong-token"} {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set(workspace.HeaderCSRF, "1")
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			if tc.method == http.MethodPost && tc.body != "" {
				req.Header.Set("Content-Type", "text/plain")
			} else {
				req.Header.Set("Content-Type", "application/json")
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("%s %s auth=%q status = %d, want 401", tc.method, tc.path, auth, rec.Code)
			}
		}
	}

	// Basic Auth (even with the right token) is rejected off /api/v1/write (401).
	reqBasicExp := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader("up 1\n"))
	reqBasicExp.SetBasicAuth("any", token)
	reqBasicExp.Header.Set("Content-Type", "text/plain")
	recBasicExp := httptest.NewRecorder()
	h.ServeHTTP(recBasicExp, reqBasicExp)
	if recBasicExp.Code != http.StatusUnauthorized {
		t.Errorf("Basic Auth on /ingest/exposition status = %d, want 401", recBasicExp.Code)
	}

	// Bearer exposition ingest lands in the workspace.
	reqExp := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader("token_metric 1\n"))
	reqExp.Header.Set("Authorization", "Bearer "+token)
	reqExp.Header.Set("Content-Type", "text/plain")
	recExp := httptest.NewRecorder()
	h.ServeHTTP(recExp, reqExp)
	if recExp.Code != http.StatusOK {
		t.Fatalf("Bearer exposition status = %d (%s)", recExp.Code, recExp.Body.String())
	}
	reqSum := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
	reqSum.AddCookie(cookie)
	recSum := httptest.NewRecorder()
	h.ServeHTTP(recSum, reqSum)
	var sum SummaryResponse
	_ = json.Unmarshal(recSum.Body.Bytes(), &sum)
	if recSum.Code != http.StatusOK || sum.Ingest.CapturedSeries != 1 {
		t.Fatalf("summary status=%d ingest=%+v, want 1 series", recSum.Code, sum.Ingest)
	}

	// Logout clears the cookie (Max-Age=0) and invalidates it.
	reqLogout := httptest.NewRequest(http.MethodPost, "/api/v1/auth/logout", nil)
	reqLogout.Header.Set(workspace.HeaderCSRF, "1")
	reqLogout.AddCookie(cookie)
	recLogout := httptest.NewRecorder()
	h.ServeHTTP(recLogout, reqLogout)
	if recLogout.Code != http.StatusNoContent {
		t.Fatalf("POST /auth/logout status = %d, want 204", recLogout.Code)
	}
	if setCookie := recLogout.Header().Get("Set-Cookie"); !strings.Contains(setCookie, "Max-Age=0") {
		t.Errorf("logout Set-Cookie = %q, want Max-Age=0", setCookie)
	}
	reqAfterLogout := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqAfterLogout.AddCookie(cookie)
	recAfterLogout := httptest.NewRecorder()
	h.ServeHTTP(recAfterLogout, reqAfterLogout)
	if recAfterLogout.Code != http.StatusUnauthorized {
		t.Errorf("logged-out cookie /auth/me status = %d, want 401", recAfterLogout.Code)
	}

	// Global login rate limit (burst 40; 2 login attempts already consumed above -> 38 more, then 429).
	for i := 2; i < config.LoginRateBurst; i++ {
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
	tok := strings.Repeat("c", config.MinAuthTokenBytes)
	cfg := config.Defaults()
	cfg.AuthToken = tok
	cfg.ResolvedAuthToken = tok
	store := workspace.New(workspace.Options{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	t.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{
		Workspace: store,
		Now:       func() time.Time { return now },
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
	loginBody, _ := json.Marshal(LoginRequest{Token: tok})
	reqLogin := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(loginBody))
	reqLogin.Header.Set("Content-Type", "application/json")
	reqLogin.Header.Set(workspace.HeaderCSRF, "1")
	recLogin := httptest.NewRecorder()
	h.ServeHTTP(recLogin, reqLogin)
	assertNoStore("POST /api/v1/auth/login", recLogin, http.StatusOK)

	var loginCookie *http.Cookie
	for _, c := range recLogin.Result().Cookies() {
		if c.Name == workspace.CookieName {
			loginCookie = c
		}
	}
	if loginCookie == nil {
		t.Fatal("missing login cookie")
	}

	// 3. GET /api/v1/auth/me carries Cache-Control: no-store.
	reqMe := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqMe.AddCookie(loginCookie)
	recMe := httptest.NewRecorder()
	h.ServeHTTP(recMe, reqMe)
	assertNoStore("GET /api/v1/auth/me", recMe, http.StatusOK)

	// 4. POST /api/v1/workspace/reset carries Cache-Control: no-store.
	reqReset := httptest.NewRequest(http.MethodPost, "/api/v1/workspace/reset", nil)
	reqReset.Header.Set(workspace.HeaderCSRF, "1")
	reqReset.AddCookie(loginCookie)
	recReset := httptest.NewRecorder()
	h.ServeHTTP(recReset, reqReset)
	assertNoStore("POST /api/v1/workspace/reset", recReset, http.StatusOK)

	// 5. GET /api/v1/summary carries Cache-Control: no-store.
	reqSum := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
	reqSum.AddCookie(loginCookie)
	recSum := httptest.NewRecorder()
	h.ServeHTTP(recSum, reqSum)
	assertNoStore("GET /api/v1/summary", recSum, http.StatusOK)
}

func TestSummaryHistoryStatusAndExpositionRetainSamples(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	t.Run("history disabled reports disabled status and zero dropped OOW", func(t *testing.T) {
		_, h := newTestAPI(t, now)

		// Summary reports history disabled.
		recSum := httptest.NewRecorder()
		h.ServeHTTP(recSum, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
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
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(payload))
		req.Header.Set("Content-Type", "text/plain; version=0.0.4")
		req.Header.Set(workspace.HeaderCSRF, "1")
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

		store := workspace.New(workspace.Options{
			Config:   cfg,
			History:  mgr,
			Observer: metrics,
			Now:      func() time.Time { return now },
		})
		t.Cleanup(store.Close)

		limiter := ingest.NewLimiter()
		h := workspace.CSRF(NewHandler(Options{
			Workspace:     store,
			Limiter:       limiter,
			History:       mgr,
			RetainSamples: mgr.Enabled(),
			Observer:      metrics,
			Now:           func() time.Time { return now },
		}))

		inWinMs := now.UnixMilli()
		oowMs := now.Add(-2 * time.Hour).UnixMilli()
		payload := fmt.Sprintf("# TYPE api_hist_total counter\napi_hist_total{pod=\"a\"} 42 %d\napi_hist_total{pod=\"b\"} 7 %d\n", inWinMs, oowMs)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(payload))
		req.Header.Set("Content-Type", "text/plain; version=0.0.4")
		req.Header.Set(workspace.HeaderCSRF, "1")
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
		h.ServeHTTP(recSum, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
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
		reqPurge := httptest.NewRequest(http.MethodPost, "/api/v1/workspace/reset", nil)
		reqPurge.Header.Set(workspace.HeaderCSRF, "1")
		recPurge := httptest.NewRecorder()
		h.ServeHTTP(recPurge, reqPurge)
		if recPurge.Code != http.StatusOK {
			t.Fatalf("POST /purge status = %d, want 200", recPurge.Code)
		}
		recSumAfter := httptest.NewRecorder()
		h.ServeHTTP(recSumAfter, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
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
		store := workspace.New(workspace.Options{
			Config: config.Defaults(),
			Now:    func() time.Time { return now },
		})
		t.Cleanup(store.Close)

		limiter := ingest.NewLimiter()
		handler := NewHandler(Options{
			Workspace:     store,
			Limiter:       limiter,
			RetainSamples: true,
			Now:           func() time.Time { return now },
		})
		handler.maxBatchBytes = 64
		h := workspace.CSRF(handler)

		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader("batch_limit_metric{a=\"1\",b=\"2\"} 10\n"))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set(workspace.HeaderCSRF, "1")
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
		store := workspace.New(workspace.Options{
			Config: config.Defaults(),
			Now:    func() time.Time { return now },
		})
		t.Cleanup(store.Close)

		// Payload is ~36 bytes; PoolB cap of 128 bytes admits the raw payload
		// initially, then ReserveExtra fails when Go-heap estBytes exceeds 128.
		payload := "pool_b_metric{a=\"1\",b=\"2\",c=\"3\"} 10\n"
		limiter := &ingest.Limiter{
			Inflight:    limit.NewCountSemaphore(4),
			PoolA:       limit.NewBytePool(1 << 20),
			PoolB:       limit.NewBytePool(128),
			WaitTimeout: 5 * time.Millisecond,
		}
		h := workspace.CSRF(NewHandler(Options{
			Workspace:     store,
			Limiter:       limiter,
			RetainSamples: true,
			Now:           func() time.Time { return now },
		}))

		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(payload))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set(workspace.HeaderCSRF, "1")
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

func TestRulesMutationCountAndSeriesTrace(t *testing.T) {
	now := time.Date(2026, 12, 4, 22, 0, 0, 0, time.UTC)
	store, h := newTestAPI(t, now)
	seedBatch(t, store, pipeline.ProtocolPRW2, now, []pipeline.SeriesRecord{
		{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "route_total"}, {Name: "route", Value: "blue"}}, SampleCount: 1, HasNonStale: true},
		{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "route_total"}, {Name: "route", Value: "green"}}, SampleCount: 1, HasNonStale: true},
	})
	const ruleJSON = `{"schema_version":1,"rules":[
		{"id":"set-route","kind":"replace","enabled":true,"regex":"(blue|green)","source_labels":["route"],"target_label":"group","replacement":"$1"},
		{"id":"no-match","kind":"drop_series","enabled":true,"label":"route","regex":"other"},
		{"id":"drop-green","kind":"drop_series","enabled":true,"label":"group","regex":"green"}
	]}`
	request := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		req.Header.Set("If-Match", `"0"`)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	if rec := request(http.MethodPut, "/api/v1/rules", ruleJSON); rec.Code != http.StatusOK {
		t.Fatalf("PUT rules status = %d: %s", rec.Code, rec.Body.String())
	}

	t.Run("mutation count", func(t *testing.T) {
		var summary struct {
			Prediction struct {
				Mutated   map[string]int64 `json:"mutated_by_rule"`
				Collapsed int64            `json:"collapsed_series"`
			} `json:"prediction"`
		}
		rec := request(http.MethodGet, "/api/v1/summary", "")
		if err := json.Unmarshal(rec.Body.Bytes(), &summary); rec.Code != http.StatusOK || err != nil {
			t.Fatalf("GET summary status = %d, decode error = %v", rec.Code, err)
		}
		if summary.Prediction.Mutated["set-route"] != 1 || summary.Prediction.Collapsed != 0 {
			t.Errorf("one-to-one replace counts: mutated_by_rule = %v; collapsed = %d", summary.Prediction.Mutated, summary.Prediction.Collapsed)
		}
	})

	t.Run("original series trace", func(t *testing.T) {
		for _, tc := range []struct {
			route, outcome string
			steps          int
		}{{"blue", "mutated", 1}, {"green", "dropped", 2}} {
			var trace struct {
				RulesRevision uint64 `json:"rules_revision"`
				Outcome       string `json:"outcome"`
				Steps         []struct {
					RuleID string            `json:"rule_id"`
					Before map[string]string `json:"before"`
					After  map[string]string `json:"after"`
				} `json:"steps"`
			}
			rec := request(http.MethodPost, "/api/v1/rules/trace", `{"labels":{"__name__":"route_total","route":"`+tc.route+`"}}`)
			if rec.Code != http.StatusOK {
				t.Fatalf("POST trace for captured series: status = %d, want 200", rec.Code)
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &trace); err != nil {
				t.Fatal(err)
			}
			if trace.RulesRevision != 1 || trace.Outcome != tc.outcome || len(trace.Steps) != tc.steps {
				t.Fatalf("trace for %s = %+v, want %d steps and %s", tc.route, trace, tc.steps, tc.outcome)
			}
			step := trace.Steps[0]
			if step.RuleID != "set-route" || step.Before["route"] != tc.route || step.Before["group"] != "" || step.After["group"] != tc.route {
				t.Errorf("replace step for %s = %+v", tc.route, step)
			}
			if tc.steps == 2 {
				drop := trace.Steps[1]
				if drop.RuleID != "drop-green" || drop.Before["group"] != "green" || len(drop.After) != 0 {
					t.Errorf("drop step = %+v", drop)
				}
			}
		}
		rec := request(http.MethodPost, "/api/v1/rules/trace", `{"labels":{"__name__":"route_total","route":"not_captured"}}`)
		if rec.Code != http.StatusNotFound || strings.Contains(rec.Body.String(), "not_captured") {
			t.Errorf("unknown series: status = %d, body = %s", rec.Code, rec.Body.String())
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
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/rules", strings.NewReader(putBody))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set(workspace.HeaderCSRF, "1")
	reqPut.Header.Set("If-Match", `"0"`)
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d, want 200 (body=%s)", recPut.Code, recPut.Body.String())
	}

	getMetrics := func(query string) (MetricsResponse, string) {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/metrics"+query, nil))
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
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/metrics?outcome="+bad, nil))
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
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/metrics/%d", expected.MetricID), nil))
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
	sess := store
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
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/rules", strings.NewReader(putBody))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set(workspace.HeaderCSRF, "1")
	reqPut.Header.Set("If-Match", `"0"`)
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d, want 200 (body=%s)", recPut.Code, recPut.Body.String())
	}

	fetchOutcome := func(outcome string) MetricsResponse {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/metrics?outcome="+outcome+"&sort=name_asc", nil))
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
	store := workspace.New(workspace.Options{
		Config: config.Defaults(),
		Now:    func() time.Time { return now },
	})
	t.Cleanup(store.Close)
	h := NewHandler(Options{
		Workspace: store,
		Now:       func() time.Time { return now },
	})

	// 1. Empty ruleset returns non-nil JSON arrays (never null).
	recEmptyOTel := httptest.NewRecorder()
	h.ServeHTTP(recEmptyOTel, httptest.NewRequest(http.MethodGet, "/api/v1/emit/otel", nil))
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
	h.ServeHTTP(recEmptyTF, httptest.NewRequest(http.MethodGet, "/api/v1/emit/terraform", nil))
	if recEmptyTF.Code != http.StatusOK {
		t.Fatalf("empty GET /emit/terraform status = %d (%s)", recEmptyTF.Code, recEmptyTF.Body.String())
	}
	if strings.Contains(recEmptyTF.Body.String(), `"items":null`) {
		t.Fatalf("empty /emit/terraform returned null expressibility items: %s", recEmptyTF.Body.String())
	}

	// 2. Populate catalogue and rules.
	ingestReq := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(
		"# TYPE app_http_requests_total counter\n"+
			"app_http_requests_total{pod=\"p1\",route=\"/a\"} 10\n"+
			"app_http_requests_total{pod=\"p2\",route=\"/a\"} 20\n"+
			"# TYPE debug_events gauge\n"+
			"debug_events{pod=\"p1\"} 1\n",
	))
	ingestReq.Header.Set("Content-Type", "text/plain")
	ingestReq.Header.Set(workspace.HeaderCSRF, "1")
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
	putReq := httptest.NewRequest(http.MethodPut, "/api/v1/rules", strings.NewReader(rulesBody))
	putReq.Header.Set("Content-Type", "application/json")
	putReq.Header.Set(workspace.HeaderCSRF, "1")
	putReq.Header.Set("If-Match", `"0"`)
	recPut := httptest.NewRecorder()
	h.ServeHTTP(recPut, putReq)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /rules status = %d (%s)", recPut.Code, recPut.Body.String())
	}

	// 3. GET /emit/otel JSON and ?download=true.
	recOTel := httptest.NewRecorder()
	h.ServeHTTP(recOTel, httptest.NewRequest(http.MethodGet, "/api/v1/emit/otel?processor_name=edge_pipe", nil))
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
	h.ServeHTTP(recOTelDL, httptest.NewRequest(http.MethodGet, "/api/v1/emit/otel?processor_name=edge_pipe&download=true", nil))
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
	h.ServeHTTP(recTF, httptest.NewRequest(http.MethodGet, "/api/v1/emit/terraform?segment=prod-seg&include_provider=true", nil))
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
	h.ServeHTTP(recTFDL, httptest.NewRequest(http.MethodGet, "/api/v1/emit/terraform?segment=prod-seg&include_provider=true&download=true", nil))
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
		{"/api/v1/emit/otel?processor_name=1secret_bad_val", "invalid otel emit options", "1secret_bad_val"},
		{"/api/v1/emit/otel?download=notabool", "invalid download parameter", "notabool"},
		{"/api/v1/emit/terraform?segment=%20%20%20", "invalid terraform emit options", "   "},
		{"/api/v1/emit/terraform?segment=bad%0Asecret_seg", "invalid terraform emit options", "secret_seg"},
		{"/api/v1/emit/terraform?include_provider=notabool", "invalid include_provider parameter", "notabool"},
		{"/api/v1/emit/terraform?download=notabool", "invalid download parameter", "notabool"},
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

	// 6. Method not allowed.
	for _, path := range []string{"/api/v1/emit/otel", "/api/v1/emit/terraform"} {
		recPost := httptest.NewRecorder()
		h.ServeHTTP(recPost, httptest.NewRequest(http.MethodPost, path, nil))
		if recPost.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s status = %d, want 405", path, recPost.Code)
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

	recSum0 := doJSON(t, hUnconf, http.MethodGet, "/api/v1/summary", "", nil)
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

	rec422 := doJSON(t, hUnconf, http.MethodPatch, "/api/v1/workspace", `{"enforce_forwarding":true}`, map[string]string{
		workspace.HeaderCSRF: "1",
	})
	if rec422.Code != http.StatusUnprocessableEntity {
		t.Fatalf("PATCH enforce_forwarding when unconfigured status = %d, want 422 (body=%s)", rec422.Code, rec422.Body.String())
	}

	// 2. Auth mode + configured forwarding: any authenticated caller toggles
	// enforcement (one token carries every power), an unauthenticated caller
	// gets 401, the summary never contains URLs or credentials, and Reset turns
	// enforcement off.
	tok := strings.Repeat("a", config.MinAuthTokenBytes)
	cfg := config.Defaults()
	cfg.AuthToken = tok
	cfg.ResolvedAuthToken = tok
	authStore := workspace.New(workspace.Options{Config: cfg, Now: func() time.Time { return now }})
	defer authStore.Close()

	// Record one downstream-rejected batch on the catalogue to verify it surfaces in summary.
	_, err := authStore.Catalogue.Record(context.Background(), pipeline.EvaluatedBatch{
		Input: &pipeline.Batch{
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

	hAuth := workspace.CSRF(NewHandler(Options{
		Workspace: authStore,
		Now:       func() time.Time { return now },
		Forwarding: ForwardingStatus{
			Configured: true,
			Protocol:   "auto",
		},
	}))

	rec401 := doJSON(t, hAuth, http.MethodPatch, "/api/v1/workspace", `{"enforce_forwarding":true}`, map[string]string{
		workspace.HeaderCSRF: "1",
	})
	if rec401.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated PATCH enforce_forwarding status = %d, want 401 (body=%s)", rec401.Code, rec401.Body.String())
	}
	if authStore.EnforceForwarding() {
		t.Fatal("unauthenticated toggle mutated EnforceForwarding")
	}

	recOK := doJSON(t, hAuth, http.MethodPatch, "/api/v1/workspace", `{"enforce_forwarding":true}`, map[string]string{
		"Authorization": "Bearer " + tok,
	})
	if recOK.Code != http.StatusOK {
		t.Fatalf("PATCH enforce_forwarding status = %d, want 200 (body=%s)", recOK.Code, recOK.Body.String())
	}
	var wsSum WorkspaceSummary
	if err := json.Unmarshal(recOK.Body.Bytes(), &wsSum); err != nil {
		t.Fatalf("decode workspace summary: %v", err)
	}
	if !wsSum.EnforceForwarding {
		t.Fatal("expected WorkspaceSummary.EnforceForwarding = true")
	}

	recSum1 := doJSON(t, hAuth, http.MethodGet, "/api/v1/summary", "", map[string]string{
		"Authorization": "Bearer " + tok,
	})
	if recSum1.Code != http.StatusOK {
		t.Fatalf("GET summary status = %d", recSum1.Code)
	}
	bodyStr := recSum1.Body.String()
	if strings.Contains(bodyStr, "http://") || strings.Contains(bodyStr, "https://") || strings.Contains(bodyStr, "password") || strings.Contains(bodyStr, "bearer") || strings.Contains(bodyStr, tok) {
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

	recReset := doJSON(t, hAuth, http.MethodPost, "/api/v1/workspace/reset", "", map[string]string{
		"Authorization": "Bearer " + tok,
	})
	if recReset.Code != http.StatusOK || strings.TrimSpace(recReset.Body.String()) != `{"reset":true}` {
		t.Fatalf("POST /workspace/reset = %d %s, want 200 {\"reset\":true}", recReset.Code, recReset.Body.String())
	}
	if authStore.EnforceForwarding() {
		t.Fatal("EnforceForwarding still true after reset")
	}
}

func TestRulesIfMatchPrecondition(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	_, h := newTestAPI(t, now)

	// 1. GET /api/v1/rules (normal and ?download=true) returns quoted ETag matching revision "0".
	recGet0 := httptest.NewRecorder()
	h.ServeHTTP(recGet0, httptest.NewRequest(http.MethodGet, "/api/v1/rules", nil))
	if recGet0.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/rules status = %d", recGet0.Code)
	}
	if etag := recGet0.Header().Get("ETag"); etag != `"0"` {
		t.Fatalf("GET /api/v1/rules ETag = %q, want %q", etag, `"0"`)
	}
	recDL0 := httptest.NewRecorder()
	h.ServeHTTP(recDL0, httptest.NewRequest(http.MethodGet, "/api/v1/rules?download=true", nil))
	if recDL0.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/rules?download=true status = %d", recDL0.Code)
	}
	if etag := recDL0.Header().Get("ETag"); etag != `"0"` {
		t.Fatalf("GET /api/v1/rules?download=true ETag = %q, want %q", etag, `"0"`)
	}

	putBody := func(metric string) string {
		return fmt.Sprintf(`{"schema_version":1,"rules":[{"kind":"drop_metric","enabled":true,"metric":%q,"match_type":"exact"}]}`, metric)
	}
	doPut := func(body string, headers ...string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPut, "/api/v1/rules", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		for i := 0; i+1 < len(headers); i += 2 {
			req.Header.Add(headers[i], headers[i+1])
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 2. Missing or blank If-Match -> 428 Precondition Required.
	for _, tc := range []struct {
		name    string
		headers []string
	}{
		{"missing", nil},
		{"blank", []string{"If-Match", "   "}},
	} {
		rec := doPut(putBody("missing_if_match"), tc.headers...)
		if rec.Code != http.StatusPreconditionRequired {
			t.Fatalf("%s If-Match: status = %d, want 428 (body=%s)", tc.name, rec.Code, rec.Body.String())
		}
		var errResp ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp.Error.Code != "precondition_required" {
			t.Fatalf("%s If-Match: error = %+v, want precondition_required", tc.name, errResp)
		}
	}

	// 3. Malformed, weak, wildcard, or non-matching If-Match -> 412 Precondition Failed.
	for _, bad := range []string{"*", "0", `"0`, `W/"0"`, `w/"0"`, `"0", bad`, `,`, `""`, `"99"`} {
		rec := doPut(putBody("bad_if_match"), "If-Match", bad)
		if rec.Code != http.StatusPreconditionFailed {
			t.Fatalf("If-Match %q: status = %d, want 412 (body=%s)", bad, rec.Code, rec.Body.String())
		}
		var errResp ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp.Error.Code != "precondition_failed" {
			t.Fatalf("If-Match %q: error = %+v, want precondition_failed", bad, errResp)
		}
	}

	// 4. Two stale writers: both GET ETag "0", writer 1 succeeds -> 200 with ETag "1",
	// writer 2 PUTs with stale ETag "0" -> 412, and writer 1's rules remain intact.
	recW1Get := httptest.NewRecorder()
	h.ServeHTTP(recW1Get, httptest.NewRequest(http.MethodGet, "/api/v1/rules", nil))
	etag1 := recW1Get.Header().Get("ETag")

	recW2Get := httptest.NewRecorder()
	h.ServeHTTP(recW2Get, httptest.NewRequest(http.MethodGet, "/api/v1/rules", nil))
	etag2 := recW2Get.Header().Get("ETag")

	recW1Put := doPut(putBody("writer_one_metric"), "If-Match", etag1)
	if recW1Put.Code != http.StatusOK {
		t.Fatalf("writer 1 PUT status = %d, want 200 (body=%s)", recW1Put.Code, recW1Put.Body.String())
	}
	if got := recW1Put.Header().Get("ETag"); got != `"1"` {
		t.Fatalf("writer 1 PUT ETag = %q, want %q", got, `"1"`)
	}

	recW2Put := doPut(putBody("writer_two_metric"), "If-Match", etag2)
	if recW2Put.Code != http.StatusPreconditionFailed {
		t.Fatalf("writer 2 stale PUT status = %d, want 412 (body=%s)", recW2Put.Code, recW2Put.Body.String())
	}

	// Verify writer 1's rules and revision remain intact.
	recVerify := httptest.NewRecorder()
	h.ServeHTTP(recVerify, httptest.NewRequest(http.MethodGet, "/api/v1/rules", nil))
	if got := recVerify.Header().Get("ETag"); got != `"1"` {
		t.Fatalf("GET after stale PUT ETag = %q, want %q", got, `"1"`)
	}
	var gotRules RulesResponse
	if err := json.Unmarshal(recVerify.Body.Bytes(), &gotRules); err != nil {
		t.Fatalf("decode GET /rules: %v", err)
	}
	if gotRules.Revision != 1 || len(gotRules.RuleSet.Rules) != 1 || gotRules.RuleSet.Rules[0].Metric != "writer_one_metric" {
		t.Fatalf("rules after stale PUT = %+v, want writer_one_metric at rev 1", gotRules)
	}

	// 5. Comma-separated / multi-value If-Match succeeds when one strong ETag matches.
	recComma := doPut(putBody("comma_metric"), "If-Match", `"0", "1"`)
	if recComma.Code != http.StatusOK || recComma.Header().Get("ETag") != `"2"` {
		t.Fatalf("comma If-Match status=%d etag=%q, want 200 / %q", recComma.Code, recComma.Header().Get("ETag"), `"2"`)
	}
	recMulti := doPut(putBody("multi_metric"), "If-Match", `W/"2"`, "If-Match", `"2"`)
	if recMulti.Code != http.StatusOK || recMulti.Header().Get("ETag") != `"3"` {
		t.Fatalf("multi If-Match status=%d etag=%q, want 200 / %q", recMulti.Code, recMulti.Header().Get("ETag"), `"3"`)
	}

	// 6. Concurrent race: N writers all race with ETag "3"; exactly 1 wins (200) and N-1 get 412.
	const workers = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]int, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			rec := doPut(putBody(fmt.Sprintf("race_metric_%d", idx)), "If-Match", `"3"`)
			results[idx] = rec.Code
		}(i)
	}
	close(start)
	wg.Wait()

	var okCount, precondFailCount int
	for i, code := range results {
		switch code {
		case http.StatusOK:
			okCount++
		case http.StatusPreconditionFailed:
			precondFailCount++
		default:
			t.Fatalf("worker %d status = %d, want 200 or 412", i, code)
		}
	}
	if okCount != 1 || precondFailCount != workers-1 {
		t.Fatalf("concurrent race results: 200=%d 412=%d, want 1 and %d", okCount, precondFailCount, workers-1)
	}
}

func TestExpositionIngestExcludesRefusedSeriesAndMetrics(t *testing.T) {
	now := time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC)

	postExposition := func(t *testing.T, h http.Handler, payload string) ExpositionIngestResponse {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader(payload))
		req.Header.Set("Content-Type", "text/plain; version=0.0.4")
		req.Header.Set(workspace.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/v1/ingest/exposition status = %d (%s), want 200", rec.Code, rec.Body.String())
		}
		var resp ExpositionIngestResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode ExpositionIngestResponse: %v", err)
		}
		return resp
	}

	t.Run("global series limit", func(t *testing.T) {
		cfg := config.Defaults()
		cfg.MaxSeriesGlobal = 2
		cfg.MaxSeriesPerMetricPercent = 100
		store := workspace.New(workspace.Options{
			Config: cfg,
			Now:    func() time.Time { return now },
		})
		t.Cleanup(store.Close)
		h := workspace.CSRF(NewHandler(Options{
			Workspace: store,
			Now:       func() time.Time { return now },
		}))

		// Seed 1 series.
		r1 := postExposition(t, h, "kept_metric_total{id=\"1\"} 1\n")
		if r1.SeriesIngested != 1 || r1.MetricsUpdated != 1 {
			t.Fatalf("seed ingest = %+v, want {SeriesIngested:1 MetricsUpdated:1}", r1)
		}

		// Mixed batch: 1 existing update + 1 newly admitted metric/series + 2 refused series (1 unseen metric).
		r2 := postExposition(t, h, strings.Join([]string{
			"kept_metric_total{id=\"1\"} 2",
			"admitted_metric_total{id=\"1\"} 1",
			"kept_metric_total{id=\"2\"} 1",
			"refused_metric_total{id=\"1\"} 1",
		}, "\n")+"\n")
		if r2.SeriesIngested != 2 || r2.MetricsUpdated != 2 {
			t.Fatalf("mixed cap ingest = %+v, want {SeriesIngested:2 MetricsUpdated:2}", r2)
		}

		// All-refused batch with metadata must report 0 ingested series and 0 updated metrics.
		r3 := postExposition(t, h, strings.Join([]string{
			"# TYPE refused_only_total counter",
			"refused_only_total{id=\"1\"} 1",
			"refused_only_total{id=\"2\"} 2",
		}, "\n")+"\n")
		if r3.SeriesIngested != 0 || r3.MetricsUpdated != 0 {
			t.Fatalf("all-refused ingest = %+v, want {SeriesIngested:0 MetricsUpdated:0}", r3)
		}
	})

	t.Run("per-metric series limit", func(t *testing.T) {
		cfg := config.Defaults()
		cfg.MaxSeriesGlobal = 10
		cfg.MaxSeriesPerMetricPercent = 10 // per-metric cap = 1
		store := workspace.New(workspace.Options{
			Config: cfg,
			Now:    func() time.Time { return now },
		})
		t.Cleanup(store.Close)
		h := workspace.CSRF(NewHandler(Options{
			Workspace: store,
			Now:       func() time.Time { return now },
		}))

		r1 := postExposition(t, h, "capped_metric_total{id=\"1\"} 1\n")
		if r1.SeriesIngested != 1 || r1.MetricsUpdated != 1 {
			t.Fatalf("seed ingest = %+v, want {1 1 0}", r1)
		}

		r2 := postExposition(t, h, strings.Join([]string{
			"capped_metric_total{id=\"1\"} 2",
			"capped_metric_total{id=\"2\"} 1",
			"other_admitted_total{id=\"1\"} 1",
		}, "\n")+"\n")
		if r2.SeriesIngested != 2 || r2.MetricsUpdated != 2 {
			t.Fatalf("per-metric cap mixed ingest = %+v, want {2 2 0}", r2)
		}
	})
}
