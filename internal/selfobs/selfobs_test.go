// SPDX-License-Identifier: Apache-2.0

package selfobs

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHandleHealthz(t *testing.T) {
	h := HandleHealthz("1.2.3-test")
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want %d", rec.Code, http.StatusOK)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q, want application/json; charset=utf-8", ct)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode /healthz JSON: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("status = %q, want ok", body["status"])
	}
	if body["version"] != "1.2.3-test" {
		t.Errorf("version = %q, want 1.2.3-test", body["version"])
	}
}

func TestReadinessAndHandleReadyzTransition(t *testing.T) {
	r := NewReadiness()
	if !r.IsReady() || r.IsDraining() {
		t.Fatalf("initial readiness: ready=%v draining=%v, want true/false", r.IsReady(), r.IsDraining())
	}

	h := HandleReadyz(r)

	// Ready state returns 200 {"status":"ready"}.
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec1.Code != http.StatusOK {
		t.Fatalf("ready status = %d, want %d", rec1.Code, http.StatusOK)
	}
	var body1 map[string]string
	if err := json.Unmarshal(rec1.Body.Bytes(), &body1); err != nil {
		t.Fatalf("decode ready JSON: %v", err)
	}
	if body1["status"] != "ready" {
		t.Errorf("ready body status = %q, want ready", body1["status"])
	}

	// Draining state immediately transitions to 503 {"status":"draining"}.
	r.SetDraining()
	if r.IsReady() || !r.IsDraining() {
		t.Fatalf("draining readiness: ready=%v draining=%v, want false/true", r.IsReady(), r.IsDraining())
	}
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining status = %d, want %d", rec2.Code, http.StatusServiceUnavailable)
	}
	var body2 map[string]string
	if err := json.Unmarshal(rec2.Body.Bytes(), &body2); err != nil {
		t.Fatalf("decode draining JSON: %v", err)
	}
	if body2["status"] != "draining" {
		t.Errorf("draining body status = %q, want draining", body2["status"])
	}

	// SetReady transitions back to 200.
	r.SetReady()
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec3.Code != http.StatusOK {
		t.Fatalf("restored ready status = %d, want %d", rec3.Code, http.StatusOK)
	}
}

func TestNopObserverSatisfiesObserver(t *testing.T) {
	var obs Observer = NopObserver{}
	obs.ObserveIngestRequest("prw2", http.StatusNoContent, 5*time.Millisecond)
	obs.ObserveIngestCounts("prw2", 10, 2)
	obs.ObservePredict(time.Millisecond)
}

func TestNopHistoryObserverSatisfiesHistoryObserver(t *testing.T) {
	var obs HistoryObserver = NopHistoryObserver{}
	obs.ObserveSegmentSealed("interval")
	obs.ObserveEviction("disk_budget", 3)
	obs.ObserveDiskError("write")
	obs.ObserveSamplesDropped("ooo_window", 5)
}

func TestNopQueryObserverSatisfiesQueryObserver(t *testing.T) {
	var obs QueryObserver = NopQueryObserver{}
	obs.ObserveQuery("query_range", "ok", 5*time.Millisecond)
}

func TestMetricsExpositionObserverAndConcurrency(t *testing.T) {
	activeSeries := int64(42)
	activeSessions := 3
	var gaugeMu sync.RWMutex

	m := NewMetrics(MetricsOptions{
		ActiveSeries: func() int64 {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return activeSeries
		},
		ActiveSessions: func() int {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return activeSessions
		},
	})
	var obs Observer = m
	h := m.HandleMetrics()

	// 1. Fresh scrape with zero observations still emits all 3 Go runtime gauges and all 7 cardiscope_* families.
	rec0 := httptest.NewRecorder()
	h.ServeHTTP(rec0, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec0.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec0.Code)
	}
	if ct := rec0.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("Content-Type = %q, want text/plain; version=0.0.4; charset=utf-8", ct)
	}
	body0 := rec0.Body.String()
	wantFamilies := []string{
		"go_memstats_heap_inuse_bytes",
		"go_memstats_alloc_bytes",
		"go_goroutines",
		"cardiscope_ingest_requests_total",
		"cardiscope_ingest_samples_total",
		"cardiscope_ingest_histograms_total",
		"cardiscope_ingest_duration_seconds",
		"cardiscope_active_series",
		"cardiscope_active_sessions",
		"cardiscope_predict_duration_seconds",
	}
	for _, name := range wantFamilies {
		if !strings.Contains(body0, "# HELP "+name+" ") {
			t.Errorf("missing # HELP for %s", name)
		}
		if !strings.Contains(body0, "# TYPE "+name+" ") {
			t.Errorf("missing # TYPE for %s", name)
		}
	}
	if !strings.Contains(body0, "cardiscope_active_series 42\n") {
		t.Errorf("expected cardiscope_active_series 42, got:\n%s", body0)
	}
	if !strings.Contains(body0, "cardiscope_active_sessions 3\n") {
		t.Errorf("expected cardiscope_active_sessions 3, got:\n%s", body0)
	}

	// 2. Record ingest and predict observations, including an unrecognised protocol string
	// that must be collapsed to "unknown" rather than echoed.
	obs.ObserveIngestRequest("prw2", http.StatusNoContent, 3*time.Millisecond)
	obs.ObserveIngestRequest("prw2", http.StatusNoContent, 6*time.Second)
	obs.ObserveIngestRequest("prw1", http.StatusBadRequest, -5*time.Millisecond)
	obs.ObserveIngestRequest("untrusted-tenant-slug", http.StatusUnauthorized, 500*time.Microsecond)
	obs.ObserveIngestCounts("prw2", 15, 4)
	obs.ObserveIngestCounts("exposition", 7, 0)
	obs.ObservePredict(12 * time.Millisecond)

	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body1 := rec1.Body.String()

	if strings.Contains(body1, "untrusted-tenant-slug") {
		t.Errorf("metrics output leaked arbitrary protocol string:\n%s", body1)
	}
	wantLines := []string{
		`cardiscope_ingest_requests_total{protocol="prw2",status="204"} 2`,
		`cardiscope_ingest_requests_total{protocol="prw1",status="400"} 1`,
		`cardiscope_ingest_requests_total{protocol="unknown",status="401"} 1`,
		`cardiscope_ingest_samples_total{protocol="prw2"} 15`,
		`cardiscope_ingest_samples_total{protocol="exposition"} 7`,
		`cardiscope_ingest_histograms_total{protocol="prw2"} 4`,
		// Cumulative buckets: 0s (from clamped -5ms) and 0.0005s fall in <= 0.001 (2);
		// 0.003s adds to <= 0.005 (3); 6s adds only to +Inf (4).
		`cardiscope_ingest_duration_seconds_bucket{le="0.001"} 2`,
		`cardiscope_ingest_duration_seconds_bucket{le="0.005"} 3`,
		`cardiscope_ingest_duration_seconds_bucket{le="5"} 3`,
		`cardiscope_ingest_duration_seconds_bucket{le="+Inf"} 4`,
		`cardiscope_ingest_duration_seconds_count 4`,
		`cardiscope_predict_duration_seconds_bucket{le="0.01"} 0`,
		`cardiscope_predict_duration_seconds_bucket{le="0.025"} 1`,
		`cardiscope_predict_duration_seconds_bucket{le="+Inf"} 1`,
		`cardiscope_predict_duration_seconds_count 1`,
	}
	for _, line := range wantLines {
		if !strings.Contains(body1, line+"\n") {
			t.Errorf("metrics output missing line %q:\n%s", line, body1)
		}
	}

	// 3. Concurrent observations and scrapes are race-free.
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 100 {
			obs.ObserveIngestRequest("prw2", http.StatusNoContent, 2*time.Millisecond)
			obs.ObserveIngestCounts("prw2", 1, 1)
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			obs.ObservePredict(time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for range 30 {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		}
	}()
	wg.Wait()
}
