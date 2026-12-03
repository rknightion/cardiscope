// SPDX-License-Identifier: Apache-2.0

package selfobs

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
