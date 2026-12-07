// SPDX-License-Identifier: Apache-2.0

package selfobs

import (
	"bytes"
	"encoding/json"
	"fmt"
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

func TestNopScrapeObserverSatisfiesScrapeObserver(t *testing.T) {
	var obs ScrapeObserver = NopScrapeObserver{}
	obs.ObserveScrape("once", "ok", 5*time.Millisecond)
}

func TestMetricsExpositionObserverAndConcurrency(t *testing.T) {
	activeSeries := int64(42)
	historyDiskUsed := int64(123456)
	historyDiskCap := int64(67108864)
	historyActiveBuf := int64(4096)
	historyQueriesInflight := 2
	scrapeTargetsActive := 4
	scrapeInflight := 1
	var gaugeMu sync.RWMutex

	m := NewMetrics(MetricsOptions{
		ActiveSeries: func() int64 {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return activeSeries
		},
		HistoryDiskUsedBytes: func() int64 {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return historyDiskUsed
		},
		HistoryDiskCapBytes: func() int64 {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return historyDiskCap
		},
		HistoryActiveBufferBytes: func() int64 {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return historyActiveBuf
		},
		HistoryQueriesInflight: func() int {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return historyQueriesInflight
		},
		ScrapeTargetsActive: func() int {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return scrapeTargetsActive
		},
		ScrapeInflight: func() int {
			gaugeMu.RLock()
			defer gaugeMu.RUnlock()
			return scrapeInflight
		},
	})
	var obs Observer = m
	var histObs HistoryObserver = m
	var queryObs QueryObserver = m
	var scrapeObs ScrapeObserver = m
	h := m.HandleMetrics()

	// 1. Fresh scrape with zero observations still emits all 3 Go runtime gauges and all 17 cardiscope_* families.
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
		"go_gc_heap_live_bytes",
		"go_goroutines",
		"cardiscope_ingest_requests_total",
		"cardiscope_ingest_samples_total",
		"cardiscope_ingest_histograms_total",
		"cardiscope_ingest_duration_seconds",
		"cardiscope_active_series",
		"cardiscope_predict_duration_seconds",
		"cardiscope_history_disk_used_bytes",
		"cardiscope_history_disk_cap_bytes",
		"cardiscope_history_active_buffer_bytes",
		"cardiscope_history_segments_sealed_total",
		"cardiscope_history_evictions_total",
		"cardiscope_history_disk_errors_total",
		"cardiscope_history_samples_dropped_total",
		"cardiscope_history_queries_total",
		"cardiscope_history_query_duration_seconds",
		"cardiscope_history_queries_inflight",
		"cardiscope_tls_cert_expiry_timestamp_seconds",
		"cardiscope_tls_cert_reloads_total",
		"cardiscope_scrape_requests_total",
		"cardiscope_scrape_duration_seconds",
		"cardiscope_scrape_targets_active",
		"cardiscope_scrape_inflight",
	}
	if strings.Contains(body0, "cardiscope_active_sessions") {
		t.Error("cardiscope_active_sessions is still exposed; it was removed with sessions (#117)")
	}
	for _, name := range wantFamilies {
		if !strings.Contains(body0, "# HELP "+name+" ") {
			t.Errorf("missing # HELP for %s", name)
		}
		if !strings.Contains(body0, "# TYPE "+name+" ") {
			t.Errorf("missing # TYPE for %s", name)
		}
	}
	for _, gaugeLine := range []string{
		"cardiscope_active_series 42\n",
		"cardiscope_history_disk_used_bytes 123456\n",
		"cardiscope_history_disk_cap_bytes 67108864\n",
		"cardiscope_history_active_buffer_bytes 4096\n",
		"cardiscope_history_queries_inflight 2\n",
		"cardiscope_scrape_targets_active 4\n",
		"cardiscope_scrape_inflight 1\n",
	} {
		if !strings.Contains(body0, gaugeLine) {
			t.Errorf("expected %q, got:\n%s", gaugeLine, body0)
		}
	}

	// 2. Record ingest, predict, and history observations, including unrecognised
	// label strings that must be collapsed to "unknown" rather than echoed.
	obs.ObserveIngestRequest("prw2", http.StatusNoContent, 3*time.Millisecond)
	obs.ObserveIngestRequest("prw2", http.StatusNoContent, 6*time.Second)
	obs.ObserveIngestRequest("prw1", http.StatusBadRequest, -5*time.Millisecond)
	obs.ObserveIngestRequest("untrusted-tenant-slug", http.StatusUnauthorized, 500*time.Microsecond)
	obs.ObserveIngestCounts("prw2", 15, 4)
	obs.ObserveIngestCounts("exposition", 7, 0)
	obs.ObservePredict(12 * time.Millisecond)

	histObs.ObserveSegmentSealed("age")
	histObs.ObserveSegmentSealed("spool_size")
	histObs.ObserveSegmentSealed("coalesce")
	histObs.ObserveSegmentSealed("untrusted-seal-reason")
	histObs.ObserveEviction("disk_cap", 2)
	histObs.ObserveEviction("retention", 5)
	histObs.ObserveEviction("untrusted-evict-reason", 0)
	histObs.ObserveEviction("untrusted-evict-reason", 3)
	histObs.ObserveDiskError("init")
	histObs.ObserveDiskError("seal")
	histObs.ObserveDiskError("read")
	histObs.ObserveDiskError("evict")
	histObs.ObserveDiskError("untrusted-disk-op")
	histObs.ObserveSamplesDropped("out_of_window", 4)
	histObs.ObserveSamplesDropped("future_skew", 2)
	histObs.ObserveSamplesDropped("disk_degraded", 6)
	histObs.ObserveSamplesDropped("seal_backpressure", 1)
	histObs.ObserveSamplesDropped("overflow", 9)
	histObs.ObserveSamplesDropped("series_cap", 7)
	histObs.ObserveSamplesDropped("untrusted-drop-reason", 3)

	queryObs.ObserveQuery("query", "ok", 4*time.Millisecond)
	queryObs.ObserveQuery("query_range", "bad_data", 250*time.Millisecond)
	queryObs.ObserveQuery("series", "limit", 1200*time.Millisecond)
	queryObs.ObserveQuery("labels", "timeout", 15*time.Second)
	queryObs.ObserveQuery("label_values", "canceled", 20*time.Second) //nolint:misspell // Prometheus/selfobs contract
	queryObs.ObserveQuery("exemplars", "error", -2*time.Millisecond)
	queryObs.ObserveQuery("metadata", "ok", 10*time.Millisecond)
	queryObs.ObserveQuery("history_series", "ok", 7*time.Second)
	queryObs.ObserveQuery("untrusted-query-endpoint", "untrusted-query-outcome", 50*time.Millisecond)

	scrapeObs.ObserveScrape("once", "ok", 20*time.Millisecond)
	scrapeObs.ObserveScrape("once", "blocked", 5*time.Millisecond)
	scrapeObs.ObserveScrape("once", "redirect_blocked", 12*time.Millisecond)
	scrapeObs.ObserveScrape("interval", "timeout", 10*time.Second)
	scrapeObs.ObserveScrape("interval", "body_too_large", 300*time.Millisecond)
	scrapeObs.ObserveScrape("interval", "unsupported_media_type", 50*time.Millisecond)
	scrapeObs.ObserveScrape("interval", "parse_failed", 80*time.Millisecond)
	scrapeObs.ObserveScrape("interval", "fetch_failed", 1500*time.Millisecond)
	scrapeObs.ObserveScrape("interval", "rate_limited", 100*time.Millisecond)
	scrapeObs.ObserveScrape("interval", "canceled", 12*time.Second) //nolint:misspell // Prometheus/selfobs contract
	scrapeObs.ObserveScrape("https://untrusted-scrape-target.example.com/metrics", "untrusted-scrape-outcome", 50*time.Millisecond)

	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body1 := rec1.Body.String()

	for _, leaked := range []string{
		"untrusted-tenant-slug",
		"untrusted-seal-reason",
		"untrusted-evict-reason",
		"untrusted-disk-op",
		"untrusted-drop-reason",
		"untrusted-query-endpoint",
		"untrusted-query-outcome",
		"untrusted-scrape-target.example.com",
		"untrusted-scrape-outcome",
	} {
		if strings.Contains(body1, leaked) {
			t.Errorf("metrics output leaked arbitrary label string %q:\n%s", leaked, body1)
		}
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
		`cardiscope_history_segments_sealed_total{reason="age"} 1`,
		`cardiscope_history_segments_sealed_total{reason="spool_size"} 1`,
		`cardiscope_history_segments_sealed_total{reason="coalesce"} 1`,
		`cardiscope_history_segments_sealed_total{reason="unknown"} 1`,
		`cardiscope_history_evictions_total{reason="disk_cap"} 2`,
		`cardiscope_history_evictions_total{reason="retention"} 5`,
		`cardiscope_history_evictions_total{reason="unknown"} 3`,
		`cardiscope_history_disk_errors_total{op="init"} 1`,
		`cardiscope_history_disk_errors_total{op="seal"} 1`,
		`cardiscope_history_disk_errors_total{op="read"} 1`,
		`cardiscope_history_disk_errors_total{op="evict"} 1`,
		`cardiscope_history_disk_errors_total{op="unknown"} 1`,
		`cardiscope_history_samples_dropped_total{reason="out_of_window"} 4`,
		`cardiscope_history_samples_dropped_total{reason="future_skew"} 2`,
		`cardiscope_history_samples_dropped_total{reason="disk_degraded"} 6`,
		`cardiscope_history_samples_dropped_total{reason="seal_backpressure"} 1`,
		`cardiscope_history_samples_dropped_total{reason="overflow"} 9`,
		`cardiscope_history_samples_dropped_total{reason="series_cap"} 7`,
		`cardiscope_history_samples_dropped_total{reason="unknown"} 3`,
		`cardiscope_history_queries_total{endpoint="exemplars",outcome="error"} 1`,
		`cardiscope_history_queries_total{endpoint="history_series",outcome="ok"} 1`,
		`cardiscope_history_queries_total{endpoint="label_values",outcome="canceled"} 1`, //nolint:misspell // Prometheus/selfobs contract
		`cardiscope_history_queries_total{endpoint="labels",outcome="timeout"} 1`,
		`cardiscope_history_queries_total{endpoint="metadata",outcome="ok"} 1`,
		`cardiscope_history_queries_total{endpoint="query",outcome="ok"} 1`,
		`cardiscope_history_queries_total{endpoint="query_range",outcome="bad_data"} 1`,
		`cardiscope_history_queries_total{endpoint="series",outcome="limit"} 1`,
		`cardiscope_history_queries_total{endpoint="unknown",outcome="unknown"} 1`,
		// 12-bucket query duration histogram: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, +Inf]
		// Samples: 0s (-2ms clamped), 0.004s, 0.010s, 0.050s, 0.250s, 1.2s, 7s, 15s, 20s (9 total).
		`cardiscope_history_query_duration_seconds_bucket{le="0.005"} 2`,
		`cardiscope_history_query_duration_seconds_bucket{le="0.01"} 3`,
		`cardiscope_history_query_duration_seconds_bucket{le="0.05"} 4`,
		`cardiscope_history_query_duration_seconds_bucket{le="0.25"} 5`,
		`cardiscope_history_query_duration_seconds_bucket{le="2.5"} 6`,
		`cardiscope_history_query_duration_seconds_bucket{le="10"} 7`,
		`cardiscope_history_query_duration_seconds_bucket{le="15"} 8`,
		`cardiscope_history_query_duration_seconds_bucket{le="+Inf"} 9`,
		`cardiscope_history_query_duration_seconds_count 9`,
		`cardiscope_scrape_requests_total{mode="once",outcome="ok"} 1`,
		`cardiscope_scrape_requests_total{mode="once",outcome="blocked"} 1`,
		`cardiscope_scrape_requests_total{mode="once",outcome="redirect_blocked"} 1`,
		`cardiscope_scrape_requests_total{mode="interval",outcome="timeout"} 1`,
		`cardiscope_scrape_requests_total{mode="interval",outcome="body_too_large"} 1`,
		`cardiscope_scrape_requests_total{mode="interval",outcome="unsupported_media_type"} 1`,
		`cardiscope_scrape_requests_total{mode="interval",outcome="parse_failed"} 1`,
		`cardiscope_scrape_requests_total{mode="interval",outcome="fetch_failed"} 1`,
		`cardiscope_scrape_requests_total{mode="interval",outcome="rate_limited"} 1`,
		`cardiscope_scrape_requests_total{mode="interval",outcome="canceled"} 1`, //nolint:misspell // Prometheus/selfobs contract
		`cardiscope_scrape_requests_total{mode="unknown",outcome="unknown"} 1`,
		`cardiscope_scrape_duration_seconds_bucket{le="0.01"} 1`,
		`cardiscope_scrape_duration_seconds_bucket{le="10"} 10`,
		`cardiscope_scrape_duration_seconds_bucket{le="+Inf"} 11`,
		`cardiscope_scrape_duration_seconds_count 11`,
	}
	for _, line := range wantLines {
		if !strings.Contains(body1, line+"\n") {
			t.Errorf("metrics output missing line %q:\n%s", line, body1)
		}
	}

	// 3. Concurrent observations and scrapes are race-free.
	var wg sync.WaitGroup
	wg.Add(6)
	go func() {
		defer wg.Done()
		for range 100 {
			scrapeObs.ObserveScrape("interval", "ok", 25*time.Millisecond)
		}
	}()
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
		for range 100 {
			histObs.ObserveSegmentSealed("age")
			histObs.ObserveEviction("retention", 1)
			histObs.ObserveDiskError("read")
			histObs.ObserveSamplesDropped("out_of_window", 2)
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			queryObs.ObserveQuery("query", "ok", 15*time.Millisecond)
			queryObs.ObserveQuery("history_series", "limit", 3*time.Second)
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

func TestTLSMetricsExpiryOmissionPresenceAndReloadNormalisation(t *testing.T) {
	// 1. Plaintext / unset callback emits HELP/TYPE headers and pre-seeded reload counters at 0,
	//    but omits any sample line for cardiscope_tls_cert_expiry_timestamp_seconds.
	mPlain := NewMetrics(MetricsOptions{})
	var bufPlain strings.Builder
	mPlain.WritePrometheus(&bufPlain)
	plain := bufPlain.String()

	if !strings.Contains(plain, "# HELP cardiscope_tls_cert_expiry_timestamp_seconds ") ||
		!strings.Contains(plain, "# TYPE cardiscope_tls_cert_expiry_timestamp_seconds gauge\n") {
		t.Fatalf("plaintext /metrics missing expiry HELP/TYPE:\n%s", plain)
	}
	if strings.Contains(plain, "\ncardiscope_tls_cert_expiry_timestamp_seconds ") {
		t.Errorf("plaintext /metrics must omit expiry sample line when TLS is disabled:\n%s", plain)
	}
	for _, want := range []string{
		`cardiscope_tls_cert_reloads_total{result="error"} 0` + "\n",
		`cardiscope_tls_cert_reloads_total{result="ok"} 0` + "\n",
	} {
		if !strings.Contains(plain, want) {
			t.Errorf("plaintext /metrics missing pre-seeded reload line %q:\n%s", want, plain)
		}
	}

	// 2. TLS-enabled callback returning positive Unix seconds emits sample line and normalises reload labels.
	var expiry int64 = 1893456000
	mTLS := NewMetrics(MetricsOptions{
		TLSCertExpiryUnixSeconds: func() int64 { return expiry },
	})
	// Nil-receiver safety check.
	var nilMetrics *Metrics
	nilMetrics.ObserveTLSCertReload("ok")

	mTLS.ObserveTLSCertReload("ok")
	mTLS.ObserveTLSCertReload("ok")
	mTLS.ObserveTLSCertReload("error")
	mTLS.ObserveTLSCertReload("untrusted-cert-san.example.com")

	var bufTLS strings.Builder
	mTLS.WritePrometheus(&bufTLS)
	out := bufTLS.String()

	if strings.Contains(out, "untrusted-cert-san") {
		t.Errorf("/metrics leaked arbitrary reload result label:\n%s", out)
	}
	for _, want := range []string{
		"cardiscope_tls_cert_expiry_timestamp_seconds 1893456000\n",
		`cardiscope_tls_cert_reloads_total{result="error"} 1` + "\n",
		`cardiscope_tls_cert_reloads_total{result="ok"} 2` + "\n",
		`cardiscope_tls_cert_reloads_total{result="unknown"} 1` + "\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("TLS /metrics missing %q:\n%s", want, out)
		}
	}

	// 3. Callback returning 0 omits the expiry sample line.
	expiry = 0
	var bufZero strings.Builder
	mTLS.WritePrometheus(&bufZero)
	if strings.Contains(bufZero.String(), "\ncardiscope_tls_cert_expiry_timestamp_seconds ") {
		t.Errorf("zero expiry must omit sample line:\n%s", bufZero.String())
	}
}

func TestForwardMetricsFamiliesAndAllowlists(t *testing.T) {
	inflight := 3
	m := NewMetrics(MetricsOptions{
		ForwardInflight: func() int { return inflight },
	})

	// Pre-seeded zero families exist before any forwarding occurs.
	var pre bytes.Buffer
	m.WritePrometheus(&pre)
	preText := pre.String()
	for _, want := range []string{
		`cardiscope_forward_series_total{outcome="dropped"} 0`,
		`cardiscope_forward_series_total{outcome="forwarded_mutated"} 0`,
		`cardiscope_forward_series_total{outcome="forwarded_unchanged"} 0`,
		`cardiscope_forward_bytes_total{protocol="prw1"} 0`,
		`cardiscope_forward_bytes_total{protocol="prw2"} 0`,
		`cardiscope_forward_inflight 3`,
	} {
		if !strings.Contains(preText, want) {
			t.Errorf("pre-seeded /metrics missing %q", want)
		}
	}

	// Valid observations + untrusted label values clamped to "unknown".
	m.ObserveForwardRequest("prw2", "ok", 25*time.Millisecond)
	m.ObserveForwardRequest("prw1", "canceled", 50*time.Millisecond) //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
	m.ObserveForwardRequest("https://secret.example.com", "raw-error-body", 15*time.Second)
	m.ObserveForwardSeries(10, 4, 2)
	m.ObserveForwardSeries(-1, -2, -3)
	m.ObserveForwardBytes("prw2", 1234)
	m.ObserveForwardBytes("evil-proto", 50)
	m.ObserveForwardBytes("prw1", -10)

	var out bytes.Buffer
	m.WritePrometheus(&out)
	text := out.String()
	for _, want := range []string{
		`cardiscope_forward_requests_total{protocol="prw2",outcome="ok"} 1`,
		`cardiscope_forward_requests_total{protocol="prw1",outcome="canceled"} 1`,
		`cardiscope_forward_requests_total{protocol="unknown",outcome="unknown"} 1`,
		`cardiscope_forward_duration_seconds_bucket{le="20"} 3`,
		`cardiscope_forward_duration_seconds_count 3`,
		`cardiscope_forward_series_total{outcome="forwarded_unchanged"} 10`,
		`cardiscope_forward_series_total{outcome="forwarded_mutated"} 4`,
		`cardiscope_forward_series_total{outcome="dropped"} 2`,
		`cardiscope_forward_bytes_total{protocol="prw2"} 1234`,
		`cardiscope_forward_bytes_total{protocol="unknown"} 50`,
		`cardiscope_forward_bytes_total{protocol="prw1"} 0`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics missing %q\nfull output:\n%s", want, text)
		}
	}
	if strings.Contains(text, "secret.example.com") || strings.Contains(text, "raw-error-body") || strings.Contains(text, "evil-proto") {
		t.Fatalf("/metrics leaked untrusted label value")
	}
}

// TestCatalogueOverflowFamilies checks the three #19 overflow families: the
// records counter carries only the six fixed reasons (a metric name passed by
// mistake is never rendered), and the two gauges come from their callbacks.
func TestCatalogueOverflowFamilies(t *testing.T) {
	render := func(m *Metrics) string {
		var buf bytes.Buffer
		m.WritePrometheus(&buf)
		return buf.String()
	}

	body := render(NewMetrics(MetricsOptions{
		CatalogueOverflowRecords: func() map[string]uint64 {
			return map[string]uint64{
				"series_limit":                3,
				"metric_series_limit":         7,
				"example_secret_metric_total": 9,
			}
		},
		CatalogueOverflowMetrics:  func() int { return 2 },
		CatalogueOverflowSketches: func() int { return 1 },
	}))
	wantBlock := strings.Join([]string{
		"# HELP cardiscope_catalogue_overflow_records_total Total number of series records refused by the catalogue by overflow reason.",
		"# TYPE cardiscope_catalogue_overflow_records_total counter",
		`cardiscope_catalogue_overflow_records_total{reason="label_name_limit"} 0`,
		`cardiscope_catalogue_overflow_records_total{reason="label_pair_limit"} 0`,
		`cardiscope_catalogue_overflow_records_total{reason="metric_limit"} 0`,
		`cardiscope_catalogue_overflow_records_total{reason="metric_series_limit"} 7`,
		`cardiscope_catalogue_overflow_records_total{reason="series_limit"} 3`,
		`cardiscope_catalogue_overflow_records_total{reason="string_memory"} 0`,
		"# HELP cardiscope_catalogue_overflow_metrics Metrics with a refused series within the overflow window at the last catalogue sweep.",
		"# TYPE cardiscope_catalogue_overflow_metrics gauge",
		"cardiscope_catalogue_overflow_metrics 2",
		"# HELP cardiscope_catalogue_overflow_sketches Per-metric overflow sketch slots in use.",
		"# TYPE cardiscope_catalogue_overflow_sketches gauge",
		"cardiscope_catalogue_overflow_sketches 1",
		"",
	}, "\n")
	if !strings.Contains(body, wantBlock) {
		t.Errorf("exposition lacks the overflow families block:\n%s\ngot:\n%s", wantBlock, body)
	}
	if strings.Contains(body, "example_secret_metric_total") {
		t.Error("a non-reason key from the records callback was rendered")
	}

	// Without callbacks the families still render, at zero.
	body = render(NewMetrics(MetricsOptions{}))
	for _, line := range []string{
		`cardiscope_catalogue_overflow_records_total{reason="metric_series_limit"} 0`,
		"cardiscope_catalogue_overflow_metrics 0",
		"cardiscope_catalogue_overflow_sketches 0",
	} {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("exposition without callbacks lacks %q", line)
		}
	}
}

// TestSnapshotOperationsFamily checks cardiscope_snapshot_operations_total
// (#18): every op and outcome renders from the start, an outcome outside the
// fixed set counts as "error", and an unknown op is never rendered.
func TestSnapshotOperationsFamily(t *testing.T) {
	m := NewMetrics(MetricsOptions{})
	obs, ok := any(m).(interface{ ObserveSnapshotOperation(op, outcome string) })
	if !ok {
		t.Fatal("*Metrics does not implement ObserveSnapshotOperation")
	}
	render := func() string {
		var buf bytes.Buffer
		m.WritePrometheus(&buf)
		return buf.String()
	}
	block := func(counts map[string]int) string {
		lines := []string{
			"# HELP cardiscope_snapshot_operations_total Total number of catalogue snapshot exports and imports by operation and outcome.",
			"# TYPE cardiscope_snapshot_operations_total counter",
		}
		for _, op := range []string{"export", "import"} {
			for _, out := range []string{"canceled", "conflict", "error", "invalid", "limit", "ok", "too_large"} { //nolint:misspell // selfobs outcome contract
				lines = append(lines, fmt.Sprintf("cardiscope_snapshot_operations_total{op=%q,outcome=%q} %d", op, out, counts[op+"/"+out]))
			}
		}
		return strings.Join(lines, "\n") + "\n"
	}

	if body := render(); !strings.Contains(body, block(nil)) {
		t.Errorf("fresh exposition lacks the zeroed snapshot family:\n%s\ngot:\n%s", block(nil), body)
	}

	obs.ObserveSnapshotOperation("export", "ok")
	obs.ObserveSnapshotOperation("export", "ok")
	obs.ObserveSnapshotOperation("import", "invalid")
	obs.ObserveSnapshotOperation("import", "canceled") //nolint:misspell // selfobs outcome contract
	obs.ObserveSnapshotOperation("import", "secret_metric_name_total")
	obs.ObserveSnapshotOperation("secret_label_value", "ok")
	body := render()
	want := block(map[string]int{"export/ok": 2, "import/invalid": 1, "import/canceled": 1, "import/error": 1})
	if !strings.Contains(body, want) {
		t.Errorf("exposition lacks the counted snapshot family:\n%s\ngot:\n%s", want, body)
	}
	if strings.Contains(body, "secret_") {
		t.Error("an op or outcome outside the fixed sets was rendered")
	}
}
