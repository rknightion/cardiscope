// SPDX-License-Identifier: Apache-2.0

package workspace

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/web"
)

func TestHostGuardLoopbackAndRejections(t *testing.T) {
	var called bool
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	})
	h := web.SecurityHeaders(HostGuard(nil, inner))

	allowed := []string{
		"localhost",
		"localhost:8080",
		"LOCALHOST:9090",
		"127.0.0.1",
		"127.0.0.1:8080",
		"[::1]",
		"[::1]:8080",
	}
	for _, host := range allowed {
		called = false
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req.Host = host
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !called {
			t.Errorf("Host %q: status=%d called=%v, want 200/true", host, rec.Code, called)
		}
	}

	disallowed := []string{
		"",
		"evil.example.com",
		"evil.example.com:8080",
		"localhost.evil.example.com",
		"127.0.0.1.evil.example.com",
		"192.0.2.5:8080",
		"[2001:db8::1]:8080",
		"localhost:notaport",
		"localhost:8080:9090",
		"localhost@evil.example.com",
		"[localhost]",
		"localhost.",
	}
	for _, host := range disallowed {
		called = false
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Host = host
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || called {
			t.Errorf("Host %q: status=%d called=%v, want 403/false", host, rec.Code, called)
		}
		if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("Host %q: missing security header X-Content-Type-Options, got %q", host, got)
		}
		if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
			t.Errorf("Host %q: missing security header X-Frame-Options, got %q", host, got)
		}
		if host != "" && strings.Contains(rec.Body.String(), host) {
			t.Errorf("Host %q: 403 body echoed raw Host header: %q", host, rec.Body.String())
		}
	}
}

func TestHostGuardProbeExemptions(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := HostGuard(nil, inner)

	tests := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, "/healthz", http.StatusOK},
		{http.MethodGet, "/readyz", http.StatusOK},
		{http.MethodPost, "/healthz", http.StatusForbidden},
		{http.MethodPost, "/readyz", http.StatusForbidden},
		{http.MethodGet, "/healthz/", http.StatusForbidden},
		{http.MethodGet, "/readyz/sub", http.StatusForbidden},
		{http.MethodPost, "/api/v1/write", http.StatusForbidden},
		{http.MethodGet, "/", http.StatusForbidden},
	}

	for _, tc := range tests {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Host = "probe.example.com:8080"
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s %s with non-loopback Host: status = %d, want %d", tc.method, tc.path, rec.Code, tc.want)
		}
	}
}

func TestHostGuardAllowedHostsAndWildcard(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	t.Run("explicit hosts and host:port", func(t *testing.T) {
		h := HostGuard([]string{"metrics.example.com", "scoped.example.com:8443", "2001:db8::1"}, inner)
		cases := []struct {
			host string
			want int
		}{
			{"metrics.example.com", http.StatusOK},
			{"METRICS.EXAMPLE.COM:8080", http.StatusOK},
			{"scoped.example.com:8443", http.StatusOK},
			{"scoped.example.com:9090", http.StatusForbidden},
			{"scoped.example.com", http.StatusForbidden},
			{"[2001:db8::1]:8080", http.StatusOK},
			{"[2001:db8::1]", http.StatusOK},
			{"other.example.com:8080", http.StatusForbidden},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Host = tc.host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("Host %q: status = %d, want %d", tc.host, rec.Code, tc.want)
			}
		}
	})

	t.Run("wildcard allows valid hosts but still rejects empty or malformed", func(t *testing.T) {
		h := HostGuard([]string{"*"}, inner)
		cases := []struct {
			host string
			want int
		}{
			{"any.example.com:8080", http.StatusOK},
			{"198.51.100.20:8080", http.StatusOK},
			{"", http.StatusForbidden},
			{"bad host", http.StatusForbidden},
			{"bad.example.com:notaport", http.StatusForbidden},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Host = tc.host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("wildcard Host %q: status = %d, want %d", tc.host, rec.Code, tc.want)
			}
		}
	})
}

func TestCSRFMiddleware(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := CSRF(inner)

	decodeErr := func(t *testing.T, rec *httptest.ResponseRecorder) (code, msg string) {
		t.Helper()
		var env struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode JSON error response %q: %v", rec.Body.String(), err)
		}
		return env.Error.Code, env.Error.Message
	}

	t.Run("safe methods allowed without CSRF header", func(t *testing.T) {
		for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodOptions} {
			req := httptest.NewRequest(method, "/api/v1/summary", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("%s without CSRF header: status = %d, want 200", method, rec.Code)
			}
		}
	})

	t.Run("mutating methods require exact CSRF header or non-empty Bearer", func(t *testing.T) {
		mutating := []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete}
		for _, method := range mutating {
			// Missing both -> 403
			req := httptest.NewRequest(method, "/api/v1/rules", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Errorf("%s missing CSRF: status = %d, want 403", method, rec.Code)
			}
			code, msg := decodeErr(t, rec)
			if code != "forbidden" || msg != "missing CSRF header or bearer token" {
				t.Errorf("%s missing CSRF: error = (%q, %q)", method, code, msg)
			}

			// Wrong CSRF value -> 403
			reqBadCSRF := httptest.NewRequest(method, "/api/v1/rules", nil)
			reqBadCSRF.Header.Set("X-Cardiscope-CSRF", "true")
			recBadCSRF := httptest.NewRecorder()
			h.ServeHTTP(recBadCSRF, reqBadCSRF)
			if recBadCSRF.Code != http.StatusForbidden {
				t.Errorf("%s wrong CSRF header: status = %d, want 403", method, recBadCSRF.Code)
			}

			// Empty Bearer -> 403
			reqEmptyBearer := httptest.NewRequest(method, "/api/v1/rules", nil)
			reqEmptyBearer.Header.Set("Authorization", "Bearer   ")
			recEmptyBearer := httptest.NewRecorder()
			h.ServeHTTP(recEmptyBearer, reqEmptyBearer)
			if recEmptyBearer.Code != http.StatusForbidden {
				t.Errorf("%s empty Bearer: status = %d, want 403", method, recEmptyBearer.Code)
			}

			// Valid X-Cardiscope-CSRF: 1 -> 200
			reqCSRF := httptest.NewRequest(method, "/api/v1/rules", nil)
			reqCSRF.Header.Set("X-Cardiscope-CSRF", "1")
			recCSRF := httptest.NewRecorder()
			h.ServeHTTP(recCSRF, reqCSRF)
			if recCSRF.Code != http.StatusOK {
				t.Errorf("%s with X-Cardiscope-CSRF: 1: status = %d, want 200", method, recCSRF.Code)
			}

			// Valid Bearer -> 200
			reqBearer := httptest.NewRequest(method, "/api/v1/rules", nil)
			reqBearer.Header.Set("Authorization", "Bearer synthetic-capability-token")
			recBearer := httptest.NewRecorder()
			h.ServeHTTP(recBearer, reqBearer)
			if recBearer.Code != http.StatusOK {
				t.Errorf("%s with Bearer token: status = %d, want 200", method, recBearer.Code)
			}
		}
	})

	t.Run("text/plain mutating route passes CSRF middleware for M6 exposition", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader("demo_up 1\n"))
		req.Header.Set("Content-Type", "text/plain; version=0.0.4")
		req.Header.Set("X-Cardiscope-CSRF", "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("POST text/plain with CSRF header: status = %d, want 200", rec.Code)
		}
	})

	t.Run("Basic Auth rejected on management routes with 401", func(t *testing.T) {
		for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut} {
			req := httptest.NewRequest(method, "/api/v1/summary", nil)
			req.SetBasicAuth("default", "synthetic-ingest-token")
			req.Header.Set("X-Cardiscope-CSRF", "1")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("%s with Basic Auth: status = %d, want 401", method, rec.Code)
			}
			code, msg := decodeErr(t, rec)
			if code != "unauthenticated" || msg != "basic auth is only permitted on /api/v1/write" {
				t.Errorf("%s Basic Auth error = (%q, %q)", method, code, msg)
			}
		}
	})

	t.Run("/api/v1/write exempt from CSRF middleware", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req.SetBasicAuth("default", "synthetic-ingest-token")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("POST /api/v1/write through CSRF middleware: status = %d, want 200", rec.Code)
		}
	})
}

func TestWorkspaceAdaptiveMetricsCacheAndDPMRecompute(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	ws := New(Options{
		Config: config.Defaults(),
		Now:    func() time.Time { return t0 },
	})
	defer ws.Close()

	sess := ws

	pipe := &pipeline.Pipeline{}
	ingestAt := func(at time.Time) {
		batch := &pipeline.Batch{
			Protocol:   pipeline.ProtocolExposition,
			ReceivedAt: at,
			Series: []pipeline.SeriesRecord{
				{
					Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "req_total"}, {Name: "pod", Value: "p1"}},
					Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
					SampleCount: 1,
					HasNonStale: true,
				},
				{
					Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "req_total"}, {Name: "pod", Value: "p2"}},
					Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeCounter},
					SampleCount: 1,
					HasNonStale: true,
				},
				{
					Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "steady_gauge"}},
					Metadata:    &pipeline.MetricMetadata{Type: pipeline.MetricTypeGauge},
					SampleCount: 1,
					HasNonStale: true,
				},
			},
		}
		if _, err := pipe.ProcessWithRecorder(context.Background(), batch, sess.Catalogue); err != nil {
			t.Fatalf("record error: %v", err)
		}
	}

	// Single exposition scrape -> ProjectedDPM is nil.
	ingestAt(t0)
	_, _, _, err := sess.SetRules(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{{
			Kind:      rules.KindDropMetricLabel,
			Enabled:   true,
			Metric:    "req_total",
			MatchType: rules.MatchExact,
			Label:     "pod",
		}},
	}, t0)
	if err != nil {
		t.Fatalf("SetRules failed: %v", err)
	}

	amRules, report, proj := sess.AdaptiveMetrics(t0)
	if len(amRules) != 1 || len(report.Items) != 1 {
		t.Fatalf("unexpected AM output: rules=%+v report=%+v", amRules, report)
	}
	if proj.ProjectedSeries != 2 || proj.ProjectedDPM != nil || proj.BillableEquiv != 2.0 {
		t.Fatalf("single scrape projection = %+v, want series=2 dpm=nil billable=2", proj)
	}

	// Second exposition scrape for the SAME series (seriesSetGeneration unchanged!)
	// must recompute DPM in O(metrics) so ProjectedDPM transitions from nil to numeric.
	t1 := t0.Add(30 * time.Second)
	ingestAt(t1)
	_, _, proj2 := sess.AdaptiveMetrics(t1)
	if proj2.ProjectedSeries != 2 || proj2.ProjectedDPM == nil || *proj2.ProjectedDPM <= 0 {
		t.Fatalf("second scrape projection = %+v, want non-nil positive ProjectedDPM", proj2)
	}

	// Reset invalidates AM cache.
	sess.Reset()
	amAfterPurge, _, projAfterPurge := sess.AdaptiveMetrics(t1)
	if len(amAfterPurge) != 0 || projAfterPurge.ProjectedSeries != 0 || projAfterPurge.ProjectedDPM != nil {
		t.Fatalf("expected empty AM cache after Purge, got rules=%+v proj=%+v", amAfterPurge, projAfterPurge)
	}
}

// TestWorkspaceAdaptiveMetricsChurnInterval checks the #117 churn interval on
// the Adaptive Metrics cache: new series of existing metrics are served from
// the cache until it is config.PredictionChurnInterval old, while a rule edit
// recomputes at once.
func TestWorkspaceAdaptiveMetricsChurnInterval(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	ws := New(Options{Config: config.Defaults(), Now: func() time.Time { return t0 }})
	defer ws.Close()

	ingest := func(at time.Time, name, pod string, mtype pipeline.MetricType) {
		t.Helper()
		batch := &pipeline.Batch{
			Protocol:   pipeline.ProtocolPRW2,
			ReceivedAt: at,
			Series: []pipeline.SeriesRecord{{
				Labels:      []pipeline.LabelPair{{Name: "__name__", Value: name}, {Name: "pod", Value: pod}},
				Metadata:    &pipeline.MetricMetadata{Type: mtype},
				SampleCount: 1,
				HasNonStale: true,
			}},
		}
		if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), batch, ws.Recorder()); err != nil {
			t.Fatalf("record: %v", err)
		}
	}
	dropPod := func(metric string) rules.RuleSet {
		return rules.RuleSet{SchemaVersion: rules.SchemaVersion, Rules: []rules.Rule{{
			Kind: rules.KindDropMetricLabel, Enabled: true, Metric: metric, MatchType: rules.MatchExact, Label: "pod",
		}}}
	}

	ingest(t0, "req_total", "p1", pipeline.MetricTypeCounter)
	ingest(t0, "req_total", "p2", pipeline.MetricTypeCounter)
	ingest(t0, "temp_gauge", "p1", pipeline.MetricTypeGauge)
	if _, _, _, err := ws.SetRules(dropPod("req_total"), t0); err != nil {
		t.Fatalf("SetRules: %v", err)
	}
	if _, _, proj := ws.AdaptiveMetrics(t0); proj.ProjectedSeries != 2 {
		t.Fatalf("cold projection = %d series, want 2 (req_total aggregated to 1, temp_gauge 1)", proj.ProjectedSeries)
	}

	// A new series of an existing metric moves the generation only.
	ingest(t0.Add(time.Second), "temp_gauge", "p2", pipeline.MetricTypeGauge)
	if _, _, proj := ws.AdaptiveMetrics(t0.Add(config.PredictionChurnInterval - time.Nanosecond)); proj.ProjectedSeries != 2 {
		t.Fatalf("projection inside the churn interval = %d series, want the cached 2", proj.ProjectedSeries)
	}
	if _, _, proj := ws.AdaptiveMetrics(t0.Add(config.PredictionChurnInterval)); proj.ProjectedSeries != 3 {
		t.Fatalf("projection at the churn interval = %d series, want 3", proj.ProjectedSeries)
	}

	// A rule edit recomputes at once, even inside the interval.
	cachedAt := t0.Add(config.PredictionChurnInterval)
	ingest(cachedAt.Add(time.Second), "req_total", "p3", pipeline.MetricTypeCounter)
	if _, _, _, err := ws.SetRules(rules.RuleSet{SchemaVersion: rules.SchemaVersion}, cachedAt.Add(2*time.Second)); err != nil {
		t.Fatalf("SetRules: %v", err)
	}
	if _, _, proj := ws.AdaptiveMetrics(cachedAt.Add(2 * time.Second)); proj.ProjectedSeries != 5 {
		t.Fatalf("projection after a rule edit = %d series, want all 5 (no rules)", proj.ProjectedSeries)
	}
}

// TestWorkspaceDryRunSlots checks that at most config.MaxConcurrentDryRuns
// dry runs hold a slot at once: a further one waits until a slot is released,
// and one whose context ends while waiting gives up with the context error.
func TestWorkspaceDryRunSlots(t *testing.T) {
	ws := New(Options{Config: config.Defaults()})
	defer ws.Close()

	releases := make([]func(), 0, config.MaxConcurrentDryRuns)
	for range config.MaxConcurrentDryRuns {
		release, err := ws.AcquireDryRun(context.Background())
		if err != nil {
			t.Fatalf("AcquireDryRun with a free slot: %v", err)
		}
		releases = append(releases, release)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	go func() {
		_, err := ws.AcquireDryRun(ctx)
		cancelled <- err
	}()
	cancel()
	select {
	case err := <-cancelled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("AcquireDryRun after cancel err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AcquireDryRun did not return after its context was cancelled")
	}

	acquired := make(chan func(), 1)
	go func() {
		release, err := ws.AcquireDryRun(context.Background())
		if err != nil {
			t.Errorf("waiting AcquireDryRun: %v", err)
			close(acquired)
			return
		}
		acquired <- release
	}()
	select {
	case <-acquired:
		t.Fatalf("a dry run beyond %d got a slot while all were held", config.MaxConcurrentDryRuns)
	case <-time.After(50 * time.Millisecond):
	}

	releases[0]()
	select {
	case release := <-acquired:
		if release == nil {
			t.Fatal("waiting AcquireDryRun failed")
		}
		release()
	case <-time.After(5 * time.Second):
		t.Fatal("a waiting dry run did not get the released slot")
	}
	releases[1]()
}

func TestWorkspaceAdaptiveMetricsRecomputesOnMetadataBackfill(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	ws := New(Options{
		Config: config.Defaults(),
		Now:    func() time.Time { return t0 },
	})
	defer ws.Close()

	sess := ws

	pipe := &pipeline.Pipeline{}
	// 1. Ingest untyped series (MetricTypeUnknown) with two pods.
	b1 := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW1,
		ReceivedAt: t0,
		Series: []pipeline.SeriesRecord{
			{
				Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "http_requests_total"}, {Name: "pod", Value: "p1"}},
				SampleCount: 1,
				HasNonStale: true,
			},
			{
				Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "http_requests_total"}, {Name: "pod", Value: "p2"}},
				SampleCount: 1,
				HasNonStale: true,
			},
		},
	}
	if _, err := pipe.ProcessWithRecorder(context.Background(), b1, sess.Catalogue); err != nil {
		t.Fatalf("b1 record error: %v", err)
	}

	_, _, _, err := sess.SetRules(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{{
			ID:        "r-dml",
			Kind:      rules.KindDropMetricLabel,
			Enabled:   true,
			Metric:    "http_requests_total",
			MatchType: rules.MatchExact,
			Label:     "pod",
		}},
	}, t0)
	if err != nil {
		t.Fatalf("SetRules failed: %v", err)
	}

	// Before metadata backfill: needs_aggregation_choice, projected series = 2.
	am1, rep1, proj1 := sess.AdaptiveMetrics(t0)
	if len(am1) != 0 || len(rep1.Items) != 1 || rep1.Items[0].Status != "needs_aggregation_choice" || proj1.ProjectedSeries != 2 {
		t.Fatalf("before metadata backfill: am=%+v rep=%+v proj=%+v", am1, rep1, proj1)
	}

	// 2. Backfill PRW 1.0 metadata (counter) WITHOUT changing the active series set (Catalogue.Generation unchanged).
	t1 := t0.Add(20 * time.Second)
	b2 := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW1,
		ReceivedAt: t1,
		Metadata: []pipeline.MetricMetadata{{
			FamilyName: "http_requests_total",
			Type:       pipeline.MetricTypeCounter,
		}},
	}
	if _, err := pipe.ProcessWithRecorder(context.Background(), b2, sess.Catalogue); err != nil {
		t.Fatalf("b2 metadata record error: %v", err)
	}

	am2, rep2, proj2 := sess.AdaptiveMetrics(t1)
	if len(am2) != 1 || len(rep2.Items) != 1 || rep2.Items[0].Status != "exact" || proj2.ProjectedSeries != 1 {
		t.Fatalf("after metadata backfill: am=%+v rep=%+v proj=%+v, want sum:counter rule and ProjectedSeries=1", am2, rep2, proj2)
	}
}

type scriptedAMCatalogue struct {
	gen           uint64
	mtype         pipeline.MetricType
	onVisitSeries func(s *scriptedAMCatalogue)
}

func (s *scriptedAMCatalogue) Generation() uint64 { return s.gen }

func (s *scriptedAMCatalogue) IngestDPM(_ time.Time) (int64, *float64) { return 2, nil }

func (s *scriptedAMCatalogue) VisitSeries(fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	fn(1, "http_requests_total", []pipeline.LabelPair{
		{Name: "__name__", Value: "http_requests_total"},
		{Name: "pod", Value: "p1"},
	}, nil)
	fn(1, "http_requests_total", []pipeline.LabelPair{
		{Name: "__name__", Value: "http_requests_total"},
		{Name: "pod", Value: "p2"},
	}, nil)
	if s.onVisitSeries != nil {
		s.onVisitSeries(s)
	}
}

func (s *scriptedAMCatalogue) VisitMetrics(_ time.Time, fn func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool) {
	fn(1, "http_requests_total", s.mtype, 2, nil)
}

func TestAMCacheDoesNotPoisonOnConcurrentMetadataBackfill(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{{
			ID:        "r-dml",
			Kind:      rules.KindDropMetricLabel,
			Enabled:   true,
			Metric:    "http_requests_total",
			MatchType: rules.MatchExact,
			Label:     "pod",
		}},
	}

	t.Run("metadata backfill mid-evaluation with constant Generation", func(t *testing.T) {
		var cache amCache
		cat := &scriptedAMCatalogue{
			gen:   1,
			mtype: pipeline.MetricTypeUnknown,
			onVisitSeries: func(s *scriptedAMCatalogue) {
				// Concurrent metadata backfill arrives during EmitAdaptiveMetrics
				// after its VisitMetrics snapshot already read Unknown.
				s.mtype = pipeline.MetricTypeCounter
			},
		}

		// Call 1 runs while metadata backfill flips Unknown -> Counter mid-evaluation.
		am1, rep1, _ := cache.getFromReader(cat, rs, 1, 1.0, now)
		if len(am1) != 0 || len(rep1.Items) != 1 || rep1.Items[0].Status != "needs_aggregation_choice" {
			t.Fatalf("expected call 1 to observe pre-backfill snapshot, got am=%+v rep=%+v", am1, rep1)
		}

		// Call 2 must NOT serve stale needs_aggregation_choice cached under Counter typeFP.
		am2, rep2, proj2 := cache.getFromReader(cat, rs, 1, 1.0, now)
		if len(am2) != 1 || len(rep2.Items) != 1 || rep2.Items[0].Status != "exact" || proj2.ProjectedSeries != 1 {
			t.Fatalf("call 2 served poisoned cache: am=%+v rep=%+v proj=%+v, want sum:counter and ProjectedSeries=1", am2, rep2, proj2)
		}
	})

	t.Run("series generation change mid-evaluation", func(t *testing.T) {
		var cache amCache
		cat := &scriptedAMCatalogue{
			gen:   1,
			mtype: pipeline.MetricTypeUnknown,
			onVisitSeries: func(s *scriptedAMCatalogue) {
				s.gen = 2
				s.mtype = pipeline.MetricTypeCounter
			},
		}

		_, _, _ = cache.getFromReader(cat, rs, 1, 1.0, now)
		am2, rep2, proj2 := cache.getFromReader(cat, rs, 1, 1.0, now)
		if len(am2) != 1 || len(rep2.Items) != 1 || rep2.Items[0].Status != "exact" || proj2.ProjectedSeries != 1 {
			t.Fatalf("call 2 after mid-eval gen change served stale cache: am=%+v rep=%+v proj=%+v", am2, rep2, proj2)
		}
	})
}

// churnAMCatalogue holds an aggregated counter and an unaggregated gauge. Its
// first VisitSeries (the Adaptive Metrics pass streaming the counter's series)
// also grows the gauge from 100 to 200 series and moves the generation, so the
// gauge changes between the pass's metric snapshot and anything read after it.
type churnAMCatalogue struct {
	gen         uint64
	gaugeSeries int64
	grown       bool
}

func (c *churnAMCatalogue) Generation() uint64 { return c.gen }

func (c *churnAMCatalogue) IngestDPM(_ time.Time) (int64, *float64) {
	dpm := 54.0
	return 2 + c.gaugeSeries, &dpm
}

func (c *churnAMCatalogue) VisitSeries(fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	for _, pod := range []string{"p1", "p2"} {
		if !fn(1, "agg_total", []pipeline.LabelPair{{Name: "__name__", Value: "agg_total"}, {Name: "pod", Value: pod}}, nil) {
			return
		}
	}
	if !c.grown {
		c.grown = true
		c.gaugeSeries = 200
		c.gen++
	}
}

func (c *churnAMCatalogue) VisitMetrics(_ time.Time, fn func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool) {
	aggDPM, gaugeDPM := 4.0, 50.0
	if !fn(1, "agg_total", pipeline.MetricTypeCounter, 2, &aggDPM) {
		return
	}
	fn(2, "plain_gauge", pipeline.MetricTypeGauge, c.gaugeSeries, &gaugeDPM)
}

// TestAMCacheBaselineMatchesProjectionSnapshotUnderChurn checks that a result
// cached while an unaggregated metric gained series during the pass serves the
// projected DPM of its own snapshot: the aggregated counter's 1 stored series
// (1 DPM) plus the gauge's live 50 DPM, not a baseline mixing the pass's 100
// gauge series with the 200 counted after it.
func TestAMCacheBaselineMatchesProjectionSnapshotUnderChurn(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{{
			ID: "r-dml", Kind: rules.KindDropMetricLabel, Enabled: true,
			Metric: "agg_total", MatchType: rules.MatchExact, Label: "pod",
		}},
	}
	var cache amCache
	cat := &churnAMCatalogue{gen: 1, gaugeSeries: 100}

	_, _, cold := cache.getFromReader(cat, rs, 1, 1.0, now)
	if cold.ProjectedSeries != 101 || cold.ProjectedDPM == nil || *cold.ProjectedDPM != 51 {
		t.Fatalf("cold projection = %d series, want 101 series and 51 DPM from the pass's snapshot", cold.ProjectedSeries)
	}
	if !cat.grown || cat.Generation() == 1 {
		t.Fatal("the gauge did not grow during the pass")
	}

	// Inside the churn interval the cached projection is served with live
	// DPM for the unaggregated gauge.
	_, _, hit := cache.getFromReader(cat, rs, 1, 1.0, now.Add(time.Second))
	if hit.ProjectedDPM == nil || *hit.ProjectedDPM != 51 {
		got := "nil"
		if hit.ProjectedDPM != nil {
			got = fmt.Sprint(*hit.ProjectedDPM)
		}
		t.Fatalf("cached projection DPM = %s, want 51 (1 aggregated + 50 live gauge)", got)
	}
	if hit.ProjectedSeries != 101 {
		t.Fatalf("cached projection series = %d, want the cached 101", hit.ProjectedSeries)
	}
}

func makeRetainedBatch(now time.Time, tsMs int64, metricName, pod string, val float64) *pipeline.Batch {
	return &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: metricName},
					{Name: "pod", Value: pod},
				},
				SampleCount:    1,
				MinTimestampMs: tsMs,
				MaxTimestampMs: tsMs,
				HasTimestamp:   true,
				HasNonStale:    true,
				SamplesOff:     0,
				SamplesLen:     1,
			},
		},
		FloatSamples: []pipeline.FloatSample{
			{TimestampMs: tsMs, Value: val},
		},
	}
}

func TestCSRFPromExemptionAndEncodedBypassPrevention(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := CSRF(okHandler)

	// 1. Structurally valid /prom/ routes skip the mutating-method CSRF header check
	// (delegating auth/CSRF/origin checks to internal/api/prom_api.go).
	for _, target := range []string{
		"/api/v1/prom/api/v1/query",
		"/api/v1/prom/api/v1/query_range",
		"/api/v1/prom/api/v1/series",
		"/api/v1/prom/api/v1/labels",
		"/api/v1/prom/api/v1/query_exemplars",
		"/api/v1/prom/unknown",
		"/api/v1/prom",
		"/api/v1/prom/",
	} {
		req := httptest.NewRequest(http.MethodPost, target, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("POST %s without CSRF status = %d, want 200 (delegated to /prom/ guard)", target, rec.Code)
		}
	}

	// 2. Authorization: Basic MUST still be rejected with 401 on /prom/ routes (GET and POST).
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		req := httptest.NewRequest(method, "/api/v1/prom/api/v1/query", nil)
		req.SetBasicAuth("default", "synthetic-ingest-token")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s /prom/ with Basic Auth status = %d, want 401", method, rec.Code)
		}
	}

	// 3. Encoded slash, backslash, and dot-segment traversal bypass attempts MUST be blocked with 403.
	bypassTargets := []string{
		"/api/v1/prom%2F..%2Fworkspace/reset",
		"/api/v1/prom%2f..%2fworkspace/reset",
		"/api/v1/prom%5C..%5Cworkspace/reset",
		"/api/v1/prom/../workspace/reset",
		"/api/v1/prom/api/v1/../../../workspace/reset",
		"/api/v1/../v1/prom/api/v1/query",
		"/api/v1/./prom/api/v1/query",
		"/api/v1//prom/api/v1/query",
		"/api/v1/prom/api/v1/%2e%2e/rules",
		"/api/v1/prom/api/v1/a%2Fb",
		"/api/v1/promx/api/v1/query",
		"/api/v1/workspace/reset",
		"/api/v1/rules",
	}
	for _, target := range bypassTargets {
		req := httptest.NewRequest(http.MethodPost, target, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("POST %s without CSRF status = %d, want 403 (must not bypass CSRF)", target, rec.Code)
		}
	}

	// 4. POST /history/series STILL requires X-Cardiscope-CSRF: 1 or Authorization: Bearer.
	reqHistNoCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/history/series", nil)
	recHistNoCSRF := httptest.NewRecorder()
	h.ServeHTTP(recHistNoCSRF, reqHistNoCSRF)
	if recHistNoCSRF.Code != http.StatusForbidden {
		t.Errorf("POST /history/series without CSRF status = %d, want 403", recHistNoCSRF.Code)
	}

	reqHistCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/history/series", nil)
	reqHistCSRF.Header.Set(HeaderCSRF, "1")
	recHistCSRF := httptest.NewRecorder()
	h.ServeHTTP(recHistCSRF, reqHistCSRF)
	if recHistCSRF.Code != http.StatusOK {
		t.Errorf("POST /history/series with CSRF status = %d, want 200", recHistCSRF.Code)
	}

	reqHistBearer := httptest.NewRequest(http.MethodPost, "/api/v1/history/series", nil)
	reqHistBearer.Header.Set("Authorization", "Bearer synthetic-session-token")
	recHistBearer := httptest.NewRecorder()
	h.ServeHTTP(recHistBearer, reqHistBearer)
	if recHistBearer.Code != http.StatusOK {
		t.Errorf("POST /history/series with Bearer status = %d, want 200", recHistBearer.Code)
	}
}

const testToken = "ws-unit-test-token-0123456789abcdefghijkl"

func newAuthWorkspace(t *testing.T, nowFn func() time.Time, mutate func(*config.Config)) *Workspace {
	t.Helper()
	cfg := config.Defaults()
	cfg.AuthToken = testToken
	cfg.ResolvedAuthToken = testToken
	if mutate != nil {
		mutate(&cfg)
	}
	w := New(Options{Config: cfg, Now: nowFn})
	t.Cleanup(w.Close)
	return w
}

func TestWorkspaceDefaultsAndIngestResolver(t *testing.T) {
	baseTime := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	ws := New(Options{Config: config.Defaults(), Now: func() time.Time { return baseTime }})
	defer ws.Close()

	if ws.AuthEnabled() {
		t.Fatal("AuthEnabled() = true with no token configured")
	}
	if !ws.StartedAt.Equal(baseTime) {
		t.Errorf("StartedAt = %v, want %v", ws.StartedAt, baseTime)
	}
	if ws.LastResetAt() != nil {
		t.Errorf("LastResetAt() = %v before any reset, want nil", ws.LastResetAt())
	}
	if got := ws.IncludedDPM(); got != config.DefaultIncludedDPM {
		t.Errorf("IncludedDPM() = %v, want %v", got, config.DefaultIncludedDPM)
	}
	rs, rev := ws.Rules()
	if rs.SchemaVersion != rules.SchemaVersion || rs.Rules == nil || len(rs.Rules) != 0 || rev != 0 {
		t.Fatalf("initial Rules() = (%+v, %d), want schema_version=1 non-nil empty rules rev=0", rs, rev)
	}
	for _, bad := range []float64{0, 0.001, 1000.5, math.NaN(), math.Inf(1)} {
		if err := ws.SetIncludedDPM(bad); !errors.Is(err, ErrInvalidIncludedDPM) {
			t.Errorf("SetIncludedDPM(%v) err = %v, want ErrInvalidIncludedDPM", bad, err)
		}
	}

	target, err := ws.ResolveIngest(httptest.NewRequest(http.MethodPost, "/api/v1/write", nil))
	if err != nil {
		t.Fatalf("ResolveIngest error = %v", err)
	}
	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: baseTime,
		Series: []pipeline.SeriesRecord{{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "demo_requests_total"}, {Name: "env", Value: "staging"}},
			SampleCount: 1,
			HasNonStale: true,
		}},
	}
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), batch, target.Recorder); err != nil {
		t.Fatalf("ProcessWithRecorder error = %v", err)
	}
	if got := ws.Catalogue.Summary(baseTime).CapturedSeries; got != 1 {
		t.Fatalf("CapturedSeries = %d, want 1 (ResolveIngest must route to the workspace catalogue)", got)
	}
	if got := ws.ActiveSeries(); got != 1 {
		t.Errorf("ActiveSeries() = %d, want 1", got)
	}

	// Auth disabled: any Authorization header on a write is refused so a
	// misconfigured sender notices.
	reqAuth := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
	reqAuth.Header.Set("Authorization", "Bearer something")
	if _, err := ws.ResolveIngest(reqAuth); !errors.Is(err, ingest.ErrUnauthorized) {
		t.Errorf("ResolveIngest with Authorization while auth disabled err = %v, want ErrUnauthorized", err)
	}
}

func TestWorkspaceSeriesCapIsMaxSeries(t *testing.T) {
	cfg := config.Defaults()
	cfg.MaxSeriesGlobal = 150
	cfg.MaxSeriesPerMetricPercent = 100 // one metric may fill the workspace
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	ws := New(Options{Config: cfg, Now: func() time.Time { return now }})
	defer ws.Close()

	series := make([]pipeline.SeriesRecord, 0, 200)
	for i := range 200 {
		series = append(series, pipeline.SeriesRecord{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "cap_total"}, {Name: "i", Value: fmt.Sprint(i)}},
			SampleCount: 1,
			HasNonStale: true,
		})
	}
	batch := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now, Series: series}
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), batch, ws.Recorder()); err != nil {
		t.Fatalf("record: %v", err)
	}
	snap := ws.Catalogue.Summary(now)
	if snap.CapturedSeries != 150 || !snap.CapReached || snap.CapReason != "series_limit" {
		t.Fatalf("summary = captured %d cap_reached %v reason %q, want 150 true series_limit", snap.CapturedSeries, snap.CapReached, snap.CapReason)
	}
}

// TestWorkspacePerMetricCapDefault is the #19 PR 3 red-first check: at the
// default -max-series-per-metric-percent (50) a -max-series=150 workspace
// caps a flooding metric at 75 series, so a metric that arrives later is
// still captured; 100 turns the per-metric cap off.
func TestWorkspacePerMetricCapDefault(t *testing.T) {
	now := time.Date(2026, 12, 7, 20, 0, 0, 0, time.UTC)
	record := func(t *testing.T, ws *Workspace, metric string, n int) {
		t.Helper()
		series := make([]pipeline.SeriesRecord, 0, n)
		for i := range n {
			series = append(series, pipeline.SeriesRecord{
				Labels:      []pipeline.LabelPair{{Name: "__name__", Value: metric}, {Name: "i", Value: fmt.Sprint(i)}},
				SampleCount: 1,
				HasNonStale: true,
			})
		}
		batch := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now, Series: series}
		if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), batch, ws.Recorder()); err != nil {
			t.Fatalf("record %s: %v", metric, err)
		}
	}
	activeSeries := func(t *testing.T, ws *Workspace, metric string) int64 {
		t.Helper()
		for _, m := range ws.Catalogue.Metrics(now) {
			if m.Name == metric {
				return m.ActiveSeries
			}
		}
		return 0
	}

	t.Run("default 50 percent", func(t *testing.T) {
		cfg := config.Defaults()
		cfg.MaxSeriesGlobal = 150
		ws := New(Options{Config: cfg, Now: func() time.Time { return now }})
		defer ws.Close()
		record(t, ws, "flood_total", 200)
		record(t, ws, "later_total", 60)

		if got := activeSeries(t, ws, "flood_total"); got != 75 {
			t.Errorf("flood_total captured %d series, want 75 (half of -max-series=150)", got)
		}
		if got := activeSeries(t, ws, "later_total"); got != 60 {
			t.Errorf("later_total captured %d series, want all 60", got)
		}
		snap := ws.Catalogue.Summary(now)
		if snap.CapturedSeries != 135 || snap.CapReached {
			t.Errorf("captured_series = %d, cap_reached = %v (%q); want 135 and the workspace cap untouched", snap.CapturedSeries, snap.CapReached, snap.CapReason)
		}
		if snap.Overflow.MaxSeriesPerMetric != 75 {
			t.Errorf("max_series_per_metric = %d, want 75", snap.Overflow.MaxSeriesPerMetric)
		}
		if len(snap.Overflow.Top) != 1 || snap.Overflow.Top[0].Name != "flood_total" || snap.Overflow.Top[0].Reason != "metric_series_limit" {
			t.Errorf("overflow top = %+v, want flood_total refused by metric_series_limit", snap.Overflow.Top)
		}
	})

	t.Run("100 turns the per-metric cap off", func(t *testing.T) {
		cfg := config.Defaults()
		cfg.MaxSeriesGlobal = 150
		cfg.MaxSeriesPerMetricPercent = 100
		ws := New(Options{Config: cfg, Now: func() time.Time { return now }})
		defer ws.Close()
		record(t, ws, "flood_total", 200)
		record(t, ws, "later_total", 60)

		if got := activeSeries(t, ws, "flood_total"); got != 150 {
			t.Errorf("flood_total captured %d series, want 150 (the whole workspace)", got)
		}
		snap := ws.Catalogue.Summary(now)
		if !snap.CapReached || snap.CapReason != "series_limit" || snap.Overflow.MaxSeriesPerMetric != 150 {
			t.Errorf("cap_reached = %v (%q), max_series_per_metric = %d; want true, series_limit, 150", snap.CapReached, snap.CapReason, snap.Overflow.MaxSeriesPerMetric)
		}
	})
}

func TestWorkspaceSweepTickerEvictsExpiredSeries(t *testing.T) {
	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	cfg := config.Defaults()
	cfg.ActiveWindow = time.Minute
	ws := New(Options{Config: cfg, SweepInterval: 15 * time.Millisecond, Now: nowFn})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer ws.Close()

	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: nowFn(),
		Series: []pipeline.SeriesRecord{{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "demo_expiring_total"}},
			SampleCount: 1,
			HasNonStale: true,
		}},
	}
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), batch, ws.Catalogue); err != nil {
		t.Fatalf("Record error = %v", err)
	}
	if got := ws.Catalogue.Summary(nowFn()).CapturedSeries; got != 1 {
		t.Fatalf("CapturedSeries before sweep = %d, want 1", got)
	}

	ws.Start(ctx)
	ws.Start(ctx) // idempotent

	clockMu.Lock()
	now = now.Add(2 * time.Minute)
	clockMu.Unlock()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ws.Catalogue.Summary(nowFn()).CapturedSeries == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := ws.Catalogue.Summary(nowFn()).CapturedSeries; got != 0 {
		t.Fatalf("CapturedSeries after sweep ticker = %d, want 0", got)
	}
	cancel()
	ws.Close()
	ws.Start(context.Background()) // no-op after Close
}

func TestWorkspaceConcurrentOperationsRaceFree(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	ws := New(Options{Config: config.Defaults(), SweepInterval: 10 * time.Millisecond, Now: func() time.Time { return now }})
	ctx, cancel := context.WithCancel(context.Background())
	ws.Start(ctx)
	defer func() {
		cancel()
		ws.Close()
	}()

	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		pipe := &pipeline.Pipeline{}
		for i := range 40 {
			batch := &pipeline.Batch{
				Protocol:   pipeline.ProtocolPRW2,
				ReceivedAt: now,
				Series: []pipeline.SeriesRecord{{
					Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "demo_concurrent_total"}, {Name: "slot", Value: string(rune('a' + (i % 10)))}},
					SampleCount: 1,
					HasNonStale: true,
				}},
			}
			_, _ = pipe.ProcessWithRecorder(context.Background(), batch, ws.Recorder())
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			_, _, _, _ = ws.SetRules(rules.RuleSet{
				SchemaVersion: rules.SchemaVersion,
				Rules: []rules.Rule{{
					Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "demo_concurrent_total",
					MatchType: rules.MatchExact, Label: "slot",
				}},
			}, now)
			_ = ws.SetIncludedDPM(2.0)
			ws.SetEnforceForwarding(true)
		}
	}()
	go func() {
		defer wg.Done()
		for range 30 {
			_ = ws.Predict(now)
			_, _, _ = ws.AdaptiveMetrics(now)
			_, _ = ws.Rules()
			_ = ws.LastResetAt()
			_ = ws.EnforceForwarding()
		}
	}()
	go func() {
		defer wg.Done()
		for range 10 {
			ws.Reset()
			ws.Sweep(now)
		}
	}()
	wg.Wait()
}

type recordingLifecycleHook struct {
	mu        sync.Mutex
	cancelled int
	closed    int
	targets   int
}

func (r *recordingLifecycleHook) CancelInflight() {
	r.mu.Lock()
	r.cancelled++
	r.mu.Unlock()
}

func (r *recordingLifecycleHook) Close() {
	r.mu.Lock()
	r.closed++
	r.mu.Unlock()
}

func (r *recordingLifecycleHook) ActiveTargets() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.targets
}

func (r *recordingLifecycleHook) addTarget() {
	r.mu.Lock()
	r.targets++
	r.mu.Unlock()
}

func (r *recordingLifecycleHook) counts() (cancelled, closed int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cancelled, r.closed
}

func TestWorkspaceResetKeepsWorkAndClearsData(t *testing.T) {
	var nowMu sync.Mutex
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	hook := &recordingLifecycleHook{}
	ws := newAuthWorkspace(t, nowFn, nil)
	ws.lifecycleHook = hook

	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{{
			ID: "drop-debug", Kind: rules.KindDropMetric, Enabled: true,
			Metric: "demo_debug_total", MatchType: rules.MatchExact,
		}},
	}
	if _, _, _, err := ws.SetRules(rs, nowFn()); err != nil {
		t.Fatalf("SetRules: %v", err)
	}
	if err := ws.SetIncludedDPM(2.5); err != nil {
		t.Fatalf("SetIncludedDPM: %v", err)
	}
	ws.SetEnforceForwarding(true)
	_, cookie, err := ws.Login(testToken)
	if err != nil {
		t.Fatalf("Login: %v", err)
	}

	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: nowFn(),
		Series: []pipeline.SeriesRecord{
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "demo_requests_total"}}, SampleCount: 1, HasNonStale: true},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "demo_debug_total"}}, SampleCount: 1, HasNonStale: true},
		},
	}
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), batch, ws.Recorder()); err != nil {
		t.Fatalf("record: %v", err)
	}
	// SetRules cached a prediction of the empty catalogue; once that is
	// PredictionChurnInterval old the new series are predicted.
	nowMu.Lock()
	now = now.Add(config.PredictionChurnInterval)
	nowMu.Unlock()
	before := ws.Predict(nowFn())
	if before.BeforeSeries != 2 || before.AfterSeries != 1 {
		t.Fatalf("prediction before reset = before %d after %d, want 2 and 1", before.BeforeSeries, before.AfterSeries)
	}
	if _, _, proj := ws.AdaptiveMetrics(nowFn()); proj.ProjectedSeries == 0 {
		t.Fatal("adaptive metrics projection before reset = 0 series, want the captured series")
	}
	if got := len(ws.Catalogue.LabelList(nowFn())); got != 0 {
		t.Fatalf("LabelList before reset has %d labels, want 0 (only __name__)", got)
	}

	// Reset inside the churn interval, so only invalidation explains fresh
	// results below.
	nowMu.Lock()
	now = now.Add(time.Second)
	resetAt := now
	nowMu.Unlock()
	ws.Reset()

	if c, cl := hook.counts(); c != 1 || cl != 0 {
		t.Errorf("hook counts after Reset = (cancel %d, close %d), want (1, 0)", c, cl)
	}
	if got := ws.Catalogue.Summary(nowFn()).CapturedSeries; got != 0 {
		t.Errorf("CapturedSeries after Reset = %d, want 0", got)
	}
	if after := ws.Predict(nowFn()); after.BeforeSeries != 0 || after.AfterSeries != 0 {
		t.Errorf("prediction after Reset = before %d after %d, want 0 and 0 (cache must be invalidated)", after.BeforeSeries, after.AfterSeries)
	}
	if _, _, proj := ws.AdaptiveMetrics(nowFn()); proj.ProjectedSeries != 0 {
		t.Errorf("adaptive metrics projection after Reset = %d series, want 0 (cache must be invalidated)", proj.ProjectedSeries)
	}
	if ws.EnforceForwarding() {
		t.Error("EnforceForwarding() = true after Reset, want false")
	}
	if got := ws.LastResetAt(); got == nil || !got.Equal(resetAt) {
		t.Errorf("LastResetAt() = %v, want %v", got, resetAt)
	}
	gotRules, rev := ws.Rules()
	if rev != 1 || len(gotRules.Rules) != 1 || gotRules.Rules[0].ID != "drop-debug" {
		t.Errorf("Rules() after Reset = (%+v, %d), want the kept rule at revision 1", gotRules, rev)
	}
	if got := ws.IncludedDPM(); got != 2.5 {
		t.Errorf("IncludedDPM() after Reset = %v, want 2.5", got)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
	req.AddCookie(cookie)
	if _, ok := ws.AuthenticateRequest(req); !ok {
		t.Error("login cookie rejected after Reset, want kept")
	}

	ws.Close()
	ws.Close()
	if c, cl := hook.counts(); c != 1 || cl != 1 {
		t.Errorf("hook counts after Close twice = (cancel %d, close %d), want (1, 1)", c, cl)
	}
}

func TestWorkspaceSharedTokenAuthAndCookies(t *testing.T) {
	var nowMu sync.Mutex
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	ws := newAuthWorkspace(t, nowFn, nil)
	if !ws.AuthEnabled() {
		t.Fatal("AuthEnabled() = false with a token configured")
	}
	if ws.cfg.AuthToken != "" || ws.cfg.AuthTokenEnv != "" || ws.cfg.ResolvedAuthToken != "" {
		t.Fatal("workspace retained a plaintext token copy in its config")
	}

	if _, _, err := ws.Login("wrong-token"); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("Login(wrong) err = %v, want ErrInvalidCredentials", err)
	}
	if _, _, err := ws.Login(""); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("Login(empty) err = %v, want ErrInvalidCredentials", err)
	}
	p, cookie, err := ws.Login(testToken)
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if !p.ViaCookie || cookie.Name != CookieName || !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode ||
		cookie.Path != "/" || cookie.MaxAge != int(config.AuthCookieTTL.Seconds()) {
		t.Fatalf("login cookie = %+v, want HttpOnly SameSite=Strict Path=/ MaxAge=8h", cookie)
	}
	if cookie.Value == testToken || strings.Contains(cookie.Value, testToken) {
		t.Fatal("login cookie carries the token")
	}

	newReq := func(setup func(*http.Request)) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
		if setup != nil {
			setup(r)
		}
		return r
	}
	cases := []struct {
		name  string
		setup func(*http.Request)
		ok    bool
	}{
		{"no credentials", nil, false},
		{"bearer token", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+testToken) }, true},
		{"lowercase bearer scheme", func(r *http.Request) { r.Header.Set("Authorization", "bearer "+testToken) }, true},
		{"wrong bearer", func(r *http.Request) { r.Header.Set("Authorization", "Bearer nope") }, false},
		{"basic with token is not accepted off /write", func(r *http.Request) { r.SetBasicAuth("any", testToken) }, false},
		{"cookie", func(r *http.Request) { r.AddCookie(cookie) }, true},
		{"unknown cookie", func(r *http.Request) { r.AddCookie(&http.Cookie{Name: CookieName, Value: "forged"}) }, false},
		{"bad Authorization never falls back to a valid cookie", func(r *http.Request) {
			r.Header.Set("Authorization", "Bearer nope")
			r.AddCookie(cookie)
		}, false},
		{"two Authorization headers", func(r *http.Request) {
			r.Header.Add("Authorization", "Bearer "+testToken)
			r.Header.Add("Authorization", "Bearer "+testToken)
		}, false},
	}
	for _, tc := range cases {
		if _, ok := ws.AuthenticateRequest(newReq(tc.setup)); ok != tc.ok {
			t.Errorf("%s: authenticated = %v, want %v", tc.name, ok, tc.ok)
		}
	}

	// Logout revokes the presented cookie.
	logoutReq := newReq(func(r *http.Request) { r.AddCookie(cookie) })
	clear := ws.Logout(logoutReq)
	if clear.MaxAge != -1 || clear.Value != "" {
		t.Errorf("logout cookie = %+v, want cleared", clear)
	}
	if _, ok := ws.AuthenticateRequest(newReq(func(r *http.Request) { r.AddCookie(cookie) })); ok {
		t.Error("cookie still valid after Logout")
	}

	// A cookie expires after AuthCookieTTL.
	_, cookie2, err := ws.Login(testToken)
	if err != nil {
		t.Fatalf("Login 2: %v", err)
	}
	nowMu.Lock()
	now = now.Add(config.AuthCookieTTL)
	nowMu.Unlock()
	if _, ok := ws.AuthenticateRequest(newReq(func(r *http.Request) { r.AddCookie(cookie2) })); ok {
		t.Error("cookie still valid at its expiry")
	}
	if got := ws.cookies.len(); got != 0 {
		t.Errorf("expired cookie not removed on lookup, store len = %d", got)
	}
}

func TestWorkspaceCookieStoreEvictsOldest(t *testing.T) {
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	cs := newCookieStore(3)
	var ids []string
	for i := range 4 {
		id, err := cs.insert(now, now.Add(time.Duration(i+1)*time.Hour))
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
		ids = append(ids, id)
	}
	if cs.len() != 3 {
		t.Fatalf("len = %d, want 3", cs.len())
	}
	if _, ok := cs.lookup(ids[0]); ok {
		t.Error("oldest cookie survived overflow")
	}
	for _, id := range ids[1:] {
		if _, ok := cs.lookup(id); !ok {
			t.Error("newer cookie evicted")
		}
	}
	cs.sweep(now.Add(2 * time.Hour))
	if cs.len() != 2 {
		t.Errorf("len after sweep = %d, want 2", cs.len())
	}
	if newCookieStore(0).maxTotal != config.MaxAuthCookies {
		t.Errorf("default cookie cap != MaxAuthCookies")
	}
}

func TestWorkspaceResolveIngestBearerBasicAndDecoupledRateLimiters(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	ws := newAuthWorkspace(t, nowFn, nil)

	writeReq := func(setup func(*http.Request)) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		if setup != nil {
			setup(r)
		}
		return r
	}

	// Valid credentials: Bearer, or Basic with the token as password and any username.
	for name, setup := range map[string]func(*http.Request){
		"bearer":               func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+testToken) },
		"basic any username":   func(r *http.Request) { r.SetBasicAuth("alloy", testToken) },
		"basic empty username": func(r *http.Request) { r.SetBasicAuth("", testToken) },
	} {
		target, err := ws.ResolveIngest(writeReq(setup))
		if err != nil || target.Recorder == nil {
			t.Fatalf("%s: ResolveIngest = (%+v, %v), want a target", name, target, err)
		}
	}

	badCreds := []func(*http.Request){
		nil,
		func(r *http.Request) { r.SetBasicAuth(testToken, "wrong") }, // token as username is not a password
		func(r *http.Request) { r.Header.Set("Authorization", "Bearer wrong") },
		func(r *http.Request) { r.Header.Set("Authorization", "Token "+testToken) },
		func(r *http.Request) { r.AddCookie(&http.Cookie{Name: CookieName, Value: "x"}) },
	}
	for i, setup := range badCreds {
		if _, err := ws.ResolveIngest(writeReq(setup)); !errors.Is(err, ingest.ErrUnauthorized) {
			t.Errorf("bad credential %d: err = %v, want ErrUnauthorized", i, err)
		}
	}
	// A login cookie is never a write credential.
	_, cookie, err := ws.Login(testToken)
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if _, err := ws.ResolveIngest(writeReq(func(r *http.Request) { r.AddCookie(cookie) })); !errors.Is(err, ingest.ErrUnauthorized) {
		t.Errorf("login cookie on /write err = %v, want ErrUnauthorized", err)
	}
	used := len(badCreds) + 1

	// Exhaust the write-auth-fail limiter (burst 40), then 429.
	for i := used; i < config.WriteAuthFailRateBurst; i++ {
		if _, err := ws.ResolveIngest(writeReq(nil)); !errors.Is(err, ingest.ErrUnauthorized) {
			t.Fatalf("bad auth #%d err = %v, want ErrUnauthorized", i+1, err)
		}
	}
	if _, err := ws.ResolveIngest(writeReq(nil)); !errors.Is(err, ingest.ErrRateLimited) {
		t.Fatalf("41st failed write auth err = %v, want ErrRateLimited", err)
	}

	// Decoupled: exhausting write-auth-fail never blocks a valid write or a login.
	if _, err := ws.ResolveIngest(writeReq(func(r *http.Request) { r.SetBasicAuth("u", testToken) })); err != nil {
		t.Fatalf("valid write blocked by write-auth-fail exhaustion: %v", err)
	}
	if !ws.AllowLogin() {
		t.Fatal("login limiter was coupled to write-auth-fail limiter")
	}
	for i := 1; i < config.LoginRateBurst; i++ {
		if !ws.AllowLogin() {
			t.Fatalf("login #%d unexpectedly rate-limited", i+1)
		}
	}
	if ws.AllowLogin() {
		t.Fatal("41st login burst unexpectedly allowed")
	}
	now = now.Add(100 * time.Millisecond)
	first, second, third := ws.AllowLogin(), ws.AllowLogin(), ws.AllowLogin()
	if !first || !second || third {
		t.Fatalf("expected exact 2-token login refill after 100ms, got (%v, %v, %v)", first, second, third)
	}
}

func TestWorkspaceMetricsGuardBearerOnly(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	open := New(Options{Config: config.Defaults(), Now: func() time.Time { return now }})
	defer open.Close()
	rec := httptest.NewRecorder()
	open.MetricsGuard(okHandler).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics with auth disabled status = %d, want 200", rec.Code)
	}

	ws := newAuthWorkspace(t, func() time.Time { return now }, nil)
	_, cookie, err := ws.Login(testToken)
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	guarded := ws.MetricsGuard(okHandler)
	cases := []struct {
		name   string
		setup  func(*http.Request)
		status int
	}{
		{"missing auth", nil, http.StatusUnauthorized},
		{"login cookie rejected", func(r *http.Request) { r.AddCookie(cookie) }, http.StatusUnauthorized},
		{"basic with token rejected", func(r *http.Request) { r.SetBasicAuth("u", testToken) }, http.StatusUnauthorized},
		{"invalid bearer", func(r *http.Request) { r.Header.Set("Authorization", "Bearer bogus") }, http.StatusUnauthorized},
		{"bearer token allowed", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+testToken) }, http.StatusOK},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		if tc.setup != nil {
			tc.setup(req)
		}
		rec := httptest.NewRecorder()
		guarded.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Errorf("%s: /metrics status = %d, want %d", tc.name, rec.Code, tc.status)
		}
		if tc.status == http.StatusUnauthorized && rec.Header().Get("WWW-Authenticate") == "" {
			t.Errorf("%s: 401 without WWW-Authenticate", tc.name)
		}
	}
}

func TestWorkspaceNativeTLSCookieSecureOnLoginAndLogout(t *testing.T) {
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	t.Run("native TLS sets Secure=true without -cookie-secure", func(t *testing.T) {
		ws := newAuthWorkspace(t, nowFn, func(cfg *config.Config) {
			cfg.CookieSecure = false
			cfg.TLSCertFile = "/tmp/tls-cert.pem"
			cfg.TLSKeyFile = "/tmp/tls-key.pem"
		})
		_, loginCookie, err := ws.Login(testToken)
		if err != nil {
			t.Fatalf("Login error = %v", err)
		}
		if !loginCookie.Secure || !loginCookie.HttpOnly || loginCookie.SameSite != http.SameSiteStrictMode {
			t.Errorf("login cookie = %+v, want Secure=true HttpOnly=true SameSite=Strict", loginCookie)
		}
		clearCookie := ws.ClearAuthCookie()
		if !clearCookie.Secure || !clearCookie.HttpOnly || clearCookie.SameSite != http.SameSiteStrictMode || clearCookie.MaxAge != -1 {
			t.Errorf("clear cookie = %+v, want Secure=true HttpOnly=true SameSite=Strict MaxAge=-1", clearCookie)
		}
	})

	t.Run("plaintext without -cookie-secure leaves Secure=false", func(t *testing.T) {
		ws := newAuthWorkspace(t, nowFn, func(cfg *config.Config) {
			cfg.CookieSecure = false
			cfg.TLSCertFile = ""
			cfg.TLSKeyFile = ""
		})
		_, loginCookie, err := ws.Login(testToken)
		if err != nil {
			t.Fatalf("Login error = %v", err)
		}
		if loginCookie.Secure || ws.ClearAuthCookie().Secure {
			t.Errorf("plaintext cookies Secure = true, want false")
		}
	})

	t.Run("login while auth disabled", func(t *testing.T) {
		ws := New(Options{Config: config.Defaults(), Now: nowFn})
		defer ws.Close()
		if _, _, err := ws.Login(testToken); !errors.Is(err, ErrAuthDisabled) {
			t.Errorf("Login with auth disabled err = %v, want ErrAuthDisabled", err)
		}
	})
}

func newHistoryWorkspace(t *testing.T, nowFn func() time.Time) (*Workspace, *history.Manager, *selfobs.Metrics, string) {
	t.Helper()
	dataDir := t.TempDir()
	cfg := config.Defaults()
	cfg.DataDir = dataDir
	cfg.HistoryRetention = time.Hour
	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{})
	mgr, err := history.NewManager(history.ManagerOptions{Config: cfg, Observer: metrics, Now: nowFn})
	if err != nil {
		t.Fatalf("history.NewManager error = %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	ws := New(Options{Config: cfg, History: mgr, Observer: metrics, Now: nowFn})
	return ws, mgr, metrics, dataDir
}

func TestWorkspaceHistoryRecorderResetAndClose(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	nowFn := func() time.Time { return now }
	ws, mgr, _, dataDir := newHistoryWorkspace(t, nowFn)
	defer ws.Close()
	if ws.History == nil {
		t.Fatal("History = nil, want non-nil when the manager is enabled")
	}

	target, err := ws.ResolveIngest(httptest.NewRequest(http.MethodPost, "/api/v1/write", nil))
	if err != nil {
		t.Fatalf("ResolveIngest error = %v", err)
	}
	inWinMs := now.UnixMilli()
	oowMs := now.Add(-2 * time.Hour).UnixMilli()
	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{{
			Labels:         []pipeline.LabelPair{{Name: "__name__", Value: "workspace_hist_total"}, {Name: "pod", Value: "p1"}},
			SampleCount:    2,
			MinTimestampMs: oowMs,
			MaxTimestampMs: inWinMs,
			HasTimestamp:   true,
			HasNonStale:    true,
			SamplesOff:     0,
			SamplesLen:     2,
		}},
		FloatSamples: []pipeline.FloatSample{{TimestampMs: inWinMs, Value: 10}, {TimestampMs: oowMs, Value: 5}},
	}
	recRes, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), batch, target.Recorder)
	if err != nil {
		t.Fatalf("ProcessWithRecorder error = %v", err)
	}
	if recRes.SamplesRecorded != 2 || recRes.HistorySamplesDroppedOutOfWindow != 1 {
		t.Errorf("record result = %+v, want 2 recorded and 1 dropped out of window", recRes)
	}
	st := mgr.Status(now)
	if !st.Enabled || st.StorageMode != "disk" || st.DiskUsedBytes <= 0 || st.EffectiveRetentionStartMs == nil {
		t.Fatalf("unexpected history status after ingest: %+v", st)
	}

	ws.Reset()
	if got := ws.Catalogue.Summary(now).CapturedSeries; got != 0 {
		t.Errorf("CapturedSeries after Reset = %d, want 0", got)
	}
	if st := mgr.Status(now); st.DiskUsedBytes != 0 || st.EffectiveRetentionStartMs != nil {
		t.Errorf("history status after Reset = %+v, want 0 bytes and nil effective_retention_start_ms", st)
	}

	// Close removes every history byte and scratch file; a second Close is a no-op.
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), makeRetainedBatch(now, inWinMs, "m_after", "a", 1), ws.Recorder()); err != nil {
		t.Fatalf("record after reset: %v", err)
	}
	ws.Close()
	ws.Close()
	if stats := mgr.Stats(); stats.DiskUsedBytes != 0 || stats.ActiveBufferBytes != 0 {
		t.Errorf("mgr.Stats() after Close = %+v, want 0 used and 0 buffer bytes", stats)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, "workspace"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ReadDir(workspace): %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("scratch directory still holds %d entries after Close", len(entries))
	}
}

func TestWorkspaceOpenHistoryDegradesGracefullyOnError(t *testing.T) {
	now := time.Now().UTC()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{})
	mgr, err := history.NewManager(history.ManagerOptions{Config: cfg, Observer: metrics, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("history.NewManager error = %v", err)
	}
	// Closing the manager first makes Open fail while Enabled() stays true.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close error = %v", err)
	}
	ws := New(Options{Config: cfg, History: mgr, Observer: metrics, Now: func() time.Time { return now }})
	defer ws.Close()
	if ws.History != nil {
		t.Error("History != nil, want graceful degradation to nil")
	}
	var promBuf strings.Builder
	metrics.WritePrometheus(&promBuf)
	if !strings.Contains(promBuf.String(), `cardiscope_history_disk_errors_total{op="init"} 1`+"\n") {
		t.Errorf("expected 1 init disk error recorded, got:\n%s", promBuf.String())
	}
}

func TestWorkspaceHistoryConcurrentRecordResetCloseRace(t *testing.T) {
	ws, mgr, _, dataDir := newHistoryWorkspace(t, nil)
	if ws.History == nil {
		t.Fatal("expected history enabled")
	}
	pipe := &pipeline.Pipeline{}
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 30 {
				now := time.Now().UTC()
				b := makeRetainedBatch(now, now.UnixMilli(), "race_metric_total", fmt.Sprintf("w%d-%d", id, i), float64(i))
				_, _ = pipe.ProcessWithRecorder(context.Background(), b, ws.Recorder())
			}
		}(worker)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 15 {
			ws.Reset()
			_ = mgr.Status(time.Now().UTC())
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond)
		ws.Close()
	}()
	wg.Wait()
	ws.Close()

	if stats := mgr.Stats(); stats.DiskUsedBytes != 0 || stats.ActiveBufferBytes != 0 {
		t.Errorf("leaked history bytes after concurrent close: %+v", stats)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, "workspace"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ReadDir(workspace): %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("leaked %d scratch entries after concurrent close", len(entries))
	}
}
func TestWorkspaceCompiledRulesAtomicRevision(t *testing.T) {
	ws := New(Options{Config: config.Defaults()})
	defer ws.Close()

	sess := ws

	compiled0, rev0 := sess.CompiledRules()
	if rev0 != 0 {
		t.Fatalf("initial revision = %d, want 0", rev0)
	}
	if compiled0 != nil && compiled0.StepCount() != 0 {
		t.Fatalf("initial compiled step count = %d, want 0", compiled0.StepCount())
	}

	now := time.Now().UTC()
	_, rev1, _, err := sess.SetRules(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{
				Kind:      rules.KindDropMetric,
				Enabled:   true,
				Metric:    "drop_me_total",
				MatchType: rules.MatchExact,
			},
		},
	}, now)
	if err != nil {
		t.Fatalf("SetRules(1) error = %v", err)
	}

	compiled1, gotRev1 := sess.CompiledRules()
	if gotRev1 != rev1 || rev1 != 1 {
		t.Fatalf("CompiledRules revision = %d (SetRules %d), want 1", gotRev1, rev1)
	}
	if compiled1 == nil || compiled1.StepCount() != 1 || !compiled1.DropsMetricByNameOnly("drop_me_total") {
		t.Fatalf("compiled1 did not match updated ruleset: %+v", compiled1)
	}

	// Second update advances revision atomically alongside the new compiled set.
	_, rev2, _, err := sess.SetRules(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{
				Kind:      rules.KindDropMetricLabel,
				Enabled:   true,
				Metric:    "app_requests_total",
				MatchType: rules.MatchExact,
				Label:     "pod",
			},
		},
	}, now)
	if err != nil {
		t.Fatalf("SetRules(2) error = %v", err)
	}
	compiled2, gotRev2 := sess.CompiledRules()
	if gotRev2 != rev2 || rev2 != 2 {
		t.Fatalf("CompiledRules revision = %d (SetRules %d), want 2", gotRev2, rev2)
	}
	if compiled2 == nil || compiled2.DropsMetricByNameOnly("drop_me_total") || !compiled2.MutatesLabel("pod") {
		t.Fatalf("compiled2 did not match second ruleset")
	}
}

func TestWorkspaceEnforceForwardingDefaultAndAtomicRuleSnapshot(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	ws := New(Options{
		Config: config.Defaults(),
		Now:    func() time.Time { return now },
	})
	defer ws.Close()

	sess := ws
	if sess.EnforceForwarding() {
		t.Fatal("EnforceForwarding() = true at start, want false")
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
	target, err := ws.ResolveIngest(req)
	if err != nil {
		t.Fatalf("ResolveIngest error = %v", err)
	}
	if target.Enforce || target.Evaluator != nil {
		t.Fatalf("ResolveIngest with enforce=false returned Enforce=%v Evaluator=%v", target.Enforce, target.Evaluator)
	}

	sess.SetEnforceForwarding(true)
	if !sess.EnforceForwarding() {
		t.Fatal("EnforceForwarding() = false after SetEnforceForwarding(true)")
	}
	target2, err := ws.ResolveIngest(req)
	if err != nil {
		t.Fatalf("ResolveIngest(enforce=true) error = %v", err)
	}
	if !target2.Enforce || target2.Evaluator == nil {
		t.Fatalf("ResolveIngest(enforce=true) returned Enforce=%v Evaluator=%v", target2.Enforce, target2.Evaluator)
	}

	// Concurrent SetRules + ModeEnforce Evaluate under -race must snapshot one
	// consistent compiled ruleset per batch (never split a batch across revisions).
	rsA := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{{
			ID: "drop-a", Kind: rules.KindDropMetric, Enabled: true,
			Metric: "m_a", MatchType: rules.MatchExact,
		}},
	}
	rsB := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{{
			ID: "drop-b", Kind: rules.KindDropMetric, Enabled: true,
			Metric: "m_b", MatchType: rules.MatchExact,
		}},
	}
	if _, _, _, err := sess.SetRules(rsA, now); err != nil {
		t.Fatalf("SetRules(rsA): %v", err)
	}

	batch := &pipeline.Batch{
		Protocol: pipeline.ProtocolPRW2,
		Series: []pipeline.SeriesRecord{
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_a"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_b"}}},
		},
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if i%2 == 0 {
				_, _, _, _ = sess.SetRules(rsA, now)
			} else {
				_, _, _, _ = sess.SetRules(rsB, now)
			}
		}
	}()

	for range 200 {
		ev, evalErr := target2.Evaluator.Evaluate(context.Background(), pipeline.ModeEnforce, batch)
		if evalErr != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("Evaluate error = %v", evalErr)
		}
		// Exactly one of m_a or m_b must be dropped per batch (never 0 and never 2).
		if ev.Stats.DroppedSeries != 1 {
			ev.ReleaseVerdicts()
			close(stop)
			wg.Wait()
			t.Fatalf("batch split across rule revisions: DroppedSeries = %d, want 1", ev.Stats.DroppedSeries)
		}
		ev.ReleaseVerdicts()
	}
	close(stop)
	wg.Wait()
}

// TestWorkspaceLabelPairCapFollowsMaxSeries checks that -max-series also sizes
// the label-pair cap at 16 pairs per series (#117-B): 33-pair series stop at
// floor(16 * 100 / 33) = 48 with cap_reason label_pair_limit.
func TestWorkspaceLabelPairCapFollowsMaxSeries(t *testing.T) {
	cfg := config.Defaults()
	cfg.MaxSeriesGlobal = 100
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	ws := New(Options{Config: cfg, Now: func() time.Time { return now }})
	defer ws.Close()

	series := make([]pipeline.SeriesRecord, 0, 100)
	for i := range 100 {
		labels := []pipeline.LabelPair{{Name: "__name__", Value: "pairs_total"}, {Name: "i", Value: fmt.Sprint(i)}}
		for j := range 31 {
			labels = append(labels, pipeline.LabelPair{Name: fmt.Sprintf("l%02d", j), Value: "v"})
		}
		series = append(series, pipeline.SeriesRecord{Labels: labels, SampleCount: 1, HasNonStale: true})
	}
	batch := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now, Series: series}
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), batch, ws.Recorder()); err != nil {
		t.Fatalf("record: %v", err)
	}
	snap := ws.Catalogue.Summary(now)
	if snap.CapturedSeries != 48 || !snap.CapReached || snap.CapReason != "label_pair_limit" {
		t.Fatalf("summary = captured %d cap_reached %v reason %q, want 48 true label_pair_limit", snap.CapturedSeries, snap.CapReached, snap.CapReason)
	}
}

type countingForwarder struct{ calls int }

func (f *countingForwarder) Forward(_ context.Context, eval *pipeline.EvaluatedBatch) (pipeline.ForwardResult, error) {
	f.calls++
	eval.ReleaseVerdicts()
	return pipeline.ForwardResult{Accepted: true, StatusCode: http.StatusNoContent}, nil
}

// TestWorkspaceFullForwardVerdictPoolReturns429 drives a real enforce-mode
// batch through the workspace evaluator: with the single ForwardVerdictPool
// full, Stage 3 fails closed with a retryable 429 and nothing reaches Stage 4
// or the catalogue; with headroom the same batch is forwarded (#117-B).
func TestWorkspaceFullForwardVerdictPoolReturns429(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	const poolBytes = 1 << 20
	pool := limit.NewBytePool(poolBytes)
	ws := New(Options{Config: config.Defaults(), Now: func() time.Time { return now }, ForwardVerdictPool: pool})
	defer ws.Close()
	if _, _, _, err := ws.SetRules(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{{
			ID: "drop-pod", Kind: rules.KindDropMetricLabel, Enabled: true,
			Metric: "verdict_total", MatchType: rules.MatchExact, Label: "pod",
		}},
	}, now); err != nil {
		t.Fatalf("SetRules: %v", err)
	}
	ws.SetEnforceForwarding(true)

	makeBatch := func() *pipeline.Batch {
		return &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now, Series: []pipeline.SeriesRecord{{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "verdict_total"}, {Name: "pod", Value: "a"}},
			SampleCount: 1,
			HasNonStale: true,
		}}}
	}

	if err := pool.TryAcquire(poolBytes); err != nil {
		t.Fatalf("fill pool: %v", err)
	}
	fwd := &countingForwarder{}
	p := &pipeline.Pipeline{Forwarder: fwd}
	res, err := p.ProcessBatch(context.Background(), makeBatch(), true, ws.Evaluator(), ws.Recorder())
	if err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	if res.Forward.Accepted || !res.Forward.Retryable || res.Forward.StatusCode != http.StatusTooManyRequests || res.Forward.Outcome != "saturated" {
		t.Fatalf("full pool result = %+v, want retryable 429 saturated", res.Forward)
	}
	if fwd.calls != 0 {
		t.Fatalf("forwarder called %d times with a full verdict pool, want 0", fwd.calls)
	}
	if got := ws.Catalogue.Summary(now).CapturedSeries; got != 0 {
		t.Fatalf("captured %d series after a 429, want 0", got)
	}
	if got := pool.GlobalUsed(); got != poolBytes {
		t.Fatalf("pool used = %d after the 429, want %d (no leak)", got, poolBytes)
	}

	pool.Release(poolBytes)
	res, err = p.ProcessBatch(context.Background(), makeBatch(), true, ws.Evaluator(), ws.Recorder())
	if err != nil {
		t.Fatalf("ProcessBatch with headroom: %v", err)
	}
	if !res.Forward.Accepted || fwd.calls != 1 {
		t.Fatalf("with headroom: result = %+v calls = %d, want accepted and 1 call", res.Forward, fwd.calls)
	}
	if got := pool.GlobalUsed(); got != 0 {
		t.Fatalf("pool used = %d after forwarding, want 0", got)
	}
}

func TestSetRulesIfMatch(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	ws := New(Options{Config: config.Defaults(), Now: func() time.Time { return now }})
	defer ws.Close()

	rs1 := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules:         []rules.Rule{{Kind: rules.KindDropMetric, Enabled: true, Metric: "m1", MatchType: rules.MatchExact}},
	}
	rs2 := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules:         []rules.Rule{{Kind: rules.KindDropMetric, Enabled: true, Metric: "m2", MatchType: rules.MatchExact}},
	}

	// Empty expectedRevs -> ErrRulesPreconditionFailed.
	if _, _, _, err := ws.SetRulesIfMatch(rs1, nil, now); !errors.Is(err, ErrRulesPreconditionFailed) {
		t.Fatalf("empty expectedRevs err = %v, want ErrRulesPreconditionFailed", err)
	}
	// Wrong revision -> ErrRulesPreconditionFailed.
	if _, _, _, err := ws.SetRulesIfMatch(rs1, []uint64{1}, now); !errors.Is(err, ErrRulesPreconditionFailed) {
		t.Fatalf("stale expectedRevs err = %v, want ErrRulesPreconditionFailed", err)
	}
	// Matching revision 0 -> succeeds and bumps to 1.
	_, rev, _, err := ws.SetRulesIfMatch(rs1, []uint64{0}, now)
	if err != nil || rev != 1 {
		t.Fatalf("SetRulesIfMatch(0) = (rev=%d, err=%v), want (1, nil)", rev, err)
	}
	// Stale revision 0 -> ErrRulesPreconditionFailed and rs1 remains intact.
	if _, _, _, err := ws.SetRulesIfMatch(rs2, []uint64{0}, now); !errors.Is(err, ErrRulesPreconditionFailed) {
		t.Fatalf("stale SetRulesIfMatch(0) err = %v, want ErrRulesPreconditionFailed", err)
	}
	gotRS, gotRev := ws.Rules()
	if gotRev != 1 || len(gotRS.Rules) != 1 || gotRS.Rules[0].Metric != "m1" {
		t.Fatalf("Rules after stale SetRulesIfMatch = (%+v, rev=%d), want m1 at rev 1", gotRS, gotRev)
	}

	// Concurrent race at revision 1: exactly one goroutine succeeds.
	const workers = 16
	start := make(chan struct{})
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			<-start
			_, _, _, e := ws.SetRulesIfMatch(rs2, []uint64{1}, now)
			errs <- e
		}()
	}
	close(start)

	var okCount, failCount int
	for i := 0; i < workers; i++ {
		e := <-errs
		switch {
		case e == nil:
			okCount++
		case errors.Is(e, ErrRulesPreconditionFailed):
			failCount++
		default:
			t.Fatalf("unexpected concurrent error: %v", e)
		}
	}
	if okCount != 1 || failCount != workers-1 {
		t.Fatalf("concurrent SetRulesIfMatch: ok=%d fail=%d, want 1 and %d", okCount, failCount, workers-1)
	}
}

func TestWorkspaceAuthTokenReloadBehaviourAndConcurrency(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "auth-token")
	tok1 := "workspace-reload-tok-1-0123456789abc"
	tok2 := "workspace-reload-tok-2-fedcba9876543"
	if err := os.WriteFile(tokFile, []byte(tok1+"\n"), 0o600); err != nil {
		t.Fatalf("write tok1: %v", err)
	}

	cfg, err := config.Parse([]string{"-auth-token-file", tokFile}, func(string) string { return "" })
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}

	var logMu sync.Mutex
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lockedBuf{mu: &logMu, buf: &logBuf}, &slog.HandlerOptions{Level: slog.LevelDebug}))

	ws := New(Options{
		Config: cfg,
		Logger: logger,
	})
	defer ws.Close()

	// Login cookie issued under tok1 works.
	_, cookie1, err := ws.Login(tok1)
	if err != nil {
		t.Fatalf("Login(tok1): %v", err)
	}

	// Unchanged reload is a silent no-op and preserves cookies.
	if err := ws.ReloadAuthToken(); err != nil {
		t.Fatalf("ReloadAuthToken(unchanged): %v", err)
	}
	if logBuf.Len() != 0 {
		t.Errorf("unchanged reload logged unexpectedly: %s", logBuf.String())
	}
	cookieReq := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
	cookieReq.AddCookie(cookie1)
	if _, ok := ws.AuthenticateRequest(cookieReq); !ok {
		t.Fatal("cookie1 rejected after unchanged reload")
	}

	// Invalid reload keeps tok1 and cookie1 working, logs warning naming -auth-token-file, never logs tokens.
	badTok := "too-short-secret-value"
	if err := os.WriteFile(tokFile, []byte(badTok), 0o600); err != nil {
		t.Fatalf("write bad token: %v", err)
	}
	if err := ws.ReloadAuthToken(); err == nil {
		t.Fatal("ReloadAuthToken(short) succeeded, want error")
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "-auth-token-file") || !strings.Contains(logs, `"reason":"too_short"`) {
		t.Errorf("invalid reload logs = %q, want -auth-token-file and too_short", logs)
	}
	if strings.Contains(logs, tok1) || strings.Contains(logs, badTok) {
		t.Errorf("invalid reload logs leaked token material: %q", logs)
	}
	if _, ok := ws.AuthenticateRequest(cookieReq); !ok {
		t.Fatal("cookie1 rejected after failed reload")
	}

	// Valid rotation swaps digest atomically, revokes cookie1, logs info once without token bytes.
	logBuf.Reset()
	if err := os.WriteFile(tokFile, []byte(tok2+"\r\n"), 0o600); err != nil {
		t.Fatalf("write tok2: %v", err)
	}
	if err := ws.ReloadAuthToken(); err != nil {
		t.Fatalf("ReloadAuthToken(tok2): %v", err)
	}
	if _, ok := ws.AuthenticateRequest(cookieReq); ok {
		t.Error("cookie1 accepted after token rotation, want revoked")
	}
	oldReq := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
	oldReq.Header.Set("Authorization", "Bearer "+tok1)
	if _, ok := ws.AuthenticateRequest(oldReq); ok {
		t.Error("tok1 accepted after rotation")
	}
	newReq := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
	newReq.Header.Set("Authorization", "Bearer "+tok2)
	if _, ok := ws.AuthenticateRequest(newReq); !ok {
		t.Error("tok2 rejected after rotation")
	}
	logs = logBuf.String()
	if !strings.Contains(logs, "reloaded auth token from -auth-token-file") {
		t.Errorf("rotation logs = %q, want reload info message", logs)
	}
	if strings.Contains(logs, tok1) || strings.Contains(logs, tok2) {
		t.Errorf("rotation logs leaked token material: %q", logs)
	}

	// Concurrent reads, logins, ingest auth, and reloads under -race.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					r := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
					r.Header.Set("Authorization", "Bearer "+tok2)
					_, _ = ws.AuthenticateRequest(r)
					wr := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
					wr.SetBasicAuth("alloy", tok1)
					_, _ = ws.ResolveIngest(wr)
					_, _, _ = ws.Login(tok2)
				}
			}
		}()
	}
	for i := range 8 {
		next := tok1
		if i%2 == 0 {
			next = tok2
		}
		tmp := filepath.Join(dir, "auth-token.tmp")
		if err := os.WriteFile(tmp, []byte(next+"\n"), 0o600); err != nil {
			t.Fatalf("write tmp: %v", err)
		}
		if err := os.Rename(tmp, tokFile); err != nil {
			t.Fatalf("rename tmp: %v", err)
		}
		if err := ws.ReloadAuthToken(); err != nil {
			t.Fatalf("concurrent ReloadAuthToken: %v", err)
		}
	}
	close(stop)
	wg.Wait()

	// Static token workspace ignores ReloadAuthToken.
	staticCfg, err := config.Parse([]string{"-auth-token", tok1}, func(string) string { return "" })
	if err != nil {
		t.Fatalf("config.Parse(static): %v", err)
	}
	staticWS := New(Options{Config: staticCfg})
	defer staticWS.Close()
	if err := staticWS.ReloadAuthToken(); err != nil {
		t.Fatalf("static ReloadAuthToken error = %v, want nil", err)
	}
	if _, ok := staticWS.AuthenticateRequest(oldReq); !ok {
		t.Error("static token rejected unexpectedly")
	}
}

type lockedBuf struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
