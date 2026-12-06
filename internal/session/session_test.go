// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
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

var uuidv4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestStoreDefaultSessionAndIngestResolver(t *testing.T) {
	baseTime := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store := NewStore(StoreOptions{
		Config: config.Defaults(),
		Now:    func() time.Time { return baseTime },
	})
	defer store.Close()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("expected default session to exist when auth is disabled")
	}
	if !uuidv4Re.MatchString(sess.UID) {
		t.Errorf("session UID %q is not a valid RFC 9562 UUIDv4", sess.UID)
	}
	if sess.ID != config.DefaultSessionID {
		t.Errorf("session ID = %q, want %q", sess.ID, config.DefaultSessionID)
	}
	if sess.ExpiresAt != nil {
		t.Errorf("loopback default session ExpiresAt = %v, want nil", sess.ExpiresAt)
	}
	if got := sess.IncludedDPM(); got != config.DefaultIncludedDPM {
		t.Errorf("IncludedDPM() = %v, want %v", got, config.DefaultIncludedDPM)
	}

	rs, rev := sess.Rules()
	if rs.SchemaVersion != rules.SchemaVersion || rs.Rules == nil || len(rs.Rules) != 0 || rev != 0 {
		t.Fatalf("initial Rules() = (%+v, %d), want schema_version=1 non-nil empty rules rev=0", rs, rev)
	}

	// ResolveIngest routes to default session's Catalogue.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
	target, err := store.ResolveIngest(req)
	if err != nil {
		t.Fatalf("ResolveIngest error = %v", err)
	}
	if target.SessionID != config.DefaultSessionID {
		t.Errorf("ResolveIngest SessionID = %q, want %q", target.SessionID, config.DefaultSessionID)
	}

	batch := &pipeline.Batch{
		SessionID:  target.SessionID,
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: baseTime,
		Series: []pipeline.SeriesRecord{
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "demo_requests_total"},
					{Name: "env", Value: "staging"},
				},
				SampleCount: 2,
				HasNonStale: true,
			},
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "demo_debug_total"},
					{Name: "env", Value: "staging"},
				},
				SampleCount: 2,
				HasNonStale: true,
			},
		},
	}
	pipe := &pipeline.Pipeline{}
	if _, err := pipe.ProcessWithRecorder(context.Background(), batch, target.Recorder); err != nil {
		t.Fatalf("ProcessWithRecorder error = %v", err)
	}
	if got := sess.Catalogue.Summary(baseTime).CapturedSeries; got != 2 {
		t.Fatalf("CapturedSeries = %d, want 2", got)
	}

	// IncludedDPM bounds validation.
	for _, bad := range []float64{0, -1, 0.009, 1000.01, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if err := sess.SetIncludedDPM(bad); err == nil {
			t.Errorf("SetIncludedDPM(%v) succeeded, want error", bad)
		}
	}
	if err := sess.SetIncludedDPM(2.5); err != nil {
		t.Fatalf("SetIncludedDPM(2.5) error = %v", err)
	}
	if got := sess.IncludedDPM(); got != 2.5 {
		t.Errorf("IncludedDPM() = %v, want 2.5", got)
	}

	// Dry-run validation does not mutate rules or revision.
	candidate := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetric, Enabled: true, Metric: "demo_debug_total", MatchType: rules.MatchExact},
		},
	}
	fieldErrs, dryPred := sess.ValidateRules(candidate, baseTime)
	if len(fieldErrs) != 0 || dryPred == nil {
		t.Fatalf("ValidateRules valid candidate = (%v, %v), want no errors and prediction", fieldErrs, dryPred)
	}
	if dryPred.BeforeSeries != 2 || dryPred.DroppedSeries != 1 || dryPred.AfterSeries != 1 {
		t.Errorf("dry-run prediction = %+v, want before=2 dropped=1 after=1", dryPred)
	}
	_, revAfterDry := sess.Rules()
	if revAfterDry != 0 {
		t.Errorf("RulesRevision mutated by dry-run ValidateRules: got %d, want 0", revAfterDry)
	}

	// SetRules auto-generates UUIDv4 IDs, increments revision, and computes fresh prediction.
	stored, newRev, pred, err := sess.SetRules(candidate, baseTime)
	if err != nil {
		t.Fatalf("SetRules error = %v", err)
	}
	if newRev != 1 {
		t.Errorf("newRev = %d, want 1", newRev)
	}
	if len(stored.Rules) != 1 || !uuidv4Re.MatchString(stored.Rules[0].ID) {
		t.Errorf("stored rule ID not generated as UUIDv4: %+v", stored.Rules)
	}
	if pred.RulesRevision != 1 || pred.DroppedSeries != 1 || pred.AfterSeries != 1 {
		t.Errorf("SetRules prediction = %+v, want rev=1 dropped=1 after=1", pred)
	}

	// Purge clears catalogue while keeping session and rules intact.
	sess.Purge()
	if got := sess.Catalogue.Summary(baseTime).CapturedSeries; got != 0 {
		t.Errorf("CapturedSeries after Purge = %d, want 0", got)
	}
	afterPurgeRules, afterPurgeRev := sess.Rules()
	if len(afterPurgeRules.Rules) != 1 || afterPurgeRev != 1 {
		t.Errorf("Purge altered rules: len=%d rev=%d, want 1/1", len(afterPurgeRules.Rules), afterPurgeRev)
	}

	// Close is idempotent and returns reserved budget floors to GlobalBudget.
	store.Close()
	store.Close()
	stats := store.BudgetStats()
	if stats.SeriesReserved != 0 || stats.SeriesUsed != 0 || stats.StringBytesReserved != 0 {
		t.Errorf("BudgetStats after Close not zeroed: %+v", stats)
	}
}

func TestStoreSweepTickerEvictsExpiredSeries(t *testing.T) {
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

	store := NewStore(StoreOptions{
		Config:        cfg,
		SweepInterval: 15 * time.Millisecond,
		Now:           nowFn,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer store.Close()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}

	batch := &pipeline.Batch{
		SessionID:  sess.ID,
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: nowFn(),
		Series: []pipeline.SeriesRecord{
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "demo_expiring_total"},
				},
				SampleCount: 1,
				HasNonStale: true,
			},
		},
	}
	pipe := &pipeline.Pipeline{}
	if _, err := pipe.ProcessWithRecorder(context.Background(), batch, sess.Catalogue); err != nil {
		t.Fatalf("Record error = %v", err)
	}
	if got := sess.Catalogue.Summary(nowFn()).CapturedSeries; got != 1 {
		t.Fatalf("CapturedSeries before sweep = %d, want 1", got)
	}

	store.Start(ctx)
	store.Start(ctx) // idempotent

	clockMu.Lock()
	now = now.Add(2 * time.Minute)
	clockMu.Unlock()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sess.Catalogue.Summary(nowFn()).CapturedSeries == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := sess.Catalogue.Summary(nowFn()).CapturedSeries; got != 0 {
		t.Fatalf("CapturedSeries after sweep ticker = %d, want 0", got)
	}

	cancel()
	store.Close()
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
			req := httptest.NewRequest(method, "/api/v1/sessions/default/summary", nil)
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
			req := httptest.NewRequest(method, "/api/v1/sessions/default/rules", nil)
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
			reqBadCSRF := httptest.NewRequest(method, "/api/v1/sessions/default/rules", nil)
			reqBadCSRF.Header.Set("X-Cardiscope-CSRF", "true")
			recBadCSRF := httptest.NewRecorder()
			h.ServeHTTP(recBadCSRF, reqBadCSRF)
			if recBadCSRF.Code != http.StatusForbidden {
				t.Errorf("%s wrong CSRF header: status = %d, want 403", method, recBadCSRF.Code)
			}

			// Empty Bearer -> 403
			reqEmptyBearer := httptest.NewRequest(method, "/api/v1/sessions/default/rules", nil)
			reqEmptyBearer.Header.Set("Authorization", "Bearer   ")
			recEmptyBearer := httptest.NewRecorder()
			h.ServeHTTP(recEmptyBearer, reqEmptyBearer)
			if recEmptyBearer.Code != http.StatusForbidden {
				t.Errorf("%s empty Bearer: status = %d, want 403", method, recEmptyBearer.Code)
			}

			// Valid X-Cardiscope-CSRF: 1 -> 200
			reqCSRF := httptest.NewRequest(method, "/api/v1/sessions/default/rules", nil)
			reqCSRF.Header.Set("X-Cardiscope-CSRF", "1")
			recCSRF := httptest.NewRecorder()
			h.ServeHTTP(recCSRF, reqCSRF)
			if recCSRF.Code != http.StatusOK {
				t.Errorf("%s with X-Cardiscope-CSRF: 1: status = %d, want 200", method, recCSRF.Code)
			}

			// Valid Bearer -> 200
			reqBearer := httptest.NewRequest(method, "/api/v1/sessions/default/rules", nil)
			reqBearer.Header.Set("Authorization", "Bearer synthetic-capability-token")
			recBearer := httptest.NewRecorder()
			h.ServeHTTP(recBearer, reqBearer)
			if recBearer.Code != http.StatusOK {
				t.Errorf("%s with Bearer token: status = %d, want 200", method, recBearer.Code)
			}
		}
	})

	t.Run("text/plain mutating route passes CSRF middleware for M6 exposition", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/ingest/exposition", strings.NewReader("demo_up 1\n"))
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
			req := httptest.NewRequest(method, "/api/v1/sessions/default/summary", nil)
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

func TestStoreConcurrentOperationsRaceFree(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store := NewStore(StoreOptions{
		Config:        config.Defaults(),
		SweepInterval: 10 * time.Millisecond,
		Now:           func() time.Time { return now },
	})
	ctx, cancel := context.WithCancel(context.Background())
	store.Start(ctx)
	defer func() {
		cancel()
		store.Close()
	}()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}

	var wg sync.WaitGroup
	wg.Add(4)

	go func() {
		defer wg.Done()
		pipe := &pipeline.Pipeline{}
		for i := range 40 {
			batch := &pipeline.Batch{
				SessionID:  sess.ID,
				Protocol:   pipeline.ProtocolPRW2,
				ReceivedAt: now,
				Series: []pipeline.SeriesRecord{{
					Labels: []pipeline.LabelPair{
						{Name: "__name__", Value: "demo_concurrent_total"},
						{Name: "slot", Value: string(rune('a' + (i % 10)))},
					},
					SampleCount: 1,
					HasNonStale: true,
				}},
			}
			_, _ = pipe.ProcessWithRecorder(context.Background(), batch, sess.Catalogue)
		}
	}()

	go func() {
		defer wg.Done()
		for range 20 {
			_, _, _, _ = sess.SetRules(rules.RuleSet{
				SchemaVersion: rules.SchemaVersion,
				Rules: []rules.Rule{{
					Kind:      rules.KindDropMetricLabel,
					Enabled:   true,
					Metric:    "demo_concurrent_total",
					MatchType: rules.MatchExact,
					Label:     "slot",
				}},
			}, now)
			_ = sess.SetIncludedDPM(2.0)
		}
	}()

	go func() {
		defer wg.Done()
		for range 30 {
			_ = sess.Predict(now)
			_, _, _ = sess.AdaptiveMetrics(now)
			_, _ = sess.Rules()
		}
	}()

	go func() {
		defer wg.Done()
		for range 10 {
			sess.Purge()
			store.Sweep(now)
		}
	}()

	wg.Wait()
}

func TestSessionAdaptiveMetricsCacheAndDPMRecompute(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store := NewStore(StoreOptions{
		Config: config.Defaults(),
		Now:    func() time.Time { return t0 },
	})
	defer store.Close()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}

	pipe := &pipeline.Pipeline{}
	ingestAt := func(at time.Time) {
		batch := &pipeline.Batch{
			SessionID:  sess.ID,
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

	// Purge invalidates AM cache.
	sess.Purge()
	amAfterPurge, _, projAfterPurge := sess.AdaptiveMetrics(t1)
	if len(amAfterPurge) != 0 || projAfterPurge.ProjectedSeries != 0 || projAfterPurge.ProjectedDPM != nil {
		t.Fatalf("expected empty AM cache after Purge, got rules=%+v proj=%+v", amAfterPurge, projAfterPurge)
	}
}

func TestSessionAdaptiveMetricsRecomputesOnMetadataBackfill(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store := NewStore(StoreOptions{
		Config: config.Defaults(),
		Now:    func() time.Time { return t0 },
	})
	defer store.Close()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}

	pipe := &pipeline.Pipeline{}
	// 1. Ingest untyped series (MetricTypeUnknown) with two pods.
	b1 := &pipeline.Batch{
		SessionID:  sess.ID,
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
		SessionID:  sess.ID,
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

func testAdminToken() string {
	return strings.Repeat("k", config.MinAdminTokenBytes)
}

func newAuthTestStore(t *testing.T, nowFn func() time.Time, mutate func(*config.Config)) *Store {
	t.Helper()
	cfg := config.Defaults()
	cfg.AdminToken = testAdminToken()
	cfg.ResolvedAdminToken = cfg.AdminToken
	if mutate != nil {
		mutate(&cfg)
	}
	s := NewStore(StoreOptions{
		Config: cfg,
		Now:    nowFn,
	})
	t.Cleanup(s.Close)
	return s
}

func TestMultiSessionCRUDTTLExpiryAndFloorRelease(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	// Auth-enabled store starts with zero sessions (no default session).
	store := newAuthTestStore(t, nowFn, func(cfg *config.Config) {
		cfg.MaxSessions = 2
		cfg.DefaultSessionTTL = 2 * time.Hour
	})
	if store.ActiveSessions() != 0 || len(store.List()) != 0 {
		t.Fatalf("auth-enabled store should start empty, got active=%d list=%d", store.ActiveSessions(), len(store.List()))
	}
	if _, ok := store.Get(config.DefaultSessionID); ok {
		t.Fatal("default session must not exist when auth is enabled")
	}

	// Validation errors: invalid IDs, reserved "default", out-of-range TTL, invalid included_dpm.
	badIDs := []string{"", "Default", "TEAM-A", "-leading", "_leading", "has space", "has/slash", "default", strings.Repeat("a", 64)}
	for _, id := range badIDs {
		_, err := store.Create(CreateSessionParams{ID: id})
		var valErr *ValidationError
		if !errors.As(err, &valErr) {
			t.Errorf("Create(id=%q) err = %v, want *ValidationError", id, err)
		}
	}
	for _, ttl := range []time.Duration{14 * time.Minute, 25 * time.Hour} {
		ttlCopy := ttl
		_, err := store.Create(CreateSessionParams{ID: "valid-id", TTL: &ttlCopy})
		var valErr *ValidationError
		if !errors.As(err, &valErr) {
			t.Errorf("Create(ttl=%v) err = %v, want *ValidationError", ttl, err)
		}
	}
	badDPM := 0.001
	if _, err := store.Create(CreateSessionParams{ID: "valid-id", IncludedDPM: &badDPM}); err == nil {
		t.Error("Create(bad included_dpm) succeeded, want error")
	}

	// Create two sessions up to MaxSessions=2.
	ttl1 := time.Hour
	dpm1 := 2.5
	c1, err := store.Create(CreateSessionParams{ID: "team-alpha", TTL: &ttl1, IncludedDPM: &dpm1})
	if err != nil {
		t.Fatalf("Create(team-alpha) error = %v", err)
	}
	if c1.IngestToken == "" || c1.SessionToken == "" || c1.IngestToken == c1.SessionToken {
		t.Fatalf("expected distinct non-empty ingest and session tokens")
	}
	if c1.Session.ExpiresAt == nil || !c1.Session.ExpiresAt.Equal(now.Add(time.Hour)) {
		t.Fatalf("ExpiresAt = %v, want %v", c1.Session.ExpiresAt, now.Add(time.Hour))
	}
	if c1.Session.IncludedDPM() != 2.5 {
		t.Errorf("IncludedDPM = %v, want 2.5", c1.Session.IncludedDPM())
	}

	// Duplicate ID -> ErrSessionExists.
	if _, err := store.Create(CreateSessionParams{ID: "team-alpha"}); !errors.Is(err, ErrSessionExists) {
		t.Errorf("duplicate Create error = %v, want ErrSessionExists", err)
	}

	c2, err := store.Create(CreateSessionParams{ID: "team-beta"})
	if err != nil {
		t.Fatalf("Create(team-beta) error = %v", err)
	}
	if c2.Session.ExpiresAt == nil || !c2.Session.ExpiresAt.Equal(now.Add(2*time.Hour)) {
		t.Fatalf("default TTL ExpiresAt = %v, want %v", c2.Session.ExpiresAt, now.Add(2*time.Hour))
	}

	// Third session exceeds MaxSessions=2 -> ErrSessionLimitExceeded.
	if _, err := store.Create(CreateSessionParams{ID: "team-gamma"}); !errors.Is(err, ErrSessionLimitExceeded) {
		t.Errorf("over-cap Create error = %v, want ErrSessionLimitExceeded", err)
	}

	// Dynamic floors are reserved in GlobalBudget.
	statsOpen := store.BudgetStats()
	if statsOpen.SeriesReserved == 0 || statsOpen.StringBytesReserved == 0 {
		t.Fatalf("expected positive floor reservations, got %+v", statsOpen)
	}
	if store.ActiveSessions() != 2 {
		t.Errorf("ActiveSessions = %d, want 2", store.ActiveSessions())
	}

	// Delete team-beta -> returns its reserved floors and deletes session.
	if err := store.Delete("team-beta"); err != nil {
		t.Fatalf("Delete(team-beta) error = %v", err)
	}
	if err := store.Delete("team-beta"); !errors.Is(err, ErrSessionNotFound) {
		t.Errorf("second Delete(team-beta) error = %v, want ErrSessionNotFound", err)
	}
	if store.ActiveSessions() != 1 {
		t.Errorf("ActiveSessions after delete = %d, want 1", store.ActiveSessions())
	}

	// Advance clock past team-alpha's fixed 1h TTL -> immediate expiry before sweep,
	// and Sweep releases remaining floors to 0.
	now = now.Add(time.Hour)
	if _, ok := store.Get("team-alpha"); ok {
		t.Error("expired team-alpha still returned by Get")
	}
	store.Sweep(now)
	statsAfter := store.BudgetStats()
	if statsAfter.SeriesReserved != 0 || statsAfter.SeriesUsed != 0 || statsAfter.StringBytesReserved != 0 {
		t.Errorf("BudgetStats after expiry not zeroed: %+v", statsAfter)
	}
	if store.ActiveSessions() != 0 {
		t.Errorf("ActiveSessions after expiry = %d, want 0", store.ActiveSessions())
	}

	// Loopback default session cannot be deleted (ErrCannotDeleteDefault),
	// and named sessions created in loopback mode mint IngestToken but omit SessionToken.
	loopStore := NewStore(StoreOptions{Config: config.Defaults(), Now: nowFn})
	defer loopStore.Close()
	if err := loopStore.Delete(config.DefaultSessionID); !errors.Is(err, ErrCannotDeleteDefault) {
		t.Errorf("Delete(default) in loopback error = %v, want ErrCannotDeleteDefault", err)
	}
	loopNamed, err := loopStore.Create(CreateSessionParams{ID: "local-team"})
	if err != nil {
		t.Fatalf("Create(local-team) in loopback error = %v", err)
	}
	if loopNamed.IngestToken == "" || loopNamed.SessionToken != "" {
		t.Errorf("loopback named tokens: ingest=%q session=%q, want non-empty/empty", loopNamed.IngestToken, loopNamed.SessionToken)
	}
}

func TestThreeScopeAuthCookieRevocationAndSlugReuse(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	store := newAuthTestStore(t, nowFn, func(cfg *config.Config) {
		cfg.CookieSecure = true
	})

	ttl2h := 2 * time.Hour
	ttl12h := 12 * time.Hour
	alpha, err := store.Create(CreateSessionParams{ID: "team-alpha", TTL: &ttl2h})
	if err != nil {
		t.Fatalf("Create alpha: %v", err)
	}
	beta, err := store.Create(CreateSessionParams{ID: "team-beta", TTL: &ttl12h})
	if err != nil {
		t.Fatalf("Create beta: %v", err)
	}

	// 1. Login rejects ingest_token and invalid token.
	if _, _, err := store.Login(alpha.IngestToken); !errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("Login(ingest_token) error = %v, want ErrInvalidCredentials", err)
	}
	if _, _, err := store.Login("wrong-token"); !errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("Login(wrong) error = %v, want ErrInvalidCredentials", err)
	}

	// 2. Admin login cookie attributes: HttpOnly, SameSite=Strict, Secure (per -cookie-secure), 8h TTL.
	adminP, adminCookie, err := store.Login(testAdminToken())
	if err != nil {
		t.Fatalf("Login(admin) error = %v", err)
	}
	if adminP.Scope != ScopeAdmin || adminCookie.Name != CookieName || !adminCookie.HttpOnly ||
		adminCookie.SameSite != http.SameSiteStrictMode || !adminCookie.Secure || adminCookie.Path != "/" {
		t.Fatalf("unexpected admin login result: principal=%+v cookie=%+v", adminP, adminCookie)
	}
	if !adminCookie.Expires.Equal(now.Add(config.AdminCookieTTL)) {
		t.Errorf("admin cookie Expires = %v, want %v", adminCookie.Expires, now.Add(config.AdminCookieTTL))
	}

	// 3. Session Access cookie TTL = min(8h, session.ExpiresAt - now).
	alphaP, alphaCookie, err := store.Login(alpha.SessionToken)
	if err != nil {
		t.Fatalf("Login(alpha session_token) error = %v", err)
	}
	if alphaP.Scope != ScopeSession || alphaP.SessionID != "team-alpha" || alphaP.SessionUID != alpha.Session.UID {
		t.Fatalf("unexpected alpha principal: %+v", alphaP)
	}
	if !alphaCookie.Expires.Equal(now.Add(2 * time.Hour)) {
		t.Errorf("2h session cookie Expires = %v, want +2h", alphaCookie.Expires)
	}

	_, betaCookie, err := store.Login(beta.SessionToken)
	if err != nil {
		t.Fatalf("Login(beta session_token) error = %v", err)
	}
	if !betaCookie.Expires.Equal(now.Add(config.AdminCookieTTL)) {
		t.Errorf("12h session cookie Expires = %v, want capped at +8h", betaCookie.Expires)
	}

	// 4. IsUIAuthenticated accepts Admin and Session Access cookies/Bearers, rejects Ingest and Basic.
	reqAlphaCookie := httptest.NewRequest(http.MethodGet, "/", nil)
	reqAlphaCookie.AddCookie(alphaCookie)
	if !store.IsUIAuthenticated(reqAlphaCookie) {
		t.Error("expected alpha session cookie to authenticate UI")
	}

	reqIngestBearer := httptest.NewRequest(http.MethodGet, "/", nil)
	reqIngestBearer.Header.Set("Authorization", "Bearer "+alpha.IngestToken)
	if store.IsUIAuthenticated(reqIngestBearer) {
		t.Error("ingest_token must not authenticate UI")
	}

	// Explicit invalid Authorization header must NOT fall back to ambient valid Admin cookie.
	reqConflict := httptest.NewRequest(http.MethodGet, "/api/v1/sessions", nil)
	reqConflict.AddCookie(adminCookie)
	reqConflict.Header.Set("Authorization", "Bearer invalid-override")
	if _, ok := store.AuthenticateRequest(reqConflict); ok {
		t.Error("invalid Bearer header fell back to ambient Admin cookie")
	}

	// 5. Deleting team-alpha and recreating same slug immediately revokes old sessionUID-bound cookie.
	if err := store.Delete("team-alpha"); err != nil {
		t.Fatalf("Delete(team-alpha) error = %v", err)
	}
	if _, ok := store.AuthenticateRequest(reqAlphaCookie); ok {
		t.Error("alpha cookie remained valid after session delete")
	}
	recreated, err := store.Create(CreateSessionParams{ID: "team-alpha", TTL: &ttl2h})
	if err != nil {
		t.Fatalf("recreate team-alpha: %v", err)
	}
	if recreated.Session.UID == alpha.Session.UID {
		t.Fatal("recreated session reused previous UID")
	}
	if _, ok := store.AuthenticateRequest(reqAlphaCookie); ok {
		t.Error("old alpha cookie accepted after slug recreation")
	}

	// 6. Session expiry revokes cookie immediately before background sweep.
	_, recCookie, err := store.Login(recreated.SessionToken)
	if err != nil {
		t.Fatalf("Login(recreated): %v", err)
	}
	reqRec := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqRec.AddCookie(recCookie)
	if _, ok := store.AuthenticateRequest(reqRec); !ok {
		t.Fatal("fresh recreated cookie should authenticate")
	}
	now = now.Add(2 * time.Hour)
	if _, ok := store.AuthenticateRequest(reqRec); ok {
		t.Error("expired session cookie still authenticated")
	}

	// 7. Logout deletes cookie and emits Max-Age=0 clearing Set-Cookie header.
	reqLogout := httptest.NewRequest(http.MethodPost, "/api/v1/auth/logout", nil)
	reqLogout.AddCookie(adminCookie)
	cleared := store.Logout(reqLogout)
	if !strings.Contains(cleared.String(), "Max-Age=0") || !cleared.HttpOnly || !cleared.Secure {
		t.Errorf("cleared cookie header = %q, want Max-Age=0, HttpOnly, Secure", cleared.String())
	}
	reqAfterLogout := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	reqAfterLogout.AddCookie(adminCookie)
	if _, ok := store.AuthenticateRequest(reqAfterLogout); ok {
		t.Error("admin cookie remained valid after logout")
	}
}

func TestCookieStoreReservedAdminSlots(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	store := newAuthTestStore(t, func() time.Time { return now }, nil)

	team, err := store.Create(CreateSessionParams{ID: "team-churn"})
	if err != nil {
		t.Fatalf("Create team-churn: %v", err)
	}

	// Log in 64 Admins first.
	adminCookies := make([]*http.Cookie, 0, config.ReservedAdminCookies)
	for i := range config.ReservedAdminCookies {
		_, c, err := store.Login(testAdminToken())
		if err != nil {
			t.Fatalf("admin login %d: %v", i, err)
		}
		adminCookies = append(adminCookies, c)
	}

	// Flood with 1,100 Session Access logins (> MaxAuthCookies=1024).
	const totalSessionLogins = config.MaxAuthCookies + 76
	sessCookies := make([]*http.Cookie, 0, totalSessionLogins)
	for i := range totalSessionLogins {
		_, c, err := store.Login(team.SessionToken)
		if err != nil {
			t.Fatalf("session login %d: %v", i, err)
		}
		sessCookies = append(sessCookies, c)
	}

	// All 64 Admin cookies MUST survive team login churn.
	for i, c := range adminCookies {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
		req.AddCookie(c)
		p, ok := store.AuthenticateRequest(req)
		if !ok || p.Scope != ScopeAdmin {
			t.Fatalf("reserved admin cookie %d evicted by session churn", i)
		}
	}

	// Earliest Session Access cookies were evicted, latest 960 remain valid.
	maxSessionSlots := config.MaxAuthCookies - config.ReservedAdminCookies
	evictedCount := totalSessionLogins - maxSessionSlots
	for i := range evictedCount {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
		req.AddCookie(sessCookies[i])
		if _, ok := store.AuthenticateRequest(req); ok {
			t.Fatalf("expected oldest session cookie %d to be evicted", i)
		}
	}
	for i := evictedCount; i < totalSessionLogins; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
		req.AddCookie(sessCookies[i])
		p, ok := store.AuthenticateRequest(req)
		if !ok || p.Scope != ScopeSession {
			t.Fatalf("expected recent session cookie %d to remain valid", i)
		}
	}
}

func TestResolveIngestBasicAuthAndDecoupledRateLimiters(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	store := newAuthTestStore(t, nowFn, nil)

	alpha, err := store.Create(CreateSessionParams{ID: "team-alpha"})
	if err != nil {
		t.Fatalf("Create alpha: %v", err)
	}
	beta, err := store.Create(CreateSessionParams{ID: "team-beta"})
	if err != nil {
		t.Fatalf("Create beta: %v", err)
	}

	// 1. Cross-session & wrong-scope Basic Auth credentials rejected.
	badCreds := []struct {
		name string
		user string
		pass string
	}{
		{"wrong password", "team-alpha", "wrong-secret"},
		{"cross-session ingest token", "team-alpha", beta.IngestToken},
		{"session access token on /write", "team-alpha", alpha.SessionToken},
		{"admin token on /write", "team-alpha", testAdminToken()},
		{"unknown session", "team-unknown", alpha.IngestToken},
	}
	for _, tc := range badCreds {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req.SetBasicAuth(tc.user, tc.pass)
		if _, err := store.ResolveIngest(req); !errors.Is(err, ingest.ErrUnauthorized) {
			t.Errorf("%s: ResolveIngest err = %v, want ErrUnauthorized", tc.name, err)
		}
	}

	// 2. Exhaust the write-auth-fail limiter (burst=40; 5 already consumed above -> 35 more 401s, then 429).
	for i := len(badCreds); i < config.WriteAuthFailRateBurst; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req.SetBasicAuth("team-alpha", "bad")
		if _, err := store.ResolveIngest(req); !errors.Is(err, ingest.ErrUnauthorized) {
			t.Fatalf("bad auth #%d err = %v, want ErrUnauthorized", i+1, err)
		}
	}
	req41 := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
	req41.SetBasicAuth("team-alpha", "bad")
	if _, err := store.ResolveIngest(req41); !errors.Is(err, ingest.ErrRateLimited) {
		t.Fatalf("41st failed write auth err = %v, want ErrRateLimited", err)
	}

	// Decoupled: exhausting write-auth-fail MUST NOT block valid writes or UI login!
	reqValid := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
	reqValid.SetBasicAuth("team-alpha", alpha.IngestToken)
	target, err := store.ResolveIngest(reqValid)
	if err != nil || target.SessionID != "team-alpha" {
		t.Fatalf("valid write blocked by write-auth-fail exhaustion: target=%+v err=%v", target, err)
	}
	if !store.AllowLogin() {
		t.Fatal("login limiter was coupled to write-auth-fail limiter")
	}

	// 3. Exhaust global login limiter (burst=40; 1 consumed above -> 39 more allowed, then false).
	for i := 1; i < config.LoginRateBurst; i++ {
		if !store.AllowLogin() {
			t.Fatalf("login #%d unexpectedly rate-limited", i+1)
		}
	}
	if store.AllowLogin() {
		t.Fatal("41st login burst unexpectedly allowed")
	}
	// Advancing clock by 100ms refills 2 login tokens (20 req/s).
	now = now.Add(100 * time.Millisecond)
	firstRefill := store.AllowLogin()
	secondRefill := store.AllowLogin()
	thirdRefill := store.AllowLogin()
	if !firstRefill || !secondRefill || thirdRefill {
		t.Fatalf("expected exact 2-token login refill after 100ms, got (%v, %v, %v)", firstRefill, secondRefill, thirdRefill)
	}

	// 4. Per-session rate limiter (100 req/s, burst=200): 199 remaining on alpha -> 201st returns ErrRateLimited,
	// while beta remains unaffected.
	now = now.Add(10 * time.Second) // refill alpha to full burst=200
	for i := range config.SessionRateBurst {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req.SetBasicAuth("team-alpha", alpha.IngestToken)
		if _, err := store.ResolveIngest(req); err != nil {
			t.Fatalf("alpha burst write %d err = %v", i+1, err)
		}
	}
	reqOver := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
	reqOver.SetBasicAuth("team-alpha", alpha.IngestToken)
	if _, err := store.ResolveIngest(reqOver); !errors.Is(err, ingest.ErrRateLimited) {
		t.Fatalf("alpha write 201 err = %v, want ErrRateLimited", err)
	}

	reqBeta := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
	reqBeta.SetBasicAuth("team-beta", beta.IngestToken)
	if targetBeta, err := store.ResolveIngest(reqBeta); err != nil || targetBeta.SessionID != "team-beta" {
		t.Fatalf("beta affected by alpha per-session limiter: target=%+v err=%v", targetBeta, err)
	}
}

func TestMetricsGuardAdminBearerOnly(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "metrics-ok")
	})

	// Auth disabled -> unauthenticated access allowed.
	loopStore := NewStore(StoreOptions{Config: config.Defaults(), Now: func() time.Time { return now }})
	defer loopStore.Close()
	recLoop := httptest.NewRecorder()
	loopStore.MetricsGuard(okHandler).ServeHTTP(recLoop, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recLoop.Code != http.StatusOK {
		t.Fatalf("unauthenticated /metrics when auth disabled status = %d, want 200", recLoop.Code)
	}

	// Auth enabled -> Admin Bearer ONLY.
	authStore := newAuthTestStore(t, func() time.Time { return now }, nil)
	team, err := authStore.Create(CreateSessionParams{ID: "team-a"})
	if err != nil {
		t.Fatalf("Create team-a: %v", err)
	}
	_, adminCookie, err := authStore.Login(testAdminToken())
	if err != nil {
		t.Fatalf("Login admin: %v", err)
	}

	guarded := authStore.MetricsGuard(okHandler)

	cases := []struct {
		name   string
		setup  func(*http.Request)
		status int
	}{
		{"missing auth", nil, http.StatusUnauthorized},
		{"admin login cookie rejected", func(r *http.Request) { r.AddCookie(adminCookie) }, http.StatusUnauthorized},
		{"basic auth rejected", func(r *http.Request) { r.SetBasicAuth("team-a", team.IngestToken) }, http.StatusUnauthorized},
		{"invalid bearer", func(r *http.Request) { r.Header.Set("Authorization", "Bearer bogus") }, http.StatusUnauthorized},
		{"session access bearer forbidden", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+team.SessionToken) }, http.StatusForbidden},
		{"session ingest bearer forbidden", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+team.IngestToken) }, http.StatusForbidden},
		{"admin bearer allowed", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+testAdminToken()) }, http.StatusOK},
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
	}
}

func TestCreateReplacementAfterExpiryGetsFullDynamicFloor(t *testing.T) {
	now := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	// MaxSessions=2, MaxSeriesGlobal=200, MaxSeriesPerSession=200 ->
	// dynamic floor = min(4000, 200, 200/(2*2)) = 50 per session, maxBurst = 100.
	store := newAuthTestStore(t, nowFn, func(cfg *config.Config) {
		cfg.MaxSessions = 2
		cfg.MaxSeriesPerSession = 200
		cfg.MaxSeriesGlobal = 200
	})

	ttlLong := 4 * time.Hour
	ttlShort := 15 * time.Minute
	noisy, err := store.Create(CreateSessionParams{ID: "team-noisy", TTL: &ttlLong})
	if err != nil {
		t.Fatalf("Create team-noisy: %v", err)
	}
	if _, err := store.Create(CreateSessionParams{ID: "team-expiring", TTL: &ttlShort}); err != nil {
		t.Fatalf("Create team-expiring: %v", err)
	}

	// team-noisy consumes its full floor (50) PLUS the entire shared burst pool (100) = 150 series.
	series := make([]pipeline.SeriesRecord, 150)
	for i := range series {
		series[i] = pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "noisy_metric_total"},
				{Name: "id", Value: fmt.Sprintf("s-%03d", i)},
			},
			SampleCount: 1,
			HasNonStale: true,
		}
	}
	pipe := &pipeline.Pipeline{}
	if _, err := pipe.ProcessWithRecorder(context.Background(), &pipeline.Batch{
		SessionID:  noisy.Session.ID,
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series:     series,
	}, noisy.Session.Catalogue); err != nil {
		t.Fatalf("record noisy series: %v", err)
	}
	if got := noisy.Session.Catalogue.Summary(now).CapturedSeries; got != 150 {
		t.Fatalf("noisy CapturedSeries = %d, want 150", got)
	}

	// Advance clock past team-expiring's 15m TTL WITHOUT running Sweep().
	now = now.Add(ttlShort)

	// Create replacement session before any periodic sweep runs.
	replacement, err := store.Create(CreateSessionParams{ID: "team-replacement", TTL: &ttlLong})
	if err != nil {
		t.Fatalf("Create team-replacement error = %v", err)
	}

	// Replacement MUST receive its full 50-series dynamic floor even while team-noisy holds 100% of burst.
	repSeries := make([]pipeline.SeriesRecord, 50)
	for i := range repSeries {
		repSeries[i] = pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "replacement_metric_total"},
				{Name: "id", Value: fmt.Sprintf("r-%03d", i)},
			},
			SampleCount: 1,
			HasNonStale: true,
		}
	}
	if _, err := pipe.ProcessWithRecorder(context.Background(), &pipeline.Batch{
		SessionID:  replacement.Session.ID,
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series:     repSeries,
	}, replacement.Session.Catalogue); err != nil {
		t.Fatalf("record replacement series: %v", err)
	}
	snap := replacement.Session.Catalogue.Summary(now)
	if snap.CapReached || snap.CapturedSeries != 50 {
		t.Fatalf("replacement session starved of dynamic floor: captured=%d cap_reached=%v reason=%q, want 50/false",
			snap.CapturedSeries, snap.CapReached, snap.CapReason)
	}
}

func makeRetainedBatch(sessionID string, now time.Time, tsMs int64, metricName, pod string, val float64) *pipeline.Batch {
	return &pipeline.Batch{
		SessionID:  sessionID,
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

func TestSessionHistoryRecorderPurgeDeleteExpiryAndClose(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	var nowMu sync.RWMutex
	nowFn := func() time.Time {
		nowMu.RLock()
		defer nowMu.RUnlock()
		return now
	}

	dataDir := t.TempDir()
	cfg := config.Defaults()
	cfg.DataDir = dataDir
	cfg.HistoryRetention = time.Hour

	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{})
	mgr, err := history.NewManager(history.ManagerOptions{
		Config:   cfg,
		Observer: metrics,
		Now:      nowFn,
	})
	if err != nil {
		t.Fatalf("history.NewManager error = %v", err)
	}
	defer func() { _ = mgr.Close() }()

	store := NewStore(StoreOptions{
		Config:   cfg,
		History:  mgr,
		Observer: metrics,
		Now:      nowFn,
	})
	defer store.Close()

	defSess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}
	if defSess.History == nil {
		t.Fatal("default session History = nil, want non-nil when manager is enabled")
	}

	// ResolveIngest routes through Session.Recorder() so both Catalogue and History receive samples.
	target, err := store.ResolveIngest(httptest.NewRequest(http.MethodPost, "/api/v1/write", nil))
	if err != nil {
		t.Fatalf("ResolveIngest(default) error = %v", err)
	}
	pipe := &pipeline.Pipeline{}

	// Record one in-window sample and one out-of-window sample (2h old -> dropped by history OOW window).
	inWinMs := now.UnixMilli()
	oowMs := now.Add(-2 * time.Hour).UnixMilli()
	batch := &pipeline.Batch{
		SessionID:  defSess.ID,
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "session_hist_total"},
					{Name: "pod", Value: "p1"},
				},
				SampleCount:    2,
				MinTimestampMs: oowMs,
				MaxTimestampMs: inWinMs,
				HasTimestamp:   true,
				HasNonStale:    true,
				SamplesOff:     0,
				SamplesLen:     2,
			},
		},
		FloatSamples: []pipeline.FloatSample{
			{TimestampMs: inWinMs, Value: 10},
			{TimestampMs: oowMs, Value: 5},
		},
	}
	recRes, err := pipe.ProcessWithRecorder(context.Background(), batch, target.Recorder)
	if err != nil {
		t.Fatalf("ProcessWithRecorder error = %v", err)
	}
	if recRes.SamplesRecorded != 2 {
		t.Errorf("SamplesRecorded = %d, want 2", recRes.SamplesRecorded)
	}
	if recRes.HistorySamplesDroppedOutOfWindow != 1 {
		t.Errorf("HistorySamplesDroppedOutOfWindow = %d, want 1", recRes.HistorySamplesDroppedOutOfWindow)
	}

	st := mgr.SessionStatus(defSess.History, now)
	if !st.Enabled || st.StorageMode != "disk" || st.DiskUsedBytes <= 0 || st.EffectiveRetentionStartMs == nil {
		t.Fatalf("unexpected default history status after ingest: %+v", st)
	}

	// Purge clears both Catalogue and History cleanly.
	defSess.Purge()
	if got := defSess.Catalogue.Summary(now).CapturedSeries; got != 0 {
		t.Errorf("Catalogue CapturedSeries after Purge = %d, want 0", got)
	}
	stAfterPurge := mgr.SessionStatus(defSess.History, now)
	if stAfterPurge.DiskUsedBytes != 0 || stAfterPurge.EffectiveRetentionStartMs != nil {
		t.Errorf("history status after Purge = %+v, want 0 bytes and nil effective_retention_start_ms", stAfterPurge)
	}

	// Named session delete closes history and removes its scratch directory.
	createdDel, err := store.Create(CreateSessionParams{ID: "team-del"})
	if err != nil {
		t.Fatalf("Create(team-del) error = %v", err)
	}
	if createdDel.Session.History == nil {
		t.Fatal("team-del History = nil, want non-nil")
	}
	if _, err := pipe.ProcessWithRecorder(context.Background(), makeRetainedBatch("team-del", now, inWinMs, "m_del", "a", 1), createdDel.Session.Recorder()); err != nil {
		t.Fatalf("record team-del: %v", err)
	}
	if err := store.Delete("team-del"); err != nil {
		t.Fatalf("Delete(team-del) error = %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dataDir, "sessions", createdDel.Session.UID)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("deleted session scratch dir still exists: err=%v", statErr)
	}

	// Named session TTL expiry closes history via cleanupRemoved and removes its scratch directory.
	shortTTL := 15 * time.Minute
	createdExp, err := store.Create(CreateSessionParams{ID: "team-exp", TTL: &shortTTL})
	if err != nil {
		t.Fatalf("Create(team-exp) error = %v", err)
	}
	if _, err := pipe.ProcessWithRecorder(context.Background(), makeRetainedBatch("team-exp", now, inWinMs, "m_exp", "a", 2), createdExp.Session.Recorder()); err != nil {
		t.Fatalf("record team-exp: %v", err)
	}
	nowMu.Lock()
	now = now.Add(shortTTL + time.Second)
	nowMu.Unlock()
	store.Sweep(nowFn())
	if _, statErr := os.Stat(filepath.Join(dataDir, "sessions", createdExp.Session.UID)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("expired session scratch dir still exists: err=%v", statErr)
	}

	// Store.Close closes default session history and leaves zero disk usage/files.
	store.Close()
	// Calling Session.Close() again is idempotent.
	defSess.Close()

	stats := mgr.Stats()
	if stats.DiskUsedBytes != 0 || stats.ActiveBufferBytes != 0 {
		t.Errorf("mgr.Stats() after Store.Close = %+v, want 0 used and 0 buffer bytes", stats)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, "sessions"))
	if err != nil {
		t.Fatalf("ReadDir(sessions): %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("sessions/ still contains %d entries after Store.Close", len(entries))
	}
}

func TestSessionOpenHistoryDegradesGracefullyOnError(t *testing.T) {
	now := time.Now().UTC()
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
	// Close manager before opening sessions so OpenSession fails with errManagerClosed,
	// while mgr.Enabled() remains true.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close error = %v", err)
	}

	store := NewStore(StoreOptions{
		Config:   cfg,
		History:  mgr,
		Observer: metrics,
		Now:      func() time.Time { return now },
	})
	defer store.Close()

	defSess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing after OpenSession failure")
	}
	if defSess.History != nil {
		t.Error("default session History != nil, want graceful degradation to nil")
	}

	created, err := store.Create(CreateSessionParams{ID: "degraded-team"})
	if err != nil {
		t.Fatalf("Create(degraded-team) error = %v, want graceful degradation", err)
	}
	if created.Session.History != nil {
		t.Error("created session History != nil, want graceful degradation to nil")
	}

	var promBuf strings.Builder
	metrics.WritePrometheus(&promBuf)
	if !strings.Contains(promBuf.String(), `cardiscope_history_disk_errors_total{op="init"} 2`+"\n") {
		t.Errorf("expected 2 init disk errors recorded, got:\n%s", promBuf.String())
	}
}

func TestSessionHistoryConcurrentRecordPurgeDeleteCloseRace(t *testing.T) {
	dataDir := t.TempDir()
	cfg := config.Defaults()
	cfg.DataDir = dataDir
	cfg.HistoryRetention = time.Hour

	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{})
	mgr, err := history.NewManager(history.ManagerOptions{
		Config:   cfg,
		Observer: metrics,
	})
	if err != nil {
		t.Fatalf("history.NewManager error = %v", err)
	}
	defer func() { _ = mgr.Close() }()

	store := NewStore(StoreOptions{
		Config:   cfg,
		History:  mgr,
		Observer: metrics,
	})

	defSess, ok := store.Get(config.DefaultSessionID)
	if !ok || defSess.History == nil {
		t.Fatal("expected default session with history enabled")
	}
	created, err := store.Create(CreateSessionParams{ID: "race-team"})
	if err != nil {
		t.Fatalf("Create(race-team) error = %v", err)
	}
	pipe := &pipeline.Pipeline{}

	var wg sync.WaitGroup
	// Writers hitting both default and race-team concurrently.
	for worker := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 30 {
				now := time.Now().UTC()
				bDef := makeRetainedBatch(defSess.ID, now, now.UnixMilli(), "race_metric_total", fmt.Sprintf("w%d-%d", id, i), float64(i))
				_, _ = pipe.ProcessWithRecorder(context.Background(), bDef, defSess.Recorder())
				bTeam := makeRetainedBatch(created.Session.ID, now, now.UnixMilli(), "race_team_total", fmt.Sprintf("w%d-%d", id, i), float64(i))
				_, _ = pipe.ProcessWithRecorder(context.Background(), bTeam, created.Session.Recorder())
			}
		}(worker)
	}

	// Concurrent Purge + SessionStatus readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 15 {
			defSess.Purge()
			_ = mgr.SessionStatus(defSess.History, time.Now().UTC())
			_ = mgr.SessionStatus(created.Session.History, time.Now().UTC())
			time.Sleep(time.Millisecond)
		}
	}()

	// Concurrent Delete on race-team while writers and status readers run.
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond)
		_ = store.Delete("race-team")
	}()

	wg.Wait()
	store.Close()

	stats := mgr.Stats()
	if stats.DiskUsedBytes != 0 || stats.ActiveBufferBytes != 0 {
		t.Errorf("leaked history bytes after concurrent close: %+v", stats)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, "sessions"))
	if err != nil {
		t.Fatalf("ReadDir(sessions): %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("leaked %d entries in sessions/ after concurrent close", len(entries))
	}
}

func TestSessionCompiledRulesAtomicRevision(t *testing.T) {
	store := NewStore(StoreOptions{Config: config.Defaults()})
	defer store.Close()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}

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

func TestCSRFPromExemptionAndEncodedBypassPrevention(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := CSRF(okHandler)

	// 1. Structurally valid /prom/ routes skip the mutating-method CSRF header check
	// (delegating auth/CSRF/origin checks to internal/api/prom_api.go).
	for _, target := range []string{
		"/api/v1/sessions/default/prom/api/v1/query",
		"/api/v1/sessions/default/prom/api/v1/query_range",
		"/api/v1/sessions/team-alpha_1/prom/api/v1/series",
		"/api/v1/sessions/default/prom/api/v1/labels",
		"/api/v1/sessions/default/prom/api/v1/query_exemplars",
		"/api/v1/sessions/default/prom/unknown",
		"/api/v1/sessions/default/prom",
		"/api/v1/sessions/default/prom/",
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
		req := httptest.NewRequest(method, "/api/v1/sessions/default/prom/api/v1/query", nil)
		req.SetBasicAuth("default", "synthetic-ingest-token")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s /prom/ with Basic Auth status = %d, want 401", method, rec.Code)
		}
	}

	// 3. Encoded slash, backslash, and dot-segment traversal bypass attempts MUST be blocked with 403.
	bypassTargets := []string{
		"/api/v1/sessions/a%2Fb/prom/api/v1/query",
		"/api/v1/sessions/default%2F..%2Fother/prom/api/v1/query",
		"/api/v1/sessions/default%5Cother/prom/api/v1/query",
		"/api/v1/sessions/default/prom%2F..%2Fpurge",
		"/api/v1/sessions/default/prom%2f..%2fpurge",
		"/api/v1/sessions/default/prom/../purge",
		"/api/v1/sessions/default/prom/api/v1/../../../purge",
		"/api/v1/sessions/../default/prom/api/v1/query",
		"/api/v1/sessions/./prom/api/v1/query",
		"/api/v1/sessions//prom/api/v1/query",
		"/api/v1/sessions/default/prom/api/v1/%2e%2e/purge",
		"/api/v1/sessions/default/prom/api/v1/a%2Fb",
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
	reqHistNoCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", nil)
	recHistNoCSRF := httptest.NewRecorder()
	h.ServeHTTP(recHistNoCSRF, reqHistNoCSRF)
	if recHistNoCSRF.Code != http.StatusForbidden {
		t.Errorf("POST /history/series without CSRF status = %d, want 403", recHistNoCSRF.Code)
	}

	reqHistCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", nil)
	reqHistCSRF.Header.Set(HeaderCSRF, "1")
	recHistCSRF := httptest.NewRecorder()
	h.ServeHTTP(recHistCSRF, reqHistCSRF)
	if recHistCSRF.Code != http.StatusOK {
		t.Errorf("POST /history/series with CSRF status = %d, want 200", recHistCSRF.Code)
	}

	reqHistBearer := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", nil)
	reqHistBearer.Header.Set("Authorization", "Bearer synthetic-session-token")
	recHistBearer := httptest.NewRecorder()
	h.ServeHTTP(recHistBearer, reqHistBearer)
	if recHistBearer.Code != http.StatusOK {
		t.Errorf("POST /history/series with Bearer status = %d, want 200", recHistBearer.Code)
	}
}

func TestNativeTLSCookieSecureOnLoginAndLogout(t *testing.T) {
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	t.Run("native TLS sets Secure=true on Login and ClearAuthCookie without -cookie-secure", func(t *testing.T) {
		store := newAuthTestStore(t, nowFn, func(cfg *config.Config) {
			cfg.CookieSecure = false
			cfg.TLSCertFile = "/tmp/tls-cert.pem"
			cfg.TLSKeyFile = "/tmp/tls-key.pem"
		})
		_, loginCookie, err := store.Login(testAdminToken())
		if err != nil {
			t.Fatalf("Login(admin) error = %v", err)
		}
		if !loginCookie.Secure || !loginCookie.HttpOnly || loginCookie.SameSite != http.SameSiteStrictMode {
			t.Errorf("login cookie = %+v, want Secure=true HttpOnly=true SameSite=Strict", loginCookie)
		}
		clearCookie := store.ClearAuthCookie()
		if !clearCookie.Secure || !clearCookie.HttpOnly || clearCookie.SameSite != http.SameSiteStrictMode || clearCookie.MaxAge != -1 {
			t.Errorf("clear cookie = %+v, want Secure=true HttpOnly=true SameSite=Strict MaxAge=-1", clearCookie)
		}
	})

	t.Run("plaintext without -cookie-secure leaves Secure=false", func(t *testing.T) {
		store := newAuthTestStore(t, nowFn, func(cfg *config.Config) {
			cfg.CookieSecure = false
			cfg.TLSCertFile = ""
			cfg.TLSKeyFile = ""
		})
		_, loginCookie, err := store.Login(testAdminToken())
		if err != nil {
			t.Fatalf("Login(admin) error = %v", err)
		}
		if loginCookie.Secure {
			t.Errorf("plaintext login cookie Secure = true, want false")
		}
		clearCookie := store.ClearAuthCookie()
		if clearCookie.Secure {
			t.Errorf("plaintext clear cookie Secure = true, want false")
		}
	})
}

func TestSessionEnforceForwardingDefaultAndAtomicRuleSnapshot(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	store := NewStore(StoreOptions{
		Config: config.Defaults(),
		Now:    func() time.Time { return now },
	})
	defer store.Close()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}
	if sess.EnforceForwarding() {
		t.Fatal("default session EnforceForwarding() = true, want false")
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
	target, err := store.ResolveIngest(req)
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
	target2, err := store.ResolveIngest(req)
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
		SessionID: sess.ID,
		Protocol:  pipeline.ProtocolPRW2,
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

type recordingLifecycleHook struct {
	mu     sync.Mutex
	opened []string
	purged []string
	closed []string
}

func (r *recordingLifecycleHook) OpenSession(uid string) {
	r.mu.Lock()
	r.opened = append(r.opened, uid)
	r.mu.Unlock()
}

func (r *recordingLifecycleHook) CancelInflight(uid string) {
	r.mu.Lock()
	r.purged = append(r.purged, uid)
	r.mu.Unlock()
}

func (r *recordingLifecycleHook) CloseSession(uid string) {
	r.mu.Lock()
	r.closed = append(r.closed, uid)
	r.mu.Unlock()
}

func (r *recordingLifecycleHook) counts(uid string) (opened, purged, closed int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, u := range r.opened {
		if u == uid {
			opened++
		}
	}
	for _, u := range r.purged {
		if u == uid {
			purged++
		}
	}
	for _, u := range r.closed {
		if u == uid {
			closed++
		}
	}
	return opened, purged, closed
}

func TestStoreLifecycleHookCallbacks(t *testing.T) {
	var nowMu sync.Mutex
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	hook := &recordingLifecycleHook{}
	store := NewStore(StoreOptions{
		Config:        config.Defaults(),
		LifecycleHook: hook,
		Now:           nowFn,
	})

	// 1. Default loopback session receives OpenSession.
	defSess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatal("default session missing")
	}
	if o, p, c := hook.counts(defSess.UID); o != 1 || p != 0 || c != 0 {
		t.Fatalf("default session hook counts = (%d,%d,%d), want (1,0,0)", o, p, c)
	}

	// 2. Purge calls CancelInflight (not CloseSession).
	defSess.Purge()
	if o, p, c := hook.counts(defSess.UID); o != 1 || p != 1 || c != 0 {
		t.Fatalf("after Purge hook counts = (%d,%d,%d), want (1,1,0)", o, p, c)
	}

	// 3. Created session receives OpenSession, then CloseSession on Delete.
	ttlShort := 15 * time.Minute
	c1, err := store.Create(CreateSessionParams{ID: "s-del", TTL: &ttlShort})
	if err != nil {
		t.Fatalf("Create s-del: %v", err)
	}
	if o, p, c := hook.counts(c1.Session.UID); o != 1 || p != 0 || c != 0 {
		t.Fatalf("s-del after Create = (%d,%d,%d), want (1,0,0)", o, p, c)
	}
	if err := store.Delete("s-del"); err != nil {
		t.Fatalf("Delete s-del: %v", err)
	}
	if o, p, c := hook.counts(c1.Session.UID); o != 1 || p != 0 || c != 1 {
		t.Fatalf("s-del after Delete = (%d,%d,%d), want (1,0,1)", o, p, c)
	}

	// 4. TTL expiry triggers CloseSession via Sweep.
	c2, err := store.Create(CreateSessionParams{ID: "s-exp", TTL: &ttlShort})
	if err != nil {
		t.Fatalf("Create s-exp: %v", err)
	}
	nowMu.Lock()
	now = now.Add(20 * time.Minute)
	nowMu.Unlock()
	store.Sweep(nowFn())
	if o, p, c := hook.counts(c2.Session.UID); o != 1 || p != 0 || c != 1 {
		t.Fatalf("s-exp after TTL expiry = (%d,%d,%d), want (1,0,1)", o, p, c)
	}

	// 5. Store.Close closes remaining default session.
	store.Close()
	if o, p, c := hook.counts(defSess.UID); o != 1 || p != 1 || c != 1 {
		t.Fatalf("default session after Store.Close = (%d,%d,%d), want (1,1,1)", o, p, c)
	}
}
