// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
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
