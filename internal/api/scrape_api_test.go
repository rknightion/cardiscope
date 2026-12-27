// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/scrape"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/workspace"
)

func TestScrapeAPIDisabledAuthScopeAndAuthMeContract(t *testing.T) {
	tok := strings.Repeat("a", config.MinAuthTokenBytes)
	cfg := config.Defaults()
	cfg.AuthToken = tok
	cfg.ResolvedAuthToken = tok

	store := workspace.New(workspace.Options{Config: cfg})
	defer store.Close()

	h := workspace.CSRF(NewHandler(Options{
		Workspace: store,
		Scraper:   nil, // disabled
	}))

	// 1. AuthMeResponse.ScrapeEnabled is false when scraping is disabled.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"token", tok},
	} {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("/auth/me (%s) status = %d, want 200", tc.name, rec.Code)
		}
		var me AuthMeResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
			t.Fatalf("decode /auth/me: %v", err)
		}
		if me.ScrapeEnabled {
			t.Errorf("/auth/me (%s) scrape_enabled = true, want false when disabled", tc.name)
		}
	}

	// 2. Guard order: unauthenticated gets 401 before scrape_disabled, so only
	// a token holder can probe -scrape-enabled.
	routes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/v1/scrape", `{"url":"http://198.51.100.10/metrics"}`},
		{http.MethodGet, "/api/v1/scrape/targets", ""},
		{http.MethodPost, "/api/v1/scrape/targets", `{"url":"http://198.51.100.10/metrics"}`},
		{http.MethodDelete, "/api/v1/scrape/targets/00000000-0000-4000-8000-000000000001", ""},
	}
	for _, rt := range routes {
		// Unauthenticated -> 401.
		req := httptest.NewRequest(rt.method, rt.path, strings.NewReader(rt.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("unauth %s %s status = %d, want 401", rt.method, rt.path, rec.Code)
		}

		// Authenticated -> 403 scrape_disabled.
		reqToken := httptest.NewRequest(rt.method, rt.path, strings.NewReader(rt.body))
		reqToken.Header.Set("Content-Type", "application/json")
		reqToken.Header.Set("Authorization", "Bearer "+tok)
		recToken := httptest.NewRecorder()
		h.ServeHTTP(recToken, reqToken)
		var errEnv ErrorResponse
		_ = json.Unmarshal(recToken.Body.Bytes(), &errEnv)
		if recToken.Code != http.StatusForbidden || errEnv.Error.Code != "scrape_disabled" {
			t.Errorf("authenticated disabled %s %s = %d/%q, want 403/scrape_disabled", rt.method, rt.path, recToken.Code, errEnv.Error.Code)
		}
	}
}

func TestScrapeAPICRUDGuardsErrorOracleAndPrivacyHygiene(t *testing.T) {
	tok := strings.Repeat("b", config.MinAuthTokenBytes)
	secretBanner := "TOP-SECRET-UPSTREAM-BANNER-XYZ"
	secretLabelVal := "TOP-SECRET-LABEL-VALUE-999"

	var (
		seenHeadersMu sync.Mutex
		seenAuth      string
		seenCookie    string
		seenCSRF      string
	)
	exporter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHeadersMu.Lock()
		seenAuth = r.Header.Get("Authorization")
		seenCookie = r.Header.Get("Cookie")
		seenCSRF = r.Header.Get(workspace.HeaderCSRF)
		seenHeadersMu.Unlock()

		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			_, _ = io.WriteString(w, "# TYPE scraped_api_metric counter\nscraped_api_metric{env=\"prod\"} 42\n")
		case "/status500":
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, secretBanner)
		case "/badparse":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, fmt.Sprintf("broken_metric{secret=%q} not_a_float\n", secretLabelVal))
		case "/redirect":
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		default:
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, "default_ok 1\n")
		}
	}))
	defer exporter.Close()

	_, expPort, err := net.SplitHostPort(strings.TrimPrefix(exporter.URL, "http://"))
	if err != nil {
		t.Fatalf("split exporter addr: %v", err)
	}

	// Find an unused localhost port for TCP connection refused oracle check.
	closedLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen temp port: %v", err)
	}
	_, closedPort, _ := net.SplitHostPort(closedLn.Addr().String())
	_ = closedLn.Close()

	pol, err := scrape.ParsePolicy([]string{
		"127.0.0.1:" + expPort,
		"127.0.0.1:" + closedPort,
		"nxdomain.example.com",
	}, true)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	readiness := selfobs.NewReadiness()
	limiter := ingest.NewLimiter()
	pipe := &pipeline.Pipeline{}
	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{})

	nxResolver := fakeAPIResolver(func(_ context.Context, _, host string) ([]netip.Addr, error) {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	})

	scrapeMgr := scrape.NewManager(scrape.ManagerOptions{
		Policy:         pol,
		Limiter:        limiter,
		Pipeline:       pipe,
		Readiness:      readiness,
		Observer:       metrics,
		ScrapeObserver: metrics,
		Resolver:       nxResolver,
		Logger:         logger,
	})
	defer scrapeMgr.Close()

	cfg := config.Defaults()
	cfg.AuthToken = tok
	cfg.ResolvedAuthToken = tok
	store := workspace.New(workspace.Options{
		Config:        cfg,
		LifecycleHook: scrapeMgr,
		Observer:      metrics,
		Logger:        logger,
	})
	defer store.Close()

	apiHandler := NewHandler(Options{
		Workspace: store,
		Scraper:   scrapeMgr,
		Limiter:   limiter,
		Pipeline:  pipe,
		Readiness: readiness,
		Observer:  metrics,
		Logger:    logger,
	})
	h := workspace.CSRF(apiHandler)

	// 1. AuthMeResponse.ScrapeEnabled is true on BOTH /api/v1/auth/login AND
	// /api/v1/auth/me when scraping is enabled.
	loginToken := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(fmt.Sprintf(`{"token":%q}`, tok)))
	loginToken.Header.Set("Content-Type", "application/json")
	loginToken.Header.Set(workspace.HeaderCSRF, "1")
	recLoginToken := httptest.NewRecorder()
	h.ServeHTTP(recLoginToken, loginToken)
	if recLoginToken.Code != http.StatusOK {
		t.Fatalf("login status = %d, want 200", recLoginToken.Code)
	}
	var tokenLoginMe AuthMeResponse
	_ = json.Unmarshal(recLoginToken.Body.Bytes(), &tokenLoginMe)
	if !tokenLoginMe.ScrapeEnabled {
		t.Error("/auth/login scrape_enabled = false, want true")
	}
	loginCookies := recLoginToken.Result().Cookies()
	if len(loginCookies) == 0 {
		t.Fatal("expected login cookie")
	}
	loginCookie := loginCookies[0]

	meTokenReq := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	meTokenReq.AddCookie(loginCookie)
	recMeToken := httptest.NewRecorder()
	h.ServeHTTP(recMeToken, meTokenReq)
	var tokenMe AuthMeResponse
	_ = json.Unmarshal(recMeToken.Body.Bytes(), &tokenMe)
	if !tokenMe.ScrapeEnabled {
		t.Error("/auth/me scrape_enabled = false, want true")
	}

	// 2. CSRF, Basic Auth, and Cross-Origin browser guards.
	t.Run("CSRF, Basic Auth, and same-origin checks", func(t *testing.T) {
		// Basic Auth rejected with 401.
		reqBasic := httptest.NewRequest(http.MethodPost, "/api/v1/scrape", strings.NewReader(`{"url":"`+exporter.URL+`/ok"}`))
		reqBasic.Header.Set("Content-Type", "application/json")
		reqBasic.SetBasicAuth("any", tok)
		recBasic := httptest.NewRecorder()
		h.ServeHTTP(recBasic, reqBasic)
		if recBasic.Code != http.StatusUnauthorized {
			t.Errorf("Basic Auth status = %d, want 401", recBasic.Code)
		}

		// Cookie without CSRF header rejected with 403.
		reqNoCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/scrape", strings.NewReader(`{"url":"`+exporter.URL+`/ok"}`))
		reqNoCSRF.Header.Set("Content-Type", "application/json")
		reqNoCSRF.AddCookie(loginCookie)
		recNoCSRF := httptest.NewRecorder()
		h.ServeHTTP(recNoCSRF, reqNoCSRF)
		if recNoCSRF.Code != http.StatusForbidden {
			t.Errorf("missing CSRF status = %d, want 403", recNoCSRF.Code)
		}

		// Cookie with Sec-Fetch-Site: cross-site rejected with 403.
		reqCrossSite := httptest.NewRequest(http.MethodGet, "/api/v1/scrape/targets", nil)
		reqCrossSite.AddCookie(loginCookie)
		reqCrossSite.Header.Set("Sec-Fetch-Site", "cross-site")
		recCrossSite := httptest.NewRecorder()
		h.ServeHTTP(recCrossSite, reqCrossSite)
		if recCrossSite.Code != http.StatusForbidden {
			t.Errorf("Sec-Fetch-Site cross-site status = %d, want 403", recCrossSite.Code)
		}

		// Cookie with mismatched Origin rejected with 403.
		reqBadOrigin := httptest.NewRequest(http.MethodPost, "/api/v1/scrape", strings.NewReader(`{"url":"`+exporter.URL+`/ok"}`))
		reqBadOrigin.Host = "cardiscope.example.com"
		reqBadOrigin.AddCookie(loginCookie)
		reqBadOrigin.Header.Set("Content-Type", "application/json")
		reqBadOrigin.Header.Set(workspace.HeaderCSRF, "1")
		reqBadOrigin.Header.Set("Origin", "https://evil.example.com")
		recBadOrigin := httptest.NewRecorder()
		h.ServeHTTP(recBadOrigin, reqBadOrigin)
		if recBadOrigin.Code != http.StatusForbidden {
			t.Errorf("mismatched Origin status = %d, want 403", recBadOrigin.Code)
		}
	})

	// 3. One-shot scrape succeeds AND never forwards incoming Authorization/Cookie/CSRF headers.
	reqOnce := httptest.NewRequest(http.MethodPost, "/api/v1/scrape", strings.NewReader(fmt.Sprintf(`{"url":%q}`, exporter.URL+"/ok")))
	reqOnce.Host = "cardiscope.example.com"
	reqOnce.Header.Set("Content-Type", "application/json")
	reqOnce.Header.Set("Authorization", "Bearer "+tok)
	reqOnce.AddCookie(loginCookie)
	reqOnce.Header.Set(workspace.HeaderCSRF, "1")
	recOnce := httptest.NewRecorder()
	h.ServeHTTP(recOnce, reqOnce)
	if recOnce.Code != http.StatusOK {
		t.Fatalf("POST /scrape status = %d body=%s, want 200", recOnce.Code, recOnce.Body.String())
	}
	var onceResp ScrapeOnceResponse
	if err := json.Unmarshal(recOnce.Body.Bytes(), &onceResp); err != nil {
		t.Fatalf("decode ScrapeOnceResponse: %v", err)
	}
	if onceResp.SeriesIngested != 1 || onceResp.MetricsUpdated != 1 {
		t.Fatalf("ScrapeOnceResponse = %+v, want 1/1", onceResp)
	}
	seenHeadersMu.Lock()
	if seenAuth != "" || seenCookie != "" || seenCSRF != "" {
		t.Errorf("outbound scrape leaked incoming headers: auth=%q cookie=%q csrf=%q", seenAuth, seenCookie, seenCSRF)
	}
	seenHeadersMu.Unlock()

	// 4. Error oracle and privacy hygiene: DNS NXDOMAIN, TCP refused, and HTTP 500
	// all return identical 502 scrape_fetch_failed; blocked URL returns 403 scrape_target_blocked;
	// redirect returns 422 scrape_redirect_blocked; bad parse returns 422 scrape_parse_failed;
	// zero secrets, upstream bodies, URLs, or IPs leak into responses, logs, or /metrics.
	oracleCases := []struct {
		name       string
		url        string
		wantStatus int
		wantCode   string
	}{
		{"DNS NXDOMAIN", "http://nxdomain.example.com/metrics", http.StatusBadGateway, "scrape_fetch_failed"},
		{"TCP connection refused", "http://127.0.0.1:" + closedPort + "/metrics", http.StatusBadGateway, "scrape_fetch_failed"},
		{"HTTP 500 with sensitive banner", exporter.URL + "/status500", http.StatusBadGateway, "scrape_fetch_failed"},
		{"blocked IMDS URL", "http://169.254.169.254/latest/meta-data/", http.StatusForbidden, "scrape_target_blocked"},
		{"redirect to IMDS", exporter.URL + "/redirect", http.StatusUnprocessableEntity, "scrape_redirect_blocked"},
		{"malformed exposition", exporter.URL + "/badparse", http.StatusUnprocessableEntity, "scrape_parse_failed"},
		{"empty URL", "", http.StatusBadRequest, "invalid_request"},
	}
	var fetchBodies []string
	for _, tc := range oracleCases {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/scrape", strings.NewReader(fmt.Sprintf(`{"url":%q}`, tc.url)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var env ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("%s decode error body %q: %v", tc.name, rec.Body.String(), err)
		}
		if rec.Code != tc.wantStatus || env.Error.Code != tc.wantCode {
			t.Errorf("%s = %d/%q, want %d/%q", tc.name, rec.Code, env.Error.Code, tc.wantStatus, tc.wantCode)
		}
		for _, forbidden := range []string{secretBanner, secretLabelVal, "169.254.169.254", "nxdomain.example.com", "connection refused", "no such host"} {
			if strings.Contains(rec.Body.String(), forbidden) {
				t.Errorf("%s error body leaked %q: %s", tc.name, forbidden, rec.Body.String())
			}
		}
		if tc.wantCode == "scrape_fetch_failed" {
			fetchBodies = append(fetchBodies, rec.Body.String())
		}
	}
	for i := 1; i < len(fetchBodies); i++ {
		if fetchBodies[i] != fetchBodies[0] {
			t.Errorf("scrape_fetch_failed oracle mismatch: %q != %q", fetchBodies[i], fetchBodies[0])
		}
	}

	// Check logs and /metrics contain zero leaked secrets, URLs, or IPs.
	var metricsBuf bytes.Buffer
	metrics.WritePrometheus(&metricsBuf)
	for _, sinkText := range []struct {
		name string
		text string
	}{
		{"slog", logBuf.String()},
		{"metrics", metricsBuf.String()},
	} {
		for _, forbidden := range []string{secretBanner, secretLabelVal, "169.254.169.254", "nxdomain.example.com", exporter.URL} {
			if strings.Contains(sinkText.text, forbidden) {
				t.Errorf("%s leaked %q:\n%s", sinkText.name, forbidden, sinkText.text)
			}
		}
	}

	// 5. Target CRUD, validation, duplicate 409, invalid UUIDv4 400, Purge preservation,
	// drain 503 on POST while GET/DELETE remain available, and delete-and-recreate cleanup.
	// Out-of-range interval -> 422 validation_failed.
	reqBadInt := httptest.NewRequest(http.MethodPost, "/api/v1/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":3}`, exporter.URL+"/ok")))
	reqBadInt.Header.Set("Content-Type", "application/json")
	reqBadInt.Header.Set("Authorization", "Bearer "+tok)
	recBadInt := httptest.NewRecorder()
	h.ServeHTTP(recBadInt, reqBadInt)
	if recBadInt.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad interval status = %d, want 422", recBadInt.Code)
	}
	var valResp ValidationErrorResponse
	_ = json.Unmarshal(recBadInt.Body.Bytes(), &valResp)
	if valResp.Error.Code != "validation_failed" || len(valResp.FieldErrors) != 1 || valResp.FieldErrors[0].Field != "interval_seconds" {
		t.Fatalf("unexpected validation response: %+v", valResp)
	}

	// Create valid target -> 201 Created.
	reqCreate := httptest.NewRequest(http.MethodPost, "/api/v1/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":15}`, exporter.URL+"/ok")))
	reqCreate.Header.Set("Content-Type", "application/json")
	reqCreate.Header.Set("Authorization", "Bearer "+tok)
	recCreate := httptest.NewRecorder()
	h.ServeHTTP(recCreate, reqCreate)
	if recCreate.Code != http.StatusCreated {
		t.Fatalf("create target status = %d body=%s, want 201", recCreate.Code, recCreate.Body.String())
	}
	var created ScrapeTargetResponse
	_ = json.Unmarshal(recCreate.Body.Bytes(), &created)
	if created.Target.ID == "" || created.Target.IntervalSeconds != 15 {
		t.Fatalf("created target = %+v", created.Target)
	}

	// Duplicate target -> 409 conflict.
	reqDup := httptest.NewRequest(http.MethodPost, "/api/v1/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":30}`, exporter.URL+"/ok")))
	reqDup.Header.Set("Content-Type", "application/json")
	reqDup.Header.Set("Authorization", "Bearer "+tok)
	recDup := httptest.NewRecorder()
	h.ServeHTTP(recDup, reqDup)
	if recDup.Code != http.StatusConflict {
		t.Fatalf("duplicate target status = %d, want 409", recDup.Code)
	}

	// Reset preserves configured interval targets.
	reqPurge := httptest.NewRequest(http.MethodPost, "/api/v1/workspace/reset", nil)
	reqPurge.Header.Set("Authorization", "Bearer "+tok)
	recPurge := httptest.NewRecorder()
	h.ServeHTTP(recPurge, reqPurge)
	if recPurge.Code != http.StatusOK {
		t.Fatalf("reset status = %d, want 200", recPurge.Code)
	}

	// GET targets still lists the target after Reset.
	reqList := httptest.NewRequest(http.MethodGet, "/api/v1/scrape/targets", nil)
	reqList.Header.Set("Authorization", "Bearer "+tok)
	recList := httptest.NewRecorder()
	h.ServeHTTP(recList, reqList)
	var listResp ScrapeTargetsResponse
	_ = json.Unmarshal(recList.Body.Bytes(), &listResp)
	if recList.Code != http.StatusOK || len(listResp.Targets) != 1 || listResp.Targets[0].ID != created.Target.ID {
		t.Fatalf("list after reset = %d %+v, want 1 preserved target", recList.Code, listResp)
	}

	// Invalid UUIDv4 target_id -> 400.
	reqBadUUID := httptest.NewRequest(http.MethodDelete, "/api/v1/scrape/targets/not-a-uuid", nil)
	reqBadUUID.Header.Set("Authorization", "Bearer "+tok)
	recBadUUID := httptest.NewRecorder()
	h.ServeHTTP(recBadUUID, reqBadUUID)
	if recBadUUID.Code != http.StatusBadRequest {
		t.Errorf("DELETE invalid UUID status = %d, want 400", recBadUUID.Code)
	}

	// Drain mode: POST returns 503 draining while GET and DELETE still succeed.
	readiness.SetDraining()
	reqDrainPost := httptest.NewRequest(http.MethodPost, "/api/v1/scrape", strings.NewReader(fmt.Sprintf(`{"url":%q}`, exporter.URL+"/ok")))
	reqDrainPost.Header.Set("Content-Type", "application/json")
	reqDrainPost.Header.Set("Authorization", "Bearer "+tok)
	recDrainPost := httptest.NewRecorder()
	h.ServeHTTP(recDrainPost, reqDrainPost)
	if recDrainPost.Code != http.StatusServiceUnavailable {
		t.Errorf("POST /scrape while draining status = %d, want 503", recDrainPost.Code)
	}

	reqDrainGet := httptest.NewRequest(http.MethodGet, "/api/v1/scrape/targets", nil)
	reqDrainGet.Header.Set("Authorization", "Bearer "+tok)
	recDrainGet := httptest.NewRecorder()
	h.ServeHTTP(recDrainGet, reqDrainGet)
	if recDrainGet.Code != http.StatusOK {
		t.Errorf("GET /scrape/targets while draining status = %d, want 200", recDrainGet.Code)
	}

	reqDrainDel := httptest.NewRequest(http.MethodDelete, "/api/v1/scrape/targets/"+created.Target.ID, nil)
	reqDrainDel.Header.Set("Authorization", "Bearer "+tok)
	recDrainDel := httptest.NewRecorder()
	h.ServeHTTP(recDrainDel, reqDrainDel)
	if recDrainDel.Code != http.StatusNoContent {
		t.Errorf("DELETE /scrape/targets/{id} while draining status = %d, want 204", recDrainDel.Code)
	}
	readiness.SetReady()

	// A new target after the drain, then workspace Close stops every target
	// through the lifecycle hook.
	reqCreate2 := httptest.NewRequest(http.MethodPost, "/api/v1/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":60}`, exporter.URL+"/t2")))
	reqCreate2.Header.Set("Content-Type", "application/json")
	reqCreate2.Header.Set("Authorization", "Bearer "+tok)
	recCreate2 := httptest.NewRecorder()
	h.ServeHTTP(recCreate2, reqCreate2)
	if recCreate2.Code != http.StatusCreated {
		t.Fatalf("re-create target status = %d, want 201", recCreate2.Code)
	}
	if scrapeMgr.ActiveTargets() != 1 {
		t.Fatalf("ActiveTargets before Close = %d, want 1", scrapeMgr.ActiveTargets())
	}
	store.Close()
	if scrapeMgr.ActiveTargets() != 0 {
		t.Fatalf("ActiveTargets after workspace Close = %d, want 0", scrapeMgr.ActiveTargets())
	}
}

type fakeAPIResolver func(ctx context.Context, network, host string) ([]netip.Addr, error)

func (f fakeAPIResolver) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}

func TestScrapeOnceExcludesRefusedSeriesAndMetrics(t *testing.T) {
	tok := strings.Repeat("c", config.MinAuthTokenBytes)
	exporter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		switch r.URL.Path {
		case "/mixed":
			_, _ = io.WriteString(w, strings.Join([]string{
				`seed_scrape_total{id="1"} 2`,
				`refused_scrape_total{id="1"} 1`,
				`refused_scrape_total{id="2"} 1`,
			}, "\n")+"\n")
		case "/all-refused":
			_, _ = io.WriteString(w, "# TYPE refused_only_scrape_total counter\nrefused_only_scrape_total{id=\"1\"} 1\n")
		default:
			http.NotFound(w, r)
		}
	}))
	defer exporter.Close()

	_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(exporter.URL, "http://"))
	pol, err := scrape.ParsePolicy([]string{"127.0.0.1:" + portStr}, true)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}

	cfg := config.Defaults()
	cfg.AuthToken = tok
	cfg.ResolvedAuthToken = tok
	cfg.MaxSeriesGlobal = 1
	cfg.MaxSeriesPerMetricPercent = 100
	cfg.ScrapeEnabled = true

	store := workspace.New(workspace.Options{Config: cfg})
	defer store.Close()

	seedBatch(t, store, pipeline.ProtocolExposition, store.StartedAt, []pipeline.SeriesRecord{
		{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "seed_scrape_total"}, {Name: "id", Value: "1"}},
			SampleCount: 1,
			HasNonStale: true,
		},
	})

	lim := ingest.NewLimiter()
	obs := selfobs.NewMetrics(selfobs.MetricsOptions{})
	scrapeMgr := scrape.NewManager(scrape.ManagerOptions{
		Policy:         pol,
		Limiter:        lim,
		Pipeline:       &pipeline.Pipeline{},
		Observer:       obs,
		ScrapeObserver: obs,
	})
	defer scrapeMgr.Close()

	h := workspace.CSRF(NewHandler(Options{
		Workspace: store,
		Limiter:   lim,
		Observer:  obs,
		Scraper:   scrapeMgr,
	}))

	postScrape := func(path string) ScrapeOnceResponse {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/scrape", strings.NewReader(fmt.Sprintf(`{"url":%q}`, exporter.URL+path)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/v1/scrape (%s) status = %d (%s), want 200", path, rec.Code, rec.Body.String())
		}
		var resp ScrapeOnceResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode ScrapeOnceResponse: %v", err)
		}
		return resp
	}

	mixed := postScrape("/mixed")
	if mixed.SeriesIngested != 1 || mixed.MetricsUpdated != 1 {
		t.Fatalf("mixed scrape response = %+v, want {SeriesIngested:1 MetricsUpdated:1}", mixed)
	}

	allRefused := postScrape("/all-refused")
	if allRefused.SeriesIngested != 0 || allRefused.MetricsUpdated != 0 {
		t.Fatalf("all-refused scrape response = %+v, want {SeriesIngested:0 MetricsUpdated:0}", allRefused)
	}
}
