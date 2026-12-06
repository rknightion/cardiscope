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
	"github.com/rknightion/cardiscope/internal/session"
)

func TestScrapeAPIDisabledAuthScopeAndAuthMeContract(t *testing.T) {
	adminTok := strings.Repeat("a", config.MinAdminTokenBytes)
	cfg := config.Defaults()
	cfg.AdminToken = adminTok

	store := session.NewStore(session.StoreOptions{Config: cfg})
	defer store.Close()

	team, err := store.Create(session.CreateSessionParams{ID: "team-a"})
	if err != nil {
		t.Fatalf("Create team-a: %v", err)
	}

	h := session.CSRF(NewHandler(Options{
		Store:   store,
		Scraper: nil, // disabled
	}))

	// 1. AuthMeResponse.ScrapeEnabled is false for Admin and Session when disabled.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"admin", adminTok},
		{"session", team.SessionToken},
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

	// 2. Guard order: unauthenticated gets 401, Session/Ingest get 403 forbidden
	// BEFORE scrape_disabled so non-admins cannot probe -scrape-enabled.
	routes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/v1/sessions/team-a/scrape", `{"url":"http://198.51.100.10/metrics"}`},
		{http.MethodGet, "/api/v1/sessions/team-a/scrape/targets", ""},
		{http.MethodPost, "/api/v1/sessions/team-a/scrape/targets", `{"url":"http://198.51.100.10/metrics"}`},
		{http.MethodDelete, "/api/v1/sessions/team-a/scrape/targets/00000000-0000-4000-8000-000000000001", ""},
	}
	for _, rt := range routes {
		// Unauthenticated -> 401.
		req := httptest.NewRequest(rt.method, rt.path, strings.NewReader(rt.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("unauth %s %s status = %d, want 401", rt.method, rt.path, rec.Code)
		}

		// ScopeSession -> 403 forbidden (NOT scrape_disabled!).
		for _, tok := range []string{team.SessionToken, team.IngestToken} {
			req2 := httptest.NewRequest(rt.method, rt.path, strings.NewReader(rt.body))
			req2.Header.Set("Content-Type", "application/json")
			req2.Header.Set("Authorization", "Bearer "+tok)
			rec2 := httptest.NewRecorder()
			h.ServeHTTP(rec2, req2)
			var errEnv ErrorResponse
			_ = json.Unmarshal(rec2.Body.Bytes(), &errEnv)
			if rec2.Code != http.StatusForbidden || errEnv.Error.Code != "forbidden" {
				t.Errorf("non-admin %s %s = %d/%q, want 403/forbidden", rt.method, rt.path, rec2.Code, errEnv.Error.Code)
			}
		}

		// ScopeAdmin -> 403 scrape_disabled.
		reqAdmin := httptest.NewRequest(rt.method, rt.path, strings.NewReader(rt.body))
		reqAdmin.Header.Set("Content-Type", "application/json")
		reqAdmin.Header.Set("Authorization", "Bearer "+adminTok)
		recAdmin := httptest.NewRecorder()
		h.ServeHTTP(recAdmin, reqAdmin)
		var errEnv ErrorResponse
		_ = json.Unmarshal(recAdmin.Body.Bytes(), &errEnv)
		if recAdmin.Code != http.StatusForbidden || errEnv.Error.Code != "scrape_disabled" {
			t.Errorf("admin disabled %s %s = %d/%q, want 403/scrape_disabled", rt.method, rt.path, recAdmin.Code, errEnv.Error.Code)
		}
	}
}

func TestScrapeAPICRUDGuardsErrorOracleAndPrivacyHygiene(t *testing.T) {
	adminTok := strings.Repeat("b", config.MinAdminTokenBytes)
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
		seenCSRF = r.Header.Get(session.HeaderCSRF)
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
	cfg.AdminToken = adminTok
	store := session.NewStore(session.StoreOptions{
		Config:        cfg,
		LifecycleHook: scrapeMgr,
		Observer:      metrics,
		Logger:        logger,
	})
	defer store.Close()

	team, err := store.Create(session.CreateSessionParams{ID: "team-b"})
	if err != nil {
		t.Fatalf("Create team-b: %v", err)
	}

	apiHandler := NewHandler(Options{
		Store:     store,
		Scraper:   scrapeMgr,
		Limiter:   limiter,
		Pipeline:  pipe,
		Readiness: readiness,
		Observer:  metrics,
		Logger:    logger,
	})
	h := session.CSRF(apiHandler)

	// 1. AuthMeResponse.ScrapeEnabled is true for Admin and false for ScopeSession
	// on BOTH /api/v1/auth/login AND /api/v1/auth/me.
	loginAdmin := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(fmt.Sprintf(`{"token":%q}`, adminTok)))
	loginAdmin.Header.Set("Content-Type", "application/json")
	loginAdmin.Header.Set(session.HeaderCSRF, "1")
	recLoginAdmin := httptest.NewRecorder()
	h.ServeHTTP(recLoginAdmin, loginAdmin)
	if recLoginAdmin.Code != http.StatusOK {
		t.Fatalf("admin login status = %d, want 200", recLoginAdmin.Code)
	}
	var adminLoginMe AuthMeResponse
	_ = json.Unmarshal(recLoginAdmin.Body.Bytes(), &adminLoginMe)
	if !adminLoginMe.ScrapeEnabled {
		t.Error("admin /auth/login scrape_enabled = false, want true")
	}
	adminCookies := recLoginAdmin.Result().Cookies()
	if len(adminCookies) == 0 {
		t.Fatal("expected admin login cookie")
	}
	adminCookie := adminCookies[0]

	loginSess := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(fmt.Sprintf(`{"token":%q}`, team.SessionToken)))
	loginSess.Header.Set("Content-Type", "application/json")
	loginSess.Header.Set(session.HeaderCSRF, "1")
	recLoginSess := httptest.NewRecorder()
	h.ServeHTTP(recLoginSess, loginSess)
	var sessLoginMe AuthMeResponse
	_ = json.Unmarshal(recLoginSess.Body.Bytes(), &sessLoginMe)
	if sessLoginMe.ScrapeEnabled {
		t.Error("session /auth/login scrape_enabled = true, want false")
	}

	meAdminReq := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	meAdminReq.AddCookie(adminCookie)
	recMeAdmin := httptest.NewRecorder()
	h.ServeHTTP(recMeAdmin, meAdminReq)
	var adminMe AuthMeResponse
	_ = json.Unmarshal(recMeAdmin.Body.Bytes(), &adminMe)
	if !adminMe.ScrapeEnabled {
		t.Error("admin /auth/me scrape_enabled = false, want true")
	}

	// 2. CSRF, Basic Auth, and Cross-Origin browser guards.
	t.Run("CSRF, Basic Auth, and same-origin checks", func(t *testing.T) {
		// Basic Auth rejected with 401.
		reqBasic := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape", strings.NewReader(`{"url":"`+exporter.URL+`/ok"}`))
		reqBasic.Header.Set("Content-Type", "application/json")
		reqBasic.SetBasicAuth("team-b", team.IngestToken)
		recBasic := httptest.NewRecorder()
		h.ServeHTTP(recBasic, reqBasic)
		if recBasic.Code != http.StatusUnauthorized {
			t.Errorf("Basic Auth status = %d, want 401", recBasic.Code)
		}

		// Cookie without CSRF header rejected with 403.
		reqNoCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape", strings.NewReader(`{"url":"`+exporter.URL+`/ok"}`))
		reqNoCSRF.Header.Set("Content-Type", "application/json")
		reqNoCSRF.AddCookie(adminCookie)
		recNoCSRF := httptest.NewRecorder()
		h.ServeHTTP(recNoCSRF, reqNoCSRF)
		if recNoCSRF.Code != http.StatusForbidden {
			t.Errorf("missing CSRF status = %d, want 403", recNoCSRF.Code)
		}

		// Cookie with Sec-Fetch-Site: cross-site rejected with 403.
		reqCrossSite := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-b/scrape/targets", nil)
		reqCrossSite.AddCookie(adminCookie)
		reqCrossSite.Header.Set("Sec-Fetch-Site", "cross-site")
		recCrossSite := httptest.NewRecorder()
		h.ServeHTTP(recCrossSite, reqCrossSite)
		if recCrossSite.Code != http.StatusForbidden {
			t.Errorf("Sec-Fetch-Site cross-site status = %d, want 403", recCrossSite.Code)
		}

		// Cookie with mismatched Origin rejected with 403.
		reqBadOrigin := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape", strings.NewReader(`{"url":"`+exporter.URL+`/ok"}`))
		reqBadOrigin.Host = "cardiscope.example.com"
		reqBadOrigin.AddCookie(adminCookie)
		reqBadOrigin.Header.Set("Content-Type", "application/json")
		reqBadOrigin.Header.Set(session.HeaderCSRF, "1")
		reqBadOrigin.Header.Set("Origin", "https://evil.example.com")
		recBadOrigin := httptest.NewRecorder()
		h.ServeHTTP(recBadOrigin, reqBadOrigin)
		if recBadOrigin.Code != http.StatusForbidden {
			t.Errorf("mismatched Origin status = %d, want 403", recBadOrigin.Code)
		}
	})

	// 3. One-shot scrape succeeds AND never forwards incoming Authorization/Cookie/CSRF headers.
	reqOnce := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape", strings.NewReader(fmt.Sprintf(`{"url":%q}`, exporter.URL+"/ok")))
	reqOnce.Host = "cardiscope.example.com"
	reqOnce.Header.Set("Content-Type", "application/json")
	reqOnce.Header.Set("Authorization", "Bearer "+adminTok)
	reqOnce.AddCookie(adminCookie)
	reqOnce.Header.Set(session.HeaderCSRF, "1")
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
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape", strings.NewReader(fmt.Sprintf(`{"url":%q}`, tc.url)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+adminTok)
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
	reqBadInt := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":3}`, exporter.URL+"/ok")))
	reqBadInt.Header.Set("Content-Type", "application/json")
	reqBadInt.Header.Set("Authorization", "Bearer "+adminTok)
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
	reqCreate := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":15}`, exporter.URL+"/ok")))
	reqCreate.Header.Set("Content-Type", "application/json")
	reqCreate.Header.Set("Authorization", "Bearer "+adminTok)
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
	reqDup := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":30}`, exporter.URL+"/ok")))
	reqDup.Header.Set("Content-Type", "application/json")
	reqDup.Header.Set("Authorization", "Bearer "+adminTok)
	recDup := httptest.NewRecorder()
	h.ServeHTTP(recDup, reqDup)
	if recDup.Code != http.StatusConflict {
		t.Fatalf("duplicate target status = %d, want 409", recDup.Code)
	}

	// Purge preserves configured interval targets.
	reqPurge := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/purge", nil)
	reqPurge.Header.Set("Authorization", "Bearer "+adminTok)
	recPurge := httptest.NewRecorder()
	h.ServeHTTP(recPurge, reqPurge)
	if recPurge.Code != http.StatusOK {
		t.Fatalf("purge status = %d, want 200", recPurge.Code)
	}

	// GET targets still lists the target after Purge.
	reqList := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-b/scrape/targets", nil)
	reqList.Header.Set("Authorization", "Bearer "+adminTok)
	recList := httptest.NewRecorder()
	h.ServeHTTP(recList, reqList)
	var listResp ScrapeTargetsResponse
	_ = json.Unmarshal(recList.Body.Bytes(), &listResp)
	if recList.Code != http.StatusOK || len(listResp.Targets) != 1 || listResp.Targets[0].ID != created.Target.ID {
		t.Fatalf("list after purge = %d %+v, want 1 preserved target", recList.Code, listResp)
	}

	// Invalid UUIDv4 target_id -> 400 (and unknown session -> 404 before UUIDv4 check).
	reqBadUUID := httptest.NewRequest(http.MethodDelete, "/api/v1/sessions/team-b/scrape/targets/not-a-uuid", nil)
	reqBadUUID.Header.Set("Authorization", "Bearer "+adminTok)
	recBadUUID := httptest.NewRecorder()
	h.ServeHTTP(recBadUUID, reqBadUUID)
	if recBadUUID.Code != http.StatusBadRequest {
		t.Errorf("DELETE invalid UUID status = %d, want 400", recBadUUID.Code)
	}
	reqMissingSess := httptest.NewRequest(http.MethodDelete, "/api/v1/sessions/no-such-sess/scrape/targets/not-a-uuid", nil)
	reqMissingSess.Header.Set("Authorization", "Bearer "+adminTok)
	recMissingSess := httptest.NewRecorder()
	h.ServeHTTP(recMissingSess, reqMissingSess)
	if recMissingSess.Code != http.StatusNotFound {
		t.Errorf("DELETE unknown session + invalid UUID status = %d, want 404", recMissingSess.Code)
	}

	// Drain mode: POST returns 503 draining while GET and DELETE still succeed.
	readiness.SetDraining()
	reqDrainPost := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape", strings.NewReader(fmt.Sprintf(`{"url":%q}`, exporter.URL+"/ok")))
	reqDrainPost.Header.Set("Content-Type", "application/json")
	reqDrainPost.Header.Set("Authorization", "Bearer "+adminTok)
	recDrainPost := httptest.NewRecorder()
	h.ServeHTTP(recDrainPost, reqDrainPost)
	if recDrainPost.Code != http.StatusServiceUnavailable {
		t.Errorf("POST /scrape while draining status = %d, want 503", recDrainPost.Code)
	}

	reqDrainGet := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-b/scrape/targets", nil)
	reqDrainGet.Header.Set("Authorization", "Bearer "+adminTok)
	recDrainGet := httptest.NewRecorder()
	h.ServeHTTP(recDrainGet, reqDrainGet)
	if recDrainGet.Code != http.StatusOK {
		t.Errorf("GET /scrape/targets while draining status = %d, want 200", recDrainGet.Code)
	}

	reqDrainDel := httptest.NewRequest(http.MethodDelete, "/api/v1/sessions/team-b/scrape/targets/"+created.Target.ID, nil)
	reqDrainDel.Header.Set("Authorization", "Bearer "+adminTok)
	recDrainDel := httptest.NewRecorder()
	h.ServeHTTP(recDrainDel, reqDrainDel)
	if recDrainDel.Code != http.StatusNoContent {
		t.Errorf("DELETE /scrape/targets/{id} while draining status = %d, want 204", recDrainDel.Code)
	}
	readiness.SetReady()

	// Delete-and-recreate session slug starts with zero targets.
	reqCreate2 := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-b/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":60}`, exporter.URL+"/t2")))
	reqCreate2.Header.Set("Content-Type", "application/json")
	reqCreate2.Header.Set("Authorization", "Bearer "+adminTok)
	recCreate2 := httptest.NewRecorder()
	h.ServeHTTP(recCreate2, reqCreate2)
	if recCreate2.Code != http.StatusCreated {
		t.Fatalf("re-create target status = %d, want 201", recCreate2.Code)
	}
	if err := store.Delete("team-b"); err != nil {
		t.Fatalf("store.Delete(team-b): %v", err)
	}
	if scrapeMgr.ActiveTargets() != 0 {
		t.Fatalf("ActiveTargets after session delete = %d, want 0", scrapeMgr.ActiveTargets())
	}
	if _, err := store.Create(session.CreateSessionParams{ID: "team-b"}); err != nil {
		t.Fatalf("recreate team-b: %v", err)
	}
	reqListRec := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/team-b/scrape/targets", nil)
	reqListRec.Header.Set("Authorization", "Bearer "+adminTok)
	recListRec := httptest.NewRecorder()
	h.ServeHTTP(recListRec, reqListRec)
	var listRec ScrapeTargetsResponse
	_ = json.Unmarshal(recListRec.Body.Bytes(), &listRec)
	if len(listRec.Targets) != 0 {
		t.Fatalf("recreated session targets = %d, want 0", len(listRec.Targets))
	}
}

type fakeAPIResolver func(ctx context.Context, network, host string) ([]netip.Addr, error)

func (f fakeAPIResolver) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}
