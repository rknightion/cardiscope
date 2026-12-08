// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/ingest"
)

// These black-box tests drive the single-workspace HTTP surface (#117) through
// runServer only, so they compile against any revision of the router.

const (
	wsTestToken      = "ws-test-token-0123456789abcdefghijklmnop"
	wsCSRFHeader     = "X-Cardiscope-CSRF"
	wsCookieName     = "cardiscope_sid"
	wsPRW2MaxPerCall = 20_000
)

// startWorkspaceServer runs cardiscope with args and env and returns its base
// URL. The server is stopped when the test ends.
func startWorkspaceServer(t *testing.T, args []string, env map[string]string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer
	go func() {
		errCh <- runServer(ctx, args, envMap(env), &stdout, &stderr, func(addr string) { addrCh <- addr })
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-errCh:
		case <-time.After(10 * time.Second):
			t.Error("timed out waiting for server shutdown")
		}
	})
	select {
	case addr := <-addrCh:
		return "http://" + addr
	case err := <-errCh:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server to bind")
	}
	return ""
}

type wsResp struct {
	status int
	header http.Header
	body   []byte
	cookie *http.Cookie
}

func wsDo(t *testing.T, method, rawURL string, body io.Reader, mutate func(*http.Request)) wsResp {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, rawURL, body)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, rawURL, err)
	}
	if mutate != nil {
		mutate(req)
	}
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	out := wsResp{status: resp.StatusCode, header: resp.Header, body: b}
	for _, c := range resp.Cookies() {
		if c.Name == wsCookieName {
			out.cookie = c
		}
	}
	return out
}

func withBearer(tok string) func(*http.Request) {
	return func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+tok) }
}

func withBasic(user, pass string) func(*http.Request) {
	return func(r *http.Request) { r.SetBasicAuth(user, pass) }
}

func withCookie(c *http.Cookie) func(*http.Request) {
	return func(r *http.Request) { r.AddCookie(c) }
}

func chain(fns ...func(*http.Request)) func(*http.Request) {
	return func(r *http.Request) {
		for _, fn := range fns {
			if fn != nil {
				fn(r)
			}
		}
	}
}

func prw2Headers(r *http.Request) {
	r.Header.Set("Content-Type", ingest.ContentTypePRW2)
	r.Header.Set("Content-Encoding", "snappy")
}

func jsonCSRF(r *http.Request) {
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set(wsCSRFHeader, "1")
}

func formPost(r *http.Request) {
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
}

// makeSeriesPRW2Snappy encodes n distinct series of metric (label idx=start..start+n-1)
// with one sample each at tsMs.
func makeSeriesPRW2Snappy(metric string, start, n int, tsMs int64) []byte {
	var raw []byte
	syms := []string{"", "__name__", metric, "idx"}
	for _, s := range syms {
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, s)
	}
	for i := range n {
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, fmt.Sprintf("v%07d", start+i))
	}
	for i := range n {
		var packed []byte
		packed = protowire.AppendVarint(packed, 1)
		packed = protowire.AppendVarint(packed, 2)
		packed = protowire.AppendVarint(packed, 3)
		packed = protowire.AppendVarint(packed, uint64(len(syms)+i))

		var sb []byte
		sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
		sb = protowire.AppendFixed64(sb, math.Float64bits(1))
		sb = protowire.AppendTag(sb, 2, protowire.VarintType)
		sb = protowire.AppendVarint(sb, uint64(tsMs))

		var tsb []byte
		tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, packed)
		tsb = protowire.AppendTag(tsb, 2, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, sb)

		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		raw = protowire.AppendBytes(raw, tsb)
	}
	return snappy.Encode(nil, raw)
}

func writeSeries(t *testing.T, base, metric string, start, n int, auth func(*http.Request)) {
	t.Helper()
	tsMs := time.Now().UnixMilli()
	for off := 0; off < n; off += wsPRW2MaxPerCall {
		k := min(wsPRW2MaxPerCall, n-off)
		r := wsDo(t, http.MethodPost, base+"/api/v1/write", bytes.NewReader(makeSeriesPRW2Snappy(metric, start+off, k, tsMs)), chain(prw2Headers, auth))
		if r.status != http.StatusNoContent {
			t.Fatalf("POST /api/v1/write batch at %d status=%d body=%s", off, r.status, r.body)
		}
	}
}

type wsSummary struct {
	Workspace *struct {
		IncludedDPM       float64    `json:"included_dpm"`
		EnforceForwarding bool       `json:"enforce_forwarding"`
		StartedAt         time.Time  `json:"started_at"`
		LastResetAt       *time.Time `json:"last_reset_at"`
	} `json:"workspace"`
	Ingest struct {
		CapturedSeries int64  `json:"captured_series"`
		CapReached     bool   `json:"cap_reached"`
		CapReason      string `json:"cap_reason"`
	} `json:"ingest"`
}

func getSummary(t *testing.T, base string, auth func(*http.Request)) wsSummary {
	t.Helper()
	r := wsDo(t, http.MethodGet, base+"/api/v1/summary", nil, auth)
	if r.status != http.StatusOK {
		t.Fatalf("GET /api/v1/summary status=%d body=%s", r.status, r.body)
	}
	var s wsSummary
	if err := json.Unmarshal(r.body, &s); err != nil {
		t.Fatalf("decode summary: %v (%s)", err, r.body)
	}
	if s.Workspace == nil {
		t.Fatalf("summary has no workspace object: %s", r.body)
	}
	return s
}

func assertJSONKeys(t *testing.T, what string, body []byte, want ...string) {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("%s: decode %s: %v", what, body, err)
	}
	if len(m) != len(want) {
		t.Errorf("%s keys = %v, want exactly %v", what, keysOf(m), want)
	}
	for _, k := range want {
		if _, ok := m[k]; !ok {
			t.Errorf("%s missing key %q in %s", what, k, body)
		}
	}
}

func keysOf(m map[string]json.RawMessage) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func isPromError(body []byte, errorType string) bool {
	var env struct {
		Status    string `json:"status"`
		ErrorType string `json:"errorType"`
	}
	return json.Unmarshal(body, &env) == nil && env.Status == "error" && env.ErrorType == errorType
}

func isAPIError(body []byte, code string) bool {
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	return json.Unmarshal(body, &env) == nil && env.Error.Code == code
}

// TestWorkspaceLoopbackNoAuth proves that with auth off on loopback no request
// needs a credential, the Host guard still applies, auth/me reports only the
// two booleans, and the removed /api/v1/sessions paths are gone.
func TestWorkspaceLoopbackNoAuth(t *testing.T) {
	base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0", "-history-retention", "0s"}, nil)

	writeSeries(t, base, "ws_loopback_total", 0, 3, nil)
	if s := getSummary(t, base, nil); s.Ingest.CapturedSeries != 3 {
		t.Fatalf("captured_series = %d, want 3", s.Ingest.CapturedSeries)
	}

	for _, p := range []string{"/api/v1/summary", "/api/v1/metrics", "/api/v1/labels", "/api/v1/rules", "/api/v1/emit/summary"} {
		if r := wsDo(t, http.MethodGet, base+p, nil, nil); r.status != http.StatusOK {
			t.Errorf("GET %s without credential status=%d, want 200", p, r.status)
		}
	}

	// Host guard still applies when auth is off.
	for _, p := range []string{"/api/v1/summary", "/", "/api/v1/write"} {
		method := http.MethodGet
		if p == "/api/v1/write" {
			method = http.MethodPost
		}
		r := wsDo(t, method, base+p, nil, func(r *http.Request) { r.Host = "evil.example.com:8080" })
		if r.status != http.StatusForbidden {
			t.Errorf("%s %s with foreign Host status=%d, want 403", method, p, r.status)
		}
	}

	me := wsDo(t, http.MethodGet, base+"/api/v1/auth/me", nil, nil)
	if me.status != http.StatusOK {
		t.Fatalf("GET /auth/me status=%d", me.status)
	}
	assertJSONKeys(t, "auth/me", me.body, "auth_enabled", "scrape_enabled")

	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/sessions"},
		{http.MethodPost, "/api/v1/sessions"},
		{http.MethodGet, "/api/v1/sessions/default"},
		{http.MethodGet, "/api/v1/sessions/default/summary"},
		{http.MethodPost, "/api/v1/sessions/default/purge"},
		{http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?query=up"},
	} {
		r := wsDo(t, tc.method, base+tc.path, strings.NewReader("{}"), jsonCSRF)
		if r.status != http.StatusNotFound {
			t.Errorf("%s %s status=%d, want 404", tc.method, tc.path, r.status)
		}
	}
}

// TestWorkspaceSharedTokenAuthMatrix proves the one shared token: Bearer works
// on every route, a Basic password only on POST /api/v1/write, and a login
// cookie on the API and scrape routes but not on write or /metrics.
func TestWorkspaceSharedTokenAuthMatrix(t *testing.T) {
	base := startWorkspaceServer(t,
		[]string{"-listen", "127.0.0.1:0", "-history-retention", "0s", "-scrape-enabled", "-scrape-allow-hosts", "192.0.2.10"},
		map[string]string{"CARDISCOPE_AUTH_TOKEN": wsTestToken})

	type route struct {
		method, path string
		body         string
		prep         func(*http.Request)
		ok           int
	}
	writeRoute := route{http.MethodPost, "/api/v1/write", "", prw2Headers, http.StatusNoContent}
	apiRoutes := []route{
		{http.MethodGet, "/api/v1/summary", "", nil, http.StatusOK},
		{http.MethodGet, "/api/v1/metrics", "", nil, http.StatusOK},
		{http.MethodGet, "/api/v1/labels", "", nil, http.StatusOK},
		{http.MethodGet, "/api/v1/rules", "", nil, http.StatusOK},
		{http.MethodGet, "/api/v1/emit/alloy", "", nil, http.StatusOK},
		{http.MethodGet, "/api/v1/auth/me", "", nil, http.StatusOK},
		{http.MethodPatch, "/api/v1/workspace", `{"included_dpm":1.5}`, jsonCSRF, http.StatusOK},
		{http.MethodGet, "/api/v1/scrape/targets", "", nil, http.StatusOK},
	}
	metricsRoute := route{http.MethodGet, "/metrics", "", nil, http.StatusOK}

	call := func(rt route, auth func(*http.Request)) wsResp {
		var body io.Reader
		switch {
		case rt.path == "/api/v1/write":
			body = bytes.NewReader(makeSeriesPRW2Snappy("ws_auth_total", 0, 2, time.Now().UnixMilli()))
		case rt.body != "":
			body = strings.NewReader(rt.body)
		}
		return wsDo(t, rt.method, base+rt.path, body, chain(rt.prep, auth))
	}

	// No credential: 401 everywhere except the login page.
	for _, rt := range append([]route{writeRoute, metricsRoute}, apiRoutes...) {
		if r := call(rt, nil); r.status != http.StatusUnauthorized {
			t.Errorf("unauthenticated %s %s status=%d, want 401", rt.method, rt.path, r.status)
		}
	}
	if r := wsDo(t, http.MethodGet, base+"/", nil, nil); r.status != http.StatusOK || !strings.Contains(string(r.body), `id="login-form"`) {
		t.Errorf("unauthenticated GET / status=%d, want the login page", r.status)
	}
	if r := call(writeRoute, withBearer(wsTestToken+"x")); r.status != http.StatusUnauthorized {
		t.Errorf("wrong Bearer on write status=%d, want 401", r.status)
	}

	// Bearer works on every route.
	for _, rt := range append([]route{writeRoute, metricsRoute}, apiRoutes...) {
		if r := call(rt, withBearer(wsTestToken)); r.status != rt.ok {
			t.Errorf("Bearer %s %s status=%d, want %d (%s)", rt.method, rt.path, r.status, rt.ok, r.body)
		}
	}
	if r := wsDo(t, http.MethodGet, base+"/", nil, withBearer(wsTestToken)); r.status != http.StatusOK || !strings.Contains(string(r.body), `id="metrics-tbody"`) {
		t.Errorf("Bearer GET / status=%d, want the workbench", r.status)
	}

	// Basic password: write only, with any username.
	for _, user := range []string{"alloy", "", "default"} {
		if r := call(writeRoute, withBasic(user, wsTestToken)); r.status != http.StatusNoContent {
			t.Errorf("Basic(user=%q) write status=%d, want 204 (%s)", user, r.status, r.body)
		}
	}
	if r := call(writeRoute, withBasic("alloy", wsTestToken+"x")); r.status != http.StatusUnauthorized {
		t.Errorf("Basic wrong password write status=%d, want 401", r.status)
	}
	for _, rt := range append([]route{metricsRoute}, apiRoutes...) {
		if r := call(rt, withBasic("alloy", wsTestToken)); r.status != http.StatusUnauthorized {
			t.Errorf("Basic %s %s status=%d, want 401", rt.method, rt.path, r.status)
		}
	}

	// Login cookie from the shared token.
	login := wsDo(t, http.MethodPost, base+"/api/v1/auth/login", strings.NewReader(fmt.Sprintf(`{"token":%q}`, wsTestToken)), jsonCSRF)
	if login.status != http.StatusOK || login.cookie == nil || !login.cookie.HttpOnly || login.cookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("login status=%d cookie=%+v body=%s", login.status, login.cookie, login.body)
	}
	assertJSONKeys(t, "login response", login.body, "auth_enabled", "scrape_enabled")
	if bad := wsDo(t, http.MethodPost, base+"/api/v1/auth/login", strings.NewReader(`{"token":"not-the-token-but-long-enough-000000"}`), jsonCSRF); bad.status != http.StatusUnauthorized || bad.cookie != nil {
		t.Errorf("login with wrong token status=%d cookie=%v, want 401 and no cookie", bad.status, bad.cookie)
	}
	cookie := withCookie(login.cookie)
	for _, rt := range apiRoutes {
		if r := call(rt, cookie); r.status != rt.ok {
			t.Errorf("cookie %s %s status=%d, want %d (%s)", rt.method, rt.path, r.status, rt.ok, r.body)
		}
	}
	if r := wsDo(t, http.MethodGet, base+"/", nil, cookie); r.status != http.StatusOK || !strings.Contains(string(r.body), `id="metrics-tbody"`) {
		t.Errorf("cookie GET / status=%d, want the workbench", r.status)
	}
	for _, rt := range []route{writeRoute, metricsRoute} {
		if r := call(rt, cookie); r.status != http.StatusUnauthorized {
			t.Errorf("cookie %s %s status=%d, want 401", rt.method, rt.path, r.status)
		}
	}

	me := wsDo(t, http.MethodGet, base+"/api/v1/auth/me", nil, cookie)
	assertJSONKeys(t, "auth/me", me.body, "auth_enabled", "scrape_enabled")

	// Logout revokes the cookie.
	if r := wsDo(t, http.MethodPost, base+"/api/v1/auth/logout", nil, chain(jsonCSRF, cookie)); r.status != http.StatusNoContent {
		t.Fatalf("logout status=%d", r.status)
	}
	if r := call(apiRoutes[0], cookie); r.status != http.StatusUnauthorized {
		t.Errorf("revoked cookie status=%d, want 401", r.status)
	}

	// The removed session routes are gone in auth mode too.
	if r := wsDo(t, http.MethodPost, base+"/api/v1/sessions", strings.NewReader(`{"id":"team"}`), chain(jsonCSRF, withBearer(wsTestToken))); r.status != http.StatusNotFound {
		t.Errorf("POST /api/v1/sessions status=%d, want 404", r.status)
	}
}

// TestWorkspaceCSRFAndPromGuards proves the CSRF /prom/ exemption and the
// same-origin guard apply at /api/v1/prom/, while other mutating routes still
// need the CSRF header or a Bearer token.
func TestWorkspaceCSRFAndPromGuards(t *testing.T) {
	t.Run("auth disabled", func(t *testing.T) {
		base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0"}, nil)
		writeSeries(t, base, "ws_prom_total", 0, 2, nil)
		q := strings.NewReader("query=ws_prom_total")
		// Same-origin POST without the CSRF header reaches the query engine.
		r := wsDo(t, http.MethodPost, base+"/api/v1/prom/api/v1/query", q, formPost)
		if r.status != http.StatusOK || !strings.Contains(string(r.body), "ws_prom_total") {
			t.Fatalf("same-origin prom POST status=%d body=%s, want 200 with data", r.status, r.body)
		}
		for name, prep := range map[string]func(*http.Request){
			"cross-site Sec-Fetch-Site": func(r *http.Request) { r.Header.Set("Sec-Fetch-Site", "cross-site") },
			"foreign Origin":            func(r *http.Request) { r.Header.Set("Origin", "http://evil.example.com") },
		} {
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				target := base + "/api/v1/prom/api/v1/query"
				var body io.Reader
				if method == http.MethodGet {
					target += "?" + url.Values{"query": {"ws_prom_total"}}.Encode()
				} else {
					body = strings.NewReader("query=ws_prom_total")
				}
				r := wsDo(t, method, target, body, chain(formPost, prep))
				if r.status != http.StatusForbidden || !isPromError(r.body, "forbidden") {
					t.Errorf("%s %s prom status=%d body=%s, want 403 Prometheus forbidden envelope", name, method, r.status, r.body)
				}
			}
		}
		// Other mutating routes still need the CSRF header.
		r = wsDo(t, http.MethodPut, base+"/api/v1/rules", strings.NewReader(`{"schema_version":1,"rules":[]}`), func(r *http.Request) { r.Header.Set("Content-Type", "application/json") })
		if r.status != http.StatusForbidden || !isAPIError(r.body, "forbidden") {
			t.Errorf("PUT /rules without CSRF status=%d body=%s, want 403 forbidden", r.status, r.body)
		}
		r = wsDo(t, http.MethodPost, base+"/api/v1/workspace/reset", nil, nil)
		if r.status != http.StatusForbidden || !isAPIError(r.body, "forbidden") {
			t.Errorf("POST /workspace/reset without CSRF status=%d body=%s, want 403 forbidden", r.status, r.body)
		}
	})

	t.Run("auth enabled", func(t *testing.T) {
		base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0"}, map[string]string{"CARDISCOPE_AUTH_TOKEN": wsTestToken})
		writeSeries(t, base, "ws_prom_auth_total", 0, 2, withBearer(wsTestToken))
		login := wsDo(t, http.MethodPost, base+"/api/v1/auth/login", strings.NewReader(fmt.Sprintf(`{"token":%q}`, wsTestToken)), jsonCSRF)
		if login.cookie == nil {
			t.Fatalf("login status=%d gave no cookie", login.status)
		}
		cookie := withCookie(login.cookie)
		target := base + "/api/v1/prom/api/v1/query"
		body := func() io.Reader { return strings.NewReader("query=ws_prom_auth_total") }

		if r := wsDo(t, http.MethodPost, target, body(), formPost); r.status != http.StatusUnauthorized || !isPromError(r.body, "unauthorized") { //nolint:misspell // Prometheus HTTP API v1 wire contract
			t.Errorf("unauthenticated prom POST status=%d body=%s, want 401 Prometheus envelope", r.status, r.body)
		}
		if r := wsDo(t, http.MethodPost, target, body(), chain(formPost, withBearer(wsTestToken))); r.status != http.StatusOK {
			t.Errorf("Bearer prom POST without CSRF status=%d body=%s, want 200", r.status, r.body)
		}
		if r := wsDo(t, http.MethodPost, target, body(), chain(formPost, cookie)); r.status != http.StatusForbidden || !isPromError(r.body, "forbidden") {
			t.Errorf("cookie prom POST without CSRF status=%d body=%s, want 403 Prometheus envelope", r.status, r.body)
		}
		csrf := func(r *http.Request) { r.Header.Set(wsCSRFHeader, "1") }
		if r := wsDo(t, http.MethodPost, target, body(), chain(formPost, cookie, csrf)); r.status != http.StatusOK {
			t.Errorf("cookie prom POST with CSRF status=%d body=%s, want 200", r.status, r.body)
		}
		cross := func(r *http.Request) { r.Header.Set("Origin", "http://evil.example.com") }
		if r := wsDo(t, http.MethodPost, target, body(), chain(formPost, cookie, csrf, cross)); r.status != http.StatusForbidden || !isPromError(r.body, "forbidden") {
			t.Errorf("cookie prom POST cross-origin status=%d body=%s, want 403 Prometheus envelope", r.status, r.body)
		}
		if r := wsDo(t, http.MethodGet, target+"?query=ws_prom_auth_total", nil, chain(cookie, cross)); r.status != http.StatusForbidden || !isPromError(r.body, "forbidden") {
			t.Errorf("cookie prom GET cross-origin status=%d body=%s, want 403 Prometheus envelope", r.status, r.body)
		}
		// Basic is refused on every route but write, before CSRF.
		if r := wsDo(t, http.MethodGet, base+"/api/v1/summary", nil, withBasic("u", wsTestToken)); r.status != http.StatusUnauthorized || !isAPIError(r.body, "unauthenticated") {
			t.Errorf("Basic GET /summary status=%d body=%s, want 401 unauthenticated", r.status, r.body)
		}
	})
}

// TestWorkspaceResetKeepsRulesAndSettings proves reset clears series and
// history, keeps rules and included_dpm, and turns enforce_forwarding off.
func TestWorkspaceResetKeepsRulesAndSettings(t *testing.T) {
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer downstream.Close()

	base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0", "-data-dir", t.TempDir(), "-forward-url", downstream.URL + "/api/v1/write"}, nil)
	writeSeries(t, base, "ws_reset_total", 0, 5, nil)

	rulesBody := `{"schema_version":1,"rules":[{"kind":"drop_metric","metric":"ws_unused_total","match_type":"exact","enabled":true}]}`
	ifMatch0 := func(r *http.Request) {
		jsonCSRF(r)
		r.Header.Set("If-Match", `"0"`)
	}
	if r := wsDo(t, http.MethodPut, base+"/api/v1/rules", strings.NewReader(rulesBody), ifMatch0); r.status != http.StatusOK {
		t.Fatalf("PUT /rules status=%d body=%s", r.status, r.body)
	}
	patch := wsDo(t, http.MethodPatch, base+"/api/v1/workspace", strings.NewReader(`{"included_dpm":2.5,"enforce_forwarding":true}`), jsonCSRF)
	if patch.status != http.StatusOK {
		t.Fatalf("PATCH /workspace status=%d body=%s", patch.status, patch.body)
	}
	assertJSONKeys(t, "PATCH /workspace", patch.body, "included_dpm", "enforce_forwarding", "started_at", "last_reset_at")

	before := getSummary(t, base, nil)
	if before.Ingest.CapturedSeries != 5 || before.Workspace.IncludedDPM != 2.5 || !before.Workspace.EnforceForwarding || before.Workspace.LastResetAt != nil {
		t.Fatalf("summary before reset = %+v / %+v", before.Ingest, *before.Workspace)
	}
	series := func() string {
		r := wsDo(t, http.MethodPost, base+"/api/v1/prom/api/v1/series", strings.NewReader(url.Values{"match[]": {"ws_reset_total"}}.Encode()), formPost)
		if r.status != http.StatusOK {
			t.Fatalf("prom series status=%d body=%s", r.status, r.body)
		}
		return string(r.body)
	}
	if got := series(); !strings.Contains(got, "ws_reset_total") {
		t.Fatalf("history before reset has no series: %s", got)
	}

	reset := wsDo(t, http.MethodPost, base+"/api/v1/workspace/reset", nil, jsonCSRF)
	if reset.status != http.StatusOK || strings.TrimSpace(string(reset.body)) != `{"reset":true}` {
		t.Fatalf("POST /workspace/reset status=%d body=%s, want 200 {\"reset\":true}", reset.status, reset.body)
	}

	after := getSummary(t, base, nil)
	if after.Ingest.CapturedSeries != 0 {
		t.Errorf("captured_series after reset = %d, want 0", after.Ingest.CapturedSeries)
	}
	if after.Workspace.IncludedDPM != 2.5 {
		t.Errorf("included_dpm after reset = %v, want 2.5 kept", after.Workspace.IncludedDPM)
	}
	if after.Workspace.EnforceForwarding {
		t.Error("enforce_forwarding after reset = true, want false")
	}
	if after.Workspace.LastResetAt == nil {
		t.Error("last_reset_at after reset = null, want the reset time")
	}
	if got := series(); strings.Contains(got, "ws_reset_total") {
		t.Errorf("history after reset still has series: %s", got)
	}
	rules := wsDo(t, http.MethodGet, base+"/api/v1/rules", nil, nil)
	if !strings.Contains(string(rules.body), "ws_unused_total") {
		t.Errorf("rules after reset = %s, want the rule kept", rules.body)
	}

	// The workspace keeps working after reset.
	writeSeries(t, base, "ws_reset_total", 100, 2, nil)
	if s := getSummary(t, base, nil); s.Ingest.CapturedSeries != 2 {
		t.Errorf("captured_series after re-ingest = %d, want 2", s.Ingest.CapturedSeries)
	}
}

// TestWorkspaceEnforceForwardingNeedsForwardURL proves PATCH rejects
// enforce_forwarding without -forward-url.
func TestWorkspaceEnforceForwardingNeedsForwardURL(t *testing.T) {
	base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0", "-history-retention", "0s"}, nil)
	r := wsDo(t, http.MethodPatch, base+"/api/v1/workspace", strings.NewReader(`{"enforce_forwarding":true}`), jsonCSRF)
	if r.status != http.StatusUnprocessableEntity || !strings.Contains(string(r.body), "enforce_forwarding") {
		t.Errorf("PATCH enforce_forwarding without -forward-url status=%d body=%s, want 422", r.status, r.body)
	}
	r = wsDo(t, http.MethodPatch, base+"/api/v1/workspace", strings.NewReader(`{"included_dpm":0}`), jsonCSRF)
	if r.status != http.StatusUnprocessableEntity {
		t.Errorf("PATCH included_dpm=0 status=%d body=%s, want 422", r.status, r.body)
	}
}

// TestWorkspaceAdmitsDefaultSeriesCap proves one workspace admits the full
// 1,000,000-series default (#117); the old per-session default stopped at
// 100,000 and the interim workspace default at 250,000. The series are split
// over two metrics, because one metric holds at most half of -max-series at
// the default -max-series-per-metric-percent (#19).
func TestWorkspaceAdmitsDefaultSeriesCap(t *testing.T) {
	if testing.Short() {
		t.Skip("ingests 1,000,000 series")
	}
	const want = 1_000_000
	base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0", "-history-retention", "0s"}, nil)
	writeSeries(t, base, "ws_cap_total", 0, want/2, nil)
	writeSeries(t, base, "ws_cap_b_total", 0, want/2, nil)
	s := getSummary(t, base, nil)
	if s.Ingest.CapturedSeries != want || s.Ingest.CapReached {
		t.Fatalf("captured_series=%d cap_reached=%v cap_reason=%q, want %d admitted and no cap", s.Ingest.CapturedSeries, s.Ingest.CapReached, s.Ingest.CapReason, want)
	}
	// One more series is refused at the cap.
	writeSeries(t, base, "ws_cap_total", want/2, 1, nil)
	s = getSummary(t, base, nil)
	if s.Ingest.CapturedSeries != want || !s.Ingest.CapReached || s.Ingest.CapReason != "series_limit" {
		t.Fatalf("over cap: captured_series=%d cap_reached=%v cap_reason=%q, want %d and series_limit", s.Ingest.CapturedSeries, s.Ingest.CapReached, s.Ingest.CapReason, want)
	}
}

// TestWorkspacePerMetricCapFlag drives -max-series-per-metric-percent through
// run (#19): the catalogue caps a flooding metric at the flag's share of
// -max-series, the summary's limits table reports the flag value the process
// started with, and /metrics counts the refusals under fixed reason labels
// without naming any metric.
func TestWorkspacePerMetricCapFlag(t *testing.T) {
	type overflowLimit struct {
		Flag     string `json:"flag"`
		Env      string `json:"env"`
		Value    int64  `json:"value"`
		Max      int64  `json:"max"`
		Raisable bool   `json:"raisable"`
	}
	type summary struct {
		Ingest struct {
			CapturedSeries int64  `json:"captured_series"`
			CapReached     bool   `json:"cap_reached"`
			CapReason      string `json:"cap_reason"`
			Overflow       struct {
				MaxSeriesPerMetric int64 `json:"max_series_per_metric"`
				Top                []struct {
					Name           string `json:"name"`
					CapturedSeries int64  `json:"captured_series"`
					Reason         string `json:"reason"`
				} `json:"top"`
				Limits map[string]overflowLimit `json:"limits"`
			} `json:"overflow"`
		} `json:"ingest"`
	}
	readSummary := func(t *testing.T, base string) summary {
		t.Helper()
		r := wsDo(t, http.MethodGet, base+"/api/v1/summary", nil, nil)
		if r.status != http.StatusOK {
			t.Fatalf("GET /api/v1/summary status=%d body=%s", r.status, r.body)
		}
		var s summary
		if err := json.Unmarshal(r.body, &s); err != nil {
			t.Fatalf("decode summary: %v (%s)", err, r.body)
		}
		return s
	}
	perMetricLimit := func(value int64) overflowLimit {
		return overflowLimit{
			Flag:     "-max-series-per-metric-percent",
			Env:      "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT",
			Value:    value,
			Max:      100,
			Raisable: value < 100,
		}
	}

	t.Run("default 50 percent", func(t *testing.T) {
		base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0", "-history-retention", "0s", "-max-series", "200"}, nil)
		writeSeries(t, base, "ws_flood_total", 0, 200, nil)
		writeSeries(t, base, "ws_later_total", 0, 50, nil)

		s := readSummary(t, base)
		if s.Ingest.CapturedSeries != 150 || s.Ingest.CapReached {
			t.Errorf("captured_series=%d cap_reached=%v (%q), want 150 (100 flood + 50 later) and no workspace cap", s.Ingest.CapturedSeries, s.Ingest.CapReached, s.Ingest.CapReason)
		}
		ov := s.Ingest.Overflow
		if ov.MaxSeriesPerMetric != 100 {
			t.Errorf("max_series_per_metric=%d, want 100", ov.MaxSeriesPerMetric)
		}
		if len(ov.Top) != 1 || ov.Top[0].Name != "ws_flood_total" || ov.Top[0].CapturedSeries != 100 || ov.Top[0].Reason != "metric_series_limit" {
			t.Errorf("overflow.top=%+v, want ws_flood_total with 100 captured, metric_series_limit", ov.Top)
		}
		if got, want := ov.Limits["metric_series_limit"], perMetricLimit(50); got != want {
			t.Errorf("limits.metric_series_limit=%+v, want %+v", got, want)
		}

		r := wsDo(t, http.MethodGet, base+"/metrics", nil, nil)
		if r.status != http.StatusOK {
			t.Fatalf("GET /metrics status=%d", r.status)
		}
		metricsText := string(r.body)
		for _, want := range []string{
			"cardiscope_catalogue_overflow_records_total{reason=\"metric_series_limit\"} 100\n",
			"cardiscope_catalogue_overflow_records_total{reason=\"series_limit\"} 0\n",
			"cardiscope_catalogue_overflow_sketches 1\n",
			"# TYPE cardiscope_catalogue_overflow_metrics gauge\n",
		} {
			if !strings.Contains(metricsText, want) {
				t.Errorf("/metrics lacks %q:\n%s", want, metricsText)
			}
		}
		for _, name := range []string{"ws_flood_total", "ws_later_total"} {
			if strings.Contains(metricsText, name) {
				t.Errorf("/metrics names the ingested metric %s", name)
			}
		}
	})

	t.Run("100 turns the cap off", func(t *testing.T) {
		base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0", "-history-retention", "0s", "-max-series", "200", "-max-series-per-metric-percent", "100"}, nil)
		writeSeries(t, base, "ws_flood_total", 0, 250, nil)
		s := readSummary(t, base)
		if s.Ingest.CapturedSeries != 200 || !s.Ingest.CapReached || s.Ingest.CapReason != "series_limit" {
			t.Errorf("captured_series=%d cap_reached=%v (%q), want 200 and series_limit", s.Ingest.CapturedSeries, s.Ingest.CapReached, s.Ingest.CapReason)
		}
		if s.Ingest.Overflow.MaxSeriesPerMetric != 200 {
			t.Errorf("max_series_per_metric=%d, want 200", s.Ingest.Overflow.MaxSeriesPerMetric)
		}
		if got, want := s.Ingest.Overflow.Limits["metric_series_limit"], perMetricLimit(100); got != want {
			t.Errorf("limits.metric_series_limit=%+v, want %+v", got, want)
		}
	})

	t.Run("variable", func(t *testing.T) {
		base := startWorkspaceServer(t, []string{"-listen", "127.0.0.1:0", "-history-retention", "0s", "-max-series", "200"},
			map[string]string{"CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT": "60"})
		writeSeries(t, base, "ws_flood_total", 0, 200, nil)
		s := readSummary(t, base)
		if len(s.Ingest.Overflow.Top) != 1 || s.Ingest.Overflow.Top[0].CapturedSeries != 120 || s.Ingest.Overflow.MaxSeriesPerMetric != 120 {
			t.Errorf("overflow=%+v, want ws_flood_total capped at 120", s.Ingest.Overflow)
		}
		if got, want := s.Ingest.Overflow.Limits["metric_series_limit"], perMetricLimit(60); got != want {
			t.Errorf("limits.metric_series_limit=%+v, want %+v", got, want)
		}
	})
}

// TestWorkspaceStartupRefusals proves fail-closed startup through run().
func TestWorkspaceStartupRefusals(t *testing.T) {
	tokFile := filepath.Join(t.TempDir(), "auth.tok")
	if err := os.WriteFile(tokFile, []byte(wsTestToken+"\n"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	cases := []struct {
		name    string
		args    []string
		env     map[string]string
		wantErr []string
	}{
		{"non-loopback without token", []string{"-listen", "0.0.0.0:0"}, nil, []string{"-auth-token-file", "-auth-token", "CARDISCOPE_AUTH_TOKEN", "-allow-unauthenticated"}},
		{"token with allow-unauthenticated", []string{"-listen", "127.0.0.1:0", "-allow-unauthenticated", "-auth-token-file", tokFile}, nil, []string{"configuration conflict", "-allow-unauthenticated"}},
		{"two token sources", []string{"-listen", "127.0.0.1:0", "-auth-token", wsTestToken}, map[string]string{"CARDISCOPE_AUTH_TOKEN": wsTestToken}, []string{"configuration conflict", "-auth-token", "CARDISCOPE_AUTH_TOKEN"}},
		{"short token", []string{"-listen", "127.0.0.1:0"}, map[string]string{"CARDISCOPE_AUTH_TOKEN": "short"}, []string{"32 bytes"}},
		{"removed admin token env", []string{"-listen", "127.0.0.1:0"}, map[string]string{"CARDISCOPE_ADMIN_TOKEN": wsTestToken}, []string{"CARDISCOPE_ADMIN_TOKEN", "CARDISCOPE_AUTH_TOKEN"}},
		{"removed flag", []string{"-listen", "127.0.0.1:0", "-max-sessions", "4"}, nil, []string{"flag provided but not defined", "-max-sessions"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// A revision that accepts the configuration would serve until the
			// context ends; the deadline turns that into a nil error.
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var stdout, stderr bytes.Buffer
			err := run(ctx, tc.args, envMap(tc.env), &stdout, &stderr)
			if err == nil {
				t.Fatalf("run(%v) succeeded, want a startup refusal", tc.args)
			}
			for _, want := range tc.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err, want)
				}
			}
			if strings.Contains(err.Error(), wsTestToken) {
				t.Errorf("error echoes the token: %v", err)
			}
		})
	}
}

// TestWorkspaceSnapshotMaxBytesFlag exercises -snapshot-max-bytes and
// CARDISCOPE_SNAPSHOT_MAX_BYTES through run(): out-of-range startup refusals,
// the /api/v1/summary limits table, and both export and import enforcement.
func TestWorkspaceSnapshotMaxBytesFlag(t *testing.T) {
	refused := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"flag below 1 MiB", []string{"-listen", "127.0.0.1:0", "-snapshot-max-bytes", "1048575"}, nil},
		{"flag above 16 GiB", []string{"-listen", "127.0.0.1:0", "-snapshot-max-bytes", "17179869185"}, nil},
		{"env below 1 MiB", []string{"-listen", "127.0.0.1:0"}, map[string]string{"CARDISCOPE_SNAPSHOT_MAX_BYTES": "1048575"}},
		{"env above 16 GiB", []string{"-listen", "127.0.0.1:0"}, map[string]string{"CARDISCOPE_SNAPSHOT_MAX_BYTES": "17179869185"}},
	}
	for _, tc := range refused {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var stdout, stderr bytes.Buffer
			err := run(ctx, tc.args, envMap(tc.env), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), "-snapshot-max-bytes") {
				t.Fatalf("run(%v, %v) err = %v, want error naming -snapshot-max-bytes", tc.args, tc.env, err)
			}
		})
	}

	type snapLimit struct {
		Flag     string `json:"flag"`
		Env      string `json:"env"`
		Value    int64  `json:"value"`
		Max      int64  `json:"max"`
		Raisable bool   `json:"raisable"`
	}
	type summaryLimits struct {
		Ingest struct {
			Overflow struct {
				Limits map[string]snapLimit `json:"limits"`
			} `json:"overflow"`
		} `json:"ingest"`
	}
	readLimit := func(t *testing.T, base string) snapLimit {
		t.Helper()
		r := wsDo(t, http.MethodGet, base+"/api/v1/summary", nil, nil)
		if r.status != http.StatusOK {
			t.Fatalf("GET /api/v1/summary status=%d body=%s", r.status, r.body)
		}
		var s summaryLimits
		if err := json.Unmarshal(r.body, &s); err != nil {
			t.Fatalf("decode summary: %v (%s)", err, r.body)
		}
		got, ok := s.Ingest.Overflow.Limits["snapshot_max_bytes"]
		if !ok {
			t.Fatalf("limits lacks snapshot_max_bytes: %+v", s.Ingest.Overflow.Limits)
		}
		return got
	}

	// Produce a snapshot larger than 1 MiB decompressed (~1.3 MiB) from a server
	// configured via CARDISCOPE_SNAPSHOT_MAX_BYTES=4194304 (4 MiB).
	srcBase := startWorkspaceServer(t,
		[]string{"-listen", "127.0.0.1:0", "-history-retention", "0s"},
		map[string]string{"CARDISCOPE_SNAPSHOT_MAX_BYTES": "4194304"},
	)
	if got, want := readLimit(t, srcBase), (snapLimit{
		Flag: "-snapshot-max-bytes", Env: "CARDISCOPE_SNAPSHOT_MAX_BYTES",
		Value: 4 << 20, Max: 16 << 30, Raisable: true,
	}); got != want {
		t.Errorf("4 MiB limits.snapshot_max_bytes = %+v, want %+v", got, want)
	}
	writeSeries(t, srcBase, "ws_snapshot_size_cap_requests_total", 0, 18_000, nil)
	expResp := wsDo(t, http.MethodGet, srcBase+"/api/v1/workspace/snapshot", nil, nil)
	if expResp.status != http.StatusOK {
		t.Fatalf("4 MiB export status=%d body=%s", expResp.status, expResp.body)
	}
	snapBytes := expResp.body

	// Re-importing its own export succeeds on the 4 MiB server.
	impOK := wsDo(t, http.MethodPost, srcBase+"/api/v1/workspace/import?rules=keep", bytes.NewReader(snapBytes), func(req *http.Request) {
		req.Header.Set("Content-Type", "application/gzip")
		req.Header.Set(wsCSRFHeader, "1")
	})
	if impOK.status != http.StatusOK {
		t.Fatalf("4 MiB self-reimport status=%d body=%s", impOK.status, impOK.body)
	}

	// A 1 MiB server refuses both exporting > 1 MiB and importing the > 1 MiB snapshot.
	tightBase := startWorkspaceServer(t,
		[]string{"-listen", "127.0.0.1:0", "-history-retention", "0s", "-snapshot-max-bytes", "1048576"},
		nil,
	)
	if got, want := readLimit(t, tightBase), (snapLimit{
		Flag: "-snapshot-max-bytes", Env: "CARDISCOPE_SNAPSHOT_MAX_BYTES",
		Value: 1 << 20, Max: 16 << 30, Raisable: true,
	}); got != want {
		t.Errorf("1 MiB limits.snapshot_max_bytes = %+v, want %+v", got, want)
	}
	writeSeries(t, tightBase, "ws_snapshot_size_cap_requests_total", 0, 18_000, nil)
	expTight := wsDo(t, http.MethodGet, tightBase+"/api/v1/workspace/snapshot", nil, nil)
	if expTight.status != http.StatusRequestEntityTooLarge || !isAPIError(expTight.body, "payload_too_large") {
		t.Errorf("1 MiB export status=%d body=%s, want 413 payload_too_large", expTight.status, expTight.body)
	}
	impTight := wsDo(t, http.MethodPost, tightBase+"/api/v1/workspace/import?rules=keep", bytes.NewReader(snapBytes), func(req *http.Request) {
		req.Header.Set("Content-Type", "application/gzip")
		req.Header.Set(wsCSRFHeader, "1")
	})
	if impTight.status != http.StatusRequestEntityTooLarge || !isAPIError(impTight.body, "payload_too_large") {
		t.Errorf("1 MiB import status=%d body=%s, want 413 payload_too_large", impTight.status, impTight.body)
	}
}
