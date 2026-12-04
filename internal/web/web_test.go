// SPDX-License-Identifier: Apache-2.0

package web

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

const wantStrictCSP = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"

func TestSecurityHeaders(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	})
	h := SecurityHeaders(inner)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
	}
	wantHeaders := map[string]string{
		"X-Content-Type-Options":  "nosniff",
		"X-Frame-Options":         "DENY",
		"Referrer-Policy":         "no-referrer",
		"Content-Security-Policy": wantStrictCSP,
	}
	for k, want := range wantHeaders {
		if got := rec.Header().Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	if strings.Contains(rec.Header().Get("Content-Security-Policy"), "unsafe-inline") {
		t.Error("CSP must not allow unsafe-inline")
	}
}

func TestIndexStaticAssetsAndContentHash(t *testing.T) {
	h := SecurityHeaders(NewHandler(Options{ListenAddr: "127.0.0.1:9099"}))

	// 1. GET / renders workbench shell with content-hashed static asset links and zero inline CSS/JS.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want %d", rec.Code, http.StatusOK)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("Content-Type = %q, want text/html prefix", ct)
	}
	if got := rec.Header().Get("Content-Security-Policy"); got != wantStrictCSP {
		t.Errorf("GET / CSP = %q, want %q", got, wantStrictCSP)
	}

	body := rec.Body.String()
	if !strings.Contains(body, "127.0.0.1:9099") {
		t.Error("index page does not include configured listen address")
	}

	cssLinkRe := regexp.MustCompile(`href="/assets/app\.css\?v=([0-9a-f]{8})"`)
	jsLinkRe := regexp.MustCompile(`src="/assets/app\.js\?v=([0-9a-f]{8})"`)
	cssMatch := cssLinkRe.FindStringSubmatch(body)
	jsMatch := jsLinkRe.FindStringSubmatch(body)
	if len(cssMatch) != 2 {
		t.Fatalf("index page missing content-hashed /assets/app.css?v=<8-hex> link")
	}
	if len(jsMatch) != 2 {
		t.Fatalf("index page missing content-hashed /assets/app.js?v=<8-hex> script tag")
	}
	if cssMatch[1] != jsMatch[1] {
		t.Errorf("CSS hash %q != JS hash %q", cssMatch[1], jsMatch[1])
	}

	// Ensure strict CSP compliance: zero inline <style>, zero inline <script>, zero on*= handlers.
	lowerBody := strings.ToLower(body)
	if strings.Contains(lowerBody, "<style") {
		t.Error("index HTML must not contain inline <style> blocks")
	}
	if matched, _ := regexp.MatchString(`(?i)\bon[a-z]+\s*=`, body); matched {
		t.Error("index HTML must not contain inline on*= event handler attributes")
	}
	scriptTagRe := regexp.MustCompile(`(?is)<script\b([^>]*)>(.*?)</script>`)
	for _, m := range scriptTagRe.FindAllStringSubmatch(body, -1) {
		attrs := m[1]
		inner := strings.TrimSpace(m[2])
		if !strings.Contains(attrs, `src="/assets/app.js?v=`) || inner != "" {
			t.Errorf("index HTML contains non-external or inline <script> tag: attrs=%q inner=%q", attrs, inner)
		}
	}

	// 2. Static embedded /assets/app.css and /assets/app.js served with immutable cache headers.
	assetCases := []struct {
		path        string
		contentType string
		mustContain string
	}{
		{"/assets/app.css?v=" + cssMatch[1], "text/css; charset=utf-8", "--t2o-accent"},
		{"/assets/app.js?v=" + jsMatch[1], "text/javascript; charset=utf-8", "X-Cardiscope-CSRF"},
	}
	for _, tc := range assetCases {
		assetRec := httptest.NewRecorder()
		h.ServeHTTP(assetRec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if assetRec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", tc.path, assetRec.Code)
		}
		if got := assetRec.Header().Get("Content-Type"); got != tc.contentType {
			t.Errorf("GET %s Content-Type = %q, want %q", tc.path, got, tc.contentType)
		}
		if got := assetRec.Header().Get("Cache-Control"); got != "public, max-age=31536000, immutable" {
			t.Errorf("GET %s Cache-Control = %q, want immutable 1y header", tc.path, got)
		}
		if got := assetRec.Header().Get("Content-Security-Policy"); got != wantStrictCSP {
			t.Errorf("GET %s CSP = %q, want %q", tc.path, got, wantStrictCSP)
		}
		if !strings.Contains(assetRec.Body.String(), tc.mustContain) {
			t.Errorf("GET %s body missing expected token %q", tc.path, tc.mustContain)
		}
	}

	// 3. Unknown paths and probes return 404 from web handler.
	for _, path := range []string{"/does-not-exist", "/healthz", "/readyz", "/assets/missing.js"} {
		missing := httptest.NewRequest(http.MethodGet, path, nil)
		missingRec := httptest.NewRecorder()
		h.ServeHTTP(missingRec, missing)
		if missingRec.Code != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want %d", path, missingRec.Code, http.StatusNotFound)
		}
	}
}

func TestAuthCheckerSeamKeepsAssetsUnauthenticated(t *testing.T) {
	h := NewHandler(Options{
		ListenAddr:  "127.0.0.1:8080",
		AuthChecker: func(*http.Request) bool { return false },
	})

	recIdx := httptest.NewRecorder()
	h.ServeHTTP(recIdx, httptest.NewRequest(http.MethodGet, "/", nil))
	if recIdx.Code != http.StatusUnauthorized {
		t.Errorf("unauthenticated GET / with AuthChecker status = %d, want 401", recIdx.Code)
	}

	for _, asset := range []string{"/assets/app.css", "/assets/app.js"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, asset, nil))
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s with AuthChecker status = %d, want 200", asset, rec.Code)
		}
	}
}
