// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

const wantStrictCSP = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"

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
	csp := rec.Header().Get("Content-Security-Policy")
	if !strings.Contains(csp, "font-src 'self'") {
		t.Errorf("CSP %q must include font-src 'self'", csp)
	}
	for _, forbidden := range []string{"unsafe-inline", "unsafe-eval", "http:", "https:"} {
		if strings.Contains(csp, forbidden) {
			t.Errorf("CSP must not contain %q: %q", forbidden, csp)
		}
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
	uplotCSSRe := regexp.MustCompile(`href="/assets/vendor/uplot\.min\.css\?v=([0-9a-f]{8})"`)
	uplotJSRe := regexp.MustCompile(`src="/assets/vendor/uplot\.iife\.min\.js\?v=([0-9a-f]{8})"`)
	chartsJSRe := regexp.MustCompile(`src="/assets/charts\.js\?v=([0-9a-f]{8})"`)
	cssMatch := cssLinkRe.FindStringSubmatch(body)
	uplotCSSMatch := uplotCSSRe.FindStringSubmatch(body)
	uplotJSMatch := uplotJSRe.FindStringSubmatch(body)
	chartsJSMatch := chartsJSRe.FindStringSubmatch(body)
	if len(cssMatch) != 2 {
		t.Fatalf("index page missing content-hashed /assets/app.css?v=<8-hex> link")
	}
	if len(uplotCSSMatch) != 2 {
		t.Fatalf("index page missing content-hashed /assets/vendor/uplot.min.css?v=<8-hex> link")
	}
	if len(uplotJSMatch) != 2 {
		t.Fatalf("index page missing content-hashed /assets/vendor/uplot.iife.min.js?v=<8-hex> script tag")
	}
	if len(chartsJSMatch) != 2 {
		t.Fatalf("index page missing content-hashed /assets/charts.js?v=<8-hex> script tag")
	}
	hashes := map[string]string{
		"uplot.min.css":     uplotCSSMatch[1],
		"uplot.iife.min.js": uplotJSMatch[1],
		"charts.js":         chartsJSMatch[1],
	}
	allowedScripts := []string{
		`src="/assets/vendor/uplot.iife.min.js?v=`,
		`src="/assets/charts.js?v=`,
	}
	for _, route := range appModuleRoutes() {
		re := regexp.MustCompile(`src="` + regexp.QuoteMeta(route) + `\?v=([0-9a-f]{8})"`)
		m := re.FindStringSubmatch(body)
		if len(m) != 2 {
			t.Fatalf("index page missing content-hashed %s?v=<8-hex> script tag", route)
		}
		hashes[route] = m[1]
		allowedScripts = append(allowedScripts, `src="`+route+`?v=`)
	}
	for name, hVal := range hashes {
		if cssMatch[1] != hVal {
			t.Errorf("CSS hash %q != %s hash %q", cssMatch[1], name, hVal)
		}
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
		allowed := false
		for _, prefix := range allowedScripts {
			if strings.Contains(attrs, prefix) {
				allowed = true
				break
			}
		}
		if !allowed || inner != "" {
			t.Errorf("index HTML contains non-external or inline <script> tag: attrs=%q inner=%q", attrs, inner)
		}
	}

	for _, tok := range []string{
		`id="btn-open-scrape-modal"`,
		`id="scrape-modal"`,
		`id="exposition-modal"`,
		`id="subtab-otel"`,
		`id="output-panel-otel"`,
		`id="otel-options-form"`,
		`id="otel-processor-name"`,
		`id="btn-regenerate-otel"`,
		`id="btn-copy-otel"`,
		`id="btn-download-otel"`,
		`id="otel-output"`,
		`id="otel-warn-banner"`,
		`id="otel-warn-banner-text"`,
		`id="otel-expressibility-tbody"`,
		`id="subtab-adaptive"`,
		`id="subtab-terraform"`,
		`id="output-panel-terraform"`,
		`id="tf-choice-banner"`,
		`id="tf-choice-banner-text"`,
		`id="tf-options-form"`,
		`id="tf-segment"`,
		`id="tf-include-provider"`,
		`id="btn-regenerate-tf"`,
		`id="tf-expressibility-tbody"`,
		`id="btn-copy-tf"`,
		`id="btn-download-tf"`,
		`id="tf-output"`,
		`id="subtab-summary"`,
		`id="btn-logout"`,
		`id="btn-reset-workspace"`,
		`id="reset-modal"`,
		`id="history-status-banner"`,
		`id="stat-history"`,
		`id="stat-history-sub"`,
	} {
		if !strings.Contains(body, tok) {
			t.Errorf("index HTML missing expected element %q", tok)
		}
	}

	// 2. Static embedded /assets/app.css and frontend JS modules served with immutable cache headers.
	assetCases := []struct {
		path        string
		contentType string
		mustContain string
	}{
		{"/assets/app.css?v=" + cssMatch[1], "text/css; charset=utf-8", "--t2o-accent"},
		{"/assets/core.js?v=" + hashes["/assets/core.js"], "text/javascript; charset=utf-8", "X-Cardiscope-CSRF"},
	}
	for _, route := range appModuleRoutes() {
		if route == "/assets/core.js" {
			continue
		}
		assetCases = append(assetCases, struct {
			path        string
			contentType string
			mustContain string
		}{route + "?v=" + hashes[route], "text/javascript; charset=utf-8", "window.Cardiscope"})
	}
	var combinedJS strings.Builder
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
		if tc.contentType == "text/javascript; charset=utf-8" {
			jsBody := assetRec.Body.String()
			combinedJS.WriteString(jsBody)
			combinedJS.WriteByte('\n')
			for _, banned := range []string{
				"innerHTML",
				"outerHTML",
				`setAttribute("style"`,
				`setAttribute('style'`,
				"cssText",
				"eval(",
				"new Function",
			} {
				if strings.Contains(jsBody, banned) {
					t.Errorf("%s must not use CSP-unsafe pattern %q", tc.path, banned)
				}
			}
		}
	}
	allJSSrc := combinedJS.String()
	for _, endpoint := range []string{
		"/ingest/exposition",
		"/emit/otel",
		"/emit/adaptive-metrics",
		"/emit/terraform",
		"/emit/summary",
		"/api/v1/auth/login",
		"/api/v1/auth/logout",
		"/api/v1/auth/me",
		"/api/v1/workspace/reset",
	} {
		if !strings.Contains(allJSSrc, endpoint) {
			t.Errorf("frontend JS modules missing endpoint %q", endpoint)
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

func TestWorkbenchRowAndURLStyles(t *testing.T) {
	h := NewHandler(Options{})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/assets/app.css", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /assets/app.css = %d, want 200", rec.Code)
	}
	css := rec.Body.String()
	for _, row := range []string{"row-disabled", "series-row-dimmed"} {
		pattern := regexp.MustCompile(`\.` + row + `\s*\{[^}]*\bopacity\s*:`)
		if pattern.MatchString(css) {
			t.Errorf("%s fades live row content with group opacity", row)
		}
	}
	baseInput := regexp.MustCompile(`input\[type="text"\]\s*,[^{}]+\{`).FindString(css)
	if !strings.Contains(baseInput, `input[type="url"]`) {
		t.Error("URL inputs do not share the base text input style")
	}
}

func TestLoginViewUnauthenticatedVsWorkbenchAuthenticated(t *testing.T) {
	authed := false
	h := SecurityHeaders(NewHandler(Options{
		ListenAddr:  "198.51.100.10:8080",
		AuthChecker: func(*http.Request) bool { return authed },
	}))

	// 1. Unauthenticated GET / serves login.html.tmpl with zero workspace data under strict CSP.
	recLogin := httptest.NewRecorder()
	h.ServeHTTP(recLogin, httptest.NewRequest(http.MethodGet, "/", nil))
	if recLogin.Code != http.StatusOK {
		t.Fatalf("unauthenticated GET / status = %d, want 200 (login view)", recLogin.Code)
	}
	if ct := recLogin.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("login Content-Type = %q, want text/html", ct)
	}
	if cc := recLogin.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("login Cache-Control = %q, want no-store", cc)
	}
	if csp := recLogin.Header().Get("Content-Security-Policy"); csp != wantStrictCSP {
		t.Errorf("login CSP = %q, want %q", csp, wantStrictCSP)
	}

	loginBody := recLogin.Body.String()
	for _, want := range []string{`data-page="login"`, `id="login-form"`, `id="login-token"`, `/assets/app.css?v=`, `/assets/core.js?v=`, `/assets/app.js?v=`} {
		if !strings.Contains(loginBody, want) {
			t.Errorf("login view missing %q", want)
		}
	}
	for _, forbidden := range []string{`metrics-tbody`, `rules-list`, `Reset workspace`, `198.51.100.10:8080`, `<style`, `uplot`, `charts.js`} {
		if strings.Contains(strings.ToLower(loginBody), strings.ToLower(forbidden)) {
			t.Errorf("login view must not contain %q", forbidden)
		}
	}
	if matched, _ := regexp.MatchString(`(?i)\bon[a-z]+\s*=`, loginBody); matched {
		t.Error("login HTML must not contain inline on*= event handler attributes")
	}

	// 2. /assets/* remains loadable unauthenticated under strict CSP.
	for _, asset := range []string{"/assets/app.css", "/assets/core.js", "/assets/app.js"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, asset, nil))
		if rec.Code != http.StatusOK {
			t.Errorf("unauthenticated GET %s status = %d, want 200", asset, rec.Code)
		}
		if got := rec.Header().Get("Content-Security-Policy"); got != wantStrictCSP {
			t.Errorf("GET %s CSP = %q, want %q", asset, got, wantStrictCSP)
		}
	}

	// 3. Authenticated GET / renders index.html.tmpl workbench shell.
	authed = true
	recWB := httptest.NewRecorder()
	h.ServeHTTP(recWB, httptest.NewRequest(http.MethodGet, "/", nil))
	if recWB.Code != http.StatusOK {
		t.Fatalf("authenticated GET / status = %d, want 200", recWB.Code)
	}
	wbBody := recWB.Body.String()
	if !strings.Contains(wbBody, `id="metrics-tbody"`) || strings.Contains(wbBody, `id="login-form"`) {
		t.Error("authenticated GET / did not render workbench shell")
	}
}

func TestAppJSRuleMutationSerialisationAndEmptyValueRegex(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => { this.className = (this.className + " " + c).trim(); },
      remove: (c) => { this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" "); }
    };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    for (const fn of list) fn(payload || { target: this, preventDefault() {} });
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") this.textContent += n;
      else if (n) this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.textContent = "";
    this.append(...nodes);
  }
  contains(target) {
    if (!target) return false;
    if (this === target) return true;
    for (const ch of this.children) {
      if (ch && typeof ch.contains === "function" && ch.contains(target)) return true;
    }
    return false;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "input" && ch.tagName === "INPUT") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        else if (sel === ".tab-btn" && ch.className.split(" ").includes("tab-btn")) out.push(ch);
        else if (sel === "input[data-keep-label]" && ch.tagName === "INPUT" && ch.getAttribute("data-keep-label") !== null) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) byIdMap.set(id, new FakeElement("div", id));
  return byIdMap.get(id);
}

const docListeners = Object.create(null);
const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: () => [],
  addEventListener: (ev, fn) => {
    if (!docListeners[ev]) docListeners[ev] = [];
    docListeners[ev].push(fn);
  }
};

let serverRules = { schema_version: 1, rules: [] };
let serverRev = 0;
let putHistory = [];
let inFlightPuts = 0;
let maxConcurrentPuts = 0;
let nextPutGate = null;
let failNextPutStatus = 0;
let serverResetAt = null;

FakeElement.prototype.focus = function () { document.activeElement = this; };

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPrediction(rev) {
  return {
    rules_revision: rev,
    before_series: 2,
    dropped_series: 0,
    collapsed_series: 0,
    after_series: 2,
    reduction_percent: 0,
    before_billable_series_equiv: 2,
    alloy_projected_dpm: null,
    alloy_billable_series_equiv: 2,
    am_projected_series: null,
    am_projected_dpm: null,
    am_billable_series_equiv: null,
    dropped_by_rule: {},
    collapsed_by_rule: {},
    collision_warnings: []
  };
}

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: false });
  }
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: serverResetAt },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 2, overflow_estimated_series: 0, metric_count: 2, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(serverRev)
    });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    return jsonResp(200, {
      total: 2, page: 1, limit: 50,
      items: [
        { metric_id: 1, name: "metric_alpha", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 50, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
        { metric_id: 2, name: "metric_beta", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 50, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
      ]
    });
  }
  if (path.startsWith("/api/v1/metrics/1?")) {
    return jsonResp(200, {
      metric: { metric_id: 1, name: "metric_alpha", type: "counter", help: "", unit: "", active_series: 2, percent_of_total: 100, estimated_dpm: null, after_series: 2, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
      labels: [
        { label_id: 10, name: "env", distinct_values: 2, top_values: [{ value: "", series_count: 1 }, { value: "prod.eu+1", series_count: 1 }] }
      ]
    });
  }
  if (path === "/api/v1/workspace/reset" && method === "POST") {
    return jsonResp(200, {});
  }
  if (path === "/api/v1/rules" && method === "GET") {
    return jsonResp(200, { ruleset: serverRules, revision: serverRev }, { etag: '"' + serverRev + '"' });
  }
  if (path === "/api/v1/rules" && method === "PUT") {
    inFlightPuts++;
    if (inFlightPuts > maxConcurrentPuts) maxConcurrentPuts = inFlightPuts;
    const hdrs = (opts && opts.headers) || {};
    const ifMatch = hdrs["If-Match"] || hdrs["if-match"] || "";
    const body = JSON.parse(opts.body);
    putHistory.push(body);
    if (nextPutGate) {
      const gate = nextPutGate;
      nextPutGate = null;
      await gate;
    }
    inFlightPuts--;
    if (!ifMatch) {
      return jsonResp(428, { error: { code: "precondition_required", message: "If-Match header is required" } });
    }
    if (ifMatch !== '"' + serverRev + '"') {
      return jsonResp(412, { error: { code: "precondition_failed", message: "rules revision does not match If-Match" } });
    }
    if (failNextPutStatus) {
      const st = failNextPutStatus;
      failNextPutStatus = 0;
      return jsonResp(st, { error: { code: "validation_failed", message: "simulated failure" }, field_errors: [{ field: "rules", message: "bad" }] });
    }
    serverRev++;
    serverRules = {
      schema_version: 1,
      rules: body.rules.map((r, idx) => Object.assign({ id: r.id || ("00000000-0000-4000-8000-" + String(serverRev * 100 + idx).padStart(12, "0")) }, r))
    };
    return jsonResp(200, { ruleset: serverRules, revision: serverRev, prediction: emptyPrediction(serverRev) }, { etag: '"' + serverRev + '"' });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview" },
  addEventListener: () => {}
};
const context = vm.createContext({
  window: windowObj,
  document,
  URLSearchParams,
  navigator: {},
  Promise,
  JSON,
  Array,
  Object,
  Number,
  String,
  Boolean,
  Math,
  Error
});

vm.runInContext(appCode, context);

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

(async () => {
  for (let i = 0; i < 10; i++) await flush();

  // 1. Overlapping clicks on two bulk Drop actions while first PUT is pending.
  const rows = byIdMap.get("metrics-tbody").children;
  if (rows.length !== 2) throw new Error("expected 2 rendered metric rows, got " + rows.length);
  const cbAlpha = rows[0].querySelectorAll("input")[0];
  const cbBeta = rows[1].querySelectorAll("input")[0];
  const bulkDropBtn = byIdMap.get("btn-bulk-drop");

  let releaseFirstPut;
  nextPutGate = new Promise((r) => { releaseFirstPut = r; });

  cbAlpha.checked = true;
  cbAlpha.dispatch("change");
  bulkDropBtn.dispatch("click");
  await flush();
  cbAlpha.checked = false;
  cbAlpha.dispatch("change");
  cbBeta.checked = true;
  cbBeta.dispatch("change");
  bulkDropBtn.dispatch("click");
  await flush();

  const putsWhileFirstPending = putHistory.length;
  releaseFirstPut();
  for (let i = 0; i < 20; i++) await flush();

  // 2. Failure recovery: first edit fails with 422, queued second edit still succeeds.
  failNextPutStatus = 422;
  const deleteRule = (idx) => byIdMap.get("rules-list").children[idx]
    .querySelectorAll("button").find((b) => b.textContent === "Delete");
  let releaseFailPut;
  nextPutGate = new Promise((r) => { releaseFailPut = r; });
  deleteRule(1).dispatch("click");
  await flush();
  const keepAlpha = byIdMap.get("metrics-tbody").children[0].querySelectorAll("button").find((b) => b.textContent === "Keep");
  keepAlpha.dispatch("click");
  await flush();
  releaseFailPut();
  for (let i = 0; i < 20; i++) await flush();
  const rulesAfterRecovery = serverRules.rules.slice();

  // 3. Empty label value emits ^$ and non-empty escapes RE2 metacharacters.
  const inspectAlpha = byIdMap.get("metrics-tbody").children[0].querySelectorAll("a")[0];
  inspectAlpha.dispatch("click");
  for (let i = 0; i < 15; i++) await flush();

  const showValuesBtn = byIdMap.get("metric-detail-labels").querySelectorAll("button").find((b) => b.textContent === "Show values");
  if (!showValuesBtn) throw new Error("expected Show values button on compact Metric Detail label row");
  showValuesBtn.dispatch("click");
  await flush();

  const detailButtons = byIdMap.get("metric-detail-labels").querySelectorAll("button").filter((b) => b.textContent === "Drop series on all metrics");
  if (detailButtons.length !== 2) throw new Error("expected 2 global series drop buttons, got " + detailButtons.length);

  detailButtons[0].dispatch("click"); // value === ""
  detailButtons[1].dispatch("click"); // value === "prod.eu+1"
  for (let i = 0; i < 25; i++) await flush();

  const finalRuleSet = serverRules;

  const clear = getOrCreate("btn-clear-rules");
  const cancel = getOrCreate("btn-cancel-clear-rules");
  const confirm = getOrCreate("btn-confirm-clear-rules");
  const backdrop = getOrCreate("clear-rules-modal-backdrop");
  backdrop.hidden = true;
  let writes = putHistory.length;
  clear.dispatch("click");
  await flush();
  if (putHistory.length !== writes) throw new Error("Clear all writes before confirmation");
  if (backdrop.hidden || document.activeElement !== cancel) throw new Error("Clear all must open with Cancel focused");
  cancel.dispatch("click");
  if (!backdrop.hidden || putHistory.length !== writes) throw new Error("Cancel did not leave rules unchanged");

  const undo = getOrCreate("btn-undo-delete-rule");
  const originalIDs = finalRuleSet.rules.map((r) => r.id);
  deleteRule(1).dispatch("click");
  await flush();
  if (undo.hidden || serverRules.rules.some((r) => r.id === originalIDs[1])) throw new Error("Deletion must offer Undo");
  undo.dispatch("click");
  await flush();
  if (!undo.hidden || serverRules.rules.map((r) => r.id).join() !== originalIDs.join()) {
    throw new Error("Undo did not restore the rule to its original position");
  }

  deleteRule(1).dispatch("click");
  await flush();
  serverRev++; // Another editor saved a revision; a normal refresh adopts it.
  getOrCreate("btn-refresh").dispatch("click");
  await flush();
  writes = putHistory.length;
  undo.dispatch("click");
  await flush();
  if (!undo.hidden || putHistory.length !== writes) throw new Error("Undo survived another editor's revision");

  deleteRule(0).dispatch("click");
  await flush();
  if (undo.hidden) throw new Error("Expected Undo before reset");
  getOrCreate("btn-confirm-reset").dispatch("click");
  await flush();
  if (!undo.hidden) throw new Error("Undo survived workspace reset at the same revision");

  serverRules = finalRuleSet;
  serverRev++;
  getOrCreate("btn-refresh").dispatch("click");
  await flush();
  deleteRule(0).dispatch("click");
  await flush();
  if (undo.hidden) throw new Error("Expected Undo before a reset by another editor");
  serverResetAt = "2026-12-04T20:10:00Z";
  getOrCreate("btn-refresh").dispatch("click");
  await flush();
  if (!undo.hidden) throw new Error("Undo survived a remote reset at the same revision");

  clear.dispatch("click");
  confirm.dispatch("click");
  await flush();
  if (!backdrop.hidden || !clear.disabled || serverRules.rules.length !== 0) throw new Error("Confirm did not clear rules and disable Clear all");

  const formErrors = getOrCreate("rule-form-errors");
  const importErrors = getOrCreate("rule-import-errors");
  getOrCreate("rule-kind").value = "replace";
  getOrCreate("rule-kind").dispatch("change");
  failNextPutStatus = 422;
  getOrCreate("add-rule-form").dispatch("submit");
  await flush();
  if (formErrors.hidden || document.activeElement !== formErrors || formErrors.children[0]?.textContent !== "rules: bad") {
    throw new Error("Invalid add does not show and focus errors at the form");
  }
  if (putHistory.at(-1).rules[0]?.kind !== "replace") throw new Error("Add changed the submitted rule kind");

  getOrCreate("import-rules-panel").hidden = true;
  getOrCreate("btn-toggle-import-rules").dispatch("click");
  getOrCreate("import-rules-text").value = '{"schema_version":1,"rules":[{"kind":"keep_series"}]}';
  failNextPutStatus = 422;
  getOrCreate("btn-apply-import").dispatch("click");
  await flush();
  if (importErrors.hidden || document.activeElement !== importErrors || importErrors.children[0]?.textContent !== "rules: bad") {
    throw new Error("Invalid import does not show and focus errors in the import panel");
  }
  if (formErrors.hidden) throw new Error("Import replaced errors for the add form");

  process.stdout.write(JSON.stringify({
    maxConcurrentPuts,
    putsWhileFirstPending,
    firstTwoPuts: putHistory.slice(0, 2),
    rulesAfterRecovery,
    finalRuleSet
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		MaxConcurrentPuts     int             `json:"maxConcurrentPuts"`
		PutsWhileFirstPending int             `json:"putsWhileFirstPending"`
		FirstTwoPuts          []rules.RuleSet `json:"firstTwoPuts"`
		RulesAfterRecovery    []rules.Rule    `json:"rulesAfterRecovery"`
		FinalRuleSet          rules.RuleSet   `json:"finalRuleSet"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if res.MaxConcurrentPuts != 1 {
		t.Errorf("maxConcurrentPuts = %d, want 1 (overlapping rule PUTs must be serialised)", res.MaxConcurrentPuts)
	}
	if res.PutsWhileFirstPending != 1 {
		t.Errorf("putsWhileFirstPending = %d, want 1 (second edit must wait for first PUT)", res.PutsWhileFirstPending)
	}
	if len(res.FirstTwoPuts) < 2 {
		t.Fatalf("expected at least 2 PUT payloads, got %d", len(res.FirstTwoPuts))
	}
	secondPutMetrics := make([]string, 0, len(res.FirstTwoPuts[1].Rules))
	for _, r := range res.FirstTwoPuts[1].Rules {
		if r.Kind == rules.KindDropMetric {
			secondPutMetrics = append(secondPutMetrics, r.Metric)
		}
	}
	if len(secondPutMetrics) != 2 || secondPutMetrics[0] != "metric_alpha" || secondPutMetrics[1] != "metric_beta" {
		t.Errorf("second PUT drop_metric targets = %v, want [metric_alpha metric_beta]", secondPutMetrics)
	}

	// After failed Delete (422), the queued Keep must still remove metric_alpha's drop rule while keeping metric_beta.
	if len(res.RulesAfterRecovery) != 1 || res.RulesAfterRecovery[0].Metric != "metric_beta" {
		t.Errorf("rules after failed-edit recovery = %+v, want only metric_beta drop rule", res.RulesAfterRecovery)
	}

	// Verify the final ruleset validates cleanly with Go's internal/rules and uses ^$ for empty values.
	if errs := rules.Validate(res.FinalRuleSet); len(errs) > 0 {
		t.Fatalf("final ruleset from app.js failed Go rules.Validate: %+v", errs)
	}

	var sawEmptyMatcher, sawEscapedMatcher bool
	for _, r := range res.FinalRuleSet.Rules {
		if r.Kind == rules.KindDropSeries && r.Label == "env" {
			if r.Regex == "^$" {
				sawEmptyMatcher = true
			}
			if r.Regex == `prod\.eu\+1` {
				sawEscapedMatcher = true
			}
		}
	}
	if !sawEmptyMatcher {
		t.Errorf("missing drop_series rule with regex \"^$\" for empty label value in %+v", res.FinalRuleSet.Rules)
	}
	if !sawEscapedMatcher {
		t.Errorf("missing drop_series rule with escaped regex for prod.eu+1 in %+v", res.FinalRuleSet.Rules)
	}

	// Verify compiled ^$ rule actually drops empty env="" and keeps non-empty env="staging".
	compiled, err := rules.Compile(res.FinalRuleSet)
	if err != nil {
		t.Fatalf("Compile final ruleset error = %v", err)
	}
	dropEmpty := compiled.Eval([]pipeline.LabelPair{
		{Name: "__name__", Value: "metric_alpha"},
		{Name: "env", Value: ""},
	})
	if dropEmpty.Keep {
		t.Error("compiled ^$ rule did not drop series with empty env value")
	}
	keepStaging := compiled.Eval([]pipeline.LabelPair{
		{Name: "__name__", Value: "metric_alpha"},
		{Name: "env", Value: "staging"},
	})
	if !keepStaging.Keep {
		t.Error("compiled ^$ rule unexpectedly dropped series with env=staging")
	}
}

func TestAppJSLatestRuleDryRunPerPanel(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = uiHarnessPrelude + `
FakeElement.prototype.focus = function () { document.activeElement = this; };
const pending = [];
async function fakeFetch(path, opts) {
  if (path === "/api/v1/rules/validate" && opts.method === "POST") {
    return new Promise((resolve) => pending.push(resolve));
  }
  if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 0 });
  if (path === "/api/v1/summary") return jsonResp(200, { workspace: { included_dpm: 1 }, ingest: {}, prediction: {} });
  if (path === "/api/v1/auth/me" || path === "/api/v1/workspace/reset") return jsonResp(200, {});
  throw new Error("Unexpected request " + path);
}
const windowObj = {
  document, fetch: fakeFetch, location: { hash: "#rules" },
  localStorage: { getItem: () => null, setItem() {} }, matchMedia: () => ({ matches: false }),
  setInterval: () => 1, clearInterval() {}, setTimeout: () => 1, clearTimeout() {}, addEventListener() {}
};
vm.runInNewContext(appCode, { window: windowObj, document, URLSearchParams, navigator: {} });
const settle = () => new Promise((resolve) => setImmediate(resolve));
const valid = (before, after) => jsonResp(200, { valid: true, prediction: { before_series: before, after_series: after } });
const invalid = (message) => jsonResp(200, { valid: false, field_errors: [{ field: "rules", message }] });

(async () => {
  await settle();
  const form = getOrCreate("btn-validate-rule");
  const summary = getOrCreate("rule-dryrun-summary");
  const formErrors = getOrCreate("rule-form-errors");
  const importErrors = getOrCreate("rule-import-errors");
  getOrCreate("rule-kind").value = "drop_metric";
  getOrCreate("import-rules-panel").hidden = true;
  getOrCreate("btn-toggle-import-rules").dispatch("click");
  getOrCreate("import-rules-text").value = '{"schema_version":1,"rules":[]}';

  form.dispatch("click"); // Older successful response.
  form.dispatch("click"); // Older field errors.
  form.dispatch("click"); // Older HTTP failure.
  getOrCreate("btn-validate-import").dispatch("click");
  form.dispatch("click"); // Latest form response.
  if (pending.length !== 5) throw new Error("Expected five concurrent dry runs");

  pending[4](valid(9, 5));
  pending[3](invalid("import rejected"));
  await settle();
  if (!summary.textContent.includes("9 -> 5 series") || importErrors.hidden ||
      importErrors.children[0]?.textContent !== "rules: import rejected" || document.activeElement !== importErrors) {
    throw new Error("Dry-run responses must be independent across panels");
  }

  pending[1](invalid("superseded form"));
  await settle();
  if (!formErrors.hidden || document.activeElement !== importErrors) {
    throw new Error("Superseded form dry run showed errors or moved focus");
  }
  pending[2](jsonResp(503, { error: { message: "superseded failure" } }));
  await settle();
  if (!formErrors.hidden || document.activeElement !== importErrors) {
    throw new Error("Superseded form dry-run failure showed errors or moved focus");
  }
  pending[0](valid(10, 1));
  await settle();
  if (!summary.textContent.includes("9 -> 5 series")) {
    throw new Error("Superseded form dry run replaced the latest result");
  }

  form.dispatch("click");
  getOrCreate("btn-confirm-reset").dispatch("click");
  await settle();
  pending[5](valid(12, 10));
  await settle();
  if (summary.textContent !== "") throw new Error("Dry run repopulated the form after workspace reset");
})().catch((err) => { console.error(err); process.exitCode = 1; });
`
	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node dry-run harness failed: %v\n%s", err, out)
	}
}

func TestAppJSAMAggregationDraftPreservedAcrossPolling(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => { this.className = (this.className + " " + c).trim(); },
      remove: (c) => { this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" "); }
    };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    for (const fn of list) fn(payload || { target: this, preventDefault() {} });
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") this.textContent += n;
      else if (n) this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.textContent = "";
    this.append(...nodes);
  }
  contains(target) {
    if (!target) return false;
    if (this === target) return true;
    for (const ch of this.children) {
      if (ch && typeof ch.contains === "function" && ch.contains(target)) return true;
    }
    return false;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "input" && ch.tagName === "INPUT") out.push(ch);
        else if (sel === ".tab-btn" && ch.className.split(" ").includes("tab-btn")) out.push(ch);
        else if (sel === ".subtab-btn" && ch.className.split(" ").includes("subtab-btn")) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id === "tab-output") {
      node.className = "tab-btn";
      node.setAttribute("data-tab", "output");
    } else if (id === "subtab-adaptive") {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", "adaptive");
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}

const tabOutput = getOrCreate("tab-output");
const subtabAdaptive = getOrCreate("subtab-adaptive");

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => {
    if (sel === ".tab-btn") return [tabOutput];
    if (sel === ".subtab-btn") return [subtabAdaptive];
    return [];
  },
  addEventListener: () => {}
};

let serverRules = {
  schema_version: 1,
  rules: [
    {
      id: "rule-summary-1",
      kind: "drop_metric_label",
      enabled: true,
      metric: "rpc_duration",
      match_type: "exact",
      label: "pod"
    }
  ]
};
let serverRev = 1;
let amPhase = 1;
let appliedGuidance = "";
let putPayloads = [];

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPrediction(rev) {
  return {
    rules_revision: rev,
    before_series: 2,
    dropped_series: 0,
    collapsed_series: 0,
    after_series: 2,
    reduction_percent: 0,
    before_billable_series_equiv: 2,
    alloy_projected_dpm: null,
    alloy_billable_series_equiv: 2,
    am_projected_series: 2,
    am_projected_dpm: null,
    am_billable_series_equiv: 2,
    dropped_by_rule: {},
    collapsed_by_rule: {},
    collision_warnings: []
  };
}

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: false });
  }
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 2, overflow_estimated_series: 0, metric_count: 1, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(serverRev)
    });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  }
  if (path === "/api/v1/rules" && method === "GET") {
    return jsonResp(200, { ruleset: serverRules, revision: serverRev }, { etag: '"' + serverRev + '"' });
  }
  if (path === "/api/v1/rules" && method === "PUT") {
    const hdrs = (opts && opts.headers) || {};
    const ifMatch = hdrs["If-Match"] || hdrs["if-match"] || "";
    if (ifMatch !== '"' + serverRev + '"') {
      return jsonResp(412, { error: { code: "precondition_failed", message: "rules revision does not match If-Match" } });
    }
    const body = JSON.parse(opts.body);
    putPayloads.push(body);
    serverRev++;
    serverRules = body;
    amPhase = 3;
    return jsonResp(200, { ruleset: serverRules, revision: serverRev, prediction: emptyPrediction(serverRev) }, { etag: '"' + serverRev + '"' });
  }
  if (path === "/api/v1/emit/adaptive-metrics") {
    if (amPhase === 1) {
      return jsonResp(200, {
        rules: [],
        expressibility: {
          items: [
            { rule_id: "rule-summary-1", status: "needs_aggregation_choice", reason: "summary_quantile_series", guidance: "Select aggregations." }
          ]
        }
      });
    }
    if (amPhase === 2) {
      return jsonResp(200, {
        rules: [],
        expressibility: {
          items: [
            { rule_id: "rule-summary-1", status: "needs_aggregation_choice", reason: "summary_quantile_series", guidance: "Updated guidance." },
            { rule_id: "rule-other", status: "exact", reason: "exact" }
          ]
        }
      });
    }
    const aggregations = serverRules.rules[0].aggregations || [];
    const applied = aggregations.length > 0;
    return jsonResp(200, {
      rules: applied ? [{ metric: "rpc_duration", drop_labels: ["pod"], aggregations }] : [],
      expressibility: {
        items: [{
          rule_id: "rule-summary-1",
          status: applied ? "exact" : "needs_aggregation_choice",
          reason: applied ? "exact" : "summary_quantile_series",
          guidance: appliedGuidance
        }]
      }
    });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#output" },
  addEventListener: () => {}
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj,
  document,
  URLSearchParams,
  navigator: {},
  Promise,
  JSON,
  Array,
  Object,
  Number,
  String,
  Boolean,
  Math,
  Error
}));

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

(async () => {
  for (let i = 0; i < 10; i++) await flush();

  tabOutput.dispatch("click");
  subtabAdaptive.dispatch("click");
  for (let i = 0; i < 10; i++) await flush();

  const tbody = byIdMap.get("am-expressibility-tbody");
  const initialRow = tbody.children[0];
  if (!initialRow) throw new Error("expected initial expressibility row");

  const inputs = initialRow.querySelectorAll("input");
  const sumBox = inputs.find((c) => c.value === "sum");
  const countBox = inputs.find((c) => c.value === "count");
  if (!sumBox || !countBox) throw new Error("missing sum/count checkboxes");

  sumBox.checked = true;
  sumBox.dispatch("change");
  countBox.checked = true;
  countBox.dispatch("change");
  document.activeElement = countBox;

  // 1. Identical-response poll: DOM node and focus must remain undisturbed.
  byIdMap.get("btn-refresh").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();

  const identicalPollPreservedRow = tbody.children[0] === initialRow;
  const identicalPollPreservedFocus = document.activeElement === countBox;
  const identicalPollChecked = tbody.children[0].querySelectorAll("input").filter((c) => c.checked).map((c) => c.value);

  // 2. Changed-response poll: table re-renders with new rows, draft checkboxes stay checked.
  amPhase = 2;
  byIdMap.get("btn-refresh").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();

  const changedPollRowCount = tbody.children.length;
  const changedPollChecked = tbody.children[0].querySelectorAll("input").filter((c) => c.checked).map((c) => c.value);

  // 3. Apply sends PUT /rules with ["sum", "count"], clears draft, and renders exact state.
  const applyBtn = tbody.children[0].querySelectorAll("button").find((b) => b.textContent === "Apply");
  if (!applyBtn) throw new Error("missing Apply button");
  applyBtn.dispatch("click");
  for (let i = 0; i < 20; i++) await flush();

  const pickerInputs = () => tbody.children[0].querySelectorAll("input");
  const checked = () => pickerInputs().filter((c) => c.checked).map((c) => c.value).join();
  const submitPicker = () => tbody.children[0].querySelector("button").dispatch("click");

  // 4. Exact rows retain the applied choices and can save a different selection.
  if (checked() !== "sum,count") throw new Error("applied picker did not preselect sum,count");
  const appliedCountBox = pickerInputs().find((c) => c.value === "count");
  appliedCountBox.checked = false;
  appliedCountBox.dispatch("change");
  submitPicker();
  for (let i = 0; i < 20; i++) await flush();
  if (checked() !== "sum") throw new Error("edited aggregation did not render as sum");
  const output = byIdMap.get("am-output");
  if (JSON.parse(output.textContent)[0]?.aggregations.join() !== "sum") {
    throw new Error("Adaptive Metrics output did not reflect the edited aggregation");
  }

  // 5. A poll which replaces the row must not re-tick an explicitly emptied draft.
  const appliedSumBox = pickerInputs().find((c) => c.value === "sum");
  appliedSumBox.checked = false;
  appliedSumBox.dispatch("change");
  appliedGuidance = "Updated guidance for the applied rule.";
  byIdMap.get("btn-refresh").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  if (pickerInputs().length === 0 || pickerInputs().includes(appliedSumBox) || checked() !== "") {
    throw new Error("rerender did not preserve the emptied aggregation draft");
  }
  submitPicker();
  for (let i = 0; i < 20; i++) await flush();
  if (pickerInputs().length === 0 || checked() !== "" || !byIdMap.get("am-choice-banner") ||
      byIdMap.get("am-choice-banner").hidden || JSON.parse(output.textContent).length !== 0) {
    throw new Error("clearing aggregations did not restore the choice-required state");
  }

  process.stdout.write(JSON.stringify({
    identicalPollPreservedRow,
    identicalPollPreservedFocus,
    identicalPollChecked,
    changedPollRowCount,
    changedPollChecked,
    putPayloads
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		IdenticalPollPreservedRow   bool            `json:"identicalPollPreservedRow"`
		IdenticalPollPreservedFocus bool            `json:"identicalPollPreservedFocus"`
		IdenticalPollChecked        []string        `json:"identicalPollChecked"`
		ChangedPollRowCount         int             `json:"changedPollRowCount"`
		ChangedPollChecked          []string        `json:"changedPollChecked"`
		PutPayloads                 []rules.RuleSet `json:"putPayloads"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if !res.IdenticalPollPreservedRow {
		t.Error("identical-response poll replaced #am-expressibility-tbody row while user had draft/focus")
	}
	if !res.IdenticalPollPreservedFocus {
		t.Error("identical-response poll lost focus on active checkbox")
	}
	if strings.Join(res.IdenticalPollChecked, ",") != "sum,count" {
		t.Errorf("identical-response poll checked = %v, want [sum count]", res.IdenticalPollChecked)
	}
	if res.ChangedPollRowCount != 2 {
		t.Errorf("changed-response poll row count = %d, want 2", res.ChangedPollRowCount)
	}
	if strings.Join(res.ChangedPollChecked, ",") != "sum,count" {
		t.Errorf("changed-response poll checked = %v, want [sum count]", res.ChangedPollChecked)
	}
	wantAggregations := []string{"sum,count", "sum", ""}
	if len(res.PutPayloads) != len(wantAggregations) {
		t.Fatalf("expected %d PUT /rules payloads, got %+v", len(wantAggregations), res.PutPayloads)
	}
	for i, want := range wantAggregations {
		gotRules := res.PutPayloads[i].Rules
		if len(gotRules) != 1 || gotRules[0].ID != "rule-summary-1" {
			t.Fatalf("PUT %d changed the rule identity: %+v", i+1, gotRules)
		}
		if got := strings.Join(gotRules[0].Aggregations, ","); got != want {
			t.Errorf("PUT %d aggregations = %q, want %q", i+1, got, want)
		}
	}
}

func TestAppJSPollPreservesTableFocus(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = uiHarnessPrelude + `
const replaceChildren = FakeElement.prototype.replaceChildren;
FakeElement.prototype.focus = function () {
  if (!this.disabled && !this.hidden) document.activeElement = this;
};
FakeElement.prototype.replaceChildren = function (...nodes) {
  if (this !== document.activeElement && this.contains(document.activeElement)) {
    document.activeElement = document.body;
  }
  replaceChildren.call(this, ...nodes);
};
const querySelectorAll = FakeElement.prototype.querySelectorAll;
FakeElement.prototype.querySelectorAll = function (selector) {
  const attr = /^\[([\w-]+)\]$/.exec(selector);
  if (!attr) return querySelectorAll.call(this, selector);
  const matches = [];
  const walk = (node) => {
    for (const child of node.children) {
      if (typeof child === "string") continue;
      if (child.getAttribute(attr[1]) !== null) matches.push(child);
      walk(child);
    }
  };
  walk(this);
  return matches;
};

let poll, changed = false;
let ruleGets = 0, requests = 0, revision = 0;
let resizeSelectionBar;
const selectionBar = getOrCreate("metrics-selection-bar");
const overview = getOrCreate("view-overview");
const scrollOffsets = [];
overview.style.setProperty = (property, value) => {
  if (property === "--selection-bar-height") scrollOffsets.push(value);
};
class ResizeObserver {
  constructor(callback) { this.callback = callback; }
  observe(el) {
    if (el === selectionBar) {
      resizeSelectionBar = (height) => { el.offsetHeight = height; this.callback(); };
    }
  }
}
const ruleId = "00000000-0000-4000-8000-000000000001";
const metric = (id, name, series) => ({ metric_id: id, name, type: "counter", active_series: series, after_series: series });
const label = (id, name, values) => ({ label_id: id, name, distinct_values: values, metric_count: 2 });
const zone = label(1, "zone", 2);
const rules = [
  { id: ruleId, kind: "drop_metric", metric: "metric_gamma", match_type: "exact", enabled: true },
  { id: "00000000-0000-4000-8000-000000000002", kind: "drop_metric", metric: "metric_delta", match_type: "exact", enabled: true }
];
async function fetch(path, options) {
  requests++;
  if (path === "/api/v1/rules" && options?.method === "PUT") {
    return jsonResp(422, { error: { code: "invalid_rules", message: "Rule rejected" } });
  }
  if (path === "/api/v1/auth/me") return jsonResp(200, {});
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1 },
      ingest: { metric_count: 2, captured_series: 8 },
      prediction: { dropped_by_rule: changed ? { [ruleId]: 7 } : {} }
    });
  }
  if (path === "/api/v1/rules") {
    ruleGets++;
    return jsonResp(200, { revision, ruleset: { rules: changed ? [...rules].reverse() : rules } });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    const beta = metric(2, "metric_beta", 4);
    const alpha = metric(1, "metric_alpha", changed ? 3 : 1);
    return jsonResp(200, { total: 2, items: changed ? [beta, alpha] : [alpha, beta] });
  }
  if (path.startsWith("/api/v1/labels?")) {
    const region = label(2, "region", 4);
    return jsonResp(200, { total: 2, items: changed ? [region, label(1, "zone", 3)] : [zone, region] });
  }
  if (path.startsWith("/api/v1/labels/1?")) return jsonResp(200, { label: zone });
  throw new Error("unexpected request: " + path);
}
const window = {
  document, fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: (fn) => { poll = fn; return 1; },
  clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  ResizeObserver, location: { hash: "#overview" }, addEventListener: () => {}
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, navigator: {} });
const flush = () => new Promise((resolve) => setImmediate(resolve));
const errors = [];
const check = (ok, message) => { if (!ok) errors.push(message); };

async function exercise(tab, id, control, selection) {
  changed = false;
  revision++;
  getOrCreate("tab-" + tab).dispatch("click");
  await flush();
  poll(); // Settle the summary too before the unchanged-data check.
  await flush();
  const body = getOrCreate(id);
  const before = control(body.children[0]);
  before.focus();
  if (tab === "overview") {
    before.checked = true;
    before.dispatch("change");
  }
  poll();
  await flush();
  check(document.activeElement === before && body.contains(before), tab + ": unchanged poll replaced the focused control");
  const getsBefore = ruleGets;
  changed = true;
  revision++;
  poll();
  await flush();
  const after = control(body.children[1]);
  check(after !== before && document.activeElement === after, tab + ": changed poll lost focus on the same row control");
  check(selection(body.children[1]), tab + ": changed poll lost the selection or did not render fresh data");
  check(ruleGets - getsBefore === 1, tab + ": poll fetched rules more than once");
}

(async () => {
  await flush();
  if (!poll) throw new Error("polling did not start");
  await exercise("overview", "metrics-tbody", (row) => row.querySelector("input"),
    (row) => row.querySelector("input").checked && row.children[3].textContent === "3");
  check(!selectionBar.hidden, "selecting a metric should show the selection bar");
  resizeSelectionBar?.(56);
  resizeSelectionBar?.(90);
  check(scrollOffsets.join() === "56px,90px", "Overview scroll offset did not follow the selection bar height");
  const pause = getOrCreate("btn-poll-toggle");
  pause.dispatch("click");
  const requestsBefore = requests;
  poll();
  await flush();
  check(requests === requestsBefore, "paused interval made API requests");
  pause.dispatch("click");
  await flush();
  check(requests > requestsBefore, "resume did not refresh the page");
  await exercise("labels", "labels-tbody", (row) => row.querySelector("a"),
    (row) => row.classList.contains("row-selected") && row.children[1].textContent === "3");
  await exercise("rules", "rules-list", (row) => row.querySelector("input"),
    (row) => row.children[4].textContent.includes("7 dropped"));
  const ruleToggle = () => getOrCreate("rules-list").children[1].querySelector("input");
  ruleToggle().checked = false;
  ruleToggle().dispatch("change");
  await flush();
  poll();
  await flush();
  check(ruleToggle().checked, "rejected rule change left a stale toggle");
  if (errors.length) throw new Error(errors.join("\n"));
})().catch((err) => { console.error(err); process.exitCode = 1; });
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("table focus: %v\n%s", err, out)
	}
}

func TestAppJSTabClickFetchesOnce(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = uiHarnessPrelude + `
const E = getOrCreate;
const requests = [];
async function fetch(path) {
  requests.push(path);
  if (path === "/api/v1/auth/me") return jsonResp(200, {});
  if (path === "/api/v1/summary") return jsonResp(200, { workspace: { included_dpm: 1 }, ingest: { metric_count: 0 }, prediction: {} });
  if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { rules: [] }, revision: 0 });
  if (path.startsWith("/api/v1/labels?")) return jsonResp(200, { total: 0, items: [] });
  throw new Error("unexpected request: " + path);
}

for (const tab of tabBtns) tab.focus = () => { document.activeElement = tab; };
const entries = ["#labels"];
let cursor = 0;
let onHashChange;
function queueHashChange(from, to) {
  if (from === to) return;
  setImmediate(() => onHashChange({ type: "hashchange", oldURL: "https://example.com/" + from, newURL: "https://example.com/" + to }));
}
const location = {
  get hash() { return entries[cursor]; },
  set hash(hash) {
    const previous = this.hash;
    if (hash === previous) return;
    entries.splice(++cursor, Infinity, hash);
    queueHashChange(previous, hash);
  }
};
function traverse(offset) {
  const previous = location.hash;
  cursor += offset;
  queueHashChange(previous, location.hash);
}
const window = {
  document, fetch, location,
  history: { back: () => traverse(-1), forward: () => traverse(1) },
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  addEventListener: (event, fn) => { if (event === "hashchange") onHashChange = fn; }
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, navigator: {} });
const flush = () => new Promise((resolve) => setImmediate(resolve));
const errors = [];
const check = (ok, message) => { if (!ok) errors.push(message); };

function checkTab(action, tab, endpoint) {
  check(location.hash === "#" + tab && !E("view-" + tab).hidden && E("tab-" + tab).getAttribute("aria-selected") === "true",
    action + " did not show " + tab);
  const count = requests.filter((path) => path.startsWith(endpoint)).length;
  check(count === 1, action + " fetched " + tab + " " + count + " times, want 1");
  requests.length = 0;
}

(async () => {
  await flush();
  check(!E("view-labels").hidden && E("view-rules").hidden && requests.some((p) => p.startsWith("/api/v1/labels?")),
    "direct Labels link did not load Labels");
  requests.length = 0;

  E("tab-rules").dispatch("click");
  await flush();
  checkTab("tab click", "rules", "/api/v1/rules");
  E("tab-rules").dispatch("click");
  await flush();
  checkTab("selected tab click", "rules", "/api/v1/rules");

  window.history.back();
  await flush();
  checkTab("back", "labels", "/api/v1/labels?");
  window.history.forward();
  await flush();
  checkTab("forward", "rules", "/api/v1/rules");
  E("tab-rules").focus();
  let prevented = false;
  E("tab-rules").dispatch("keydown", { key: "ArrowUp", preventDefault: () => { prevented = true; } });
  await flush();
  checkTab("ArrowUp", "labels", "/api/v1/labels?");
  check(prevented && document.activeElement === E("tab-labels"), "ArrowUp did not move focus to Labels");
  check(tabBtns.filter((btn) => btn.tabIndex === 0).map((btn) => btn.id).join() === "tab-labels",
    "only the active sidebar tab should be in the tab order");
  if (errors.length) throw new Error(errors.join("\n"));
})().catch((err) => { console.error(err); process.exitCode = 1; });
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("tab navigation: %v\n%s", err, out)
	}
}

func TestAppJSLabelMetricLinks(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = uiHarnessPrelude + `
const assert = require("node:assert/strict");
const E = getOrCreate;
const metricName = "demo/α?m=#%";
const offPage = { label_id: 72, name: "zone/β?l=#%", distinct_values: 1, metric_count: 2 };
const first = { label_id: 11, name: "instance_zone", distinct_values: 2, metric_count: 1 };
const detail = (label, metrics, metric_ids) => jsonResp(200, { label, metrics, metric_ids, top_values: [] });
let releaseFirst;
let delayFirst = false;
let hasLabels = true;
let poll;
let startedAt = "2026-12-03T20:00:00Z";
const detailRequests = [];
async function fetch(path) {
  if (path === "/api/v1/auth/me") return jsonResp(200, {});
  if (path === "/api/v1/summary") return jsonResp(200, {
    workspace: { included_dpm: 1, started_at: startedAt },
    ingest: { metric_count: 2, captured_series: 2 }, prediction: {}, history: { enabled: false }
  });
  if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { rules: [] }, revision: 0 });
  if (path.startsWith("/api/v1/labels?")) {
    if (!hasLabels) return jsonResp(200, { total: 0, items: [] });
    const limit = Number(new URL(path, "https://example.com").searchParams.get("limit"));
    const items = Array.from({ length: limit }, (_, i) => i === 0 ? first : {
      label_id: 100 + i, name: "demo_" + i, distinct_values: 1, metric_count: 1
    });
    return jsonResp(200, { total: limit + 1, items });
  }
  if (path === "/api/v1/labels/72?top_k=20") {
    detailRequests.push(72);
    return detail(offPage, [metricName, "demo_z_total"], [8, 3]);
  }
  if (path === "/api/v1/labels/11?top_k=20") {
    detailRequests.push(11);
    if (delayFirst) await new Promise((resolve) => { releaseFirst = resolve; });
    return detail(first, [metricName], [8]);
  }
  if (path === "/api/v1/metrics/8?top_k=20") return jsonResp(200, {
    metric: { metric_id: 8, name: metricName, type: "gauge", active_series: 1 },
    labels: [{ ...offPage, series_after_drop: 1 }]
  });
  if (path === "/api/v1/history/series") return jsonResp(200, { items: [], total: 0, page: 1, limit: 50 });
  throw new Error("unexpected request: " + path);
}
let onHashChange;
let hash = "#labels/72";
const window = {
  document, fetch, AbortController,
  location: {
    get hash() { return hash; },
    set hash(next) {
      if (next === hash) return;
      hash = next;
      setImmediate(() => onHashChange());
    }
  },
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: (fn) => { poll = fn; return 1; }, clearInterval: () => {},
  setTimeout: () => 1, clearTimeout: () => {},
  addEventListener: (name, fn) => { if (name === "hashchange") onHashChange = fn; }
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, navigator: {} });
const flush = () => new Promise((resolve) => setImmediate(resolve));
const follow = (link) => { window.location.hash = link.getAttribute("href"); };

(async () => {
  await flush();
  assert.equal(E("view-labels").hidden, false, "direct label link must show Labels");
  assert.equal(E("label-detail-title").textContent, offPage.name);
  assert.ok(!E("labels-tbody").textContent.includes(offPage.name), "fixture label must not be on page one");
  assert.deepEqual(detailRequests, [72], "page one must not auto-select over the deep link");

  const metrics = E("label-detail-body").querySelectorAll("a");
  assert.deepEqual(metrics.map((link) => [link.textContent, link.getAttribute("href")]), [
    [metricName, "#metric/8"], ["demo_z_total", "#metric/3"]
  ]);
  follow(metrics[0]);
  await flush();
  assert.equal(E("view-metric").hidden, false);
  assert.equal(E("metric-detail-title").textContent, metricName);
  const labelLink = E("metric-detail-labels").querySelector("a");
  assert.equal(labelLink.textContent, offPage.name);
  assert.equal(labelLink.getAttribute("href"), "#labels/72");
  follow(labelLink);
  await flush();
  assert.equal(E("view-labels").hidden, false);
  assert.equal(E("label-detail-title").textContent, offPage.name);

  delayFirst = true;
  E("labels-tbody").querySelector("a").dispatch("click");
  await flush();
  assert.equal(hash, "#labels/11");
  assert.deepEqual(detailRequests, [72, 72, 11], "selecting a row must fetch its detail once");
  follow(labelLink);
  await flush();
  releaseFirst();
  await flush();
  assert.equal(E("label-detail-title").textContent, offPage.name, "late detail must not overwrite the current label");

  hasLabels = false;
  startedAt = "2026-12-03T21:00:00Z";
  poll();
  await flush();
  assert.equal(hash, "#labels", "a workspace restart must discard the old detail URL");
  assert.ok(!E("label-detail-title").textContent.includes(offPage.name), "old label title must be cleared");
  assert.equal(E("btn-label-drop-everywhere").hidden, true);
})().catch((err) => { console.error(err); process.exitCode = 1; });
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("label and metric navigation: %v\n%s", err, out)
	}
}

func TestAppJSRejectsStaleRulePolls(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => { this.className = (this.className + " " + c).trim(); },
      remove: (c) => { this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" "); }
    };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    for (const fn of list) fn(payload || { target: this, preventDefault() {} });
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") this.textContent += n;
      else if (n) this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.textContent = "";
    this.append(...nodes);
  }
  contains(target) {
    if (!target) return false;
    if (this === target) return true;
    for (const ch of this.children) {
      if (ch && typeof ch.contains === "function" && ch.contains(target)) return true;
    }
    return false;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "input" && ch.tagName === "INPUT") out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) byIdMap.set(id, new FakeElement("div", id));
  return byIdMap.get(id);
}

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: () => [],
  addEventListener: () => {}
};

let serverRules = { schema_version: 1, rules: [] };
let serverRev = 0;
let pollCallback = null;
let delayedGetRuleHandler = null;

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPrediction(rev) {
  return {
    rules_revision: rev,
    before_series: 3,
    dropped_series: 0,
    collapsed_series: 0,
    after_series: 3,
    reduction_percent: 0,
    before_billable_series_equiv: 3,
    alloy_projected_dpm: null,
    alloy_billable_series_equiv: 3,
    am_projected_series: null,
    am_projected_dpm: null,
    am_billable_series_equiv: null,
    dropped_by_rule: {},
    collapsed_by_rule: {},
    collision_warnings: []
  };
}

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: false });
  }
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 3, overflow_estimated_series: 0, metric_count: 3, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(serverRev)
    });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    return jsonResp(200, {
      total: 3, page: 1, limit: 50,
      items: [
        { metric_id: 1, name: "metric_alpha", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
        { metric_id: 2, name: "metric_beta", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
        { metric_id: 3, name: "metric_gamma", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
      ]
    });
  }
  if (path === "/api/v1/rules" && method === "GET") {
    if (delayedGetRuleHandler) {
      const handler = delayedGetRuleHandler;
      delayedGetRuleHandler = null;
      return await handler();
    }
    return jsonResp(200, { ruleset: serverRules, revision: serverRev }, { etag: '"' + serverRev + '"' });
  }
  if (path === "/api/v1/rules" && method === "PUT") {
    const hdrs = (opts && opts.headers) || {};
    const ifMatch = hdrs["If-Match"] || hdrs["if-match"] || "";
    if (ifMatch !== '"' + serverRev + '"') {
      return jsonResp(412, { error: { code: "precondition_failed", message: "rules revision does not match If-Match" } });
    }
    const body = JSON.parse(opts.body);
    serverRev++;
    serverRules = {
      schema_version: 1,
      rules: body.rules.map((r, idx) => Object.assign({ id: r.id || ("00000000-0000-4000-8000-" + String(serverRev * 100 + idx).padStart(12, "0")) }, r))
    };
    return jsonResp(200, { ruleset: serverRules, revision: serverRev, prediction: emptyPrediction(serverRev) }, { etag: '"' + serverRev + '"' });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: (fn) => { pollCallback = fn; return 1; },
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview" },
  addEventListener: () => {}
};
const context = vm.createContext({
  window: windowObj,
  document,
  URLSearchParams,
  navigator: {},
  Promise,
  JSON,
  Array,
  Object,
  Number,
  String,
  Boolean,
  Math,
  Error
});

vm.runInContext(appCode, context);

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

(async () => {
  for (let i = 0; i < 15; i++) await flush();
  if (typeof pollCallback !== "function") throw new Error("expected setInterval poll callback");

  // Scenario 1: Periodic GET /rules (rev 0) starts BEFORE edit, resolves AFTER edit + post-save refresh complete.
  let releaseStaleRev0;
  const staleRev0Gate = new Promise((r) => { releaseStaleRev0 = r; });
  delayedGetRuleHandler = async () => {
    const snap = { ruleset: { schema_version: 1, rules: [] }, revision: 0 };
    await staleRev0Gate;
    return jsonResp(200, snap);
  };

  pollCallback(); // starts delayed GET /rules (rev 0)
  await flush();

  function dropRow(rowIdx) {
    const cb = byIdMap.get("metrics-tbody").children[rowIdx].querySelectorAll("input")[0];
    cb.checked = true;
    cb.dispatch("change");
    byIdMap.get("btn-bulk-drop").dispatch("click");
  }

  dropRow(0); // PUT -> rev 1 + post-save refresh (pendingRuleEdits returns to 0)
  for (let i = 0; i < 20; i++) await flush();

  const revLabelAfterAlpha = byIdMap.get("rules-rev-label").textContent;

  // Now release the stale pre-edit rev 0 GET /rules AFTER pendingRuleEdits is back to 0!
  releaseStaleRev0();
  for (let i = 0; i < 15; i++) await flush();

  const revLabelAfterStaleRev0 = byIdMap.get("rules-rev-label").textContent;

  // Next edit (Drop metric_beta) must still include metric_alpha.
  dropRow(1);
  for (let i = 0; i < 20; i++) await flush();

  const rulesAfterBeta = JSON.parse(JSON.stringify(serverRules));

  // Scenario 2: Out-of-order GET /rules without any local edit (rev 2 delayed behind fast rev 5).
  let releaseStaleRev2;
  const staleRev2Gate = new Promise((r) => { releaseStaleRev2 = r; });
  delayedGetRuleHandler = async () => {
    const snap = { ruleset: JSON.parse(JSON.stringify(serverRules)), revision: 2 };
    await staleRev2Gate;
    return jsonResp(200, snap);
  };

  pollCallback(); // starts delayed GET /rules (rev 2)
  await flush();

  // External client advances server to rev 5 with metric_external.
  serverRev = 5;
  serverRules = {
    schema_version: 1,
    rules: serverRules.rules.concat([{
      id: "00000000-0000-4000-8000-000000000501",
      kind: "drop_metric",
      enabled: true,
      metric: "metric_external",
      match_type: "exact"
    }])
  };

  windowObj.Cardiscope.loadRules(); // fast rule fetch returns rev 5 while pollCallback's rev 2 is in flight
  for (let i = 0; i < 15; i++) await flush();
  const revLabelAfterRev5 = byIdMap.get("rules-rev-label").textContent;

  // Delayed rev 2 poll finishes late.
  releaseStaleRev2();
  for (let i = 0; i < 15; i++) await flush();
  const revLabelAfterStaleRev2 = byIdMap.get("rules-rev-label").textContent;

  // Next edit (Drop metric_gamma) must preserve metric_external from rev 5.
  dropRow(2);
  for (let i = 0; i < 20; i++) await flush();

  process.stdout.write(JSON.stringify({
    revLabelAfterAlpha,
    revLabelAfterStaleRev0,
    rulesAfterBeta,
    revLabelAfterRev5,
    revLabelAfterStaleRev2,
    finalRuleSet: serverRules
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		RevLabelAfterAlpha     string        `json:"revLabelAfterAlpha"`
		RevLabelAfterStaleRev0 string        `json:"revLabelAfterStaleRev0"`
		RulesAfterBeta         rules.RuleSet `json:"rulesAfterBeta"`
		RevLabelAfterRev5      string        `json:"revLabelAfterRev5"`
		RevLabelAfterStaleRev2 string        `json:"revLabelAfterStaleRev2"`
		FinalRuleSet           rules.RuleSet `json:"finalRuleSet"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if res.RevLabelAfterAlpha != "Revision 1" {
		t.Errorf("revLabelAfterAlpha = %q, want %q", res.RevLabelAfterAlpha, "Revision 1")
	}
	if res.RevLabelAfterStaleRev0 != "Revision 1" {
		t.Errorf("revLabelAfterStaleRev0 = %q, want %q (stale rev 0 poll regressed state)", res.RevLabelAfterStaleRev0, "Revision 1")
	}

	betaMetrics := make([]string, 0, len(res.RulesAfterBeta.Rules))
	for _, r := range res.RulesAfterBeta.Rules {
		betaMetrics = append(betaMetrics, r.Metric)
	}
	if len(betaMetrics) != 2 || betaMetrics[0] != "metric_alpha" || betaMetrics[1] != "metric_beta" {
		t.Errorf("rules after beta edit = %v, want [metric_alpha metric_beta]", betaMetrics)
	}

	if res.RevLabelAfterRev5 != "Revision 5" {
		t.Errorf("revLabelAfterRev5 = %q, want %q", res.RevLabelAfterRev5, "Revision 5")
	}
	if res.RevLabelAfterStaleRev2 != "Revision 5" {
		t.Errorf("revLabelAfterStaleRev2 = %q, want %q (out-of-order rev 2 poll regressed state)", res.RevLabelAfterStaleRev2, "Revision 5")
	}

	finalMetrics := make([]string, 0, len(res.FinalRuleSet.Rules))
	for _, r := range res.FinalRuleSet.Rules {
		finalMetrics = append(finalMetrics, r.Metric)
	}
	if len(finalMetrics) != 4 || finalMetrics[0] != "metric_alpha" || finalMetrics[1] != "metric_beta" || finalMetrics[2] != "metric_external" || finalMetrics[3] != "metric_gamma" {
		t.Errorf("final rules after out-of-order poll + gamma edit = %v, want [metric_alpha metric_beta metric_external metric_gamma]", finalMetrics)
	}
}

func TestAppJSHistoryStatusBannerAndOverviewStats(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(0, "utf8");

let styleAttrWrites = 0;

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter(Boolean) : [];
        if (!parts.includes(c)) parts.push(c);
        this.className = parts.join(" ");
      }
    };
  }
  get textContent() {
    if (this.children.length === 0) return this._ownText;
    let out = this._ownText;
    for (const ch of this.children) {
      if (typeof ch === "string") out += ch;
      else if (ch) out += ch.textContent;
    }
    return out;
  }
  set textContent(v) {
    this.children = [];
    this._ownText = v === null || v === undefined ? "" : String(v);
  }
  setAttribute(k, v) {
    if (String(k).toLowerCase() === "style") styleAttrWrites++;
    this.attrs[k] = String(v);
  }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    for (const fn of list) fn(payload || { target: this, preventDefault() {} });
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") {
        if (this.children.length === 0) this._ownText += n;
        else this.children.push(n);
      } else if (n) {
        if (this._ownText !== "") {
          this.children.push(this._ownText);
          this._ownText = "";
        }
        this.children.push(n);
      }
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this._ownText = "";
    this.append(...nodes);
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (!ch || typeof ch === "string") continue;
        if (sel === ".status-badge" && ch.className.split(/\s+/).includes("status-badge")) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const el = new FakeElement("div", id);
    if (id === "history-status-banner") {
      el.hidden = true;
      el.className = "banner banner-compact";
      el.setAttribute("role", "status");
    }
    byIdMap.set(id, el);
  }
  return byIdMap.get(id);
}

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: new FakeElement("body", "body"),
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: () => [],
  addEventListener: () => {}
};

let currentHistory = null;
let pollCallback = null;

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPrediction() {
  return {
    rules_revision: 0,
    before_series: 10,
    dropped_series: 0,
    collapsed_series: 0,
    after_series: 10,
    reduction_percent: 0,
    before_billable_series_equiv: 10,
    alloy_projected_dpm: null,
    alloy_billable_series_equiv: 10,
    am_projected_series: null,
    am_projected_dpm: null,
    am_billable_series_equiv: null,
    dropped_by_rule: {},
    collapsed_by_rule: {},
    collision_warnings: []
  };
}

async function fakeFetch(path) {
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: false });
  }
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 10, overflow_estimated_series: 0, metric_count: 2, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(),
      history: currentHistory
    });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  }
  if (path === "/api/v1/rules") {
    return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 0 });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: (fn) => { pollCallback = fn; return 1; },
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://127.0.0.1:8080" },
  addEventListener: () => {}
};

const context = vm.createContext({
  window: windowObj,
  document,
  URLSearchParams,
  Date,
  navigator: {},
  Promise,
  JSON,
  Array,
  Object,
  Number,
  String,
  Boolean,
  Math,
  Error
});

function snapshot() {
  const banner = getOrCreate("history-status-banner");
  const badge = banner.querySelector(".status-badge");
  return {
    hidden: banner.hidden,
    bannerClass: banner.className,
    role: banner.getAttribute("role"),
    badgeClass: badge ? badge.className : "",
    badgeText: badge ? badge.textContent : "",
    bannerText: banner.textContent,
    statHistory: getOrCreate("stat-history").textContent,
    statHistorySub: getOrCreate("stat-history-sub").textContent
  };
}

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

async function runScenario(hist) {
  currentHistory = hist;
  pollCallback();
  for (let i = 0; i < 15; i++) await flush();
  return snapshot();
}

(async () => {
  // Initial load: cleanly disabled (-history-retention=0s).
  currentHistory = {
    enabled: false,
    storage_mode: "disabled",
    configured_retention_seconds: 0,
    effective_retention_start_ms: null,
    effective_retention_seconds: 0,
    disk_used_bytes: 0,
    disk_cap_bytes: 0,
    disk_cap_evictions_total: 0,
    truncated_by_disk_cap: false,
    degraded_disk_error: "",
    segment_count: 0
  };
  vm.runInContext(appCode, context);
  for (let i = 0; i < 15; i++) await flush();
  if (typeof pollCallback !== "function") throw new Error("expected poll interval callback");

  const results = {};
  results.disabledClean = snapshot();

  results.disabledDirUnwritable = await runScenario({
    enabled: false,
    storage_mode: "disabled",
    configured_retention_seconds: 3600,
    effective_retention_start_ms: null,
    effective_retention_seconds: 0,
    disk_used_bytes: 0,
    disk_cap_bytes: 0,
    disk_cap_evictions_total: 0,
    truncated_by_disk_cap: false,
    degraded_disk_error: "dir_unwritable",
    segment_count: 0
  });

  results.healthyFull = await runScenario({
    enabled: true,
    storage_mode: "disk",
    configured_retention_seconds: 3600,
    effective_retention_start_ms: 1733223600000,
    effective_retention_seconds: 3600,
    disk_used_bytes: 13107200,
    disk_cap_bytes: 10737418240,
    disk_cap_evictions_total: 0,
    truncated_by_disk_cap: false,
    degraded_disk_error: "",
    segment_count: 4
  });

  results.truncatedDiskCap = await runScenario({
    enabled: true,
    storage_mode: "disk",
    configured_retention_seconds: 3600,
    effective_retention_start_ms: 1733225700000,
    effective_retention_seconds: 1500,
    disk_used_bytes: 67108864,
    disk_cap_bytes: 67108864,
    disk_cap_evictions_total: 3,
    truncated_by_disk_cap: true,
    degraded_disk_error: "",
    segment_count: 8
  });

  results.degradedDiskFull = await runScenario({
    enabled: true,
    storage_mode: "disk",
    configured_retention_seconds: 3600,
    effective_retention_start_ms: 1733225400000,
    effective_retention_seconds: 1800,
    disk_used_bytes: 52428800,
    disk_cap_bytes: 67108864,
    disk_cap_evictions_total: 1,
    truncated_by_disk_cap: true,
    degraded_disk_error: "disk_full",
    segment_count: 5
  });

  results.degradedIOError = await runScenario({
    enabled: true,
    storage_mode: "disk",
    configured_retention_seconds: 3600,
    effective_retention_start_ms: 1733225400000,
    effective_retention_seconds: 1800,
    disk_used_bytes: 10485760,
    disk_cap_bytes: 1073741824,
    disk_cap_evictions_total: 0,
    truncated_by_disk_cap: false,
    degraded_disk_error: "io_error",
    segment_count: 2
  });

  results.recoveredEmpty = await runScenario({
    enabled: true,
    storage_mode: "disk",
    configured_retention_seconds: 3600,
    effective_retention_start_ms: null,
    effective_retention_seconds: 0,
    disk_used_bytes: 0,
    disk_cap_bytes: 1073741824,
    disk_cap_evictions_total: 0,
    truncated_by_disk_cap: false,
    degraded_disk_error: "",
    segment_count: 0
  });

  results.styleAttrWrites = styleAttrWrites;
  process.stdout.write(JSON.stringify(results));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node history banner harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	type bannerState struct {
		Hidden         bool   `json:"hidden"`
		BannerClass    string `json:"bannerClass"`
		Role           string `json:"role"`
		BadgeClass     string `json:"badgeClass"`
		BadgeText      string `json:"badgeText"`
		BannerText     string `json:"bannerText"`
		StatHistory    string `json:"statHistory"`
		StatHistorySub string `json:"statHistorySub"`
	}
	var res struct {
		DisabledClean         bannerState `json:"disabledClean"`
		DisabledDirUnwritable bannerState `json:"disabledDirUnwritable"`
		HealthyFull           bannerState `json:"healthyFull"`
		TruncatedDiskCap      bannerState `json:"truncatedDiskCap"`
		DegradedDiskFull      bannerState `json:"degradedDiskFull"`
		DegradedIOError       bannerState `json:"degradedIOError"`
		RecoveredEmpty        bannerState `json:"recoveredEmpty"`
		StyleAttrWrites       int         `json:"styleAttrWrites"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if res.StyleAttrWrites != 0 {
		t.Errorf("styleAttrWrites = %d, want 0 (strict CSP forbids inline style attributes)", res.StyleAttrWrites)
	}

	// 1. Cleanly disabled (-history-retention=0s): banner hidden, stat strip cleanly off without NaN.
	if !res.DisabledClean.Hidden {
		t.Errorf("disabledClean: banner hidden = false, want true (%+v)", res.DisabledClean)
	}
	if res.DisabledClean.StatHistory != "Off" || res.DisabledClean.StatHistorySub != "Disabled" {
		t.Errorf("disabledClean: stat = (%q, %q), want (%q, %q)", res.DisabledClean.StatHistory, res.DisabledClean.StatHistorySub, "Off", "Disabled")
	}

	// 2. Startup degraded dir_unwritable (enabled: false): banner visible with fail class, shape, word, and error reason.
	if res.DisabledDirUnwritable.Hidden {
		t.Errorf("disabledDirUnwritable: banner hidden = true, want false (%+v)", res.DisabledDirUnwritable)
	}
	if !strings.Contains(res.DisabledDirUnwritable.BannerClass, "banner-fail") || strings.Contains(res.DisabledDirUnwritable.BannerClass, "banner-warn") {
		t.Errorf("disabledDirUnwritable: bannerClass = %q, want banner-fail without banner-warn", res.DisabledDirUnwritable.BannerClass)
	}
	if !strings.Contains(res.DisabledDirUnwritable.BadgeClass, "status-fail") {
		t.Errorf("disabledDirUnwritable: badgeClass = %q, want status-fail", res.DisabledDirUnwritable.BadgeClass)
	}
	if !strings.Contains(res.DisabledDirUnwritable.BadgeText, "\u25CF") || !strings.Contains(res.DisabledDirUnwritable.BadgeText, "DEGRADED") {
		t.Errorf("disabledDirUnwritable: badgeText = %q, want shape+word DEGRADED", res.DisabledDirUnwritable.BadgeText)
	}
	if res.DisabledDirUnwritable.Role != "alert" {
		t.Errorf("disabledDirUnwritable: role = %q, want alert", res.DisabledDirUnwritable.Role)
	}
	if !strings.Contains(res.DisabledDirUnwritable.BannerText, "dir_unwritable") {
		t.Errorf("disabledDirUnwritable: bannerText = %q, want mention of dir_unwritable", res.DisabledDirUnwritable.BannerText)
	}
	if res.DisabledDirUnwritable.StatHistory != "Degraded" || !strings.Contains(res.DisabledDirUnwritable.StatHistorySub, "dir_unwritable") {
		t.Errorf("disabledDirUnwritable: stat = (%q, %q), want Degraded + dir_unwritable", res.DisabledDirUnwritable.StatHistory, res.DisabledDirUnwritable.StatHistorySub)
	}

	// 3. Healthy at full window: banner hidden, stat strip surfaces effective retention & disk usage/cap.
	if !res.HealthyFull.Hidden {
		t.Errorf("healthyFull: banner hidden = false, want true (%+v)", res.HealthyFull)
	}
	if res.HealthyFull.StatHistory != "1h / 1h" {
		t.Errorf("healthyFull: statHistory = %q, want %q", res.HealthyFull.StatHistory, "1h / 1h")
	}
	if res.HealthyFull.StatHistorySub != "12.5 MiB / 10.00 GiB" {
		t.Errorf("healthyFull: statHistorySub = %q, want %q", res.HealthyFull.StatHistorySub, "12.5 MiB / 10.00 GiB")
	}

	// 4. Truncated by disk cap: banner visible with warn class, shape+word TRUNCATED, effective vs configured retention & disk usage.
	if res.TruncatedDiskCap.Hidden {
		t.Errorf("truncatedDiskCap: banner hidden = true, want false (%+v)", res.TruncatedDiskCap)
	}
	if !strings.Contains(res.TruncatedDiskCap.BannerClass, "banner-warn") || strings.Contains(res.TruncatedDiskCap.BannerClass, "banner-fail") {
		t.Errorf("truncatedDiskCap: bannerClass = %q, want banner-warn without banner-fail", res.TruncatedDiskCap.BannerClass)
	}
	if !strings.Contains(res.TruncatedDiskCap.BadgeClass, "status-warn") {
		t.Errorf("truncatedDiskCap: badgeClass = %q, want status-warn", res.TruncatedDiskCap.BadgeClass)
	}
	if !strings.Contains(res.TruncatedDiskCap.BadgeText, "\u25B2") || !strings.Contains(res.TruncatedDiskCap.BadgeText, "TRUNCATED") {
		t.Errorf("truncatedDiskCap: badgeText = %q, want shape+word TRUNCATED", res.TruncatedDiskCap.BadgeText)
	}
	if res.TruncatedDiskCap.Role != "status" {
		t.Errorf("truncatedDiskCap: role = %q, want status", res.TruncatedDiskCap.Role)
	}
	for _, wantTok := range []string{"25m", "1h", "64.0 MiB / 64.0 MiB"} {
		if !strings.Contains(res.TruncatedDiskCap.BannerText, wantTok) {
			t.Errorf("truncatedDiskCap: bannerText = %q, missing %q", res.TruncatedDiskCap.BannerText, wantTok)
		}
	}
	if res.TruncatedDiskCap.StatHistory != "25m / 1h" || res.TruncatedDiskCap.StatHistorySub != "64.0 MiB / 64.0 MiB" {
		t.Errorf("truncatedDiskCap: stat = (%q, %q), want (%q, %q)", res.TruncatedDiskCap.StatHistory, res.TruncatedDiskCap.StatHistorySub, "25m / 1h", "64.0 MiB / 64.0 MiB")
	}

	// 5. Runtime degraded (disk_full): fail class overrides warn even when truncated_by_disk_cap is also true.
	if res.DegradedDiskFull.Hidden {
		t.Errorf("degradedDiskFull: banner hidden = true, want false (%+v)", res.DegradedDiskFull)
	}
	if !strings.Contains(res.DegradedDiskFull.BannerClass, "banner-fail") || strings.Contains(res.DegradedDiskFull.BannerClass, "banner-warn") {
		t.Errorf("degradedDiskFull: bannerClass = %q, want banner-fail without banner-warn", res.DegradedDiskFull.BannerClass)
	}
	if !strings.Contains(res.DegradedDiskFull.BadgeClass, "status-fail") {
		t.Errorf("degradedDiskFull: badgeClass = %q, want status-fail", res.DegradedDiskFull.BadgeClass)
	}
	if !strings.Contains(res.DegradedDiskFull.BadgeText, "\u25CF") || !strings.Contains(res.DegradedDiskFull.BadgeText, "DEGRADED") {
		t.Errorf("degradedDiskFull: badgeText = %q, want shape+word DEGRADED", res.DegradedDiskFull.BadgeText)
	}
	if res.DegradedDiskFull.Role != "alert" {
		t.Errorf("degradedDiskFull: role = %q, want alert", res.DegradedDiskFull.Role)
	}
	if !strings.Contains(res.DegradedDiskFull.BannerText, "disk_full") {
		t.Errorf("degradedDiskFull: bannerText = %q, want mention of disk_full", res.DegradedDiskFull.BannerText)
	}

	// 6. Runtime degraded (io_error): fail class, shape+word DEGRADED, mentions io_error.
	if res.DegradedIOError.Hidden {
		t.Errorf("degradedIOError: banner hidden = true, want false (%+v)", res.DegradedIOError)
	}
	if !strings.Contains(res.DegradedIOError.BannerClass, "banner-fail") || !strings.Contains(res.DegradedIOError.BadgeClass, "status-fail") {
		t.Errorf("degradedIOError: classes = (%q, %q), want banner-fail + status-fail", res.DegradedIOError.BannerClass, res.DegradedIOError.BadgeClass)
	}
	if !strings.Contains(res.DegradedIOError.BadgeText, "\u25CF") || !strings.Contains(res.DegradedIOError.BadgeText, "DEGRADED") {
		t.Errorf("degradedIOError: badgeText = %q, want shape+word DEGRADED", res.DegradedIOError.BadgeText)
	}
	if !strings.Contains(res.DegradedIOError.BannerText, "io_error") {
		t.Errorf("degradedIOError: bannerText = %q, want mention of io_error", res.DegradedIOError.BannerText)
	}

	// 7. Recovery to healthy with zero retained samples (effective_retention_start_ms: null): banner hides cleanly without NaN.
	if !res.RecoveredEmpty.Hidden {
		t.Errorf("recoveredEmpty: banner hidden = false, want true (%+v)", res.RecoveredEmpty)
	}
	if res.RecoveredEmpty.StatHistory != "0s / 1h" || res.RecoveredEmpty.StatHistorySub != "0 B / 1.00 GiB" {
		t.Errorf("recoveredEmpty: stat = (%q, %q), want (%q, %q)", res.RecoveredEmpty.StatHistory, res.RecoveredEmpty.StatHistorySub, "0s / 1h", "0 B / 1.00 GiB")
	}
}

func TestVendoredAssetsAndFontsRouting(t *testing.T) {
	// Serve unauthenticated (AuthChecker returns false) to confirm static vendor
	// and font assets remain loadable alongside login.html.tmpl under strict CSP.
	h := SecurityHeaders(NewHandler(Options{
		ListenAddr:  "127.0.0.1:8080",
		AuthChecker: func(*http.Request) bool { return false },
	}))

	routed := []struct {
		path        string
		contentType string
		magic       []byte
	}{
		{"/assets/app.css", "text/css; charset=utf-8", nil},
		{"/assets/vendor/uplot.min.css", "text/css; charset=utf-8", nil},
		{"/assets/vendor/uplot.iife.min.js", "text/javascript; charset=utf-8", nil},
		{"/assets/charts.js", "text/javascript; charset=utf-8", nil},
	}
	for _, route := range appModuleRoutes() {
		routed = append(routed, struct {
			path        string
			contentType string
			magic       []byte
		}{route, "text/javascript; charset=utf-8", nil})
	}
	routed = append(routed,
		struct {
			path        string
			contentType string
			magic       []byte
		}{"/assets/fonts/HankenGrotesk-Variable.woff2", "font/woff2", []byte("wOF2")},
		struct {
			path        string
			contentType string
			magic       []byte
		}{"/assets/fonts/JetBrainsMono-Regular.woff2", "font/woff2", []byte("wOF2")},
		struct {
			path        string
			contentType string
			magic       []byte
		}{"/assets/fonts/JetBrainsMono-SemiBold.woff2", "font/woff2", []byte("wOF2")},
		struct {
			path        string
			contentType string
			magic       []byte
		}{"/assets/fonts/space-grotesk-latin-ext.woff2", "font/woff2", []byte("wOF2")},
		struct {
			path        string
			contentType string
			magic       []byte
		}{"/assets/fonts/space-grotesk-latin.woff2", "font/woff2", []byte("wOF2")},
		struct {
			path        string
			contentType string
			magic       []byte
		}{"/assets/fonts/space-grotesk-vietnamese.woff2", "font/woff2", []byte("wOF2")},
	)

	var routedBodies [][]byte
	for _, tc := range routed {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", tc.path, rec.Code)
		}
		if got := rec.Header().Get("Content-Type"); got != tc.contentType {
			t.Errorf("GET %s Content-Type = %q, want %q", tc.path, got, tc.contentType)
		}
		if got := rec.Header().Get("Cache-Control"); got != immutableCacheControl {
			t.Errorf("GET %s Cache-Control = %q, want %q", tc.path, got, immutableCacheControl)
		}
		if got := rec.Header().Get("Content-Security-Policy"); got != wantStrictCSP {
			t.Errorf("GET %s CSP = %q, want %q", tc.path, got, wantStrictCSP)
		}
		body := rec.Body.Bytes()
		if len(body) == 0 {
			t.Errorf("GET %s returned empty body", tc.path)
		}
		if len(tc.magic) > 0 && !bytes.HasPrefix(body, tc.magic) {
			t.Errorf("GET %s body does not start with expected magic %q", tc.path, tc.magic)
		}
		routedBodies = append(routedBodies, body)
	}

	// Verify assetHash covers all routed assets: app.css + vendor/chart + all app modules + fonts.
	wantHash := computeAssetHash(routedBodies...)
	if assetHash != wantHash {
		t.Errorf("assetHash = %q, want %q computed over all routed assets", assetHash, wantHash)
	}

	// Licence files, directory roots, and path traversal attempts must never be served.
	unrouted := []string{
		"/assets/vendor/uPlot.LICENSE",
		"/assets/fonts/HankenGrotesk.OFL.txt",
		"/assets/fonts/JetBrainsMono.OFL.txt",
		"/assets/fonts/space-grotesk-LICENCE.txt",
		"/assets/vendor/Phosphor.LICENSE",
		"/assets/vendor/",
		"/assets/fonts/",
		"/assets/vendor/..%2FuPlot.LICENSE",
		"/assets/fonts/..%2Fvendor%2FuPlot.LICENSE",
		"/assets/fonts/%2e%2e/%2e%2e/web.go",
		"/assets/vendor/..%2F..%2Fweb.go",
		"/assets/fonts/../vendor/uPlot.LICENSE",
	}
	for _, path := range unrouted {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code == http.StatusMovedPermanently || rec.Code == http.StatusTemporaryRedirect {
			// Follow ServeMux canonicalisation redirect once and confirm the target is 404.
			loc := rec.Header().Get("Location")
			rec2 := httptest.NewRecorder()
			h.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, loc, nil))
			if rec2.Code != http.StatusNotFound {
				t.Errorf("GET %s -> %s status = %d, want 404", path, loc, rec2.Code)
			}
			continue
		}
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", path, rec.Code)
		}
	}

	// app.css must declare self-hosted @font-face rules with font-display: swap and zero external URLs.
	cssRec := httptest.NewRecorder()
	h.ServeHTTP(cssRec, httptest.NewRequest(http.MethodGet, "/assets/app.css", nil))
	if cssRec.Code != http.StatusOK {
		t.Fatalf("GET /assets/app.css status = %d, want 200", cssRec.Code)
	}
	css := cssRec.Body.String()
	for _, want := range []string{
		`@font-face`,
		`font-family: "Space Grotesk"`,
		`font-weight: 300 700`,
		`font-display: swap`,
		`/assets/fonts/space-grotesk-latin-ext.woff2`,
		`/assets/fonts/space-grotesk-latin.woff2`,
		`/assets/fonts/space-grotesk-vietnamese.woff2`,
		`--t2o-sans: "Space Grotesk"`,
		`--t2o-mono: "Space Grotesk"`,
		`font-variant-numeric: tabular-nums`,
		`--color-bg-nav: #003f40`,             //nolint:misspell // Published Orbit custom property.
		`--color-bg-nav: #002e32`,             //nolint:misspell // Published Orbit custom property.
		`--color-bg-action: #ffbf47`,          //nolint:misspell // Published Orbit custom property.
		`--color-bg-nav-selected: #8cebd2`,    //nolint:misspell // Published Orbit custom property.
		`@media (prefers-color-scheme: dark)`, //nolint:misspell // Standard CSS media feature.
		`:root[data-theme="dark"]`,
		`@media (prefers-reduced-motion: reduce)`,
	} {
		if !strings.Contains(css, want) {
			t.Errorf("app.css missing %q", want)
		}
	}
	for _, forbidden := range []string{"fonts.googleapis.com", "fonts.gstatic.com", "http://", "https://", "hanken", "jetbrains"} {
		if strings.Contains(strings.ToLower(css), forbidden) {
			t.Errorf("app.css must not reference a remote URL or an obsolete typeface (%q)", forbidden)
		}
	}
}

func TestVendoredAssetChecksums(t *testing.T) {
	// Pinned upstream provenance and exact SHA-256 digests for all vendored charting,
	// font, and licence files. Any upstream bump must update both the URL and digest here.
	assets := []struct {
		path      string
		sourceURL string
		wantBytes int
		wantSHA   string
		embedded  bool
	}{
		{
			path:      "assets/vendor/uplot.iife.min.js",
			sourceURL: "https://raw.githubusercontent.com/leeoniya/uPlot/1.6.32/dist/uPlot.iife.min.js",
			wantBytes: 51081,
			wantSHA:   "19c8d4c6ad88929a79f4ae49d6f7161566dfd0ba3d15cc495e974f787eb78f1f",
			embedded:  true,
		},
		{
			path:      "assets/vendor/uplot.min.css",
			sourceURL: "https://raw.githubusercontent.com/leeoniya/uPlot/1.6.32/dist/uPlot.min.css",
			wantBytes: 1857,
			wantSHA:   "df630c6a8d6f8eeaff264b50f73ce5b114f646ffd9a0bb74f049b0a00135fa04",
			embedded:  true,
		},
		{
			path:      "assets/vendor/uPlot.LICENSE",
			sourceURL: "https://raw.githubusercontent.com/leeoniya/uPlot/1.6.32/LICENSE",
			wantBytes: 1078,
			wantSHA:   "8f989229699b4fe2f1a0432d0e9edc338a8a911e250e2d1b01ecd770a5f5b1bd",
			embedded:  false,
		},
		{
			path:      "assets/fonts/space-grotesk-LICENCE.txt",
			sourceURL: "https://design.m7kni.io/fonts/space-grotesk-LICENCE.txt",
			wantBytes: 4401,
			wantSHA:   "18a4de52385f6b988782639d5d0cc1326e5a8c2de9a7f01d7b20d9aedcc60943",
			embedded:  false,
		},
		{
			path:      "assets/fonts/space-grotesk-latin-ext.woff2",
			sourceURL: "https://design.m7kni.io/fonts/space-grotesk-latin-ext.woff2",
			wantBytes: 18940,
			wantSHA:   "952dddb45d2f96f71cbf3b7f510b24379afc3c89ea02fcf89d377b45d62c0166",
			embedded:  true,
		},
		{
			path:      "assets/fonts/space-grotesk-latin.woff2",
			sourceURL: "https://design.m7kni.io/fonts/space-grotesk-latin.woff2",
			wantBytes: 22288,
			wantSHA:   "0640890476fc1198ab4de571fb658de443c4d85b66466ec09534a8737ab1ce9d",
			embedded:  true,
		},
		{
			path:      "assets/fonts/space-grotesk-vietnamese.woff2",
			sourceURL: "https://design.m7kni.io/fonts/space-grotesk-vietnamese.woff2",
			wantBytes: 6712,
			wantSHA:   "8895e3d49825128bfa5238e4c96e9b432d7a3dadbe5c17c6081267398305dc71",
			embedded:  true,
		},
		{
			path:      "assets/vendor/Phosphor.LICENSE",
			sourceURL: "https://unpkg.com/@phosphor-icons/react@2.1.10/LICENSE",
			wantBytes: 1071,
			wantSHA:   "6918b72504641180600cbbd4a86b0dfa9dfccf788775694325b71b9a029f6eb4",
			embedded:  false,
		},
		{
			path:      "assets/fonts/HankenGrotesk-Variable.woff2",
			sourceURL: "https://raw.githubusercontent.com/marcologous/hanken-grotesk/eff37d18946b018ad239cf5fd3992db5d19b82a0/fonts/webfonts/HankenGrotesk%5Bwght%5D.woff2",
			wantBytes: 62244,
			wantSHA:   "170db667e22d3d138440de92431b2a4c7695ad06bef89354e59b25b4114dd7eb",
			embedded:  true,
		},
		{
			path:      "assets/fonts/HankenGrotesk.OFL.txt",
			sourceURL: "https://raw.githubusercontent.com/marcologous/hanken-grotesk/eff37d18946b018ad239cf5fd3992db5d19b82a0/OFL.txt",
			wantBytes: 4402,
			wantSHA:   "e02ccb89a86839b22feff7872ff5cc355cc0f58318d29eee20e2cf83a612f16d",
			embedded:  false,
		},
		{
			path:      "assets/fonts/JetBrainsMono-Regular.woff2",
			sourceURL: "https://raw.githubusercontent.com/JetBrains/JetBrainsMono/cd5227bd1f61dff3bbd6c814ceaf7ffd95e947d9/fonts/webfonts/JetBrainsMono-Regular.woff2",
			wantBytes: 92164,
			wantSHA:   "a9cb1cd82332b23a47e3a1239d25d13c86d16c4220695e34b243effa999f45f2",
			embedded:  true,
		},
		{
			path:      "assets/fonts/JetBrainsMono-SemiBold.woff2",
			sourceURL: "https://raw.githubusercontent.com/JetBrains/JetBrainsMono/cd5227bd1f61dff3bbd6c814ceaf7ffd95e947d9/fonts/webfonts/JetBrainsMono-SemiBold.woff2",
			wantBytes: 94472,
			wantSHA:   "918edad542a1da608fd2ba8daebaff9ac802309103fe760eed465b8b4e47faf1",
			embedded:  true,
		},
		{
			path:      "assets/fonts/JetBrainsMono.OFL.txt",
			sourceURL: "https://raw.githubusercontent.com/JetBrains/JetBrainsMono/cd5227bd1f61dff3bbd6c814ceaf7ffd95e947d9/OFL.txt",
			wantBytes: 4399,
			wantSHA:   "30f0c136e3c88e422d0791acd97238870f9054a9729bc34cf2ff0d4ed8cac4ad",
			embedded:  false,
		},
	}

	for _, tc := range assets {
		t.Run(tc.path, func(t *testing.T) {
			var (
				data []byte
				err  error
			)
			if tc.embedded {
				data, err = embeddedFiles.ReadFile(tc.path)
				if err != nil {
					t.Fatalf("embeddedFiles.ReadFile(%q) error = %v (source %s)", tc.path, err, tc.sourceURL)
				}
			} else {
				if _, embedErr := embeddedFiles.ReadFile(tc.path); !errors.Is(embedErr, fs.ErrNotExist) {
					t.Errorf("licence file %q must not be embedded in embeddedFiles, got err = %v", tc.path, embedErr)
				}
				data, err = os.ReadFile(tc.path)
				if err != nil {
					t.Fatalf("os.ReadFile(%q) error = %v (source %s)", tc.path, err, tc.sourceURL)
				}
			}
			if len(data) != tc.wantBytes {
				t.Errorf("%s size = %d B, want %d B (source %s)", tc.path, len(data), tc.wantBytes, tc.sourceURL)
			}
			sum := sha256.Sum256(data)
			gotSHA := hex.EncodeToString(sum[:])
			if gotSHA != tc.wantSHA {
				t.Errorf("%s sha256 = %s, want %s (source %s)", tc.path, gotSHA, tc.wantSHA, tc.sourceURL)
			}
		})
	}
}

func scanJSForCSPViolations(src string) []string {
	type pattern struct {
		name string
		re   *regexp.Regexp
	}
	banned := []pattern{
		{name: `setAttribute("style"`, re: regexp.MustCompile(`setAttribute\(\s*["']style["']`)},
		{name: `cssText`, re: regexp.MustCompile(`\bcssText\b`)},
		{name: `<style`, re: regexp.MustCompile(`(?i)<style\b`)},
		{name: `innerHTML`, re: regexp.MustCompile(`\binnerHTML\b`)},
		{name: `outerHTML`, re: regexp.MustCompile(`\bouterHTML\b`)},
		{name: `insertAdjacentHTML`, re: regexp.MustCompile(`\binsertAdjacentHTML\b`)},
		{name: `document.write`, re: regexp.MustCompile(`\bdocument\.write\b`)},
		{name: `eval(`, re: regexp.MustCompile(`\beval\s*\(`)},
		{name: `new Function`, re: regexp.MustCompile(`\bnew\s+Function\b`)},
	}
	var hits []string
	for _, p := range banned {
		if p.re.MatchString(src) {
			hits = append(hits, p.name)
		}
	}
	return hits
}

func TestVendoredJSStaticCSPAudit(t *testing.T) {
	t.Run("scanner_catches_banned_patterns", func(t *testing.T) {
		samples := []struct {
			name string
			src  string
			want string
		}{
			{"setAttribute_double", `el.setAttribute("style", "display:none")`, `setAttribute("style"`},
			{"setAttribute_single", `el.setAttribute('style', 'display:none')`, `setAttribute("style"`},
			{"cssText", `el.style.cssText = "display:none"`, `cssText`},
			{"style_tag", `const s = "<STYLE>.x{}</STYLE>"`, `<style`},
			{"innerHTML", `el.innerHTML = "<p>x</p>"`, `innerHTML`},
			{"outerHTML", `el.outerHTML = "<p>x</p>"`, `outerHTML`},
			{"insertAdjacentHTML", `el.insertAdjacentHTML("beforeend", "<p>x</p>")`, `insertAdjacentHTML`},
			{"document_write", `document.write("<p>x</p>")`, `document.write`},
			{"eval", `eval("1+1")`, `eval(`},
			{"new_Function", `new Function("return 1")`, `new Function`},
		}
		for _, tc := range samples {
			hits := scanJSForCSPViolations(tc.src)
			if len(hits) == 0 || hits[0] != tc.want {
				t.Errorf("%s: scanJSForCSPViolations(%q) = %v, want [%s]", tc.name, tc.src, hits, tc.want)
			}
		}
	})

	h := SecurityHeaders(NewHandler(Options{ListenAddr: "127.0.0.1:8080"}))
	jsRoutes := append([]string{"/assets/vendor/uplot.iife.min.js", "/assets/charts.js"}, appModuleRoutes()...)
	for _, route := range jsRoutes {
		t.Run(route, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, route, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", route, rec.Code)
			}
			body := rec.Body.String()
			if len(body) == 0 {
				t.Fatalf("GET %s returned empty body", route)
			}
			if hits := scanJSForCSPViolations(body); len(hits) > 0 {
				t.Errorf("%s failed static CSP audit with banned patterns: %v", route, hits)
			}
		})
	}

	t.Run("charts_js_strict_mode_executes_in_vm", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/assets/charts.js", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /assets/charts.js status = %d, want 200", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, `"use strict"`) {
			t.Error("charts.js must enable strict mode")
		}
		nodeBin, err := exec.LookPath("node")
		if err != nil {
			if os.Getenv("CI") == "true" {
				t.Fatalf("node binary is required in CI for charts.js check: %v", err)
			}
			t.Skipf("node binary not found on PATH: %v", err)
		}
		const harness = `
const fs = require("fs");
const vm = require("vm");
const code = fs.readFileSync(0, "utf8");
const win = {};
const ctx = vm.createContext({ window: win, Object, Array, Number, String, Boolean, Math, Date, Map, Set, Error });
vm.runInContext(code, ctx);
if (!win.CardiscopeCharts || typeof win.CardiscopeCharts !== "object") {
  throw new Error("expected window.CardiscopeCharts object");
}
`
		cmd := exec.Command(nodeBin, "-e", harness)
		cmd.Stdin = strings.NewReader(body)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("charts.js vm execution failed: %v\n%s", err, string(out))
		}
	})
}

func TestChartsJSModuleAndMatrixFormatting(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for charts.js test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	chartsBody := mustReadEmbedded("assets/charts.js")

	const harness = `
const fs = require("fs");
const vm = require("vm");
const code = fs.readFileSync(0, "utf8");

let styleAttrWrites = 0;
let uplotInstances = [];

class FakeEl {
  constructor(tag) {
    this.tagName = String(tag || "div").toUpperCase();
    this.className = "";
    this.textContent = "";
    this.clientWidth = 720;
    this.children = [];
    this.attrs = Object.create(null);
    this.style = {};
  }
  setAttribute(k, v) {
    if (String(k).toLowerCase() === "style") styleAttrWrites++;
    this.attrs[k] = String(v);
  }
  addEventListener() {}
  removeEventListener() {}
  append(...nodes) {
    for (const n of nodes) {
      this.children.push(n);
      if (this._childClientWidth !== undefined) n.clientWidth = this._childClientWidth;
    }
  }
  replaceChildren(...nodes) { this.children = []; this.textContent = ""; this.append(...nodes); }
}

class FakeUPlot {
  constructor(opts, data, container) {
    this.opts = opts;
    this.width = opts.width;
    this.data = data;
    this.container = container;
    this.destroyed = false;
    this.scaleCalls = [];
    this.sizeCalls = [];
    this.seriesHidden = {};
    this.select = { left: 0, width: 0, top: 0, height: 0 };
    this.cursor = { idx: null };
    uplotInstances.push(this);
  }
  posToVal(px, scale) {
    return 1000 + Math.round(px);
  }
  setSelect(v) { this.select = v; }
  setScale(k, bounds) { this.scaleCalls.push({ k, bounds }); }
  setSize(sz) { this.width = sz.width; this.sizeCalls.push(sz); }
  setSeries(idx, cfg) { this.seriesHidden[idx] = cfg.show; }
  destroy() { this.destroyed = true; }
}

const cssVars = {
  "--t2o-accent": "#1d6a8a",
  "--t2o-ok": "#2f7d4f",
  "--t2o-warn": "#8f6410",
  "--t2o-fail": "#a83a2e",
  "--t2o-fg": "#192124",
  "--t2o-fg-muted": "#59666b",
  "--t2o-line": "#d9dfe2",
  "--t2o-line-strong": "#bec5c9",
  "--t2o-surface": "#f6fafb",
  "--t2o-mono": "JetBrains Mono"
};

let resizeObservers = [];
let resizeObserverDisconnects = 0;
const win = {
  uPlot: FakeUPlot,
  getComputedStyle: () => ({
    getPropertyValue: (k) => cssVars[k] || ""
  }),
  ResizeObserver: class {
    constructor(cb) { this.cb = cb; this.observed = null; resizeObservers.push(this); }
    observe(el) { this.observed = el; }
    disconnect() { resizeObserverDisconnects++; }
  }
};
const doc = {
  documentElement: new FakeEl("html"),
  createElement: (tag) => new FakeEl(tag)
};
win.document = doc;

vm.runInContext(code, vm.createContext({
  window: win, document: doc,
  Object, Array, Number, String, Boolean, Math, Date, Map, Set, Error, isFinite, parseFloat
}));

const C = win.CardiscopeCharts;
if (!C || typeof C.formatPromMatrixToUPlot !== "function" || typeof C.renderTimeSeries !== "function") {
  throw new Error("CardiscopeCharts missing required API methods");
}

const matrix = [
  { metric: { route: "/v1/orders", method: "GET" }, values: [[1000, "10.5"], [1015, "NaN"], [1030, "20.5"]] },
  { metric: { route: "/v1/checkout", method: "POST" }, values: [[1000, "5"], [1015, "+Inf"], [1045, "15"]] }
];

const formatted = C.formatPromMatrixToUPlot(matrix);
const container = new FakeEl("div");
let zoomEvent = null;
const handle = C.renderTimeSeries(container, formatted, {
  height: 240,
  onZoom: (z) => { zoomEvent = z; }
});

// Trigger brush zoom via uPlot setSelect hook.
const u0 = uplotInstances[0];
u0.select = { left: 10, width: 30, top: 0, height: 200 };
u0.opts.hooks.setSelect[0](u0);

// Isolate series 1 (0-based series index 0 -> uPlot series index 1).
handle.isolateSeries(0);

// Toggle dark theme token and applyTheme.
cssVars["--t2o-accent"] = "#66aecb";
C.applyTheme();
const recreatedAfterTheme = uplotInstances.length === 2 && u0.destroyed === true;
const darkStroke = uplotInstances[1].opts.series[1].stroke;

// Reset zoom & destroy.
handle.resetZoom();
C.destroy(handle);
const destroyedCleanly = uplotInstances[1].destroyed === true;
const disconnectsAfterDestroy = resizeObserverDisconnects;

// 5-series isolation readout (index 4 >= 4) + auto-destroy existing container handle + short-span ticks.
const matrix5 = [0, 1, 2, 3, 4].map((idx) => ({
  metric: { route: "/v1/s" + idx },
  values: [[1700000000, String(idx + 1)], [1700000030, String(idx + 10)]]
}));
const fmt5 = C.formatPromMatrixToUPlot(matrix5);
const c2 = new FakeEl("div");
const hFirst = C.renderTimeSeries(c2, fmt5, { height: 240 });
const uFirst = uplotInstances[uplotInstances.length - 1];
const hSecond = C.renderTimeSeries(c2, fmt5, { height: 240 });
const autoDestroyedPrevious = uFirst.destroyed === true && resizeObserverDisconnects === disconnectsAfterDestroy + 1;

const u5 = uplotInstances[uplotInstances.length - 1];
hSecond.isolateSeries(4);
u5.cursor = { idx: 1 };
u5.opts.hooks.setCursor[0](u5);
const isolatedIdx4Readout = hSecond.readoutEl.textContent;
const shortSpanTicks = u5.opts.axes[0].values(u5, [1700000000, 1700000030, 1700000060, 1700000090]);
C.destroy(hSecond);
const disconnectsAfterSecondDestroy = resizeObserverDisconnects;

// Padded container sizing: mountEl is narrower than container by horizontal padding (24px).
const padded = new FakeEl("div");
padded.clientWidth = 1175;
padded._childClientWidth = 1151;
const hPadded = C.renderTimeSeries(padded, fmt5, { height: 240 });
const uPadded = uplotInstances[uplotInstances.length - 1];
const paddedInitialWidth = uPadded.opts.width;
const roPadded = resizeObservers[resizeObservers.length - 1];
padded.clientWidth = 1015;
hPadded.mountEl.clientWidth = 991;
roPadded.cb();
const paddedResizedWidth = uPadded.sizeCalls.length > 0 ? uPadded.sizeCalls[uPadded.sizeCalls.length - 1].width : null;
const sizeCallsBeforeHidden = uPadded.sizeCalls.length;
padded.clientWidth = 0;
hPadded.mountEl.clientWidth = 0;
roPadded.cb();
const ignoredHiddenResize = uPadded.sizeCalls.length === sizeCallsBeforeHidden;
C.destroy(hPadded);

process.stdout.write(JSON.stringify({
  timestamps: formatted.data[0],
  series0: formatted.data[1],
  series1: formatted.data[2],
  labels: formatted.series.map((s) => s.label),
  stats0: formatted.series[0].stats,
  stats1: formatted.series[1].stats,
  zoomEvent,
  isolatedHidden: u0.seriesHidden,
  recreatedAfterTheme,
  darkStroke,
  destroyedCleanly,
  disconnectsAfterDestroy,
  autoDestroyedPrevious,
  isolatedIdx4Readout,
  shortSpanTicks,
  disconnectsAfterSecondDestroy,
  paddedInitialWidth,
  paddedResizedWidth,
  ignoredHiddenResize,
  styleAttrWrites
}));
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(chartsBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("charts.js harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		Timestamps []float64  `json:"timestamps"`
		Series0    []*float64 `json:"series0"`
		Series1    []*float64 `json:"series1"`
		Labels     []string   `json:"labels"`
		Stats0     struct {
			Min    *float64 `json:"min"`
			Avg    *float64 `json:"avg"`
			Max    *float64 `json:"max"`
			Latest *float64 `json:"latest"`
		} `json:"stats0"`
		Stats1 struct {
			Min    *float64 `json:"min"`
			Avg    *float64 `json:"avg"`
			Max    *float64 `json:"max"`
			Latest *float64 `json:"latest"`
		} `json:"stats1"`
		ZoomEvent *struct {
			StartSec float64 `json:"startSec"`
			EndSec   float64 `json:"endSec"`
		} `json:"zoomEvent"`
		IsolatedHidden                map[string]bool `json:"isolatedHidden"`
		RecreatedAfterTheme           bool            `json:"recreatedAfterTheme"`
		DarkStroke                    string          `json:"darkStroke"`
		DestroyedCleanly              bool            `json:"destroyedCleanly"`
		DisconnectsAfterDestroy       int             `json:"disconnectsAfterDestroy"`
		AutoDestroyedPrevious         bool            `json:"autoDestroyedPrevious"`
		IsolatedIdx4Readout           string          `json:"isolatedIdx4Readout"`
		ShortSpanTicks                []string        `json:"shortSpanTicks"`
		DisconnectsAfterSecondDestroy int             `json:"disconnectsAfterSecondDestroy"`
		PaddedInitialWidth            int             `json:"paddedInitialWidth"`
		PaddedResizedWidth            *int            `json:"paddedResizedWidth"`
		IgnoredHiddenResize           bool            `json:"ignoredHiddenResize"`
		StyleAttrWrites               int             `json:"styleAttrWrites"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode charts.js harness output %q: %v", outBuf.String(), err)
	}

	if res.StyleAttrWrites != 0 {
		t.Errorf("styleAttrWrites = %d, want 0", res.StyleAttrWrites)
	}
	wantTS := []float64{1000, 1015, 1030, 1045}
	if len(res.Timestamps) != len(wantTS) {
		t.Fatalf("timestamps = %v, want %v", res.Timestamps, wantTS)
	}
	for i := range wantTS {
		if res.Timestamps[i] != wantTS[i] {
			t.Errorf("timestamps[%d] = %v, want %v", i, res.Timestamps[i], wantTS[i])
		}
	}
	if res.Series0[1] != nil || res.Series0[3] != nil {
		t.Errorf("series0 gaps/NaN must be null, got %+v", res.Series0)
	}
	if res.Series1[1] != nil || res.Series1[2] != nil {
		t.Errorf("series1 +Inf/missing must be null, got %+v", res.Series1)
	}
	if res.Stats0.Min == nil || *res.Stats0.Min != 10.5 || res.Stats0.Max == nil || *res.Stats0.Max != 20.5 || res.Stats0.Avg == nil || *res.Stats0.Avg != 15.5 || res.Stats0.Latest == nil || *res.Stats0.Latest != 20.5 {
		t.Errorf("stats0 = %+v, want min=10.5 avg=15.5 max=20.5 latest=20.5", res.Stats0)
	}
	if res.ZoomEvent == nil || res.ZoomEvent.StartSec != 1010 || res.ZoomEvent.EndSec != 1040 {
		t.Errorf("zoomEvent = %+v, want {1010, 1040}", res.ZoomEvent)
	}
	if res.IsolatedHidden["1"] != true || res.IsolatedHidden["2"] != false {
		t.Errorf("isolatedHidden = %+v, want series 1 shown and series 2 hidden", res.IsolatedHidden)
	}
	if !res.RecreatedAfterTheme || res.DarkStroke != "#66aecb" {
		t.Errorf("theme redraw failed: recreated=%v darkStroke=%q", res.RecreatedAfterTheme, res.DarkStroke)
	}
	if !res.DestroyedCleanly {
		t.Error("destroy() did not destroy active uPlot instance")
	}
	if res.DisconnectsAfterDestroy != 1 {
		t.Errorf("disconnectsAfterDestroy = %d, want 1", res.DisconnectsAfterDestroy)
	}
	if !res.AutoDestroyedPrevious {
		t.Error("renderTimeSeries() did not auto-destroy previous active handle bound to same container")
	}
	if !strings.Contains(res.IsolatedIdx4Readout, `route="/v1/s4"`) || !strings.Contains(res.IsolatedIdx4Readout, "14.00") {
		t.Errorf("isolated series index 4 readout = %q, want route=/v1/s4 and 14.00", res.IsolatedIdx4Readout)
	}
	if len(res.ShortSpanTicks) != 4 {
		t.Fatalf("shortSpanTicks = %v, want 4 labels", res.ShortSpanTicks)
	}
	seenTicks := map[string]bool{}
	for _, tk := range res.ShortSpanTicks {
		if strings.Count(tk, ":") != 2 {
			t.Errorf("short-span tick %q must include seconds (HH:MM:SS)", tk)
		}
		if seenTicks[tk] {
			t.Errorf("short-span ticks contain duplicate label %q in %v", tk, res.ShortSpanTicks)
		}
		seenTicks[tk] = true
	}
	if res.DisconnectsAfterSecondDestroy != 3 {
		t.Errorf("disconnectsAfterSecondDestroy = %d, want 3", res.DisconnectsAfterSecondDestroy)
	}
	if res.PaddedInitialWidth != 1151 {
		t.Errorf("paddedInitialWidth = %d, want 1151 (mountEl content width, not padded container 1175)", res.PaddedInitialWidth)
	}
	if res.PaddedResizedWidth == nil {
		t.Errorf("paddedResizedWidth = nil, want 991 (mountEl content width after resize)")
	} else if *res.PaddedResizedWidth != 991 {
		t.Errorf("paddedResizedWidth = %d, want 991 (mountEl content width after resize)", *res.PaddedResizedWidth)
	}
	if !res.IgnoredHiddenResize {
		t.Error("ResizeObserver must ignore zero-width resize when container is hidden")
	}
}

func TestChartsJSKeyboardControls(t *testing.T) {
	runChartsJSUPlotHarness(t, "keyboard")
}

func runChartsJSUPlotHarness(t *testing.T, scenario string) []byte {
	t.Helper()
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for charts.js test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	uplotBody := mustReadEmbedded("assets/vendor/uplot.iife.min.js")
	chartsBody := mustReadEmbedded("assets/charts.js")

	const harness = `
const fs = require("fs");
const vm = require("vm");

const payload = JSON.parse(fs.readFileSync(0, "utf8"));
const assert = require("node:assert/strict");

async function renderAtDPR(dpr, scenario) {
  const drawnFonts = [];
  class FakeHTMLElement extends EventTarget {
    constructor(tag) {
      super();
      this.tabIndex = -1;
      this.tagName = String(tag || "div").toUpperCase();
      this.className = "";
      this.style = {};
      this.children = [];
      this.clientWidth = 720;
      const cls = new Set();
      this.classList = {
        add: (...a) => a.forEach((x) => cls.add(x)),
        remove: (...a) => a.forEach((x) => cls.delete(x)),
        contains: (x) => cls.has(x)
      };
    }
    setAttribute() {}
    insertBefore(n) { this.children.push(n); return n; }
    append(...nodes) { this.children.push(...nodes); }
    appendChild(n) { this.children.push(n); return n; }
    replaceChildren(...nodes) { this.children = [...nodes]; }
    remove() {}
    getBoundingClientRect() { return { left: 0, top: 0, width: 720, height: 240 }; }
  }
  class FakeCanvas extends FakeHTMLElement {
    constructor() { super("canvas"); }
    getContext() {
      return {
        font: "",
        save() {},
        restore() {},
        scale() {},
        translate() {},
        clearRect() {},
        beginPath() {},
        moveTo() {},
        lineTo() {},
        stroke() {},
        fill() {},
        fillRect() {},
        strokeRect() {},
        setLineDash() {},
        measureText(txt) { return { width: String(txt).length * 6 }; },
        fillText() { drawnFonts.push(this.font); },
        rect() {},
        clip() {},
        closePath() {},
        arc() {}
      };
    }
  }
  class FakePath2D {
    moveTo() {}
    lineTo() {}
    rect() {}
    arc() {}
    closePath() {}
    bezierCurveTo() {}
    quadraticCurveTo() {}
  }

  let monoFont = "JetBrains Mono";
  const doc = {
    documentElement: new FakeHTMLElement("html"),
    createElement: (tag) => String(tag).toLowerCase() === "canvas" ? new FakeCanvas() : new FakeHTMLElement(tag),
    addEventListener() {},
    removeEventListener() {}
  };
  const win = {
    devicePixelRatio: dpr,
    document: doc,
    navigator: { userAgent: "node" },
    matchMedia: () => ({ addEventListener() {}, removeEventListener() {}, addListener() {}, removeListener() {} }),
    CustomEvent: class CustomEvent { constructor(typ) { this.type = typ; } },
    dispatchEvent() {},
    addEventListener() {},
    removeEventListener() {},
    getComputedStyle: () => ({
      getPropertyValue: (k) => (k === "--t2o-mono" ? monoFont : "")
    }),
    requestAnimationFrame: () => 0,
    cancelAnimationFrame() {}
  };

  const ctx = vm.createContext({
    window: win,
    document: doc,
    navigator: win.navigator,
    HTMLElement: FakeHTMLElement,
    Path2D: FakePath2D,
    devicePixelRatio: dpr,
    matchMedia: win.matchMedia,
    CustomEvent: win.CustomEvent,
    setTimeout,
    clearTimeout,
    requestAnimationFrame: win.requestAnimationFrame,
    cancelAnimationFrame: win.cancelAnimationFrame
  });

  vm.runInContext(payload.uplot, ctx);
  win.uPlot = ctx.uPlot;
  vm.runInContext(payload.charts, ctx);

  const C = win.CardiscopeCharts;
  const formatted = C.formatPromMatrixToUPlot([
    { metric: { __name__: "up" }, values: [[1700000000, "1"], [1700000060, "2"], [1700000120, "3"]] }
  ]);
  const container = new FakeHTMLElement("div");
  const handle = C.renderTimeSeries(container, formatted, { height: 240 });

  await new Promise((resolve) => setImmediate(resolve));
  if (scenario === "keyboard") {
    try {
      const plot = container.children.find((el) => el.tabIndex === 0);
      assert.ok(plot, "rendered chart is not in the tab order");
      const press = async (target, key, modifiers = {}) => {
        const event = Object.assign(new Event("keydown", { cancelable: true }), { key, ...modifiers });
        target.dispatchEvent(event);
        await new Promise((resolve) => setImmediate(resolve));
        return event.defaultPrevented;
      };
      const readout = () => handle.readoutEl.textContent;
      const bounds = () => [handle.uplot.scales.x.min, handle.uplot.scales.x.max];
      const span = () => bounds()[1] - bounds()[0];
      const full = bounds();
      const prompt = readout();
      assert.equal(await press(new FakeHTMLElement("input"), "ArrowRight"), false);
      assert.equal(await press(plot, "+", { ctrlKey: true }), false);
      assert.equal(await press(plot, "Tab"), false);
      assert.deepEqual(bounds(), full, "unhandled keys must not change the time window");
      assert.equal(readout(), prompt, "an arrow outside the chart must not update the readout");

      assert.equal(await press(plot, "ArrowRight"), true);
      assert.match(readout(), /up: 1\.00$/);
      await press(plot, "ArrowRight");
      assert.match(readout(), /up: 2\.00$/);
      await press(plot, "ArrowLeft");
      assert.match(readout(), /up: 1\.00$/);

      await press(plot, "+");
      const zoomedSpan = span();
      assert.ok(zoomedSpan < full[1] - full[0], "+ must narrow the time window");
      await press(plot, "-");
      assert.ok(span() > zoomedSpan, "- must widen the time window");
      await press(plot, "+");
      await press(plot, "0");
      assert.deepEqual(bounds(), full, "0 must restore the full time window");
    } finally {
      C.destroy(handle);
    }
    return;
  }
  const initialFonts = drawnFonts.slice();
  const xFont = handle.uplot.axes[0].font.slice();
  const yFont = handle.uplot.axes[1].font.slice();

  drawnFonts.length = 0;
  monoFont = "ui-monospace, monospace";
  C.applyTheme();
  await new Promise((resolve) => setImmediate(resolve));
  const afterThemeFonts = drawnFonts.slice();

  C.destroy(handle);
  return { xFont, yFont, initialFonts, afterThemeFonts };
}

(async () => {
  if (process.argv[1] === "keyboard") {
    await renderAtDPR(1, "keyboard");
    return;
  }
  const dpr1 = await renderAtDPR(1);
  const dpr2 = await renderAtDPR(2);
  process.stdout.write(JSON.stringify({ dpr1, dpr2 }));
})().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});
`

	inputBytes, err := json.Marshal(struct {
		UPlot  string `json:"uplot"`
		Charts string `json:"charts"`
	}{
		UPlot:  string(uplotBody),
		Charts: string(chartsBody),
	})
	if err != nil {
		t.Fatalf("marshal harness payload: %v", err)
	}

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness, scenario)
	cmd.Stdin = bytes.NewReader(inputBytes)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("charts.js uPlot %s harness failed: %v\nstderr:\n%s", scenario, err, errBuf.String())
	}
	return outBuf.Bytes()
}

func TestChartsJSAxisFontHiDPIScaling(t *testing.T) {
	out := runChartsJSUPlotHarness(t, "HiDPI")
	var res struct {
		DPR1 struct {
			XFont           []any    `json:"xFont"`
			YFont           []any    `json:"yFont"`
			InitialFonts    []string `json:"initialFonts"`
			AfterThemeFonts []string `json:"afterThemeFonts"`
		} `json:"dpr1"`
		DPR2 struct {
			XFont           []any    `json:"xFont"`
			YFont           []any    `json:"yFont"`
			InitialFonts    []string `json:"initialFonts"`
			AfterThemeFonts []string `json:"afterThemeFonts"`
		} `json:"dpr2"`
	}
	if err := json.Unmarshal(out, &res); err != nil {
		t.Fatalf("decode HiDPI harness output %q: %v", out, err)
	}

	intPxRe := regexp.MustCompile(`^(\d+)px\s`)
	extractFontSizes := func(label string, fonts []string) int {
		t.Helper()
		if len(fonts) == 0 {
			t.Fatalf("%s: expected drawn canvas fonts from uPlot, got none", label)
		}
		var firstSize int
		for i, f := range fonts {
			m := intPxRe.FindStringSubmatch(f)
			if len(m) != 2 {
				t.Fatalf("%s: drawn canvas font[%d] = %q does not start with an integer px size (e.g. fractional or malformed HiDPI scaling)", label, i, f)
			}
			sz, err := strconv.Atoi(m[1])
			if err != nil {
				t.Fatalf("%s: parse font size from %q: %v", label, f, err)
			}
			if i == 0 {
				firstSize = sz
			} else if sz != firstSize {
				t.Errorf("%s: drawn canvas font[%d] size = %d, want consistent %d (%q)", label, i, sz, firstSize, f)
			}
		}
		return firstSize
	}

	dpr1DrawnPx := extractFontSizes("dpr1.initialFonts", res.DPR1.InitialFonts)
	dpr2DrawnPx := extractFontSizes("dpr2.initialFonts", res.DPR2.InitialFonts)
	dpr2ThemeDrawnPx := extractFontSizes("dpr2.afterThemeFonts", res.DPR2.AfterThemeFonts)

	if dpr1DrawnPx < 10 {
		t.Errorf("dpr1 drawn axis font size = %dpx, want >= 10px", dpr1DrawnPx)
	}
	if dpr2DrawnPx != dpr1DrawnPx*2 {
		t.Errorf("dpr2 drawn axis font size = %dpx, want 2x dpr1 (%dpx)", dpr2DrawnPx, dpr1DrawnPx*2)
	}
	if dpr2ThemeDrawnPx != dpr1DrawnPx*2 {
		t.Errorf("dpr2 afterTheme drawn axis font size = %dpx, want 2x dpr1 (%dpx)", dpr2ThemeDrawnPx, dpr1DrawnPx*2)
	}

	checkAxisFontTuple := func(name string, tuple []any, dpr int, wantCSSPx int) {
		t.Helper()
		if len(tuple) != 3 {
			t.Fatalf("%s: uPlot axis.font tuple len = %d, want 3 (%v)", name, len(tuple), tuple)
		}
		fontStr, _ := tuple[0].(string)
		scaledPx, ok1 := tuple[1].(float64)
		cssPx, ok2 := tuple[2].(float64)
		if !ok1 || !ok2 {
			t.Fatalf("%s: uPlot axis.font pixel entries invalid: %v", name, tuple)
		}
		if int(cssPx) != wantCSSPx || float64(int(cssPx)) != cssPx {
			t.Errorf("%s: uPlot axis.font CSS px = %v, want %d", name, cssPx, wantCSSPx)
		}
		if int(scaledPx) != wantCSSPx*dpr || float64(int(scaledPx)) != scaledPx {
			t.Errorf("%s: uPlot axis.font scaled px = %v, want %d (at dpr=%d)", name, scaledPx, wantCSSPx*dpr, dpr)
		}
		wantPrefix := strconv.Itoa(wantCSSPx * dpr)
		if m := intPxRe.FindStringSubmatch(fontStr); len(m) != 2 || m[1] != wantPrefix {
			t.Errorf("%s: uPlot axis.font string = %q, want prefix %q", name, fontStr, wantPrefix+"px ")
		}
	}

	checkAxisFontTuple("dpr1.xAxis", res.DPR1.XFont, 1, dpr1DrawnPx)
	checkAxisFontTuple("dpr1.yAxis", res.DPR1.YFont, 1, dpr1DrawnPx)
	checkAxisFontTuple("dpr2.xAxis", res.DPR2.XFont, 2, dpr1DrawnPx)
	checkAxisFontTuple("dpr2.yAxis", res.DPR2.YFont, 2, dpr1DrawnPx)
}

func TestAppJSM12WorkbenchFlows(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js M12 flow test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

let styleAttrWrites = 0;

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.selected = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.style = {};
    this.classList = {
      add: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter(Boolean) : [];
        if (!parts.includes(c)) parts.push(c);
        this.className = parts.join(" ");
      },
      remove: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter((p) => p !== c) : [];
        this.className = parts.join(" ");
      }
    };
  }
  get textContent() {
    if (this.children.length === 0) return this._ownText;
    let out = this._ownText;
    for (const ch of this.children) {
      if (typeof ch === "string") out += ch;
      else if (ch) out += ch.textContent;
    }
    return out;
  }
  set textContent(v) {
    this.children = [];
    this._ownText = v === null || v === undefined ? "" : String(v);
  }
  setAttribute(k, v) {
    if (String(k).toLowerCase() === "style") styleAttrWrites++;
    this.attrs[k] = String(v);
  }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    const e = payload || { target: this, preventDefault() {}, stopPropagation() {} };
    if (!e.preventDefault) e.preventDefault = () => {};
    if (!e.stopPropagation) e.stopPropagation = () => {};
    for (const fn of list) fn(e);
  }
  focus() {}
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") {
        if (this.children.length === 0) this._ownText += n;
        else this.children.push(n);
      } else if (n) {
        if (this._ownText !== "") {
          this.children.push(this._ownText);
          this._ownText = "";
        }
        this.children.push(n);
      }
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this._ownText = "";
    this.append(...nodes);
  }
  contains(target) {
    if (!target) return false;
    if (this === target) return true;
    for (const ch of this.children) {
      if (ch && typeof ch.contains === "function" && ch.contains(target)) return true;
    }
    return false;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (!ch || typeof ch === "string") continue;
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "input" && ch.tagName === "INPUT") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        else if (sel === "tr" && ch.tagName === "TR") out.push(ch);
        else if (sel.startsWith(".") && ch.className.split(/\s+/).includes(sel.slice(1))) out.push(ch);
        else if (sel === "input[data-keep-label]" && ch.tagName === "INPUT" && ch.getAttribute("data-keep-label") !== null) out.push(ch);
        else if (sel === "input[data-select-metric]" && ch.tagName === "INPUT" && ch.getAttribute("data-select-metric") !== null) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id.startsWith("outcome-btn-")) {
      node.className = "seg-btn";
      node.setAttribute("data-outcome", id.replace("outcome-btn-", ""));
    }
    if (id.startsWith("tab-")) {
      node.className = "tab-btn";
      node.setAttribute("data-tab", id.replace("tab-", ""));
    }
    if (id.startsWith("subtab-")) {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", id.replace("subtab-", ""));
    }
    if (id.startsWith("metric-mode-")) {
      node.className = "metric-mode-btn";
      node.setAttribute("data-rule-mode", id.replace("metric-mode-", ""));
    }
    if (id.startsWith("explore-mode-")) {
      node.className = "explore-mode-btn";
      node.setAttribute("data-rule-mode", id.replace("explore-mode-", ""));
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}

const outcomeBtns = ["all", "kept", "collapsed", "dropped"].map((o) => getOrCreate("outcome-btn-" + o));
const tabBtns = ["overview", "explore", "labels", "rules", "output"].map((t) => getOrCreate("tab-" + t));
const subtabBtns = ["alloy", "adaptive", "summary"].map((t) => getOrCreate("subtab-" + t));
const metricModeBtns = ["before", "after"].map((m) => getOrCreate("metric-mode-" + m));
const exploreModeBtns = ["before", "after"].map((m) => getOrCreate("explore-mode-" + m));

const bodyEl = new FakeElement("body", "body");
bodyEl.setAttribute("data-page", "workbench");

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: bodyEl,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => {
    if (sel === ".tab-btn") return tabBtns;
    if (sel === ".subtab-btn") return subtabBtns;
    if (sel === ".seg-btn[data-outcome]") return outcomeBtns;
    if (sel === ".metric-mode-btn") return metricModeBtns;
    if (sel === ".explore-mode-btn") return exploreModeBtns;
    return [];
  },
  addEventListener: () => {}
};

const fetchLog = [];
let rulesState = {
  schema_version: 1,
  rules: [
    { id: "r1", kind: "drop_metric", enabled: true, metric: "debug_events_total", match_type: "exact", comment: "Drop debug" },
    { id: "r2", kind: "drop_metric_label", enabled: true, metric: "app_http_requests_total", match_type: "exact", label: "request_id", comment: "Drop req id" }
  ]
};
let rulesRev = 2;

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

const allMetrics = [
  {
    metric_id: 1, name: "app_http_requests_total", type: "counter", help: "HTTP requests", unit: "",
    active_series: 1000, percent_of_total: 70.0, estimated_dpm: null, after_series: 100,
    rule_outcome: "collapsed", affecting_rules: [{ id: "r2", order: 2, kind: "drop_metric_label", action: "collapsed" }],
    has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 3, overflow_samples: 2
  },
  {
    metric_id: 2, name: "http_request_duration_seconds", type: "histogram", help: "Latency", unit: "seconds",
    active_series: 300, percent_of_total: 20.0, estimated_dpm: 1200.0, after_series: 300,
    rule_outcome: "kept", affecting_rules: [],
    has_native_histogram: true, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0
  },
  {
    metric_id: 3, name: "debug_events_total", type: "counter", help: "Debug", unit: "",
    active_series: 150, percent_of_total: 10.0, estimated_dpm: 600.0, after_series: 0,
    rule_outcome: "dropped", affecting_rules: [{ id: "r1", order: 1, kind: "drop_metric", action: "dropped" }],
    has_native_histogram: false, out_of_order_samples: 4, duplicate_timestamp_samples: 0, overflow_samples: 0
  }
];

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  const csrf = opts && opts.headers ? opts.headers["X-Cardiscope-CSRF"] : "";
  fetchLog.push({ method, path, csrf, body: opts && opts.body ? String(opts.body) : "" });

  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: true });
  }
  if (path === "/api/v1/workspace" && method === "PATCH") {
    const b = JSON.parse(opts.body);
    return jsonResp(200, { id: "team-s1", included_dpm: b.included_dpm, created_at: "2026-12-04T20:00:00Z", expires_at: null, captured_series: 1450, metric_count: 3 });
  }
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: true, cap_reason: "series_limit", captured_series: 1450, overflow_estimated_series: 42, metric_count: 3, estimated_dpm: null, out_of_order_samples: 4, duplicate_timestamp_samples: 3 },
      prediction: {
        rules_revision: rulesRev, before_series: 1450, dropped_series: 150, collapsed_series: 900, after_series: 400,
        reduction_percent: 72.4, before_billable_series_equiv: 1450, alloy_projected_dpm: null, alloy_billable_series_equiv: 400,
        am_projected_series: 400, am_projected_dpm: null, am_billable_series_equiv: 400,
        dropped_by_rule: { r1: 150 }, collapsed_by_rule: { r2: 900 },
        collision_warnings: [{ metric: "app_http_requests_total", dropped_labels: ["request_id"], series_count: 900 }]
      },
      history: {
        enabled: true, storage_mode: "disk", configured_retention_seconds: 3600,
        effective_retention_start_ms: Date.now() - 3600000, effective_retention_seconds: 3600,
        disk_used_bytes: 1048576, disk_cap_bytes: 1073741824, disk_cap_evictions_total: 0,
        truncated_by_disk_cap: false, degraded_disk_error: "", segment_count: 2
      }
    });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    const qs = new URLSearchParams(path.split("?")[1]);
    const outcome = qs.get("outcome") || "all";
    const items = outcome === "all" ? allMetrics : allMetrics.filter((m) => m.rule_outcome === outcome);
    return jsonResp(200, { total: items.length, page: 1, limit: 50, items });
  }
  if (path.startsWith("/api/v1/metrics/2?")) {
    return jsonResp(200, {
      metric: allMetrics[1],
      labels: [{ label_id: 21, name: "route", distinct_values: 2, top_values: [{ value: "/v1/orders", series_count: 200 }] }]
    });
  }
  if (path.startsWith("/api/v1/labels?")) {
    return jsonResp(200, { total: 1, page: 1, limit: 50, items: [{ label_id: 21, name: "route", distinct_values: 2, metric_count: 2 }] });
  }
  if (path.startsWith("/api/v1/labels/21?")) {
    return jsonResp(200, {
      label: { label_id: 21, name: "route", distinct_values: 2, metric_count: 2 },
      top_values: [{ value: "/v1/orders", series_count: 200 }],
      metrics: ["app_http_requests_total", "http_request_duration_seconds"]
    });
  }
  if (path === "/api/v1/rules" && method === "GET") {
    return jsonResp(200, { ruleset: rulesState, revision: rulesRev }, { etag: '"' + rulesRev + '"' });
  }
  if (path === "/api/v1/rules" && method === "PUT") {
    const hdrs = (opts && opts.headers) || {};
    const ifMatch = hdrs["If-Match"] || hdrs["if-match"] || "";
    if (ifMatch !== '"' + rulesRev + '"') {
      return jsonResp(412, { error: { code: "precondition_failed", message: "rules revision does not match If-Match" } });
    }
    const body = JSON.parse(opts.body);
    rulesRev++;
    rulesState = body;
    return jsonResp(200, {
      ruleset: rulesState, revision: rulesRev,
      prediction: { rules_revision: rulesRev, before_series: 1450, dropped_series: 450, collapsed_series: 900, after_series: 100, reduction_percent: 93.1, before_billable_series_equiv: 1450, alloy_projected_dpm: null, alloy_billable_series_equiv: 100, am_projected_series: 100, am_projected_dpm: null, am_billable_series_equiv: 100, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: [] }
    }, { etag: '"' + rulesRev + '"' });
  }
  if (path === "/api/v1/prom/api/v1/query_range" && method === "POST") {
    return jsonResp(200, {
      status: "success",
      data: {
        resultType: "matrix",
        result: [{ metric: { route: "/v1/orders" }, values: [[1700000000, "0.042"], [1700000060, "0.055"]] }]
      },
      warnings: ["collapsed series warning"]
    });
  }
  if (path === "/api/v1/prom/api/v1/query_exemplars" && method === "POST") {
    return jsonResp(200, {
      status: "success",
      data: [{ seriesLabels: { route: "/v1/orders" }, exemplars: [{ labels: { trace_id: "trace-abc-1" }, value: "0.042", timestamp: 1700000060 }] }]
    });
  }
  if (path === "/api/v1/history/series" && method === "POST") {
    return jsonResp(200, {
      total: 1, page: 1, limit: 50, rules_revision: rulesRev, collapsed_series_count: 0, cap_reached: false, overflow_estimated_series: 0,
      history: { enabled: true, storage_mode: "disk", configured_retention_seconds: 3600, effective_retention_start_ms: Date.now() - 3600000, effective_retention_seconds: 3600, disk_used_bytes: 1024, disk_cap_bytes: 1073741824, disk_cap_evictions_total: 0, truncated_by_disk_cap: false, degraded_disk_error: "", segment_count: 1 },
      items: [{
        labels: { __name__: "http_request_duration_seconds", route: "/v1/orders" },
        active_in_catalogue: true, rule_outcome: "kept", last_timestamp_ms: Date.now() - 5000,
        latest_histogram: { timestamp_ms: Date.now() - 5000, schema: 2, count: "120", sum: "41.400000000000006", buckets: [[3, "0.01", "0.02", "80"], [3, "0.02", "0.04", "40"]] },
        buckets_truncated: true,
        latest_exemplar: { labels: { trace_id: "trace-hist-1" }, value: "0.031", timestamp_ms: Date.now() - 5000 }
      }]
    });
  }
  if (path === "/api/v1/rules/trace" && method === "POST") {
    const { labels } = JSON.parse(opts.body);
    if (labels?.__name__ !== "http_request_duration_seconds" || labels?.route !== "/v1/orders") {
      throw new Error("Trace request must use the original label set");
    }
    const after = { ...labels, route: "/orders" };
    return jsonResp(200, {
      rules_revision: rulesRev, outcome: "mutated", labels: after,
      steps: [{ rule_id: "rewrite-route", order: 1, kind: "replace", matched: true, dropped: false, before: labels, after }]
    });
  }
  if (path === "/api/v1/ingest/exposition" && method === "POST") {
    const dropped = opts.body === "test_metric 1 1000" ? 2 : 0;
    return jsonResp(200, { series_ingested: 5, metrics_updated: 1, history_samples_dropped_out_of_window: dropped });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

let chartRenderCalls = 0;
let chartDestroyCalls = 0;
let nextIntervalId = 1;
const clearedIntervals = [];
const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => nextIntervalId++,
  clearInterval: (id) => { clearedIntervals.push(id); },
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://127.0.0.1:8080", reload: () => {}, assign: () => {} },
  addEventListener: () => {},
  CardiscopeCharts: {
    formatPromMatrixToUPlot: (res) => ({
      data: [[1700000000, 1700000060], [0.042, 0.055]],
      series: [{ label: '{route="/v1/orders"}', colorToken: "--t2o-accent", dashGlyph: "━", stats: { min: 0.042, avg: 0.0485, max: 0.055, latest: 0.055 } }]
    }),
    renderTimeSeries: () => { chartRenderCalls++; return { destroy() { chartDestroyCalls++; }, resetZoom() {}, isolateSeries() {} }; },
    destroy: (h) => { if (h && typeof h.destroy === "function") h.destroy(); },
    applyTheme: () => {}
  }
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, Date, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, isFinite, parseFloat
}));

function flush() { return new Promise((r) => setImmediate(r)); }

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // 1. Included DPM PATCH goes to the workspace endpoint.
  getOrCreate("included-dpm-input").value = "2.5";
  getOrCreate("included-dpm-form").dispatch("submit");
  for (let i = 0; i < 10; i++) await flush();

  // 2. Overview rows show affecting rules, anomaly badges, null DPM N/A, overflow banner,
  // no per-row Drop buttons, and inline Keep only on dropped rows.
  const overviewButtons = getOrCreate("metrics-tbody").querySelectorAll("button");
  const overviewDropBtnCount = overviewButtons.filter((b) => b.textContent === "Drop").length;
  const overviewKeepBtnCount = overviewButtons.filter((b) => b.textContent === "Keep").length;
  const overviewText = getOrCreate("metrics-tbody").textContent;
  const overflowHidden = getOrCreate("banner-overflow").hidden;

  // 3. Outcome segmented filter sends ?outcome=collapsed.
  getOrCreate("outcome-btn-collapsed").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  const collapsedFetch = fetchLog.find((f) => f.path.includes("outcome=collapsed"));

  // Switch back to all, tick select-all + a row checkbox -> bulk drop resets select-all.
  getOrCreate("outcome-btn-all").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  const selectAllEl = getOrCreate("metrics-select-all");
  selectAllEl.checked = true;
  const rowChecks = getOrCreate("metrics-tbody").querySelectorAll("input[data-select-metric]");
  rowChecks[1].checked = true;
  rowChecks[1].dispatch("change");
  const bulkBarHidden = getOrCreate("metrics-selection-bar").hidden;
  getOrCreate("btn-bulk-drop").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const selectAllResetAfterBulk = selectAllEl.checked === false;

  // 4. Open native histogram full-page Metric Detail (#metric/2).
  const links = getOrCreate("metrics-tbody").querySelectorAll("a");
  links[1].dispatch("click");
  for (let i = 0; i < 20; i++) await flush();
  const metricDetailHidden = getOrCreate("view-metric").hidden;
  const histBucketText = getOrCreate("metric-histogram-tbody").textContent;
  const histExemplarText = getOrCreate("metric-exemplar-body").textContent;
  const seriesTableText = getOrCreate("metric-series-tbody").textContent;

  const findTrace = () => getOrCreate("metric-series-tbody").querySelectorAll("button").find((b) => b.textContent === "Trace rules");
  const trace = findTrace();
  if (!trace) throw new Error("Original series row has no trace control");
  trace.dispatch("click");
  await flush();
  const traceText = getOrCreate("metric-rule-trace-steps").textContent;
  if (getOrCreate("metric-rule-trace").hidden || !traceText.includes('/v1/orders') || !traceText.includes('"/orders"') ||
      !getOrCreate("metric-rule-trace-status").textContent.includes("mutated")) {
    throw new Error("Trace did not show the original and rewritten labels with the result");
  }

  // Toggle After rules on Metric Detail.
  getOrCreate("metric-mode-after").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  if (findTrace() || !getOrCreate("metric-rule-trace").hidden) throw new Error("Trace must not use After rows");
  const afterQueryCall = fetchLog.find((f) => f.path.includes("/prom/api/v1/query_range") && f.body.includes("rule_mode=after"));

  // 5. Explore view query execution + auto-refresh teardown on tab switch.
  getOrCreate("tab-explore").dispatch("click");
  getOrCreate("explore-autorefresh").checked = true;
  getOrCreate("explore-autorefresh").dispatch("change");
  getOrCreate("explore-query-input").value = "rate(app_http_requests_total[5m])";
  getOrCreate("btn-explore-run").dispatch("click");
  for (let i = 0; i < 20; i++) await flush();
  const exploreExemplarsText = getOrCreate("explore-exemplars-tbody").textContent;
  const exploreWarningsHidden = getOrCreate("explore-warnings").hidden;
  const destroyCountBeforeLeaveExplore = chartDestroyCalls;
  const clearedCountBeforeLeaveExplore = clearedIntervals.length;

  // 6. Labels split-pane sort, no per-row Drop globally button, and inline detail.
  getOrCreate("tab-labels").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const exploreDestroyedOnTabSwitch = chartDestroyCalls > destroyCountBeforeLeaveExplore;
  const exploreIntervalClearedOnTabSwitch = clearedIntervals.length > clearedCountBeforeLeaveExplore;
  const labelsDropGlobalBtnCount = getOrCreate("labels-tbody").querySelectorAll("button").filter((b) => b.textContent === "Drop globally").length;
  getOrCreate("labels-sort").value = "metrics_desc";
  getOrCreate("labels-sort").dispatch("change");
  for (let i = 0; i < 15; i++) await flush();
  const labelsSortFetch = fetchLog.find((f) => f.path.includes("/labels?") && f.path.includes("sort=metrics_desc"));
  const labelDetailText = getOrCreate("label-detail-body").textContent;

  // 7. Paste exposition closes and clears on success, and keeps history warnings visible in Overview.
  getOrCreate("tab-overview").dispatch("click");
  const pasteBtn = getOrCreate("btn-open-exposition-modal");
  const backdrop = getOrCreate("exposition-modal-backdrop");
  const draft = getOrCreate("exposition-text");
  const form = getOrCreate("exposition-form");
  const pasteWarnBanner = getOrCreate("banner-paste-warning");
  pasteWarnBanner.hidden = true;
  const pasteWarnText = getOrCreate("banner-paste-warning-text");
  pasteBtn.dispatch("click");
  draft.value = "test_metric 1";
  form.dispatch("submit");
  for (let i = 0; i < 15; i++) await flush();
  const expositionClosedAndCleared = backdrop.hidden && draft.value === "" && pasteWarnBanner.hidden;

  pasteBtn.dispatch("click");
  draft.value = "test_metric 1 1000";
  form.dispatch("submit");
  for (let i = 0; i < 15; i++) await flush();
  const expositionWarningClosedAndCleared = backdrop.hidden && draft.value === "";
  const expositionWarningBannerVisible = !pasteWarnBanner.hidden;
  const expositionWarningBannerText = pasteWarnText.textContent;
  getOrCreate("btn-dismiss-paste-warning").dispatch("click");
  const expositionWarningDismissed = pasteWarnBanner.hidden && pasteWarnText.textContent === "";

  process.stdout.write(JSON.stringify({
    dpmPatched: fetchLog.some((f) => f.method === "PATCH" && f.path === "/api/v1/workspace" && f.csrf === "1"),
    overviewDropBtnCount,
    overviewKeepBtnCount,
    overviewText,
    overflowHidden,
    hasCollapsedFetch: Boolean(collapsedFetch),
    bulkBarHidden,
    selectAllResetAfterBulk,
    bulkDroppedMetric: rulesState.rules.some((r) => r.kind === "drop_metric" && r.metric === "http_request_duration_seconds"),
    metricDetailHidden,
    histBucketText,
    histExemplarText,
    seriesTableText,
    hasAfterQueryWithCSRF: Boolean(afterQueryCall && afterQueryCall.csrf === "1"),
    chartRenderCalls,
    exploreExemplarsText,
    exploreWarningsHidden,
    exploreDestroyedOnTabSwitch,
    exploreIntervalClearedOnTabSwitch,
    labelsDropGlobalBtnCount,
    hasLabelsSortFetch: Boolean(labelsSortFetch),
    labelDetailText,
    expositionClosedAndCleared,
    expositionWarningClosedAndCleared,
    expositionWarningBannerVisible,
    expositionWarningBannerText,
    expositionWarningDismissed,
    styleAttrWrites
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("M12 workbench flow harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		DPMPatched                        bool   `json:"dpmPatched"`
		OverviewDropBtnCount              int    `json:"overviewDropBtnCount"`
		OverviewKeepBtnCount              int    `json:"overviewKeepBtnCount"`
		OverviewText                      string `json:"overviewText"`
		OverflowHidden                    bool   `json:"overflowHidden"`
		HasCollapsedFetch                 bool   `json:"hasCollapsedFetch"`
		BulkBarHidden                     bool   `json:"bulkBarHidden"`
		SelectAllResetAfterBulk           bool   `json:"selectAllResetAfterBulk"`
		BulkDroppedMetric                 bool   `json:"bulkDroppedMetric"`
		MetricDetailHidden                bool   `json:"metricDetailHidden"`
		HistBucketText                    string `json:"histBucketText"`
		HistExemplarText                  string `json:"histExemplarText"`
		SeriesTableText                   string `json:"seriesTableText"`
		HasAfterQueryWithCSRF             bool   `json:"hasAfterQueryWithCSRF"`
		ChartRenderCalls                  int    `json:"chartRenderCalls"`
		ExploreExemplarsText              string `json:"exploreExemplarsText"`
		ExploreWarningsHidden             bool   `json:"exploreWarningsHidden"`
		ExploreDestroyedOnTabSwitch       bool   `json:"exploreDestroyedOnTabSwitch"`
		ExploreIntervalClearedOnTabSwitch bool   `json:"exploreIntervalClearedOnTabSwitch"`
		LabelsDropGlobalBtnCount          int    `json:"labelsDropGlobalBtnCount"`
		HasLabelsSortFetch                bool   `json:"hasLabelsSortFetch"`
		LabelDetailText                   string `json:"labelDetailText"`
		ExpositionClosedAndCleared        bool   `json:"expositionClosedAndCleared"`
		ExpositionWarningClosedAndCleared bool   `json:"expositionWarningClosedAndCleared"`
		ExpositionWarningBannerVisible    bool   `json:"expositionWarningBannerVisible"`
		ExpositionWarningBannerText       string `json:"expositionWarningBannerText"`
		ExpositionWarningDismissed        bool   `json:"expositionWarningDismissed"`
		StyleAttrWrites                   int    `json:"styleAttrWrites"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode M12 harness output %q: %v", outBuf.String(), err)
	}

	if res.StyleAttrWrites != 0 {
		t.Errorf("styleAttrWrites = %d, want 0", res.StyleAttrWrites)
	}
	if !res.DPMPatched {
		t.Error("must be able to PATCH included_dpm to /api/v1/workspace with CSRF header")
	}
	if res.OverviewDropBtnCount != 0 {
		t.Errorf("overviewDropBtnCount = %d, want 0 (Overview uses checkboxes + bulk bar)", res.OverviewDropBtnCount)
	}
	if res.OverviewKeepBtnCount != 1 {
		t.Errorf("overviewKeepBtnCount = %d, want 1 (inline Keep only on dropped row)", res.OverviewKeepBtnCount)
	}
	for _, tok := range []string{"by rule 2", "by rule 1", "COLLAPSED", "DROPPED", "N/A", "DUP:3", "OVF:2"} {
		if !strings.Contains(res.OverviewText, tok) {
			t.Errorf("Overview table text missing %q in %q", tok, res.OverviewText)
		}
	}
	if res.OverflowHidden {
		t.Error("overflow banner must be visible when cap_reached is true")
	}
	if !res.HasCollapsedFetch {
		t.Error("outcome segmented control did not request ?outcome=collapsed")
	}
	if res.BulkBarHidden || !res.BulkDroppedMetric || !res.SelectAllResetAfterBulk {
		t.Errorf("bulk selection failed: bulkBarHidden=%v bulkDroppedMetric=%v selectAllReset=%v", res.BulkBarHidden, res.BulkDroppedMetric, res.SelectAllResetAfterBulk)
	}
	if res.MetricDetailHidden {
		t.Error("clicking metric link did not show full-page #view-metric")
	}
	if !strings.Contains(res.HistBucketText, "0.01") || !strings.Contains(res.HistBucketText, "80") {
		t.Errorf("native histogram bucket table missing bucket data: %q", res.HistBucketText)
	}
	if !strings.Contains(res.HistExemplarText, "trace-hist-1") {
		t.Errorf("native histogram exemplar missing trace_id: %q", res.HistExemplarText)
	}
	if !strings.Contains(res.SeriesTableText, "/v1/orders") || !strings.Contains(res.SeriesTableText, "sum=41.4") || strings.Contains(res.SeriesTableText, "41.400000000000006") {
		t.Errorf("Metric Detail series table unexpected text (expected clean sum=41.4): %q", res.SeriesTableText)
	}
	if !res.HasAfterQueryWithCSRF {
		t.Error("Metric Detail After rules toggle did not POST query_range with rule_mode=after and CSRF header")
	}
	if res.ChartRenderCalls < 2 {
		t.Errorf("chartRenderCalls = %d, want >= 2 (Metric Detail + Explore)", res.ChartRenderCalls)
	}
	if !strings.Contains(res.ExploreExemplarsText, "trace-abc-1") {
		t.Errorf("Explore exemplars table missing trace-abc-1: %q", res.ExploreExemplarsText)
	}
	if res.ExploreWarningsHidden {
		t.Error("Explore warnings banner must be visible when query returns warnings")
	}
	if !res.ExploreDestroyedOnTabSwitch {
		t.Error("leaving Explore tab did not destroy active Explore chart")
	}
	if !res.ExploreIntervalClearedOnTabSwitch {
		t.Error("leaving Explore tab did not clear 15s auto-refresh interval")
	}
	if res.LabelsDropGlobalBtnCount != 0 {
		t.Errorf("labelsDropGlobalBtnCount = %d, want 0 (Labels left table omits per-row Actions column)", res.LabelsDropGlobalBtnCount)
	}
	if !res.HasLabelsSortFetch {
		t.Error("Labels sort control did not request sort=metrics_desc")
	}
	if !strings.Contains(res.LabelDetailText, "app_http_requests_total") {
		t.Errorf("Labels split-pane detail missing affected metric: %q", res.LabelDetailText)
	}
	if !res.ExpositionClosedAndCleared {
		t.Error("Successful paste did not close and clear the dialog")
	}
	if !res.ExpositionWarningClosedAndCleared {
		t.Error("Paste with dropped OOW samples did not close and clear the dialog")
	}
	if !res.ExpositionWarningBannerVisible {
		t.Error("Dropped OOW sample warning banner was not visible after closing the modal")
	}
	if !strings.Contains(res.ExpositionWarningBannerText, "2 out-of-window sample(s) dropped from history") {
		t.Errorf("Exposition warning banner missing dropped OOW sample count: %q", res.ExpositionWarningBannerText)
	}
	if !res.ExpositionWarningDismissed {
		t.Error("Dismissing the paste warning banner did not hide and clear it")
	}
}

func TestAppJSM12ReviewRegressions(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for M12 regression test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.style = {};
    this.classList = {
      add: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter(Boolean) : [];
        if (!parts.includes(c)) parts.push(c);
        this.className = parts.join(" ");
      },
      remove: (c) => {
        this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" ");
      }
    };
  }
  get textContent() {
    if (this.children.length === 0) return this._ownText;
    let out = this._ownText;
    for (const ch of this.children) out += typeof ch === "string" ? ch : ch.textContent;
    return out;
  }
  set textContent(v) { this.children = []; this._ownText = v == null ? "" : String(v); }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const e = payload || { target: this, preventDefault() {}, stopPropagation() { e._stopped = true; } };
    if (!e.preventDefault) e.preventDefault = () => {};
    if (!e.stopPropagation) e.stopPropagation = () => { e._stopped = true; };
    for (const fn of (this.listeners[ev] || [])) fn(e);
    return e;
  }
  focus() {}
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") {
        if (this.children.length === 0) this._ownText += n;
        else this.children.push(n);
      } else if (n) {
        if (this._ownText !== "") { this.children.push(this._ownText); this._ownText = ""; }
        this.children.push(n);
      }
    }
  }
  replaceChildren(...nodes) { this.children = []; this._ownText = ""; this.append(...nodes); }
  contains(t) { return this === t || this.children.some((ch) => ch && typeof ch.contains === "function" && ch.contains(t)); }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (!ch || typeof ch === "string") continue;
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "tr" && ch.tagName === "TR") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id.startsWith("tab-")) {
      node.className = "tab-btn";
      node.setAttribute("data-tab", id.replace("tab-", ""));
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}
const tabBtns = ["overview", "explore", "labels", "rules", "output"].map((t) => getOrCreate("tab-" + t));
const bodyEl = new FakeElement("body", "body");
bodyEl.setAttribute("data-page", "workbench");

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: bodyEl,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => (sel === ".tab-btn" ? tabBtns : []),
  addEventListener: () => {}
};

let rulesState = {
  schema_version: 1,
  rules: [
    {
      id: "rule-agg-1",
      kind: "drop_metric_label",
      enabled: false,
      metric: "app_http_requests_total",
      match_type: "exact",
      label: "request_id",
      aggregations: ["sum", "count"],
      comment: "Original comment"
    }
  ]
};
let rulesRev = 1;
let releaseExploreQuery = null;
let labelDetailFetches = 0;

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 2, overflow_estimated_series: 0, metric_count: 1, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: { rules_revision: rulesRev, before_series: 2, dropped_series: 0, collapsed_series: 0, after_series: 2, reduction_percent: 0, before_billable_series_equiv: 2, alloy_projected_dpm: null, alloy_billable_series_equiv: 2, am_projected_series: 2, am_projected_dpm: null, am_billable_series_equiv: 2, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: [] }
    });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    return jsonResp(200, { total: 1, page: 1, limit: 50, items: [{ metric_id: 1, name: "app_http_requests_total", type: "counter", help: "", unit: "", active_series: 2, percent_of_total: 100, estimated_dpm: null, after_series: 2, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }] });
  }
  if (path.startsWith("/api/v1/labels?")) {
    return jsonResp(200, { total: 1, page: 1, limit: 50, items: [{ label_id: 7, name: "request_id", distinct_values: 2, metric_count: 1 }] });
  }
  if (path.startsWith("/api/v1/labels/7?")) {
    labelDetailFetches++;
    return jsonResp(200, {
      label: { label_id: 7, name: "request_id", distinct_values: 2, metric_count: 1 },
      top_values: [{ value: "req-1", series_count: 1 }],
      metrics: ["app_http_requests_total"]
    });
  }
  if (path === "/api/v1/rules" && method === "GET") {
    return jsonResp(200, { ruleset: rulesState, revision: rulesRev }, { etag: '"' + rulesRev + '"' });
  }
  if (path === "/api/v1/rules" && method === "PUT") {
    const hdrs = (opts && opts.headers) || {};
    const ifMatch = hdrs["If-Match"] || hdrs["if-match"] || "";
    if (ifMatch !== '"' + rulesRev + '"') {
      return jsonResp(412, { error: { code: "precondition_failed", message: "rules revision does not match If-Match" } });
    }
    rulesState = JSON.parse(opts.body);
    rulesRev++;
    return jsonResp(200, { ruleset: rulesState, revision: rulesRev, prediction: { rules_revision: rulesRev, before_series: 2, dropped_series: 0, collapsed_series: 0, after_series: 2, reduction_percent: 0, before_billable_series_equiv: 2, alloy_projected_dpm: null, alloy_billable_series_equiv: 2, am_projected_series: 2, am_projected_dpm: null, am_billable_series_equiv: 2, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: [] } }, { etag: '"' + rulesRev + '"' });
  }
  if (path === "/api/v1/prom/api/v1/query_range" && method === "POST") {
    return await new Promise((resolve) => {
      releaseExploreQuery = () => resolve(jsonResp(200, {
        status: "success",
        data: { resultType: "matrix", result: [{ metric: { route: "/v1/a" }, values: [[1700000000, "1"], [1700000060, "2"]] }] }
      }));
    });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

let renderCalls = 0;
const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://127.0.0.1:8080", reload: () => {}, assign: () => {} },
  addEventListener: () => {},
  CardiscopeCharts: {
    formatPromMatrixToUPlot: () => ({ data: [[1700000000, 1700000060], [1, 2]], series: [{ label: "a", stats: { min: 1, avg: 1.5, max: 2, latest: 2 } }] }),
    renderTimeSeries: () => { renderCalls++; return { destroy() {}, resetZoom() {}, isolateSeries() {} }; },
    destroy: () => {},
    applyTheme: () => {}
  }
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, Date, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, isFinite, parseFloat
}));

function flush() { return new Promise((r) => setImmediate(r)); }

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // 1. In-flight Explore query resolving AFTER leaving Explore must NOT mount a leaked chart.
  getOrCreate("tab-explore").dispatch("click");
  getOrCreate("explore-query-input").value = "app_http_requests_total";
  getOrCreate("btn-explore-run").dispatch("click");
  await flush();
  getOrCreate("tab-overview").dispatch("click");
  if (!releaseExploreQuery) throw new Error("expected pending Explore query_range");
  releaseExploreQuery();
  for (let i = 0; i < 15; i++) await flush();
  const renderCallsAfterStaleExplore = renderCalls;

  // 2. Edit existing disabled drop_metric_label rule preserves enabled=false and aggregations.
  getOrCreate("tab-rules").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const editBtn = getOrCreate("rules-list").querySelectorAll("button").find((b) => b.textContent === "Edit");
  if (!editBtn) throw new Error("missing Edit button on rule");
  editBtn.dispatch("click");
  getOrCreate("rule-comment").value = "Updated comment";
  getOrCreate("add-rule-form").dispatch("submit");
  for (let i = 0; i < 15; i++) await flush();
  const editedRule = rulesState.rules[0];

  // 3. Labels singular grammar and stopPropagation on label link click.
  getOrCreate("tab-labels").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const labelMetaText = getOrCreate("label-detail-meta").textContent;
  const fetchesBeforeLinkClick = labelDetailFetches;
  const labelRow = getOrCreate("labels-tbody").querySelectorAll("tr")[0];
  const labelLink = labelRow.querySelectorAll("a")[0];
  const clickEv = labelLink.dispatch("click");
  if (!clickEv._stopped) {
    labelRow.dispatch("click", { target: labelLink });
  }
  for (let i = 0; i < 10; i++) await flush();
  const fetchesDeltaOnLinkClick = labelDetailFetches - fetchesBeforeLinkClick;

  process.stdout.write(JSON.stringify({
    renderCallsAfterStaleExplore,
    editedRule,
    labelMetaText,
    fetchesDeltaOnLinkClick
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("M12 review regression harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		RenderCallsAfterStaleExplore int        `json:"renderCallsAfterStaleExplore"`
		EditedRule                   rules.Rule `json:"editedRule"`
		LabelMetaText                string     `json:"labelMetaText"`
		FetchesDeltaOnLinkClick      int        `json:"fetchesDeltaOnLinkClick"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode M12 review regression output %q: %v", outBuf.String(), err)
	}

	if res.RenderCallsAfterStaleExplore != 0 {
		t.Errorf("stale Explore response mounted chart after leaving view: renderCalls=%d, want 0", res.RenderCallsAfterStaleExplore)
	}
	if res.EditedRule.Enabled {
		t.Error("editing disabled rule silently re-enabled it")
	}
	if got := strings.Join(res.EditedRule.Aggregations, ","); got != "sum,count" {
		t.Errorf("editing drop_metric_label dropped aggregations: got %q, want sum,count", got)
	}
	if res.EditedRule.Comment != "Updated comment" {
		t.Errorf("edited rule comment = %q, want Updated comment", res.EditedRule.Comment)
	}
	if !strings.Contains(res.LabelMetaText, "across 1 metric.") {
		t.Errorf("label detail grammar = %q, want singular 'across 1 metric.'", res.LabelMetaText)
	}
	if res.FetchesDeltaOnLinkClick != 1 {
		t.Errorf("label link click triggered %d fetches, want 1", res.FetchesDeltaOnLinkClick)
	}
}

func TestAppJSM12CodexP2Regressions(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for Codex P2 regression test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.style = {};
    this.classList = {
      add: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter(Boolean) : [];
        if (!parts.includes(c)) parts.push(c);
        this.className = parts.join(" ");
      },
      remove: (c) => {
        this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" ");
      }
    };
  }
  get textContent() {
    if (this.children.length === 0) return this._ownText;
    let out = this._ownText;
    for (const ch of this.children) out += typeof ch === "string" ? ch : ch.textContent;
    return out;
  }
  set textContent(v) { this.children = []; this._ownText = v == null ? "" : String(v); }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const e = payload || { target: this, preventDefault() {}, stopPropagation() {} };
    if (!e.preventDefault) e.preventDefault = () => {};
    if (!e.stopPropagation) e.stopPropagation = () => {};
    for (const fn of (this.listeners[ev] || [])) fn(e);
    return e;
  }
  focus() {}
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") {
        if (this.children.length === 0) this._ownText += n;
        else this.children.push(n);
      } else if (n) {
        if (this._ownText !== "") { this.children.push(this._ownText); this._ownText = ""; }
        this.children.push(n);
      }
    }
  }
  replaceChildren(...nodes) { this.children = []; this._ownText = ""; this.append(...nodes); }
  contains(t) { return this === t || this.children.some((ch) => ch && typeof ch.contains === "function" && ch.contains(t)); }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (!ch || typeof ch === "string") continue;
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "input" && ch.tagName === "INPUT") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        else if (sel === "tr" && ch.tagName === "TR") out.push(ch);
        else if (sel === "input[data-select-metric]" && ch.tagName === "INPUT" && ch.getAttribute("data-select-metric") !== null) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id.startsWith("tab-")) {
      node.className = "tab-btn";
      node.setAttribute("data-tab", id.replace("tab-", ""));
    }
    if (id.startsWith("metric-mode-")) {
      node.className = "metric-mode-btn";
      node.setAttribute("data-rule-mode", id.replace("metric-mode-", ""));
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}

const tabBtns = ["overview", "explore", "labels", "rules", "output"].map((t) => getOrCreate("tab-" + t));
const metricModeBtns = ["before", "after"].map((m) => getOrCreate("metric-mode-" + m));
const bodyEl = new FakeElement("body", "body");
bodyEl.setAttribute("data-page", "workbench");

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: bodyEl,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => {
    if (sel === ".tab-btn") return tabBtns;
    if (sel === ".metric-mode-btn") return metricModeBtns;
    return [];
  },
  addEventListener: () => {}
};

let rulesState = {
  schema_version: 1,
  rules: [
    {
      id: "00000000-0000-4000-8000-000000000001",
      kind: "keep_metrics",
      enabled: true,
      metrics: ["metric_alpha"],
      comment: "Existing allowlist"
    }
  ]
};
let rulesRev = 1;
let releaseStaleSeriesSuccess = null;
let releaseStaleSeriesError = null;
let seriesCallNum = 0;

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPred(rev) {
  return {
    rules_revision: rev, before_series: 3, dropped_series: 0, collapsed_series: 0, after_series: 3,
    reduction_percent: 0, before_billable_series_equiv: 3, alloy_projected_dpm: null,
    alloy_billable_series_equiv: 3, am_projected_series: 3, am_projected_dpm: null,
    am_billable_series_equiv: 3, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

const metricsList = [
  { metric_id: 1, name: "metric_alpha", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
  { metric_id: 2, name: "metric_beta", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
  { metric_id: 3, name: "metric_gamma", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
];

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/workspace/reset" && method === "POST") return jsonResp(200, { reset: true });
  if (path.endsWith("/summary")) {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 3, overflow_estimated_series: 0, metric_count: 3, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPred(rulesRev)
    });
  }
  if (path.includes("/metrics?")) {
    return jsonResp(200, { total: metricsList.length, page: 1, limit: 50, items: metricsList });
  }
  if (path.includes("/metrics/1?")) {
    return jsonResp(200, {
      metric: metricsList[0],
      labels: [{ label_id: 10, name: "env", distinct_values: 2, top_values: [{ value: "prod", series_count: 1 }, { value: "staging", series_count: 1 }] }]
    });
  }
  if (path.endsWith("/rules") && method === "GET") {
    return jsonResp(200, { ruleset: rulesState, revision: rulesRev });
  }
  if (path.endsWith("/rules") && method === "PUT") {
    rulesState = JSON.parse(opts.body);
    rulesRev++;
    return jsonResp(200, { ruleset: rulesState, revision: rulesRev, prediction: emptyPred(rulesRev) });
  }
  if (path.endsWith("/prom/api/v1/query_range") && method === "POST") {
    return jsonResp(200, { status: "success", data: { resultType: "matrix", result: [] } });
  }
  if (path.endsWith("/history/series") && method === "POST") {
    seriesCallNum++;
    const n = seriesCallNum;
    if (n === 1) {
      return await new Promise((resolve) => {
        releaseStaleSeriesSuccess = () => resolve(jsonResp(200, {
          total: 1, page: 1, limit: 50,
          items: [{ labels: { __name__: "metric_alpha", env: "stale-before" }, active_in_catalogue: true, rule_outcome: "kept", latest_value: 1, last_timestamp_ms: Date.now() }]
        }));
      });
    }
    if (n === 2) {
      return jsonResp(200, {
        total: 1, page: 1, limit: 50,
        items: [{ labels: { __name__: "metric_alpha", env: "after-winner" }, active_in_catalogue: true, rule_outcome: "kept", latest_value: 2, last_timestamp_ms: Date.now() }]
      });
    }
    if (n === 3) {
      return await new Promise((resolve) => {
        releaseStaleSeriesError = () => resolve(jsonResp(500, { error: { code: "internal", message: "stale boom" } }));
      });
    }
    return jsonResp(200, {
      total: 1, page: 1, limit: 50,
      items: [{ labels: { __name__: "metric_alpha", env: "filter-winner" }, active_in_catalogue: true, rule_outcome: "kept", latest_value: 3, last_timestamp_ms: Date.now() }]
    });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://127.0.0.1:8080", reload: () => {}, assign: () => {} },
  addEventListener: () => {},
  CardiscopeCharts: {
    formatPromMatrixToUPlot: () => ({ data: [[], []], series: [] }),
    renderTimeSeries: () => ({ destroy() {}, resetZoom() {}, isolateSeries() {} }),
    destroy: () => {},
    applyTheme: () => {}
  }
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, Date, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, isFinite, parseFloat
}));

function flush() { return new Promise((r) => setImmediate(r)); }

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // 1. Bulk Keep only selected when an enabled keep_metrics rule already exists must update it in place.
  const checks = getOrCreate("metrics-tbody").querySelectorAll("input[data-select-metric]");
  checks[1].checked = true;
  checks[1].dispatch("change");
  checks[2].checked = true;
  checks[2].dispatch("change");
  getOrCreate("btn-bulk-keep-only").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const rulesAfterBulkKeepOnly = JSON.parse(JSON.stringify(rulesState));

  // 2. Superseded POST /history/series responses (both success and error) must be ignored.
  const links = getOrCreate("metrics-tbody").querySelectorAll("a");
  links[0].dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  if (!releaseStaleSeriesSuccess) throw new Error("expected first history/series call to be pending");

  // Trigger newer rule_mode=after call (n=2, resolves immediately with after-winner).
  getOrCreate("metric-mode-after").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  // Release older call (n=1, stale-before) and verify it does NOT overwrite after-winner.
  releaseStaleSeriesSuccess();
  for (let i = 0; i < 10; i++) await flush();
  const seriesTextAfterStaleSuccess = getOrCreate("metric-series-tbody").textContent;

  // Now trigger filter call n=3 (pending error) followed by n=4 (fast filter-winner).
  getOrCreate("metric-series-matcher").value = 'env="a"';
  getOrCreate("metric-series-filter-form").dispatch("submit");
  await flush();
  if (!releaseStaleSeriesError) throw new Error("expected third history/series call to be pending");
  getOrCreate("metric-series-matcher").value = 'env="b"';
  getOrCreate("metric-series-filter-form").dispatch("submit");
  for (let i = 0; i < 10; i++) await flush();
  releaseStaleSeriesError();
  for (let i = 0; i < 10; i++) await flush();
  const seriesTextAfterStaleError = getOrCreate("metric-series-tbody").textContent;

  // Verify Metric Detail labels cell does NOT repeat "Most common values: " prefix.
  const labelsCellText = getOrCreate("metric-detail-labels").textContent;

  // 3. Resetting the workspace while on Metric Detail leaves Metric Detail cleanly.
  getOrCreate("btn-reset-workspace").dispatch("click");
  getOrCreate("btn-confirm-reset").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();

  process.stdout.write(JSON.stringify({
    rulesAfterBulkKeepOnly,
    seriesTextAfterStaleSuccess,
    seriesTextAfterStaleError,
    labelsCellText,
    viewMetricHiddenAfterReset: getOrCreate("view-metric").hidden,
    viewOverviewHiddenAfterReset: getOrCreate("view-overview").hidden,
    hashAfterReset: windowObj.location.hash,
    metricDetailTitleAfterSwitch: getOrCreate("metric-detail-title").textContent
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("Codex P2 regression harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		RulesAfterBulkKeepOnly       rules.RuleSet `json:"rulesAfterBulkKeepOnly"`
		SeriesTextAfterStaleSuccess  string        `json:"seriesTextAfterStaleSuccess"`
		SeriesTextAfterStaleError    string        `json:"seriesTextAfterStaleError"`
		LabelsCellText               string        `json:"labelsCellText"`
		ViewMetricHiddenAfterReset   bool          `json:"viewMetricHiddenAfterReset"`
		ViewOverviewHiddenAfterReset bool          `json:"viewOverviewHiddenAfterReset"`
		HashAfterReset               string        `json:"hashAfterReset"`
		MetricDetailTitleAfterSwitch string        `json:"metricDetailTitleAfterSwitch"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode Codex P2 regression output %q: %v", outBuf.String(), err)
	}

	if _, err := rules.Compile(res.RulesAfterBulkKeepOnly); err != nil {
		t.Errorf("ruleset after bulk Keep only selected failed rules.Compile: %v (rules=%+v)", err, res.RulesAfterBulkKeepOnly.Rules)
	}
	if len(res.RulesAfterBulkKeepOnly.Rules) != 1 {
		t.Errorf("expected 1 keep_metrics rule updated in place, got %d: %+v", len(res.RulesAfterBulkKeepOnly.Rules), res.RulesAfterBulkKeepOnly.Rules)
	} else {
		r0 := res.RulesAfterBulkKeepOnly.Rules[0]
		if r0.ID != "00000000-0000-4000-8000-000000000001" || r0.Comment != "Existing allowlist" || strings.Join(r0.Metrics, ",") != "metric_beta,metric_gamma" {
			t.Errorf("updated keep_metrics rule = %+v, want preserved ID/comment and metrics [metric_beta metric_gamma]", r0)
		}
	}

	if !strings.Contains(res.SeriesTextAfterStaleSuccess, "after-winner") || strings.Contains(res.SeriesTextAfterStaleSuccess, "stale-before") {
		t.Errorf("stale history/series success overwrote newer table: %q", res.SeriesTextAfterStaleSuccess)
	}
	if !strings.Contains(res.SeriesTextAfterStaleError, "filter-winner") || strings.Contains(res.SeriesTextAfterStaleError, "stale boom") {
		t.Errorf("stale history/series error overwrote newer table: %q", res.SeriesTextAfterStaleError)
	}

	if strings.Contains(res.LabelsCellText, "Most common values:") {
		t.Errorf("Metric Detail labels row should not repeat 'Most common values:' prefix: %q", res.LabelsCellText)
	}

	if !res.ViewMetricHiddenAfterReset || res.ViewOverviewHiddenAfterReset {
		t.Errorf("resetting the workspace while on Metric Detail did not return to Overview: viewMetricHidden=%v viewOverviewHidden=%v", res.ViewMetricHiddenAfterReset, res.ViewOverviewHiddenAfterReset)
	}
	if res.HashAfterReset != "#overview" {
		t.Errorf("hash after reset from Metric Detail = %q, want #overview", res.HashAfterReset)
	}
	if res.MetricDetailTitleAfterSwitch != "" {
		t.Errorf("metric-detail-title not cleared on workspace reset: %q", res.MetricDetailTitleAfterSwitch)
	}
}

func TestAppJSM12CodexP2Round2Regressions(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for Codex P2 round 2 regression test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.style = {};
    this.classList = {
      add: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter(Boolean) : [];
        if (!parts.includes(c)) parts.push(c);
        this.className = parts.join(" ");
      },
      remove: (c) => {
        this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" ");
      }
    };
  }
  get textContent() {
    if (this.children.length === 0) return this._ownText;
    let out = this._ownText;
    for (const ch of this.children) out += typeof ch === "string" ? ch : ch.textContent;
    return out;
  }
  set textContent(v) { this.children = []; this._ownText = v == null ? "" : String(v); }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const e = payload || { target: this, preventDefault() {}, stopPropagation() {} };
    if (!e.preventDefault) e.preventDefault = () => {};
    if (!e.stopPropagation) e.stopPropagation = () => {};
    for (const fn of (this.listeners[ev] || [])) fn(e);
    return e;
  }
  focus() {}
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") {
        if (this.children.length === 0) this._ownText += n;
        else this.children.push(n);
      } else if (n) {
        if (this._ownText !== "") { this.children.push(this._ownText); this._ownText = ""; }
        this.children.push(n);
      }
    }
  }
  replaceChildren(...nodes) { this.children = []; this._ownText = ""; this.append(...nodes); }
  contains(t) { return this === t || this.children.some((ch) => ch && typeof ch.contains === "function" && ch.contains(t)); }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (!ch || typeof ch === "string") continue;
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        else if (sel === "option" && ch.tagName === "OPTION") out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id.startsWith("tab-")) {
      node.className = "tab-btn";
      node.setAttribute("data-tab", id.replace("tab-", ""));
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}
const tabBtns = ["overview", "explore", "labels", "rules", "output"].map((t) => getOrCreate("tab-" + t));
const bodyEl = new FakeElement("body", "body");
bodyEl.setAttribute("data-page", "workbench");

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: bodyEl,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => (sel === ".tab-btn" ? tabBtns : []),
  addEventListener: () => {}
};

let rulesState = {
  schema_version: 1,
  rules: [
    {
      id: "00000000-0000-4000-8000-0000000000a1",
      kind: "replace",
      enabled: true,
      source_labels: ["env", "region"],
      separator: "",
      regex: "(.*)",
      target_label: "cleared_label",
      replacement: "",
      comment: "Original empty replace"
    }
  ]
};
let rulesRev = 1;
let savedRulesRaw = "";
let dryRunRulesRaw = "";
const queryRangeLog = [];

const metricsList = [
  { metric_id: 1, name: "http_native_duration_seconds", type: "histogram", help: "", unit: "seconds", active_series: 4, percent_of_total: 25, estimated_dpm: null, after_series: 4, rule_outcome: "kept", affecting_rules: [], has_native_histogram: true, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
  { metric_id: 2, name: "http_classic_duration_seconds_bucket", type: "histogram", help: "", unit: "seconds", active_series: 24, percent_of_total: 25, estimated_dpm: null, after_series: 24, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
  { metric_id: 3, name: "http_classic_duration_seconds_sum", type: "histogram", help: "", unit: "seconds", active_series: 4, percent_of_total: 25, estimated_dpm: null, after_series: 4, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
  { metric_id: 4, name: "http_classic_duration_seconds_count", type: "histogram", help: "", unit: "seconds", active_series: 4, percent_of_total: 25, estimated_dpm: null, after_series: 4, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
];

const metricLabels = {
  1: [{ label_id: 1, name: "route", distinct_values: 2, top_values: [{ value: "/a", series_count: 2 }, { value: "/b", series_count: 2 }] }],
  2: [
    { label_id: 2, name: "le", distinct_values: 6, top_values: [{ value: "0.1", series_count: 4 }] },
    { label_id: 3, name: "route", distinct_values: 2, top_values: [{ value: "/a", series_count: 12 }, { value: "/b", series_count: 12 }] }
  ],
  3: [{ label_id: 4, name: "route", distinct_values: 2, top_values: [{ value: "/a", series_count: 2 }] }],
  4: []
};

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPred(rev) {
  return {
    rules_revision: rev, before_series: 36, dropped_series: 0, collapsed_series: 0, after_series: 36,
    reduction_percent: 0, before_billable_series_equiv: 36, alloy_projected_dpm: null,
    alloy_billable_series_equiv: 36, am_projected_series: 36, am_projected_dpm: null,
    am_billable_series_equiv: 36, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path.endsWith("/summary")) {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 36, overflow_estimated_series: 0, metric_count: 4, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPred(rulesRev)
    });
  }
  if (path.includes("/metrics?")) return jsonResp(200, { total: 4, page: 1, limit: 50, items: metricsList });
  const mMatch = path.match(/\/metrics\/(\d+)\?/);
  if (mMatch) {
    const id = Number(mMatch[1]);
    return jsonResp(200, { metric: metricsList[id - 1], labels: metricLabels[id] });
  }
  if (path.endsWith("/rules") && method === "GET") return jsonResp(200, { ruleset: rulesState, revision: rulesRev });
  if (path.endsWith("/rules/validate") && method === "POST") {
    dryRunRulesRaw = String(opts.body || "");
    return jsonResp(200, { valid: true, prediction: emptyPred(rulesRev) });
  }
  if (path.endsWith("/rules") && method === "PUT") {
    savedRulesRaw = String(opts.body || "");
    rulesState = JSON.parse(savedRulesRaw);
    rulesRev++;
    return jsonResp(200, { ruleset: rulesState, revision: rulesRev, prediction: emptyPred(rulesRev) });
  }
  if (path.endsWith("/prom/api/v1/query_range") && method === "POST") {
    const params = new URLSearchParams(String(opts.body || ""));
    queryRangeLog.push(params.get("query") || "");
    return jsonResp(200, { status: "success", data: { resultType: "matrix", result: [] } });
  }
  if (path.endsWith("/history/series") && method === "POST") {
    return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://127.0.0.1:8080", reload: () => {}, assign: () => {} },
  addEventListener: () => {},
  CardiscopeCharts: {
    formatPromMatrixToUPlot: () => ({ data: [[], []], series: [] }),
    renderTimeSeries: () => ({ destroy() {}, resetZoom() {}, isolateSeries() {} }),
    destroy: () => {},
    applyTheme: () => {}
  }
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, Date, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, isFinite, parseFloat
}));

function flush() { return new Promise((r) => setImmediate(r)); }

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // 1. Edit only the comment on a replace rule with explicit separator:"" and replacement:"".
  getOrCreate("tab-rules").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const editBtn = getOrCreate("rules-list").querySelectorAll("button").find((b) => b.textContent === "Edit");
  if (!editBtn) throw new Error("missing Edit button for replace rule");
  editBtn.dispatch("click");
  getOrCreate("rule-comment").value = "Edited comment only";
  getOrCreate("btn-validate-rule").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  getOrCreate("add-rule-form").dispatch("submit");
  for (let i = 0; i < 15; i++) await flush();

  // 2. Open Metric Detail for native histogram, classic _bucket, classic _sum, and classic _count.
  getOrCreate("tab-overview").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const captured = {};
  for (let idx = 0; idx < 4; idx++) {
    const links = getOrCreate("metrics-tbody").querySelectorAll("a");
    queryRangeLog.length = 0;
    links[idx].dispatch("click");
    for (let i = 0; i < 15; i++) await flush();
    captured[metricsList[idx].name] = {
      queries: queryRangeLog.slice(),
      title: getOrCreate("metric-chart-title").textContent
    };
    getOrCreate("btn-metric-back").dispatch("click");
    for (let i = 0; i < 10; i++) await flush();
  }

  // Also check Explore examples for classic histogram components.
  getOrCreate("tab-explore").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  const exploreExamples = getOrCreate("explore-examples").querySelectorAll("option").map((o) => ({ label: o.textContent, value: o.value }));

  process.stdout.write(JSON.stringify({
    dryRunRulesRaw,
    savedRulesRaw,
    captured,
    exploreExamples
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("Codex P2 round 2 regression harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		DryRunRulesRaw string `json:"dryRunRulesRaw"`
		SavedRulesRaw  string `json:"savedRulesRaw"`
		Captured       map[string]struct {
			Queries []string `json:"queries"`
			Title   string   `json:"title"`
		} `json:"captured"`
		ExploreExamples []struct {
			Label string `json:"label"`
			Value string `json:"value"`
		} `json:"exploreExamples"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode Codex P2 round 2 output %q: %v", outBuf.String(), err)
	}

	// Check 1: explicit empty separator and replacement preserved in both dry-run and saved payloads.
	for _, rawCase := range []struct {
		name string
		raw  string
	}{
		{"dry_run", res.DryRunRulesRaw},
		{"saved", res.SavedRulesRaw},
	} {
		var rs rules.RuleSet
		if err := json.Unmarshal([]byte(rawCase.raw), &rs); err != nil {
			t.Fatalf("%s decode ruleset: %v", rawCase.name, err)
		}
		if _, err := rules.Compile(rs); err != nil {
			t.Errorf("%s rules.Compile failed: %v", rawCase.name, err)
		}
		if len(rs.Rules) != 1 {
			t.Fatalf("%s expected 1 rule, got %d", rawCase.name, len(rs.Rules))
		}
		r0 := rs.Rules[0]
		if r0.Separator == nil || *r0.Separator != "" {
			t.Errorf("%s replace rule lost explicit empty separator: got %v, want pointer to empty string", rawCase.name, r0.Separator)
		}
		if r0.Replacement == nil || *r0.Replacement != "" {
			t.Errorf("%s replace rule lost explicit empty replacement: got %v, want pointer to empty string", rawCase.name, r0.Replacement)
		}
	}

	// Check 2: distinct valid PromQL queries for native histogram vs classic _bucket, _sum, _count.
	nativeQ := res.Captured["http_native_duration_seconds"]
	if len(nativeQ.Queries) < 1 || nativeQ.Queries[0] != "histogram_quantile(0.95, sum by (route) (rate(http_native_duration_seconds[5m])))" {
		t.Errorf("native histogram primary query = %v, want histogram_quantile with sum by (route)", nativeQ.Queries)
	}

	bucketQ := res.Captured["http_classic_duration_seconds_bucket"]
	if len(bucketQ.Queries) < 2 ||
		bucketQ.Queries[0] != "histogram_quantile(0.95, sum by (le, route) (rate(http_classic_duration_seconds_bucket[5m])))" ||
		bucketQ.Queries[1] != "histogram_quantile(0.95, sum by (le, route) (http_classic_duration_seconds_bucket))" {
		t.Errorf("classic _bucket queries = %v, want sum by (le, route) in primary and fallback", bucketQ.Queries)
	}

	sumQ := res.Captured["http_classic_duration_seconds_sum"]
	if len(sumQ.Queries) < 2 ||
		sumQ.Queries[0] != "sum by (route) (rate(http_classic_duration_seconds_sum[5m]))" ||
		sumQ.Queries[1] != "sum by (route) (http_classic_duration_seconds_sum)" ||
		sumQ.Title != "Rate over time" {
		t.Errorf("classic _sum queries/title = %+v, want counter rate query and 'Rate over time'", sumQ)
	}

	countQ := res.Captured["http_classic_duration_seconds_count"]
	if len(countQ.Queries) < 2 ||
		countQ.Queries[0] != "rate(http_classic_duration_seconds_count[5m])" ||
		countQ.Queries[1] != "http_classic_duration_seconds_count" ||
		countQ.Title != "Rate over time" {
		t.Errorf("classic _count queries/title = %+v, want ungrouped counter rate/raw query and 'Rate over time'", countQ)
	}

	// Verify Explore examples also keep le on classic _bucket and use rate() on classic _sum/_count.
	exByLabel := map[string]string{}
	for _, ex := range res.ExploreExamples {
		exByLabel[ex.Label] = ex.Value
	}
	if got := exByLabel["p95 http_classic_duration_seconds_bucket"]; got != "histogram_quantile(0.95, sum by (le) (rate(http_classic_duration_seconds_bucket[5m])))" {
		t.Errorf("Explore example for classic _bucket = %q, want sum by (le)", got)
	}
	if got := exByLabel["rate http_classic_duration_seconds_sum"]; got != "rate(http_classic_duration_seconds_sum[5m])" {
		t.Errorf("Explore example for classic _sum = %q, want rate(...[5m])", got)
	}
	if got := exByLabel["rate http_classic_duration_seconds_count"]; got != "rate(http_classic_duration_seconds_count[5m])" {
		t.Errorf("Explore example for classic _count = %q, want rate(...[5m])", got)
	}
}

func TestAppJSM12DecisionD5Regressions(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for Decision D5 regression test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.style = {};
    this.classList = {
      add: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter(Boolean) : [];
        if (!parts.includes(c)) parts.push(c);
        this.className = parts.join(" ");
      },
      remove: (c) => {
        this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" ");
      }
    };
  }
  get textContent() {
    if (this.children.length === 0) return this._ownText;
    let out = this._ownText;
    for (const ch of this.children) out += typeof ch === "string" ? ch : ch.textContent;
    return out;
  }
  set textContent(v) { this.children = []; this._ownText = v == null ? "" : String(v); }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const e = payload || { target: this, preventDefault() {}, stopPropagation() {} };
    if (!e.preventDefault) e.preventDefault = () => {};
    if (!e.stopPropagation) e.stopPropagation = () => {};
    for (const fn of (this.listeners[ev] || [])) fn(e);
    return e;
  }
  focus() {}
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") {
        if (this.children.length === 0) this._ownText += n;
        else this.children.push(n);
      } else if (n) {
        if (this._ownText !== "") { this.children.push(this._ownText); this._ownText = ""; }
        this.children.push(n);
      }
    }
  }
  replaceChildren(...nodes) { this.children = []; this._ownText = ""; this.append(...nodes); }
  contains(t) { return this === t || this.children.some((ch) => ch && typeof ch.contains === "function" && ch.contains(t)); }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (!ch || typeof ch === "string") continue;
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        else if (sel === "tr" && ch.tagName === "TR") out.push(ch);
        else if (sel === "input[data-keep-label]" && ch.tagName === "INPUT" && ch.getAttribute("data-keep-label") !== null) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id.startsWith("tab-")) {
      node.className = "tab-btn";
      node.setAttribute("data-tab", id.replace("tab-", ""));
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}
const tabBtns = ["overview", "explore", "labels", "rules", "output"].map((t) => getOrCreate("tab-" + t));
const bodyEl = new FakeElement("body", "body");
bodyEl.setAttribute("data-page", "workbench");

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: bodyEl,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => (sel === ".tab-btn" ? tabBtns : []),
  addEventListener: () => {}
};

let rulesState = { schema_version: 1, rules: [] };
let rulesRev = 0;
let dryRunRules = null;
let savedRules = null;
let exploreQueryRangeFetches = 0;

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPred(rev) {
  return {
    rules_revision: rev, before_series: 6, dropped_series: 0, collapsed_series: 0, after_series: 6,
    reduction_percent: 0, before_billable_series_equiv: 6, alloy_projected_dpm: null,
    alloy_billable_series_equiv: 6, am_projected_series: 6, am_projected_dpm: null,
    am_billable_series_equiv: 6, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

const metricObj = {
  metric_id: 1, name: "app_http_requests_total", type: "counter", help: "", unit: "",
  active_series: 6, percent_of_total: 100, estimated_dpm: null, after_series: 6,
  rule_outcome: "kept", affecting_rules: [], has_native_histogram: false,
  out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0
};

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path.endsWith("/summary")) {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 6, overflow_estimated_series: 0, metric_count: 1, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPred(rulesRev)
    });
  }
  if (path.includes("/metrics?")) return jsonResp(200, { total: 1, page: 1, limit: 50, items: [metricObj] });
  if (path.includes("/metrics/1?")) {
    return jsonResp(200, {
      metric: metricObj,
      labels: [
        { label_id: 1, name: "request_id", distinct_values: 6, top_values: [{ value: "req-1", series_count: 1 }, { value: "req-2", series_count: 1 }] },
        { label_id: 2, name: "route", distinct_values: 2, top_values: [{ value: "/v1/orders", series_count: 3 }, { value: "/v1/checkout", series_count: 3 }] }
      ]
    });
  }
  if (path.endsWith("/rules") && method === "GET") return jsonResp(200, { ruleset: rulesState, revision: rulesRev });
  if (path.endsWith("/rules/validate") && method === "POST") {
    dryRunRules = JSON.parse(opts.body);
    return jsonResp(200, { valid: true, prediction: emptyPred(rulesRev) });
  }
  if (path.endsWith("/rules") && method === "PUT") {
    savedRules = JSON.parse(opts.body);
    rulesState = savedRules;
    rulesRev++;
    return jsonResp(200, { ruleset: rulesState, revision: rulesRev, prediction: emptyPred(rulesRev) });
  }
  if (path.endsWith("/prom/api/v1/query_range") && method === "POST") {
    const body = String(opts.body || "");
    if (body.includes("explore_test_metric")) exploreQueryRangeFetches++;
    return jsonResp(200, {
      status: "success",
      data: {
        resultType: "matrix",
        result: [
          { metric: { route: "/v1/orders" }, values: [[1700000000, "1"], [1700000060, "2"]] },
          { metric: { route: "/v1/checkout" }, values: [[1700000000, "3"], [1700000060, "4"]] }
        ]
      }
    });
  }
  if (path.endsWith("/prom/api/v1/query_exemplars") && method === "POST") {
    return jsonResp(200, { status: "success", data: [] });
  }
  if (path.endsWith("/history/series") && method === "POST") {
    return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const exploreHandles = [];
const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://127.0.0.1:8080", reload: () => {}, assign: () => {} },
  addEventListener: () => {},
  CardiscopeCharts: {
    formatPromMatrixToUPlot: (res) => ({
      data: [[1700000000, 1700000060], [1, 2], [3, 4]],
      series: res.map((r, i) => ({
        index: i,
        label: '{route="' + r.metric.route + '"}',
        swatchClass: "series-swatch-" + i,
        dashGlyph: "━",
        stats: { min: 1, avg: 2, max: 3, latest: 2 }
      }))
    }),
    renderTimeSeries: (container, _fmt, opts) => {
      const h = {
        id: exploreHandles.length + 1,
        containerId: container.id,
        destroyed: false,
        isolatedCalls: [],
        initialBounds: opts && opts.initialBounds ? opts.initialBounds : null,
        isolateSeries(idx) { this.isolatedCalls.push(idx); return idx; },
        resetZoom() {},
        destroy() { this.destroyed = true; }
      };
      if (container.id === "explore-chart-container") exploreHandles.push(h);
      return h;
    },
    destroy: (h) => { if (h && typeof h.destroy === "function") h.destroy(); },
    applyTheme: () => {}
  }
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, Date, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, isFinite, parseFloat
}));

function flush() { return new Promise((r) => setImmediate(r)); }

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // 1. Metric Detail: untick request_id -> Show values -> Hide values -> Dry run & Keep only ticked labels.
  getOrCreate("metrics-tbody").querySelectorAll("a")[0].dispatch("click");
  for (let i = 0; i < 15; i++) await flush();

  let labelChecks = getOrCreate("metric-detail-labels").querySelectorAll("input[data-keep-label]");
  const reqCb = labelChecks.find((c) => c.getAttribute("data-keep-label") === "request_id");
  reqCb.checked = false;
  reqCb.dispatch("change");

  const showBtn = getOrCreate("metric-detail-labels").querySelectorAll("button").find((b) => b.textContent === "Show values");
  if (!showBtn) throw new Error("missing Show values button");
  showBtn.dispatch("click");
  await flush();

  labelChecks = getOrCreate("metric-detail-labels").querySelectorAll("input[data-keep-label]");
  const reqCheckedAfterShow = labelChecks.find((c) => c.getAttribute("data-keep-label") === "request_id").checked;
  const routeCheckedAfterShow = labelChecks.find((c) => c.getAttribute("data-keep-label") === "route").checked;

  const hideBtn = getOrCreate("metric-detail-labels").querySelectorAll("button").find((b) => b.textContent === "Hide values");
  if (!hideBtn) throw new Error("missing Hide values button");
  hideBtn.dispatch("click");
  await flush();

  labelChecks = getOrCreate("metric-detail-labels").querySelectorAll("input[data-keep-label]");
  const reqCheckedAfterHide = labelChecks.find((c) => c.getAttribute("data-keep-label") === "request_id").checked;

  getOrCreate("btn-metric-labels-dryrun").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  getOrCreate("btn-keep-selected-labels").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();

  // 2. Explore: run query with auto-refresh OFF -> switch to Overview -> switch back to Explore -> isolate stats row.
  getOrCreate("tab-explore").dispatch("click");
  getOrCreate("explore-autorefresh").checked = false;
  getOrCreate("explore-query-input").value = "rate(explore_test_metric[5m])";
  getOrCreate("btn-explore-run").dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const fetchesBeforeTabRoundTrip = exploreQueryRangeFetches;

  getOrCreate("tab-overview").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  const firstHandleDestroyed = exploreHandles[0] ? exploreHandles[0].destroyed : false;

  getOrCreate("tab-explore").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  const fetchesAfterTabRoundTrip = exploreQueryRangeFetches;

  const statsRows = getOrCreate("explore-stats-tbody").querySelectorAll("tr");
  if (statsRows[0]) statsRows[0].dispatch("click");

  process.stdout.write(JSON.stringify({
    reqCheckedAfterShow,
    routeCheckedAfterShow,
    reqCheckedAfterHide,
    dryRunLabels: dryRunRules ? dryRunRules.rules.map((r) => r.label) : [],
    savedLabels: savedRules ? savedRules.rules.map((r) => r.label) : [],
    exploreHandleCount: exploreHandles.length,
    firstHandleDestroyed,
    secondHandleDestroyed: exploreHandles[1] ? exploreHandles[1].destroyed : true,
    firstHandleIsolations: exploreHandles[0] ? exploreHandles[0].isolatedCalls : [],
    secondHandleIsolations: exploreHandles[1] ? exploreHandles[1].isolatedCalls : [],
    fetchesBeforeTabRoundTrip,
    fetchesAfterTabRoundTrip
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("Decision D5 regression harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		ReqCheckedAfterShow       bool     `json:"reqCheckedAfterShow"`
		RouteCheckedAfterShow     bool     `json:"routeCheckedAfterShow"`
		ReqCheckedAfterHide       bool     `json:"reqCheckedAfterHide"`
		DryRunLabels              []string `json:"dryRunLabels"`
		SavedLabels               []string `json:"savedLabels"`
		ExploreHandleCount        int      `json:"exploreHandleCount"`
		FirstHandleDestroyed      bool     `json:"firstHandleDestroyed"`
		SecondHandleDestroyed     bool     `json:"secondHandleDestroyed"`
		FirstHandleIsolations     []int    `json:"firstHandleIsolations"`
		SecondHandleIsolations    []int    `json:"secondHandleIsolations"`
		FetchesBeforeTabRoundTrip int      `json:"fetchesBeforeTabRoundTrip"`
		FetchesAfterTabRoundTrip  int      `json:"fetchesAfterTabRoundTrip"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode Decision D5 output %q: %v", outBuf.String(), err)
	}

	if res.ReqCheckedAfterShow || !res.RouteCheckedAfterShow || res.ReqCheckedAfterHide {
		t.Errorf("label checkbox state lost across Show/Hide values: reqAfterShow=%v routeAfterShow=%v reqAfterHide=%v",
			res.ReqCheckedAfterShow, res.RouteCheckedAfterShow, res.ReqCheckedAfterHide)
	}
	if strings.Join(res.DryRunLabels, ",") != "request_id" {
		t.Errorf("dryRunLabels = %v, want [request_id]", res.DryRunLabels)
	}
	if strings.Join(res.SavedLabels, ",") != "request_id" {
		t.Errorf("savedLabels = %v, want [request_id]", res.SavedLabels)
	}
	if !res.FirstHandleDestroyed {
		t.Error("expected first Explore handle to be destroyed when leaving Explore tab")
	}
	if res.ExploreHandleCount != 2 || res.SecondHandleDestroyed {
		t.Errorf("expected fresh Explore chart handle restored on return: count=%d secondDestroyed=%v", res.ExploreHandleCount, res.SecondHandleDestroyed)
	}
	if len(res.SecondHandleIsolations) != 1 || res.SecondHandleIsolations[0] != 0 || len(res.FirstHandleIsolations) != 0 {
		t.Errorf("stats row isolation did not bind to restored Explore handle: first=%v second=%v", res.FirstHandleIsolations, res.SecondHandleIsolations)
	}
	if res.FetchesAfterTabRoundTrip != res.FetchesBeforeTabRoundTrip {
		t.Errorf("restoring cached Explore chart triggered extra query_range fetch: before=%d after=%d", res.FetchesBeforeTabRoundTrip, res.FetchesAfterTabRoundTrip)
	}
}

func TestAppJSM12DecisionD7OpenMetricDetail(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for Decision D7 test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.style = {};
    this.classList = {
      add: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter(Boolean) : [];
        if (!parts.includes(c)) parts.push(c);
        this.className = parts.join(" ");
      },
      remove: (c) => {
        this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" ");
      }
    };
  }
  get textContent() {
    if (this.children.length === 0) return this._ownText;
    let out = this._ownText;
    for (const ch of this.children) out += typeof ch === "string" ? ch : ch.textContent;
    return out;
  }
  set textContent(v) { this.children = []; this._ownText = v == null ? "" : String(v); }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const e = payload || { target: this, preventDefault() {}, stopPropagation() {} };
    if (!e.preventDefault) e.preventDefault = () => {};
    if (!e.stopPropagation) e.stopPropagation = () => {};
    for (const fn of (this.listeners[ev] || [])) fn(e);
    return e;
  }
  focus() {}
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") {
        if (this.children.length === 0) this._ownText += n;
        else this.children.push(n);
      } else if (n) {
        if (this._ownText !== "") { this.children.push(this._ownText); this._ownText = ""; }
        this.children.push(n);
      }
    }
  }
  replaceChildren(...nodes) { this.children = []; this._ownText = ""; this.append(...nodes); }
  contains(t) { return this === t || this.children.some((ch) => ch && typeof ch.contains === "function" && ch.contains(t)); }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (!ch || typeof ch === "string") continue;
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        else if (sel === "input[data-keep-label]" && ch.tagName === "INPUT" && ch.getAttribute("data-keep-label") !== null) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id.startsWith("tab-")) {
      node.className = "tab-btn";
      node.setAttribute("data-tab", id.replace("tab-", ""));
    }
    if (id.startsWith("metric-mode-")) {
      node.className = "metric-mode-btn";
      node.setAttribute("data-rule-mode", id.replace("metric-mode-", ""));
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}
const tabBtns = ["overview", "explore", "labels", "rules", "output"].map((t) => getOrCreate("tab-" + t));
const metricModeBtns = ["before", "after"].map((m) => getOrCreate("metric-mode-" + m));
const bodyEl = new FakeElement("body", "body");
bodyEl.setAttribute("data-page", "workbench");

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: bodyEl,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => {
    if (sel === ".tab-btn") return tabBtns;
    if (sel === ".metric-mode-btn") return metricModeBtns;
    return [];
  },
  addEventListener: () => {}
};

let rulesPutCount = 0;
let rulesValidateCount = 0;
let metricAActiveSeries = 10;
let deferNextMetricA = false;
let releaseMetricA = null;
let releaseMetricB = null;

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPred(rev) {
  return {
    rules_revision: rev, before_series: 15, dropped_series: 0, collapsed_series: 0, after_series: 15,
    reduction_percent: 0, before_billable_series_equiv: 15, alloy_projected_dpm: null,
    alloy_billable_series_equiv: 15, am_projected_series: 15, am_projected_dpm: null,
    am_billable_series_equiv: 15, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

const metricsItems = [
  { metric_id: 1, name: "metric_alpha", type: "counter", help: "Alpha metric", unit: "", active_series: 10, percent_of_total: 66.7, estimated_dpm: null, after_series: 10, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
  { metric_id: 2, name: "metric_beta", type: "counter", help: "Beta metric", unit: "", active_series: 5, percent_of_total: 33.3, estimated_dpm: null, after_series: 5, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
];

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path.endsWith("/summary")) {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 15, overflow_estimated_series: 0, metric_count: 2, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPred(0)
    });
  }
  if (path.includes("/metrics?")) return jsonResp(200, { total: 2, page: 1, limit: 50, items: metricsItems });
  if (path.includes("/metrics/1?")) {
    const buildA = () => jsonResp(200, {
      metric: Object.assign({}, metricsItems[0], { active_series: metricAActiveSeries, after_series: metricAActiveSeries }),
      labels: [{ label_id: 10, name: "alpha_lbl", distinct_values: 2, top_values: [{ value: "v1", series_count: 5 }, { value: "v2", series_count: 5 }] }]
    });
    if (deferNextMetricA) {
      deferNextMetricA = false;
      return await new Promise((resolve) => { releaseMetricA = () => resolve(buildA()); });
    }
    return buildA();
  }
  if (path.includes("/metrics/2?")) {
    return await new Promise((resolve) => {
      releaseMetricB = () => resolve(jsonResp(404, { error: { code: "not_found", message: "metric not found" } }));
    });
  }
  if (path.endsWith("/rules") && method === "GET") return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 0 });
  if (path.endsWith("/rules") && method === "PUT") {
    rulesPutCount++;
    return jsonResp(200, { ruleset: JSON.parse(opts.body), revision: rulesPutCount, prediction: emptyPred(rulesPutCount) });
  }
  if (path.endsWith("/rules/validate") && method === "POST") {
    rulesValidateCount++;
    return jsonResp(200, { valid: true, prediction: emptyPred(0) });
  }
  if (path.endsWith("/prom/api/v1/query_range") && method === "POST") {
    return jsonResp(200, { status: "success", data: { resultType: "matrix", result: [] } });
  }
  if (path.endsWith("/history/series") && method === "POST") {
    return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const winListeners = Object.create(null);
const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://127.0.0.1:8080", reload: () => {}, assign: () => {} },
  addEventListener: (ev, fn) => {
    if (!winListeners[ev]) winListeners[ev] = [];
    winListeners[ev].push(fn);
  },
  CardiscopeCharts: {
    formatPromMatrixToUPlot: () => ({ data: [[], []], series: [] }),
    renderTimeSeries: () => ({ destroy() {}, resetZoom() {}, isolateSeries() {} }),
    destroy: () => {},
    applyTheme: () => {}
  }
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, Date, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, isFinite, parseFloat
}));

function flush() { return new Promise((r) => setImmediate(r)); }
function snapshotBtns() {
  return {
    toggleDrop: getOrCreate("btn-metric-toggle-drop").disabled,
    dropTopLabel: getOrCreate("btn-metric-drop-top-label").disabled,
    keepLabels: getOrCreate("btn-keep-selected-labels").disabled,
    dryrunLabels: getOrCreate("btn-metric-labels-dryrun").disabled,
    explore: getOrCreate("btn-metric-explore").disabled
  };
}
function clickAllActionBtns() {
  getOrCreate("btn-metric-toggle-drop").dispatch("click");
  getOrCreate("btn-metric-drop-top-label").dispatch("click");
  getOrCreate("btn-keep-selected-labels").dispatch("click");
  getOrCreate("btn-metric-labels-dryrun").dispatch("click");
}

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // 1. Open metric A (succeeds).
  getOrCreate("metrics-tbody").querySelectorAll("a")[0].dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const afterOpenA = {
    title: getOrCreate("metric-detail-title").textContent,
    labelsText: getOrCreate("metric-detail-labels").textContent,
    btns: snapshotBtns()
  };

  // 2. Return to overview, then start opening metric B (deferred fetch).
  getOrCreate("tab-overview").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  getOrCreate("metrics-tbody").querySelectorAll("a")[1].dispatch("click");
  await flush();
  if (!releaseMetricB) throw new Error("expected metric B fetch to be pending");

  const whileBInFlight = {
    title: getOrCreate("metric-detail-title").textContent,
    statActive: getOrCreate("md-stat-active").textContent,
    labelsText: getOrCreate("metric-detail-labels").textContent,
    btns: snapshotBtns()
  };
  clickAllActionBtns();
  for (let i = 0; i < 10; i++) await flush();
  const mutationsWhileBInFlight = { puts: rulesPutCount, validates: rulesValidateCount };

  // 3. Reject B with 404.
  releaseMetricB();
  for (let i = 0; i < 15; i++) await flush();
  const afterBFailed = {
    title: getOrCreate("metric-detail-title").textContent,
    crumb: getOrCreate("metric-detail-crumb").textContent,
    statActive: getOrCreate("md-stat-active").textContent,
    labelsText: getOrCreate("metric-detail-labels").textContent,
    btns: snapshotBtns()
  };
  clickAllActionBtns();
  for (let i = 0; i < 10; i++) await flush();
  const mutationsAfterBFailed = { puts: rulesPutCount, validates: rulesValidateCount };

  // 4. Open metric A again -> succeeds, then trigger same-metric refresh with deferred fetch.
  getOrCreate("tab-overview").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  getOrCreate("metrics-tbody").querySelectorAll("a")[0].dispatch("click");
  for (let i = 0; i < 15; i++) await flush();
  const afterReopenA = {
    title: getOrCreate("metric-detail-title").textContent,
    statActive: getOrCreate("md-stat-active").textContent,
    btns: snapshotBtns()
  };

  metricAActiveSeries = 25;
  deferNextMetricA = true;
  windowObj.location.hash = "#metric/1";
  for (const fn of (winListeners["hashchange"] || [])) fn();
  await flush();
  if (!releaseMetricA) throw new Error("expected deferred refresh of metric A");

  const whileRefreshingSameA = {
    title: getOrCreate("metric-detail-title").textContent,
    statActive: getOrCreate("md-stat-active").textContent,
    labelsText: getOrCreate("metric-detail-labels").textContent,
    btns: snapshotBtns()
  };

  releaseMetricA();
  for (let i = 0; i < 15; i++) await flush();
  const afterRefreshSameA = {
    title: getOrCreate("metric-detail-title").textContent,
    statActive: getOrCreate("md-stat-active").textContent,
    btns: snapshotBtns()
  };

  process.stdout.write(JSON.stringify({
    afterOpenA,
    whileBInFlight,
    mutationsWhileBInFlight,
    afterBFailed,
    mutationsAfterBFailed,
    afterReopenA,
    whileRefreshingSameA,
    afterRefreshSameA
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("Decision D7 harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	type btnSnap struct {
		ToggleDrop   bool `json:"toggleDrop"`
		DropTopLabel bool `json:"dropTopLabel"`
		KeepLabels   bool `json:"keepLabels"`
		DryrunLabels bool `json:"dryrunLabels"`
		Explore      bool `json:"explore"`
	}
	var res struct {
		AfterOpenA struct {
			Title      string  `json:"title"`
			LabelsText string  `json:"labelsText"`
			Btns       btnSnap `json:"btns"`
		} `json:"afterOpenA"`
		WhileBInFlight struct {
			Title      string  `json:"title"`
			StatActive string  `json:"statActive"`
			LabelsText string  `json:"labelsText"`
			Btns       btnSnap `json:"btns"`
		} `json:"whileBInFlight"`
		MutationsWhileBInFlight struct {
			Puts      int `json:"puts"`
			Validates int `json:"validates"`
		} `json:"mutationsWhileBInFlight"`
		AfterBFailed struct {
			Title      string  `json:"title"`
			Crumb      string  `json:"crumb"`
			StatActive string  `json:"statActive"`
			LabelsText string  `json:"labelsText"`
			Btns       btnSnap `json:"btns"`
		} `json:"afterBFailed"`
		MutationsAfterBFailed struct {
			Puts      int `json:"puts"`
			Validates int `json:"validates"`
		} `json:"mutationsAfterBFailed"`
		AfterReopenA struct {
			Title      string  `json:"title"`
			StatActive string  `json:"statActive"`
			Btns       btnSnap `json:"btns"`
		} `json:"afterReopenA"`
		WhileRefreshingSameA struct {
			Title      string  `json:"title"`
			StatActive string  `json:"statActive"`
			LabelsText string  `json:"labelsText"`
			Btns       btnSnap `json:"btns"`
		} `json:"whileRefreshingSameA"`
		AfterRefreshSameA struct {
			Title      string  `json:"title"`
			StatActive string  `json:"statActive"`
			Btns       btnSnap `json:"btns"`
		} `json:"afterRefreshSameA"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode Decision D7 output %q: %v", outBuf.String(), err)
	}

	if res.AfterOpenA.Title != "metric_alpha" || !strings.Contains(res.AfterOpenA.LabelsText, "alpha_lbl") {
		t.Errorf("afterOpenA unexpected: %+v", res.AfterOpenA)
	}
	if res.AfterOpenA.Btns.ToggleDrop || res.AfterOpenA.Btns.DropTopLabel || res.AfterOpenA.Btns.KeepLabels || res.AfterOpenA.Btns.DryrunLabels {
		t.Errorf("afterOpenA buttons should be enabled, got %+v", res.AfterOpenA.Btns)
	}

	// Step 2: while B is in flight, A's content must be cleared and action buttons disabled.
	if strings.Contains(res.WhileBInFlight.Title, "metric_alpha") || strings.Contains(res.WhileBInFlight.LabelsText, "alpha_lbl") {
		t.Errorf("whileBInFlight still showed stale metric A content: %+v", res.WhileBInFlight)
	}
	if !res.WhileBInFlight.Btns.ToggleDrop || !res.WhileBInFlight.Btns.DropTopLabel || !res.WhileBInFlight.Btns.KeepLabels || !res.WhileBInFlight.Btns.DryrunLabels || !res.WhileBInFlight.Btns.Explore {
		t.Errorf("whileBInFlight action buttons must be disabled, got %+v", res.WhileBInFlight.Btns)
	}
	if res.MutationsWhileBInFlight.Puts != 0 || res.MutationsWhileBInFlight.Validates != 0 {
		t.Errorf("clicking disabled buttons while B in flight fired mutations: %+v", res.MutationsWhileBInFlight)
	}

	// Step 3: after B fails 404, stale A must NOT be shown, in-place error must be shown, buttons stay disabled.
	if res.AfterBFailed.Title != "Metric unavailable" || strings.Contains(res.AfterBFailed.LabelsText, "alpha_lbl") {
		t.Errorf("afterBFailed did not show unavailable state without stale A: %+v", res.AfterBFailed)
	}
	if !strings.Contains(res.AfterBFailed.LabelsText, "metric not found") && !strings.Contains(res.AfterBFailed.Crumb, "metric not found") {
		t.Errorf("afterBFailed missing in-place error message: %+v", res.AfterBFailed)
	}
	if !res.AfterBFailed.Btns.ToggleDrop || !res.AfterBFailed.Btns.DropTopLabel || !res.AfterBFailed.Btns.KeepLabels || !res.AfterBFailed.Btns.DryrunLabels || !res.AfterBFailed.Btns.Explore {
		t.Errorf("afterBFailed action buttons must remain disabled, got %+v", res.AfterBFailed.Btns)
	}
	if res.MutationsAfterBFailed.Puts != 0 || res.MutationsAfterBFailed.Validates != 0 {
		t.Errorf("clicking buttons after B failed fired mutations: %+v", res.MutationsAfterBFailed)
	}

	// Step 4: reopen A -> buttons re-enabled; same-metric refresh does NOT flash empty.
	if res.AfterReopenA.Title != "metric_alpha" || res.AfterReopenA.Btns.ToggleDrop || res.AfterReopenA.Btns.KeepLabels || res.AfterReopenA.Btns.DryrunLabels {
		t.Errorf("afterReopenA did not re-enable cleanly: %+v", res.AfterReopenA)
	}
	if res.WhileRefreshingSameA.Title != "metric_alpha" || res.WhileRefreshingSameA.StatActive != "10" || !strings.Contains(res.WhileRefreshingSameA.LabelsText, "alpha_lbl") || res.WhileRefreshingSameA.Btns.ToggleDrop {
		t.Errorf("same-metric refresh flashed empty or disabled controls: %+v", res.WhileRefreshingSameA)
	}
	if res.AfterRefreshSameA.Title != "metric_alpha" || res.AfterRefreshSameA.StatActive != "25" {
		t.Errorf("afterRefreshSameA did not render updated stats: %+v", res.AfterRefreshSameA)
	}
}

func TestIndexSchemeNoHSTSAndOriginSnippet(t *testing.T) {
	h := SecurityHeaders(NewHandler(Options{ListenAddr: "0.0.0.0:8443"}))

	// 1. Plaintext request (r.TLS == nil) renders http:// and omits HSTS.
	reqHTTP := httptest.NewRequest(http.MethodGet, "/", nil)
	recHTTP := httptest.NewRecorder()
	h.ServeHTTP(recHTTP, reqHTTP)
	if recHTTP.Code != http.StatusOK {
		t.Fatalf("GET / plaintext status = %d, want 200", recHTTP.Code)
	}
	if hsts := recHTTP.Header().Get("Strict-Transport-Security"); hsts != "" {
		t.Errorf("plaintext Strict-Transport-Security = %q, want empty", hsts)
	}
	if !strings.Contains(recHTTP.Body.String(), `url              = "http://0.0.0.0:8443/api/v1/write"`) {
		t.Errorf("plaintext index missing http:// snippet URL")
	}

	// 2. TLS request (r.TLS != nil) renders https:// and still omits HSTS.
	reqTLS := httptest.NewRequest(http.MethodGet, "/", nil)
	reqTLS.TLS = &tls.ConnectionState{Version: tls.VersionTLS13}
	recTLS := httptest.NewRecorder()
	h.ServeHTTP(recTLS, reqTLS)
	if recTLS.Code != http.StatusOK {
		t.Fatalf("GET / TLS status = %d, want 200", recTLS.Code)
	}
	if hsts := recTLS.Header().Get("Strict-Transport-Security"); hsts != "" {
		t.Errorf("TLS Strict-Transport-Security = %q, want empty", hsts)
	}
	if !strings.Contains(recTLS.Body.String(), `url              = "https://0.0.0.0:8443/api/v1/write"`) {
		t.Errorf("TLS index missing https:// snippet URL")
	}
	if got := recTLS.Header().Get("Content-Security-Policy"); got != wantStrictCSP {
		t.Errorf("TLS CSP = %q, want %q", got, wantStrictCSP)
	}

	// 3. app.js updates #empty-alloy-snippet to window.location.origin on init.
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => { this.className = (this.className + " " + c).trim(); },
      remove: (c) => { this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" "); }
    };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") this.textContent += n;
      else if (n) this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.textContent = "";
    this.append(...nodes);
  }
  querySelectorAll() { return []; }
  querySelector() { return null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) byIdMap.set(id, new FakeElement("div", id));
  return byIdMap.get(id);
}

const snippetEl = getOrCreate("empty-alloy-snippet");
snippetEl.textContent = 'prometheus.remote_write "cardiscope" {\n  endpoint {\n    url              = "https://0.0.0.0:8443/api/v1/write"\n    protobuf_message = "io.prometheus.write.v2.Request"\n  }\n}';

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: new FakeElement("body", "body"),
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: () => [],
  addEventListener: () => {}
};

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

async function fakeFetch(path) {
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: false });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "https://staging.example.com:8443" },
  addEventListener: () => {}
};

const context = vm.createContext({
  window: windowObj,
  document,
  URLSearchParams,
  navigator: {},
  Promise,
  JSON,
  Array,
  Object,
  Number,
  String,
  Boolean,
  Math,
  Error
});

vm.runInContext(appCode, context);

setImmediate(() => {
  process.stdout.write(JSON.stringify({ snippet: snippetEl.textContent }));
});
`
	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}
	var out struct {
		Snippet string `json:"snippet"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &out); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}
	wantURL := `url              = "https://staging.example.com:8443/api/v1/write"`
	if !strings.Contains(out.Snippet, wantURL) {
		t.Errorf("app.js did not rewrite #empty-alloy-snippet to window.location.origin; got:\n%s", out.Snippet)
	}
}

func TestAppJSOTelAndTerraformOutputTabs(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js output tabs test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.selected = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => { this.className = (this.className + " " + c).trim(); },
      remove: (c) => { this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" "); }
    };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    for (const fn of list) fn(payload || { target: this, preventDefault() {} });
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") this.textContent += n;
      else if (n) this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.textContent = "";
    this.append(...nodes);
  }
  contains(target) {
    if (!target) return false;
    if (this === target) return true;
    for (const ch of this.children) {
      if (ch && typeof ch.contains === "function" && ch.contains(target)) return true;
    }
    return false;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "input" && ch.tagName === "INPUT") out.push(ch);
        else if (sel === ".tab-btn" && ch.className.split(" ").includes("tab-btn")) out.push(ch);
        else if (sel === ".subtab-btn" && ch.className.split(" ").includes("subtab-btn")) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id === "tab-output") {
      node.className = "tab-btn";
      node.setAttribute("data-tab", "output");
    } else if (id === "subtab-alloy") {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", "alloy");
    } else if (id === "subtab-otel") {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", "otel");
    } else if (id === "subtab-adaptive") {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", "adaptive");
    } else if (id === "subtab-terraform") {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", "terraform");
    } else if (id === "subtab-summary") {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", "summary");
    } else if (id === "otel-processor-name") {
      node.value = "cardiscope";
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}

const tabOutput = getOrCreate("tab-output");
const subtabs = ["subtab-alloy", "subtab-otel", "subtab-adaptive", "subtab-terraform", "subtab-summary"].map(getOrCreate);

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => {
    if (sel === ".tab-btn") return [tabOutput];
    if (sel === ".subtab-btn") return subtabs;
    return [];
  },
  addEventListener: () => {}
};

let serverRules = {
  schema_version: 1,
  rules: [
    { id: "r-dml", kind: "drop_metric_label", enabled: true, metric: "rpc_duration", match_type: "exact", label: "pod" }
  ]
};
let serverRev = 1;
let aggApplied = false;
const otelFetchLog = [];
const tfFetchLog = [];
const putPayloads = [];

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPrediction(rev) {
  return {
    rules_revision: rev,
    before_series: 2, dropped_series: 0, collapsed_series: 0, after_series: 2,
    reduction_percent: 0, before_billable_series_equiv: 2, alloy_projected_dpm: null,
    alloy_billable_series_equiv: 2, am_projected_series: 2, am_projected_dpm: null,
    am_billable_series_equiv: 2, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

let blockBetaFetches = false;
let releaseBetaFetches = null;

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: true });
  }
  if (path === "/api/v1/workspace/reset" && method === "POST") {
    return jsonResp(200, { reset: true });
  }
  if (path.startsWith("/api/v1/") && blockBetaFetches) {
    await new Promise((r) => { releaseBetaFetches = r; });
  }
  if (path.endsWith("/summary")) {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-06T10:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 2, overflow_estimated_series: 0, metric_count: 1, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(serverRev)
    });
  }
  if (path.includes("/metrics?")) {
    return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  }
  if (path.endsWith("/rules") && method === "GET") {
    return jsonResp(200, { ruleset: serverRules, revision: serverRev });
  }
  if (path.endsWith("/rules") && method === "PUT") {
    const body = JSON.parse(opts.body);
    putPayloads.push(body);
    serverRev++;
    serverRules = body;
    aggApplied = true;
    return jsonResp(200, { ruleset: serverRules, revision: serverRev, prediction: emptyPrediction(serverRev) });
  }
  if (path.includes("/emit/alloy")) {
    return jsonResp(200, { content: "prometheus.relabel \"cardiscope_drop\" {}\n" });
  }
  if (path.includes("/emit/otel")) {
    otelFetchLog.push(path);
    return jsonResp(200, {
      content: "processors:\n  filter/cardiscope:\n    error_mode: ignore\n    metric_conditions: []\n",
      processor_names: ["filter/cardiscope"],
      expressibility: {
        items: [
          { rule_id: "r-dml", status: "warning", reason: "prometheus_resource_label", guidance: "job/instance warning" }
        ]
      }
    });
  }
  if (path.includes("/emit/terraform")) {
    tfFetchLog.push(path);
    if (!aggApplied) {
      return jsonResp(200, {
        content: "# No Adaptive Metrics rules to emit.\n",
        expressibility: {
          items: [
            { rule_id: "r-dml", status: "needs_aggregation_choice", reason: "summary_quantile_series", guidance: "Select aggregations." }
          ]
        }
      });
    }
    return jsonResp(200, {
      content: "resource \"grafana-adaptive-metrics_rule\" \"rpc_duration\" {\n  metric = \"rpc_duration\"\n}\n",
      expressibility: {
        items: [
          { rule_id: "r-dml", status: "exact", reason: "exact" }
        ]
      }
    });
  }
  if (path.includes("/emit/adaptive-metrics")) {
    return jsonResp(200, {
      rules: aggApplied ? [{ metric: "rpc_duration", drop_labels: ["pod"], aggregations: ["sum", "count"] }] : [],
      expressibility: {
        items: [
          aggApplied
            ? { rule_id: "r-dml", status: "exact", reason: "exact" }
            : { rule_id: "r-dml", status: "needs_aggregation_choice", reason: "summary_quantile_series", guidance: "Select aggregations." }
        ]
      }
    });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#output" },
  addEventListener: () => {}
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj,
  document,
  URLSearchParams,
  navigator: {},
  Promise,
  JSON,
  Array,
  Object,
  Number,
  String,
  Boolean,
  Math,
  Error
}));

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // 1. OTel subtab: load, warn banner, dirty-input polling isolation, form submit applies option & syncs download link.
  getOrCreate("subtab-otel").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();

  const otelWarnVisible = !byIdMap.get("otel-warn-banner").hidden;
  const otelRowCount = byIdMap.get("otel-expressibility-tbody").children.length;
  const otelColCount = byIdMap.get("otel-expressibility-tbody").children[0].children.length;

  // Type dirty text into processor name WITHOUT submitting; trigger poll refresh.
  getOrCreate("otel-processor-name").value = "dirty_unsaved";
  getOrCreate("btn-refresh").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  const otelLogBeforeSubmit = otelFetchLog.slice();

  // Now submit form with valid name.
  getOrCreate("otel-processor-name").value = "edge_collector";
  getOrCreate("otel-options-form").dispatch("submit");
  for (let i = 0; i < 10; i++) await flush();
  const otelDownloadHref = getOrCreate("btn-download-otel").getAttribute("href");
  const otelLastFetch = otelFetchLog[otelFetchLog.length - 1];

  // 2. Terraform subtab: load, choice banner, dirty segment isolation, include_provider checkbox, form submit, inline aggregation Apply.
  getOrCreate("subtab-terraform").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();

  const tfChoiceVisibleBefore = !getOrCreate("tf-choice-banner").hidden;
  const tfRowCount = getOrCreate("tf-expressibility-tbody").children.length;

  // Type dirty segment without submitting; trigger poll refresh AND toggle include_provider checkbox.
  getOrCreate("tf-segment").value = "dirty_seg";
  getOrCreate("btn-refresh").dispatch("click");
  for (let i = 0; i < 10; i++) await flush();
  getOrCreate("tf-include-provider").checked = true;
  getOrCreate("tf-include-provider").dispatch("change");
  for (let i = 0; i < 10; i++) await flush();
  const tfLogBeforeSubmit = tfFetchLog.slice();

  // Submit Terraform form to apply segment.
  getOrCreate("tf-segment").value = "payments";
  getOrCreate("tf-options-form").dispatch("submit");
  for (let i = 0; i < 10; i++) await flush();
  const tfDownloadHref = getOrCreate("btn-download-tf").getAttribute("href");
  const tfLastFetchAfterSubmit = tfFetchLog[tfFetchLog.length - 1];

  // Select sum + count in Terraform expressibility picker and click Apply.
  const tfInputs = byIdMap.get("tf-expressibility-tbody").children[0].querySelectorAll("input");
  const sumCb = tfInputs.find((c) => c.value === "sum");
  const countCb = tfInputs.find((c) => c.value === "count");
  sumCb.checked = true; sumCb.dispatch("change");
  countCb.checked = true; countCb.dispatch("change");
  const applyBtn = byIdMap.get("tf-expressibility-tbody").children[0].querySelectorAll("button").find((b) => b.textContent === "Apply");
  applyBtn.dispatch("click");
  for (let i = 0; i < 20; i++) await flush();

  const tfChoiceVisibleAfter = !byIdMap.get("tf-choice-banner").hidden;
  const tfOutputAfterApply = byIdMap.get("tf-output").textContent;

  // 3. Workspace reset clears OTel & Terraform views and hides banners immediately.
  getOrCreate("otel-warn-banner").hidden = false;
  getOrCreate("tf-choice-banner").hidden = false;
  getOrCreate("am-choice-banner").hidden = false;
  blockBetaFetches = true;
  getOrCreate("btn-reset-workspace").dispatch("click");
  getOrCreate("btn-confirm-reset").dispatch("click");
  for (let i = 0; i < 5; i++) await flush();

  const clearedOnSwitch = {
    otelOutput: byIdMap.get("otel-output").textContent,
    tfOutput: byIdMap.get("tf-output").textContent,
    otelRows: byIdMap.get("otel-expressibility-tbody").children.length,
    tfRows: byIdMap.get("tf-expressibility-tbody").children.length,
    otelWarnHidden: byIdMap.get("otel-warn-banner").hidden,
    tfChoiceHidden: byIdMap.get("tf-choice-banner").hidden,
    amChoiceHidden: byIdMap.get("am-choice-banner").hidden
  };
  if (releaseBetaFetches) releaseBetaFetches();

  process.stdout.write(JSON.stringify({
    otelWarnVisible,
    otelRowCount,
    otelColCount,
    otelLogBeforeSubmit,
    otelDownloadHref,
    otelLastFetch,
    tfChoiceVisibleBefore,
    tfRowCount,
    tfLogBeforeSubmit,
    tfDownloadHref,
    tfLastFetchAfterSubmit,
    putPayloads,
    tfChoiceVisibleAfter,
    tfOutputAfterApply,
    clearedOnSwitch
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		OTelWarnVisible        bool            `json:"otelWarnVisible"`
		OTelRowCount           int             `json:"otelRowCount"`
		OTelColCount           int             `json:"otelColCount"`
		OTelLogBeforeSubmit    []string        `json:"otelLogBeforeSubmit"`
		OTelDownloadHref       string          `json:"otelDownloadHref"`
		OTelLastFetch          string          `json:"otelLastFetch"`
		TFChoiceVisibleBefore  bool            `json:"tfChoiceVisibleBefore"`
		TFRowCount             int             `json:"tfRowCount"`
		TFLogBeforeSubmit      []string        `json:"tfLogBeforeSubmit"`
		TFDownloadHref         string          `json:"tfDownloadHref"`
		TFLastFetchAfterSubmit string          `json:"tfLastFetchAfterSubmit"`
		PutPayloads            []rules.RuleSet `json:"putPayloads"`
		TFChoiceVisibleAfter   bool            `json:"tfChoiceVisibleAfter"`
		TFOutputAfterApply     string          `json:"tfOutputAfterApply"`
		ClearedOnSwitch        struct {
			OTelOutput     string `json:"otelOutput"`
			TFOutput       string `json:"tfOutput"`
			OTelRows       int    `json:"otelRows"`
			TFRows         int    `json:"tfRows"`
			OTelWarnHidden bool   `json:"otelWarnHidden"`
			TFChoiceHidden bool   `json:"tfChoiceHidden"`
			AMChoiceHidden bool   `json:"amChoiceHidden"`
		} `json:"clearedOnSwitch"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if !res.OTelWarnVisible || res.OTelRowCount != 1 || res.OTelColCount != 3 {
		t.Errorf("OTel initial render unexpected: warn=%v rows=%d cols=%d", res.OTelWarnVisible, res.OTelRowCount, res.OTelColCount)
	}
	for _, u := range res.OTelLogBeforeSubmit {
		if strings.Contains(u, "dirty_unsaved") {
			t.Errorf("background poll leaked dirty OTel processor_name: %q", u)
		}
	}
	if !strings.Contains(res.OTelLastFetch, "processor_name=edge_collector") || !strings.Contains(res.OTelDownloadHref, "processor_name=edge_collector") || !strings.Contains(res.OTelDownloadHref, "download=true") {
		t.Errorf("OTel submit did not apply processor_name: fetch=%q href=%q", res.OTelLastFetch, res.OTelDownloadHref)
	}

	if !res.TFChoiceVisibleBefore || res.TFRowCount != 1 {
		t.Errorf("Terraform initial render unexpected: choice=%v rows=%d", res.TFChoiceVisibleBefore, res.TFRowCount)
	}
	for _, u := range res.TFLogBeforeSubmit {
		if strings.Contains(u, "dirty_seg") {
			t.Errorf("background poll or checkbox toggle leaked dirty Terraform segment: %q", u)
		}
	}
	if len(res.TFLogBeforeSubmit) == 0 || !strings.Contains(res.TFLogBeforeSubmit[len(res.TFLogBeforeSubmit)-1], "include_provider=true") {
		t.Errorf("toggling include_provider did not fetch with include_provider=true: %v", res.TFLogBeforeSubmit)
	}
	if !strings.Contains(res.TFLastFetchAfterSubmit, "segment=payments") || !strings.Contains(res.TFDownloadHref, "segment=payments") || !strings.Contains(res.TFDownloadHref, "include_provider=true") || !strings.Contains(res.TFDownloadHref, "download=true") {
		t.Errorf("Terraform submit did not apply options: fetch=%q href=%q", res.TFLastFetchAfterSubmit, res.TFDownloadHref)
	}
	if len(res.PutPayloads) != 1 || len(res.PutPayloads[0].Rules) != 1 || strings.Join(res.PutPayloads[0].Rules[0].Aggregations, ",") != "sum,count" {
		t.Errorf("Terraform inline aggregation Apply PUT = %+v, want [sum count]", res.PutPayloads)
	}
	if res.TFChoiceVisibleAfter || !strings.Contains(res.TFOutputAfterApply, "grafana-adaptive-metrics_rule") {
		t.Errorf("Terraform view did not update after Apply: choiceVisible=%v out=%q", res.TFChoiceVisibleAfter, res.TFOutputAfterApply)
	}

	c := res.ClearedOnSwitch
	if c.OTelOutput != "" || c.TFOutput != "" || c.OTelRows != 0 || c.TFRows != 0 || !c.OTelWarnHidden || !c.TFChoiceHidden || !c.AMChoiceHidden {
		t.Errorf("workspace reset did not clear OTel/Terraform views and hide banners: %+v", c)
	}
}

func TestAppJSDiscardsSupersededExportResponses(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for superseded export response test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => { this.className = (this.className + " " + c).trim(); },
      remove: (c) => { this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" "); }
    };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    for (const fn of list) fn(payload || { target: this, preventDefault() {} });
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") this.textContent += n;
      else if (n) this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.textContent = "";
    this.append(...nodes);
  }
  contains() { return false; }
  querySelectorAll() { return []; }
  querySelector() { return null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id === "tab-output") {
      node.className = "tab-btn";
      node.setAttribute("data-tab", "output");
    } else if (id === "subtab-otel") {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", "otel");
    } else if (id === "subtab-terraform") {
      node.className = "subtab-btn";
      node.setAttribute("data-output-tab", "terraform");
    }
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}

const tabOutput = getOrCreate("tab-output");
const subtabs = ["subtab-otel", "subtab-terraform"].map(getOrCreate);

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => {
    if (sel === ".tab-btn") return [tabOutput];
    if (sel === ".subtab-btn") return subtabs;
    return [];
  },
  addEventListener: () => {}
};

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPrediction() {
  return {
    rules_revision: 1,
    before_series: 1, dropped_series: 0, collapsed_series: 0, after_series: 1,
    reduction_percent: 0, before_billable_series_equiv: 1, alloy_projected_dpm: null,
    alloy_billable_series_equiv: 1, am_projected_series: 1, am_projected_dpm: null,
    am_billable_series_equiv: 1, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

const deferred = Object.create(null);
function defer(key) {
  return new Promise((resolve) => { deferred[key] = resolve; });
}

async function fakeFetch(path) {
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: false });
  }
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-04T20:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 1, overflow_estimated_series: 0, metric_count: 1, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction()
    });
  }
  if (path === "/api/v1/rules") {
    return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 1 });
  }
  if (path.includes("/emit/alloy")) {
    return jsonResp(200, { content: "prometheus.relabel \"cardiscope_drop\" {}\n" });
  }
  if (path.includes("/emit/terraform")) {
    if (path.includes("segment=old")) {
      await defer("tf_old");
      return jsonResp(200, { content: "segment = \"old\"\n", expressibility: { items: [] } });
    }
    if (path.includes("segment=err_old")) {
      await defer("tf_err_old");
      return jsonResp(400, { error: { code: "invalid_request", message: "stale error" } });
    }
    if (path.includes("segment=new")) {
      return jsonResp(200, { content: "segment = \"new\"\n", expressibility: { items: [] } });
    }
    return jsonResp(200, { content: "# initial tf\n", expressibility: { items: [] } });
  }
  if (path.includes("/emit/otel")) {
    if (path.includes("processor_name=old_proc")) {
      await defer("otel_old");
      return jsonResp(200, { content: "processors:\n  filter/old_proc: {}\n", processor_names: ["filter/old_proc"], expressibility: { items: [] } });
    }
    if (path.includes("processor_name=err_proc")) {
      await defer("otel_err_old");
      return jsonResp(400, { error: { code: "invalid_request", message: "stale otel error" } });
    }
    if (path.includes("processor_name=new_proc")) {
      return jsonResp(200, { content: "processors:\n  filter/new_proc: {}\n", processor_names: ["filter/new_proc"], expressibility: { items: [] } });
    }
    return jsonResp(200, { content: "# initial otel\n", processor_names: ["filter/cardiscope"], expressibility: { items: [] } });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#output" },
  addEventListener: () => {}
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj,
  document,
  URLSearchParams,
  navigator: {},
  Promise,
  JSON,
  Array,
  Object,
  Number,
  String,
  Boolean,
  Math,
  Error
}));

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

(async () => {
  for (let i = 0; i < 12; i++) await flush();

  // 1. Overlapping Terraform requests: "old" starts first, "new" finishes first, then "old" resolves last.
  getOrCreate("subtab-terraform").dispatch("click");
  for (let i = 0; i < 6; i++) await flush();

  getOrCreate("tf-segment").value = "old";
  getOrCreate("tf-options-form").dispatch("submit");
  await flush();

  getOrCreate("tf-segment").value = "new";
  getOrCreate("tf-options-form").dispatch("submit");
  for (let i = 0; i < 6; i++) await flush();

  deferred.tf_old();
  for (let i = 0; i < 6; i++) await flush();
  const tfOutAfterStaleSuccess = getOrCreate("tf-output").textContent;

  // Also test stale Terraform error does NOT overwrite newer success.
  getOrCreate("tf-segment").value = "err_old";
  getOrCreate("tf-options-form").dispatch("submit");
  await flush();

  getOrCreate("tf-segment").value = "new";
  getOrCreate("tf-options-form").dispatch("submit");
  for (let i = 0; i < 6; i++) await flush();

  deferred.tf_err_old();
  for (let i = 0; i < 6; i++) await flush();
  const tfOutAfterStaleError = getOrCreate("tf-output").textContent;

  // 2. Overlapping OTel requests: "old_proc" starts first, "new_proc" finishes first, then "old_proc" resolves last.
  getOrCreate("subtab-otel").dispatch("click");
  for (let i = 0; i < 6; i++) await flush();

  getOrCreate("otel-processor-name").value = "old_proc";
  getOrCreate("otel-options-form").dispatch("submit");
  await flush();

  getOrCreate("otel-processor-name").value = "new_proc";
  getOrCreate("otel-options-form").dispatch("submit");
  for (let i = 0; i < 6; i++) await flush();

  deferred.otel_old();
  for (let i = 0; i < 6; i++) await flush();
  const otelOutAfterStaleSuccess = getOrCreate("otel-output").textContent;

  // Also test stale OTel error does NOT overwrite newer success.
  getOrCreate("otel-processor-name").value = "err_proc";
  getOrCreate("otel-options-form").dispatch("submit");
  await flush();

  getOrCreate("otel-processor-name").value = "new_proc";
  getOrCreate("otel-options-form").dispatch("submit");
  for (let i = 0; i < 6; i++) await flush();

  deferred.otel_err_old();
  for (let i = 0; i < 6; i++) await flush();
  const otelOutAfterStaleError = getOrCreate("otel-output").textContent;

  process.stdout.write(JSON.stringify({
    tfOutAfterStaleSuccess,
    tfOutAfterStaleError,
    otelOutAfterStaleSuccess,
    otelOutAfterStaleError
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		TFOutAfterStaleSuccess   string `json:"tfOutAfterStaleSuccess"`
		TFOutAfterStaleError     string `json:"tfOutAfterStaleError"`
		OTelOutAfterStaleSuccess string `json:"otelOutAfterStaleSuccess"`
		OTelOutAfterStaleError   string `json:"otelOutAfterStaleError"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if res.TFOutAfterStaleSuccess != "segment = \"new\"\n" {
		t.Errorf("stale Terraform response overwrote newer output: got %q", res.TFOutAfterStaleSuccess)
	}
	if res.TFOutAfterStaleError != "segment = \"new\"\n" {
		t.Errorf("stale Terraform error overwrote newer output: got %q", res.TFOutAfterStaleError)
	}
	if !strings.Contains(res.OTelOutAfterStaleSuccess, "filter/new_proc") {
		t.Errorf("stale OTel response overwrote newer output: got %q", res.OTelOutAfterStaleSuccess)
	}
	if !strings.Contains(res.OTelOutAfterStaleError, "filter/new_proc") {
		t.Errorf("stale OTel error overwrote newer output: got %q", res.OTelOutAfterStaleError)
	}
}

func TestAppJSForwardingUIStatusToggleAndScopeVisibility(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed; skipping JS vm behavioural test")
	}

	// All frontend JS modules combined for the vm harness.
	appJSBody := appJSBody
	htmlBody, err := renderIndexForTest(t)
	if err != nil {
		t.Fatalf("render index: %v", err)
	}

	harness := `
const fs = require("fs");
const vm = require("vm");
const appSource = fs.readFileSync(0, "utf8");
const html = ` + strconv.Quote(htmlBody) + `;

function runScenario(scope, initialActive, rejectedCount) {
  const byIdMap = new Map();
  function makeNode(tag, id) {
    const attrs = Object.create(null);
    const classes = new Set();
    const listeners = Object.create(null);
    const node = {
      tagName: String(tag || "DIV").toUpperCase(),
      id: id || "",
      hidden: false,
      disabled: false,
      value: "",
      checked: false,
      dataset: Object.create(null),
      children: [],
      _text: "",
      set textContent(v) { this._text = String(v == null ? "" : v); this.children = []; },
      get textContent() {
        if (this.children.length === 0) return this._text;
        return this.children.map((c) => (typeof c === "string" ? c : c.textContent)).join("");
      },
      set className(v) { classes.clear(); String(v || "").split(/\s+/).filter(Boolean).forEach((c) => classes.add(c)); },
      get className() { return Array.from(classes).join(" "); },
      classList: {
        add: (c) => classes.add(c),
        remove: (c) => classes.delete(c),
        contains: (c) => classes.has(c),
        toggle: (c, f) => { if (f === undefined) { if (classes.has(c)) classes.delete(c); else classes.add(c); } else if (f) classes.add(c); else classes.delete(c); }
      },
      setAttribute: (k, v) => { attrs[k] = String(v); if (k === "hidden") node.hidden = true; },
      getAttribute: (k) => (k in attrs ? attrs[k] : null),
      removeAttribute: (k) => { delete attrs[k]; if (k === "hidden") node.hidden = false; },
      appendChild: (c) => { node.children.push(c); return c; },
      append: (...args) => { node.children.push(...args); },
      replaceChildren: (...args) => { node.children = args; node._text = ""; },
      contains: () => false,
      remove: () => {},
      addEventListener: (ev, fn) => { (listeners[ev] = listeners[ev] || []).push(fn); },
      dispatchEvent: (ev) => { (listeners[ev.type] || []).forEach((fn) => fn(ev)); },
      click: async () => { for (const fn of (listeners["click"] || [])) { await fn({ preventDefault: () => {}, target: node }); } },
      querySelectorAll: () => [],
      querySelector: () => null,
      focus: () => {},
      style: {}
    };
    if (id) byIdMap.set(id, node);
    return node;
  }

  const idRe = /<([a-z0-9-]+)[^>]*\bid="([^"]+)"[^>]*>/gi;
  let m;
  while ((m = idRe.exec(html)) !== null) {
    const n = makeNode(m[1], m[2]);
    if (/\bhidden\b/.test(m[0])) n.hidden = true;
  }
  const document = {
    readyState: "complete",
    hidden: false,
    activeElement: null,
    body: Object.assign(makeNode("body", ""), { getAttribute: (k) => (k === "data-page" ? "workbench" : k === "data-listen-addr" ? "127.0.0.1:8080" : null) }),
    documentElement: makeNode("html", ""),
    getElementById: (id) => byIdMap.get(id) || makeNode("div", id),
    createElement: (tag) => makeNode(tag, ""),
    querySelectorAll: () => [],
    querySelector: () => null,
    addEventListener: () => {}
  };

  let active = initialActive;
  const patches = [];
  function jsonResp(status, body) {
    return {
      ok: status >= 200 && status < 300,
      status,
      headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
      json: async () => JSON.parse(JSON.stringify(body)),
      text: async () => JSON.stringify(body)
    };
  }
  async function fakeFetch(path, opts) {
    const method = ((opts && opts.method) || "GET").toUpperCase();
    if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: scope !== "loopback" });
    if (path === "/api/v1/workspace" && method === "PATCH") {
      const body = JSON.parse(opts.body);
      patches.push({ headers: opts.headers || {}, body });
      if (typeof body.enforce_forwarding === "boolean") active = body.enforce_forwarding;
      return jsonResp(200, { included_dpm: 1, enforce_forwarding: active, started_at: "2026-12-06T12:00:00Z", last_reset_at: null });
    }
    if (path.endsWith("/summary")) {
      return jsonResp(200, {
        workspace: { included_dpm: 1, enforce_forwarding: active, started_at: "2026-12-06T12:00:00Z", last_reset_at: null },
        ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 0, overflow_estimated_series: 0, metric_count: 0, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0, downstream_rejected_batches: rejectedCount },
        prediction: { rules_revision: 0, before_series: 0, dropped_series: 0, collapsed_series: 0, after_series: 0, reduction_percent: 0, before_billable_series_equiv: 0, alloy_projected_dpm: null, alloy_billable_series_equiv: 0, am_projected_series: null, am_projected_dpm: null, am_billable_series_equiv: null, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: [] },
        history: { enabled: false },
        forwarding: { configured: true, active, mode: active ? "enforce" : "preview", protocol: "auto" }
      });
    }
    if (path.includes("/metrics?")) return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
    if (path.endsWith("/rules")) return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 0 });
    return jsonResp(200, {});
  }

  const win = {
    document,
    location: { hash: "#overview", reload: () => {} },
    localStorage: { getItem: () => null, setItem: () => {} },
    matchMedia: () => ({ matches: false }),
    fetch: fakeFetch,
    setInterval: () => 1,
    clearInterval: () => {},
    setTimeout: () => 1,
    clearTimeout: () => {},
    addEventListener: () => {},
    URLSearchParams
  };
  win.window = win;
  const ctx = vm.createContext(Object.assign({}, win, { console, Promise, JSON, Number, String, Boolean, Object, Array, Math, Date, encodeURIComponent }));
  vm.runInContext(appSource, ctx);

  return (async () => {
    for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r));
    const before = {
      boxHidden: byIdMap.get("sidebar-forwarding").hidden,
      badgeText: byIdMap.get("sidebar-forwarding-badge").textContent,
      badgeClass: byIdMap.get("sidebar-forwarding-badge").className,
      toggleHidden: byIdMap.get("btn-forwarding-toggle").hidden,
      toggleText: byIdMap.get("btn-forwarding-toggle").textContent,
      bannerHidden: byIdMap.get("banner-downstream-rejected").hidden,
      bannerText: byIdMap.get("banner-downstream-rejected-text").textContent,
      errText: byIdMap.get("banner-error-text").textContent
    };
    if (!before.toggleHidden) {
      await byIdMap.get("btn-forwarding-toggle").click();
      for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r));
    }
    const after = {
      badgeText: byIdMap.get("sidebar-forwarding-badge").textContent,
      badgeClass: byIdMap.get("sidebar-forwarding-badge").className,
      subText: byIdMap.get("stat-forwarding-sub").textContent,
      toggleText: byIdMap.get("btn-forwarding-toggle").textContent,
      patches
    };
    return { before, after };
  })();
}

(async () => {
  const adminRes = await runScenario("loopback", false, 3);
  const sessRes = await runScenario("token", true, 0);
  process.stdout.write(JSON.stringify({ adminRes, sessRes }));
})();
`
	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("forwarding UI harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		AdminRes struct {
			Before struct {
				BoxHidden    bool   `json:"boxHidden"`
				BadgeText    string `json:"badgeText"`
				BadgeClass   string `json:"badgeClass"`
				ToggleHidden bool   `json:"toggleHidden"`
				ToggleText   string `json:"toggleText"`
				BannerHidden bool   `json:"bannerHidden"`
				BannerText   string `json:"bannerText"`
			} `json:"before"`
			After struct {
				BadgeText  string `json:"badgeText"`
				BadgeClass string `json:"badgeClass"`
				SubText    string `json:"subText"`
				ToggleText string `json:"toggleText"`
				Patches    []struct {
					Headers map[string]string `json:"headers"`
					Body    map[string]any    `json:"body"`
				} `json:"patches"`
			} `json:"after"`
		} `json:"adminRes"`
		SessRes struct {
			Before struct {
				BoxHidden    bool   `json:"boxHidden"`
				BadgeText    string `json:"badgeText"`
				ToggleHidden bool   `json:"toggleHidden"`
				BannerHidden bool   `json:"bannerHidden"`
			} `json:"before"`
		} `json:"sessRes"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode forwarding UI output %q: %v", outBuf.String(), err)
	}

	if res.AdminRes.Before.BoxHidden || !strings.Contains(res.AdminRes.Before.BadgeText, "PREVIEW") || !strings.Contains(res.AdminRes.Before.BadgeClass, "status-ok") {
		t.Errorf("admin preview state unexpected: %+v", res.AdminRes.Before)
	}
	if res.AdminRes.Before.ToggleHidden || res.AdminRes.Before.ToggleText != "Enable forwarding" {
		t.Errorf("admin toggle before click unexpected: %+v", res.AdminRes.Before)
	}
	if res.AdminRes.Before.BannerHidden || res.AdminRes.Before.BannerText != "3 batches rejected by downstream target" {
		t.Errorf("downstream rejection banner unexpected: %+v", res.AdminRes.Before)
	}
	if len(res.AdminRes.After.Patches) != 1 || res.AdminRes.After.Patches[0].Headers["X-Cardiscope-CSRF"] != "1" || res.AdminRes.After.Patches[0].Body["enforce_forwarding"] != true {
		t.Errorf("admin toggle PATCH unexpected: %+v", res.AdminRes.After.Patches)
	}
	if !strings.Contains(res.AdminRes.After.BadgeText, "ENFORCE") || !strings.Contains(res.AdminRes.After.BadgeClass, "status-warn") || res.AdminRes.After.ToggleText != "Disable forwarding" {
		t.Errorf("admin enforce state after click unexpected: %+v", res.AdminRes.After)
	}
	if res.SessRes.Before.BoxHidden || !strings.Contains(res.SessRes.Before.BadgeText, "ENFORCE") || res.SessRes.Before.ToggleHidden || !res.SessRes.Before.BannerHidden {
		t.Errorf("token-authenticated user must see the forwarding toggle: %+v", res.SessRes.Before)
	}
}

func renderIndexForTest(t *testing.T) (string, error) {
	t.Helper()
	h := NewHandler(Options{ListenAddr: "127.0.0.1:8080"})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		return "", errors.New("failed to render index")
	}
	return rec.Body.String(), nil
}

func TestAppJSModalKeyboardFocus(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	markup, err := renderIndexForTest(t)
	if err != nil {
		t.Fatal(err)
	}
	const harness = uiHarnessPrelude + `
const markup = process.argv[1];
const E = getOrCreate;
const attr = (tag, name) => tag?.match(new RegExp('\\s' + name + '="([^"]*)"'))?.[1];
const parentOf = new Map();
function add(parent, tag, id) {
  const node = E(id);
  node.tagName = tag.toUpperCase();
  parent.append(node);
  parentOf.set(node, parent);
  return node;
}
function ancestors(node) {
  const path = [];
  for (let el = node; el; el = parentOf.get(el)) path.push(el);
  return path;
}
FakeElement.prototype.getClientRects = function () {
  return ancestors(this).some((el) => el.hidden) ? [] : [{}];
};
FakeElement.prototype.closest = function (selector) {
  return ancestors(this).find((el) => selector.split(",").some((s) =>
    (s.trim() === "[hidden]" && el.hidden) || (s.trim() === "[inert]" && el.inert))) || null;
};
FakeElement.prototype.matches = function (selector) { return selector === ":disabled" && this.disabled; };
Object.defineProperties(FakeElement.prototype, {
  isConnected: { get() { return ancestors(this).includes(document.body); } },
  tabIndex: {
    get() {
      const attr = this.getAttribute("tabindex");
      if (attr !== null) return Number(attr);
      return /^(BUTTON|INPUT|TEXTAREA|SELECT)$/.test(this.tagName) || (this.tagName === "A" && this.getAttribute("href")) ? 0 : -1;
    },
    set(value) { this.setAttribute("tabindex", value); }
  },
  hidden: {
    get() { return this._hidden; },
    set(value) {
      this._hidden = value;
      if (value && this.contains(document.activeElement)) document.activeElement = document.body;
    }
  }
});
FakeElement.prototype.focus = function () {
  if (this.isConnected && (this.tabIndex >= 0 || this.getAttribute("tabindex") !== null) &&
      !this.disabled && !this.closest("[hidden], [inert]")) document.activeElement = this;
};
const simpleQuery = FakeElement.prototype.querySelectorAll;
FakeElement.prototype.querySelectorAll = function (selector) {
  if (!selector.includes(",")) return simpleQuery.call(this, selector);
  const matches = [];
  const walk = (node) => {
    for (const el of node.children) {
      if (typeof el === "string") continue;
      if (selector.split(",").some((s) => {
        const [, tag, attr] = /^(\w+)?(?:\[([\w-]+)\])?$/.exec(s.trim()) || [];
        return (tag || attr) && (!tag || el.tagName === tag.toUpperCase()) && (!attr || el.getAttribute(attr) !== null);
      })) matches.push(el);
      walk(el);
    }
  };
  walk(this);
  return matches;
};

const shellTag = markup.match(/<div\b[^>]* class="app-shell"[^>]*>/)?.[0];
const shell = add(document.body, "div", attr(shellTag, "id") || "test-shell");
shell.className = "app-shell";
const nav = add(shell, "button", "tab-overview");
const search = add(shell, "input", "metrics-search");
const empty = add(shell, "div", "metrics-empty");
const emptyPaste = add(empty, "button", "btn-empty-paste");
function dialog(name, openerID, controls) {
  const opener = add(shell, "button", openerID);
  const backdrop = add(document.body, "div", name + "-modal-backdrop");
  backdrop.hidden = true;
  const panel = add(backdrop, "section", name + "-modal");
  const panelTag = markup.match(new RegExp('<section\\b[^>]* id="' + panel.id + '"[^>]*>'))?.[0];
  for (const name of ["role", "tabindex"]) {
    const value = attr(panelTag, name);
    if (value !== undefined) panel.setAttribute(name, value);
  }
  for (const [tag, id] of controls) add(panel, tag, id);
  return { opener, backdrop };
}
const scrape = dialog("scrape", "btn-open-scrape-modal", [
  ["button", "btn-close-scrape-modal"], ["input", "scrape-once-url"],
  ["button", "btn-add-scrape-target"], ["div", "scrape-table-wrap"]
]);
const table = E("scrape-table-wrap");
const tableTag = markup.match(/<div\b[^>]* class="[^"]*\bscrape-targets-wrap\b[^"]*"[^>]*>/)?.[0];
const tableTabIndex = attr(tableTag, "tabindex");
if (tableTabIndex !== undefined) table.setAttribute("tabindex", tableTabIndex);
const paste = dialog("exposition", "btn-open-exposition-modal", [
  ["textarea", "exposition-text"], ["button", "btn-cancel-exposition"]
]);
const reset = dialog("reset", "btn-reset-workspace", [["button", "btn-cancel-reset"]]);
const download = dialog("snapshot-export", "btn-open-snapshot-export", [
  ["button", "btn-cancel-snapshot-export"], ["a", "btn-snapshot-download"]
]);
E("btn-snapshot-download").setAttribute("href", "/api/v1/workspace/snapshot");
const upload = dialog("snapshot-import", "btn-open-snapshot-import", [
  ["button", "btn-close-snapshot-import"], ["input", "snapshot-import-file"],
  ["button", "btn-submit-snapshot-import"]
]);

let keydown, finishImport;
document.addEventListener = (event, callback) => { if (event === "keydown") keydown = callback; };
function key(key, shiftKey = false) {
  const event = { key, shiftKey, preventDefault() { this.defaultPrevented = true; } };
  keydown(event);
  return event.defaultPrevented;
}
function click(el) { el.dispatch("click", { target: el, currentTarget: el }); }
async function fetch(path) {
  if (path === "/api/v1/auth/me") return jsonResp(200, { scrape_enabled: true });
  if (path === "/api/v1/summary") return jsonResp(200, { workspace: { included_dpm: 1 }, ingest: { metric_count: 0 }, prediction: {} });
  if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { rules: [] }, revision: 0 });
  if (path.startsWith("/api/v1/metrics?")) return jsonResp(200, { total: 0, items: [] });
  if (path === "/api/v1/scrape/targets") return jsonResp(200, { targets: [] });
  if (path.startsWith("/api/v1/workspace/import?")) return new Promise((resolve) => { finishImport = () => resolve(jsonResp(200, {})); });
  throw new Error("unexpected request: " + path);
}
const window = {
  document, fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  location: { hash: "#overview" }, addEventListener: () => {}
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, navigator: {} });
const flush = () => new Promise((resolve) => setImmediate(resolve));
const errors = [];
const check = (ok, message) => { if (!ok) errors.push(message); };
function opened(dialog) {
  check(!dialog.backdrop.hidden && dialog.backdrop.contains(document.activeElement), dialog.backdrop.id + ": did not move focus inside");
  check(shell.inert, dialog.backdrop.id + ": background is not inert");
}
function closed(dialog, expected = dialog.opener) {
  check(dialog.backdrop.hidden && document.activeElement === expected, dialog.backdrop.id + ": did not restore focus");
  check(!shell.inert, dialog.backdrop.id + ": background still inert after close");
}

(async () => {
  await flush();
  nav.focus();
  click(scrape.opener); // A pointer click need not focus the trigger first.
  opened(scrape);
  const close = E("btn-close-scrape-modal");
  close.focus();
  search.focus();
  check(document.activeElement === close, "background accepted focus while scrape dialog was open");
  close.focus();
  check(!key("/") && document.activeElement === close, "slash shortcut ran while scrape dialog was open");
  check(key("Tab", true) && document.activeElement === table, "Shift+Tab did not wrap to the scrape table");
  table.focus();
  check(key("Tab") && document.activeElement === close, "Tab did not wrap from the scrape table");
  key("Escape");
  closed(scrape);
  check(key("/") && document.activeElement === search, "slash shortcut did not work after closing the dialog");

  for (const [d, dismiss] of [[paste, E("btn-cancel-exposition")], [reset, reset.backdrop], [download, E("btn-snapshot-download")]]) {
    d.opener.focus();
    click(d.opener);
    opened(d);
    click(dismiss);
    closed(d);
  }

  emptyPaste.focus();
  click(emptyPaste);
  empty.hidden = true;
  key("Escape");
  closed(paste, nav);

  upload.opener.focus();
  click(upload.opener);
  opened(upload);
  E("snapshot-import-file").files = [{}];
  E("snapshot-import-form").dispatch("submit");
  await flush();
  if (!finishImport) throw new Error("expected an in-flight import");
  key("Escape");
  click(upload.backdrop);
  check(!upload.backdrop.hidden && shell.inert, "busy import did not keep the background inert");
  check(key("Tab") && document.activeElement === E("snapshot-import-modal"), "Tab escaped the busy import dialog");
  finishImport();
  await flush();
  closed(upload);
  if (errors.length) throw new Error(errors.join("\n"));
})().catch((err) => { console.error(err); process.exitCode = 1; });
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness, markup)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("modal keyboard focus: %v\n%s", err, out)
	}
}

func TestAppJSScrapeModalVisibilityAndTextContentRendering(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

function runScenario(scrapeEnabled) {
  class FakeElement {
    constructor(tag, id) {
      this.tagName = String(tag || "div").toUpperCase();
      this.id = id || "";
      this.className = "";
      this.textContent = "";
      this.value = "";
      this.type = "";
      this.disabled = false;
      this.hidden = id === "btn-open-scrape-modal" || id === "scrape-modal-backdrop";
      this.attrs = Object.create(null);
      this.children = [];
      this.listeners = Object.create(null);
      this.classList = { add: () => {}, remove: () => {} };
    }
    setAttribute(k, v) { this.attrs[k] = String(v); }
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
    addEventListener(ev, fn) { (this.listeners[ev] = this.listeners[ev] || []).push(fn); }
    dispatch(ev, payload) {
      for (const fn of (this.listeners[ev] || [])) fn(payload || { target: this, preventDefault() {} });
    }
    append(...nodes) {
      for (const n of nodes) {
        if (typeof n === "string") this.textContent += n;
        else if (n) this.children.push(n);
      }
    }
    contains(node) { return this === node || this.children.some((child) => child.contains(node)); }
    focus() { if (!this.disabled) doc.activeElement = this; }
    replaceChildren(...nodes) {
      if (this !== doc.activeElement && this.contains(doc.activeElement)) doc.activeElement = null;
      this.children = [];
      this.textContent = "";
      this.append(...nodes);
    }
    querySelectorAll(sel) {
      const out = [];
      const attr = /^\[([\w-]+)\]$/.exec(sel);
      const walk = (node) => {
        for (const ch of node.children) {
          if (ch.tagName === sel.toUpperCase() || (attr && ch.getAttribute(attr[1]) !== null)) out.push(ch);
          walk(ch);
        }
      };
      walk(this);
      return out;
    }
    querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  }

  const byIdMap = new Map();
  const getOrCreate = (id) => {
    if (!byIdMap.has(id)) byIdMap.set(id, new FakeElement("div", id));
    return byIdMap.get(id);
  };
  const doc = {
    readyState: "complete",
    hidden: false,
    activeElement: null,
    documentElement: new FakeElement("html", "root"),
    getElementById: getOrCreate,
    createElement: (tag) => new FakeElement(tag),
    querySelectorAll: () => [],
    addEventListener: () => {}
  };

  let targets = [
    {
      id: "00000000-0000-4000-8000-000000000001",
      url: "http://198.51.100.10:9100/metrics?x=<script>alert(1)</script>",
      interval_seconds: 15,
      last_status: "error",
      last_error_code: "scrape_fetch_failed",
      last_series_ingested: 0
    }
  ];
  const requests = [];
  const jsonResp = (status, body) => ({
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json" : null) },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  });

  async function fakeFetch(path, opts) {
    const method = ((opts && opts.method) || "GET").toUpperCase();
    requests.push({ method, path, csrf: opts && opts.headers ? opts.headers["X-Cardiscope-CSRF"] : "" });
    if (path === "/api/v1/auth/me") {
      return jsonResp(200, { auth_enabled: false, scrape_enabled: scrapeEnabled });
    }
    if (path === "/api/v1/scrape/targets" && method === "GET") {
      return jsonResp(200, { targets });
    }
    if (path === "/api/v1/scrape" && method === "POST") {
      return jsonResp(200, { series_ingested: 3, metrics_updated: 1, history_samples_dropped_out_of_window: 0, duration_ms: 12 });
    }
    if (path === "/api/v1/scrape/targets/00000000-0000-4000-8000-000000000001" && method === "DELETE") {
      targets = [];
      return { ok: true, status: 204, headers: { get: () => "" }, text: async () => "" };
    }
    if (path === "/api/v1/summary") {
      return jsonResp(200, {
        workspace: { included_dpm: 1, enforce_forwarding: false, started_at: "2026-12-06T12:00:00Z", last_reset_at: null },
        ingest: { active_window_seconds: 1200, cap_reached: false, captured_series: 0, metric_count: 0 },
        prediction: { rules_revision: 0, before_series: 0, dropped_series: 0, collapsed_series: 0, after_series: 0, reduction_percent: 0, before_billable_series_equiv: 0, alloy_billable_series_equiv: 0, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: [] }
      });
    }
    if (path.startsWith("/api/v1/metrics")) return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
    if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 0 });
    return jsonResp(404, { error: { code: "not_found", message: "not found" } });
  }

  let poll;
  const win = {
    document: doc,
    localStorage: { getItem: () => null, setItem: () => {} },
    matchMedia: () => ({ matches: false }),
    fetch: fakeFetch,
    setInterval: (fn) => { poll = fn; return 1; },
    clearInterval: () => {},
    setTimeout: () => 1,
    clearTimeout: () => {},
    location: { hash: "#overview" },
    addEventListener: () => {}
  };
  const ctx = vm.createContext({
    window: win, document: doc, URLSearchParams, navigator: {},
    Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, parseInt
  });
  vm.runInContext(appCode, ctx);

  const flush = () => new Promise((r) => setImmediate(r));
  return (async () => {
    for (let i = 0; i < 12; i++) await flush();
    const btnHidden = byIdMap.get("btn-open-scrape-modal").hidden;
    let renderedUrlText = "";
    let renderedErrorCode = "";
    let onceFeedback = "";
    let targetsAfterDelete = -1;
    let pollReadTargets = false, unchangedPollKeptStop = false, changedPollKeptStop = false;
    if (scrapeEnabled) {
      byIdMap.get("btn-open-scrape-modal").dispatch("click");
      for (let i = 0; i < 10; i++) await flush();
      const tbody = byIdMap.get("scrape-targets-tbody");
      renderedUrlText = tbody.children[0].children[0].textContent;
      renderedErrorCode = tbody.children[0].children[2].children[1].textContent;

      byIdMap.get("scrape-once-url").value = "http://198.51.100.10:9100/metrics";
      byIdMap.get("scrape-once-form").dispatch("submit");
      for (let i = 0; i < 10; i++) await flush();
      onceFeedback = byIdMap.get("scrape-once-feedback").textContent;

      const stopControl = () => tbody.querySelectorAll("button").find((b) => b.textContent === "Stop");
      const stopBtn = stopControl();
      stopBtn.focus();
      const beforePoll = requests.length;
      poll();
      await flush();
      pollReadTargets = requests.slice(beforePoll).some((r) => r.method === "GET" && r.path === "/api/v1/scrape/targets");
      unchangedPollKeptStop = stopControl() === stopBtn && doc.activeElement === stopBtn;

      // Changed data still updates the row without sending focus out of the table.
      stopControl().focus();
      targets[0].last_series_ingested = 7;
      poll();
      await flush();
      changedPollKeptStop = tbody.children[0].children[3].textContent === "7" && doc.activeElement === stopControl();
      stopControl().dispatch("click");
      for (let i = 0; i < 10; i++) await flush();
      targetsAfterDelete = targets.length;
    }
    return { btnHidden, renderedUrlText, renderedErrorCode, onceFeedback, targetsAfterDelete, requests,
      pollReadTargets, unchangedPollKeptStop, changedPollKeptStop };
  })();
}

(async () => {
  const disabled = await runScenario(false);
  const enabled = await runScenario(true);
  process.stdout.write(JSON.stringify({ disabled, enabled }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node scrape modal harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		Disabled struct {
			BtnHidden bool `json:"btnHidden"`
		} `json:"disabled"`
		Enabled struct {
			BtnHidden             bool   `json:"btnHidden"`
			RenderedUrlText       string `json:"renderedUrlText"`
			RenderedErrorCode     string `json:"renderedErrorCode"`
			OnceFeedback          string `json:"onceFeedback"`
			TargetsAfterDelete    int    `json:"targetsAfterDelete"`
			PollReadTargets       bool   `json:"pollReadTargets"`
			UnchangedPollKeptStop bool   `json:"unchangedPollKeptStop"`
			ChangedPollKeptStop   bool   `json:"changedPollKeptStop"`
			Requests              []struct {
				Method string `json:"method"`
				Path   string `json:"path"`
				CSRF   string `json:"csrf"`
			} `json:"requests"`
		} `json:"enabled"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if !res.Disabled.BtnHidden {
		t.Error("btn-open-scrape-modal must stay hidden when scrape_enabled is false")
	}
	if res.Enabled.BtnHidden {
		t.Error("btn-open-scrape-modal must unhide when scrape_enabled is true")
	}
	if res.Enabled.RenderedUrlText != "http://198.51.100.10:9100/metrics?x=<script>alert(1)</script>" {
		t.Errorf("renderedUrlText = %q, want literal untrusted string via textContent", res.Enabled.RenderedUrlText)
	}
	if res.Enabled.RenderedErrorCode != "scrape_fetch_failed" {
		t.Errorf("renderedErrorCode = %q, want scrape_fetch_failed", res.Enabled.RenderedErrorCode)
	}
	if !strings.Contains(res.Enabled.OnceFeedback, "Scraped 3 series") {
		t.Errorf("onceFeedback = %q, want Scraped 3 series", res.Enabled.OnceFeedback)
	}
	if res.Enabled.TargetsAfterDelete != 0 {
		t.Errorf("targetsAfterDelete = %d, want 0", res.Enabled.TargetsAfterDelete)
	}
	var sawPostCSRF, sawDelCSRF bool
	for _, r := range res.Enabled.Requests {
		if r.Method == "POST" && r.Path == "/api/v1/scrape" && r.CSRF == "1" {
			sawPostCSRF = true
		}
		if r.Method == "DELETE" && strings.HasPrefix(r.Path, "/api/v1/scrape/targets/") && r.CSRF == "1" {
			sawDelCSRF = true
		}
	}
	if !sawPostCSRF || !sawDelCSRF {
		t.Errorf("missing X-Cardiscope-CSRF: 1 on scrape mutations: post=%v del=%v", sawPostCSRF, sawDelCSRF)
	}
	t.Run("StopFocusOnPoll", func(t *testing.T) {
		if !res.Enabled.PollReadTargets {
			t.Fatal("interval did not refresh open scrape dialog targets")
		}
		if !res.Enabled.UnchangedPollKeptStop {
			t.Error("unchanged poll lost focus on the same Stop control")
		}
		if !res.Enabled.ChangedPollKeptStop {
			t.Error("changed poll did not update the target and keep focus on Stop")
		}
	})
}

func TestAppJSSingleWorkspaceUI(t *testing.T) {
	// Static shell: no session picker, Sessions view or session dialogues; a Reset workspace dialogue exists.
	h := SecurityHeaders(NewHandler(Options{ListenAddr: "127.0.0.1:9099"}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want %d", rec.Code, http.StatusOK)
	}
	page := rec.Body.String()
	for _, gone := range []string{"session-selector", "session-badge", "view-sessions", "tab-sessions", "create-session", "session-tokens-modal", "delete-session", "purge-modal", "Purge data"} {
		if strings.Contains(page, gone) {
			t.Errorf("index shell still contains session-era markup %q", gone)
		}
	}
	for _, want := range []string{"Reset workspace", `id="reset-modal"`, `id="btn-confirm-reset"`, `id="btn-reset-workspace"`} {
		if !strings.Contains(page, want) {
			t.Errorf("index shell is missing %q", want)
		}
	}
	for _, want := range []string{"rules and settings are kept", "forwarding is turned off"} {
		if !strings.Contains(strings.ToLower(page), want) {
			t.Errorf("reset dialog text must say %q", want)
		}
	}
	for _, gone := range []string{"/api/v1/sessions", "session_id", "sessionBase"} {
		if bytes.Contains(appJSBody, []byte(gone)) {
			t.Errorf("app.js still references %q", gone)
		}
	}

	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js single-workspace test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => { this.className = (this.className + " " + c).trim(); },
      remove: (c) => { this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" "); }
    };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    for (const fn of list) fn(payload || { target: this, preventDefault() {} });
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") this.textContent += n;
      else if (n) this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.textContent = "";
    this.append(...nodes);
  }
  contains(target) {
    if (!target) return false;
    if (this === target) return true;
    for (const ch of this.children) {
      if (ch && typeof ch.contains === "function" && ch.contains(target)) return true;
    }
    return false;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "input" && ch.tagName === "INPUT") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        else if (sel === ".tab-btn" && ch.className.split(" ").includes("tab-btn")) out.push(ch);
        else if (sel === "input[data-keep-label]" && ch.tagName === "INPUT" && ch.getAttribute("data-keep-label") !== null) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}


const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) byIdMap.set(id, new FakeElement("div", id));
  return byIdMap.get(id);
}

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: () => [],
  addEventListener: () => {}
};

const fetchLog = [];
let forwardingActive = false;
let includedDPM = 1.0;

function jsonResp(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

const prediction = {
  rules_revision: 0, before_series: 2, dropped_series: 0, collapsed_series: 0, after_series: 2,
  reduction_percent: 0, before_billable_series_equiv: 2, alloy_projected_dpm: null,
  alloy_billable_series_equiv: 2, am_projected_series: null, am_projected_dpm: null,
  am_billable_series_equiv: null, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
};

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  const headers = (opts && opts.headers) || {};
  fetchLog.push({ path, method, csrf: headers["X-Cardiscope-CSRF"] || "", body: opts && opts.body ? JSON.parse(opts.body) : null });
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: true, scrape_enabled: false });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: includedDPM, enforce_forwarding: forwardingActive, started_at: "2026-12-07T10:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 2, overflow_estimated_series: 0, metric_count: 1, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0, downstream_rejected_batches: 0 },
      prediction,
      forwarding: { configured: true, active: forwardingActive, mode: forwardingActive ? "enforce" : "preview", protocol: "auto" }
    });
  }
  if (path.startsWith("/api/v1/metrics?")) return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  if (path === "/api/v1/rules" && method === "GET") return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 0 });
  if (path === "/api/v1/workspace" && method === "PATCH") {
    const body = JSON.parse(opts.body);
    if (typeof body.enforce_forwarding === "boolean") forwardingActive = body.enforce_forwarding;
    if (typeof body.included_dpm === "number") includedDPM = body.included_dpm;
    return jsonResp(200, { included_dpm: includedDPM, enforce_forwarding: forwardingActive, started_at: "2026-12-07T10:00:00Z", last_reset_at: null });
  }
  if (path === "/api/v1/workspace/reset" && method === "POST") {
    forwardingActive = false;
    return jsonResp(200, { reset: true });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://192.0.2.10:8080", reload() {} },
  addEventListener: () => {}
};
const context = vm.createContext({
  window: windowObj, document, URLSearchParams, navigator: {}, Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Set
});

vm.runInContext(appCode, context);

function flush() { return new Promise((resolve) => setImmediate(resolve)); }
async function settle() { for (let i = 0; i < 15; i++) await flush(); }

(async () => {
  await settle();
  const alloySnippet = getOrCreate("empty-alloy-snippet").textContent;
  const toggle = getOrCreate("btn-forwarding-toggle");
  const toggleHiddenAtLogin = toggle.hidden;

  // Forwarding toggle: any authenticated user.
  toggle.dispatch("click");
  await settle();

  // Included DPM form uses the same endpoint.
  getOrCreate("included-dpm-input").value = "2.5";
  getOrCreate("included-dpm-form").dispatch("submit");
  await settle();

  // Reset workspace dialog.
  const backdrop = getOrCreate("reset-modal-backdrop");
  backdrop.hidden = true;
  getOrCreate("btn-reset-workspace").dispatch("click");
  const openAfterClick = !backdrop.hidden;
  getOrCreate("btn-cancel-reset").dispatch("click");
  const hiddenAfterCancel = backdrop.hidden;
  const resetsAfterCancel = fetchLog.filter((f) => f.path === "/api/v1/workspace/reset").length;
  getOrCreate("btn-reset-workspace").dispatch("click");
  getOrCreate("btn-confirm-reset").dispatch("click");
  await settle();
  const hiddenAfterConfirm = backdrop.hidden;

  process.stdout.write(JSON.stringify({
    paths: fetchLog.map((f) => f.path),
    alloySnippet,
    toggleHiddenAtLogin,
    patches: fetchLog.filter((f) => f.method === "PATCH"),
    resets: fetchLog.filter((f) => f.path === "/api/v1/workspace/reset"),
    openAfterClick,
    hiddenAfterCancel,
    resetsAfterCancel,
    hiddenAfterConfirm
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node single-workspace harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		Paths               []string `json:"paths"`
		AlloySnippet        string   `json:"alloySnippet"`
		ToggleHiddenAtLogin bool     `json:"toggleHiddenAtLogin"`
		Patches             []struct {
			Path string          `json:"path"`
			CSRF string          `json:"csrf"`
			Body json.RawMessage `json:"body"`
		} `json:"patches"`
		Resets []struct {
			CSRF string `json:"csrf"`
		} `json:"resets"`
		OpenAfterClick     bool `json:"openAfterClick"`
		HiddenAfterCancel  bool `json:"hiddenAfterCancel"`
		ResetsAfterCancel  int  `json:"resetsAfterCancel"`
		HiddenAfterConfirm bool `json:"hiddenAfterConfirm"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}
	for _, p := range res.Paths {
		if strings.Contains(p, "/sessions") || !strings.HasPrefix(p, "/api/v1/") {
			t.Errorf("unexpected request path %q: every call must be /api/v1/<rest>", p)
		}
	}
	if res.ToggleHiddenAtLogin {
		t.Error("forwarding toggle must be visible to any authenticated user when forwarding is configured")
	}
	if !strings.Contains(res.AlloySnippet, "bearer_token") || strings.Contains(res.AlloySnippet, "username") {
		t.Errorf("Alloy snippet with auth enabled must use bearer_token, got:\n%s", res.AlloySnippet)
	}
	if len(res.Patches) != 2 {
		t.Fatalf("PATCH count = %d, want 2 (forwarding toggle, included DPM)", len(res.Patches))
	}
	for i, p := range res.Patches {
		if p.Path != "/api/v1/workspace" || p.CSRF != "1" {
			t.Errorf("PATCH %d = %+v, want /api/v1/workspace with CSRF header", i, p)
		}
	}
	if string(res.Patches[0].Body) != `{"enforce_forwarding":true}` {
		t.Errorf("forwarding PATCH body = %s", res.Patches[0].Body)
	}
	if string(res.Patches[1].Body) != `{"included_dpm":2.5}` {
		t.Errorf("included DPM PATCH body = %s", res.Patches[1].Body)
	}
	if !res.OpenAfterClick {
		t.Error("Reset workspace button must open the dialog")
	}
	if !res.HiddenAfterCancel || res.ResetsAfterCancel != 0 {
		t.Errorf("Cancel must close the dialog without resetting: hidden=%v resets=%d", res.HiddenAfterCancel, res.ResetsAfterCancel)
	}
	if len(res.Resets) != 1 || res.Resets[0].CSRF != "1" {
		t.Errorf("confirm must POST /api/v1/workspace/reset once with CSRF, got %+v", res.Resets)
	}
	if !res.HiddenAfterConfirm {
		t.Error("dialog must close after a confirmed reset")
	}
}

func TestAppJSServerRestartResetsStaleRulesRevision(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js restart test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.classList = {
      add: (c) => { this.className = (this.className + " " + c).trim(); },
      remove: (c) => { this.className = this.className.split(/\s+/).filter((p) => p && p !== c).join(" "); }
    };
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    for (const fn of list) fn(payload || { target: this, preventDefault() {} });
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") this.textContent += n;
      else if (n) this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.textContent = "";
    this.append(...nodes);
  }
  contains(target) {
    if (!target) return false;
    if (this === target) return true;
    for (const ch of this.children) {
      if (ch && typeof ch.contains === "function" && ch.contains(target)) return true;
    }
    return false;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === "input" && ch.tagName === "INPUT") out.push(ch);
        else if (sel === "a" && ch.tagName === "A") out.push(ch);
        else if (sel === ".tab-btn" && ch.className.split(" ").includes("tab-btn")) out.push(ch);
        else if (sel === "input[data-keep-label]" && ch.tagName === "INPUT" && ch.getAttribute("data-keep-label") !== null) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}


const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) byIdMap.set(id, new FakeElement("div", id));
  return byIdMap.get(id);
}
const document = {
  readyState: "complete", hidden: false, activeElement: null,
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: () => [],
  addEventListener: () => {}
};

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300, status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}
const prediction = {
  rules_revision: 0, before_series: 0, dropped_series: 0, collapsed_series: 0, after_series: 0,
  reduction_percent: 0, before_billable_series_equiv: 0, alloy_projected_dpm: null,
  alloy_billable_series_equiv: 0, am_projected_series: null, am_projected_dpm: null,
  am_billable_series_equiv: null, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
};

let startedAt = "2026-12-07T10:00:00Z";
let rulesRev = 5;
let ruleset = { schema_version: 1, rules: [
  { id: "00000000-0000-4000-8000-000000000001", kind: "drop_metric", enabled: true, metric: "old_metric", match_type: "exact" }
] };
const puts = [];

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1, enforce_forwarding: false, started_at: startedAt, last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 0, overflow_estimated_series: 0, metric_count: 0, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction
    });
  }
  if (path.startsWith("/api/v1/metrics?")) return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  if (path === "/api/v1/rules" && method === "GET") return jsonResp(200, { ruleset, revision: rulesRev });
  if (path === "/api/v1/rules" && method === "PUT") { puts.push(JSON.parse(opts.body)); return jsonResp(200, { ruleset, revision: rulesRev, prediction }); }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}
const windowObj = {
  document, localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }), fetch: fakeFetch,
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  location: { hash: "#rules", reload() {} }, addEventListener: () => {}
};
const context = vm.createContext({ window: windowObj, document, URLSearchParams, navigator: {}, Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Set });
vm.runInContext(appCode, context);
function flush() { return new Promise((resolve) => setImmediate(resolve)); }
async function settle() { for (let i = 0; i < 20; i++) await flush(); }
function deepText(n) { return (n.textContent || "") + " " + (n._ownText || "") + " " + n.children.map(deepText).join(" "); }

(async () => {
  await settle();
  const revBefore = getOrCreate("rules-rev-label").textContent;
  const rowsBefore = deepText(getOrCreate("rules-list")).includes("old_metric") ? 1 : 0;

  // Server restarts: new workspace incarnation, rules back at revision 0 and empty.
  startedAt = "2026-12-07T11:00:00Z";
  rulesRev = 0;
  ruleset = { schema_version: 1, rules: [] };
  getOrCreate("btn-refresh").dispatch("click");
  await settle();

  process.stdout.write(JSON.stringify({
    revBefore, rowsBefore,
    revAfter: getOrCreate("rules-rev-label").textContent,
    rowsAfter: deepText(getOrCreate("rules-list")).includes("old_metric") ? 1 : 0,
    puts: puts.length
  }));
})().catch((err) => { process.stderr.write(String(err && err.stack || err) + "\n"); process.exit(1); });
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node restart harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}
	var res struct {
		RevBefore  string `json:"revBefore"`
		RowsBefore int    `json:"rowsBefore"`
		RevAfter   string `json:"revAfter"`
		RowsAfter  int    `json:"rowsAfter"`
		Puts       int    `json:"puts"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}
	if res.RevBefore != "Revision 5" || res.RowsBefore == 0 {
		t.Fatalf("setup: revision %q with %d rule rows, want Revision 5 with rows", res.RevBefore, res.RowsBefore)
	}
	if res.RevAfter != "Revision 0" || res.RowsAfter != 0 {
		t.Errorf("after server restart UI shows %q with %d rule rows, want Revision 0 with none (stale rules kept)", res.RevAfter, res.RowsAfter)
	}
	if res.Puts != 0 {
		t.Errorf("unexpected rule PUTs: %d", res.Puts)
	}
}

// TestUIRulesIfMatchAnd412Reload verifies that the UI always sends If-Match on
// PUT /api/v1/rules using the ETag from GET /api/v1/rules, reloads the latest
// rules on 412 Precondition Failed, and sends the refreshed ETag on the next save.
func TestUIRulesIfMatchAnd412Reload(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}

	harness := uiHarnessPrelude + `
function jsonRespWithHeaders(status, body, extraHeaders) {
  const hdrs = Object.assign({ "content-type": "application/json; charset=utf-8" }, extraHeaders || {});
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => { const v = hdrs[k.toLowerCase()]; return v === undefined ? null : v; } },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

let serverRev = 5;
let serverRules = {
  schema_version: 1,
  rules: [{ id: "00000000-0000-4000-8000-000000000005", kind: "drop_metric", enabled: true, metric: "initial_metric", match_type: "exact" }]
};
const putIfMatches = [];
let getRulesCount = 0;

function predFor(rev) {
  return {
    rules_revision: rev, before_series: 2, dropped_series: 0, collapsed_series: 0,
    after_series: 2, reduction_percent: 0, before_billable_series_equiv: 2,
    alloy_projected_dpm: null, alloy_billable_series_equiv: 2,
    am_projected_series: null, am_projected_dpm: null, am_billable_series_equiv: null,
    dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1, enforce_forwarding: false, started_at: "2026-12-08T12:00:00Z", last_reset_at: null },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 2, overflow_estimated_series: 0, metric_count: 1, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: predFor(serverRev)
    });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    return jsonResp(200, {
      total: 1, page: 1, limit: 50,
      items: [{ metric_id: 1, name: "browser_metric", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 100, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }]
    });
  }
  if (path === "/api/v1/rules" && method === "GET") {
    getRulesCount++;
    return jsonRespWithHeaders(200, { ruleset: serverRules, revision: serverRev }, { etag: '"' + serverRev + '"' });
  }
  if (path === "/api/v1/rules" && method === "PUT") {
    const hdrs = (opts && opts.headers) || {};
    const ifMatch = hdrs["If-Match"] || hdrs["if-match"] || "";
    putIfMatches.push(ifMatch);
    if (!ifMatch) {
      return jsonResp(428, { error: { code: "precondition_required", message: "If-Match header is required" } });
    }
    if (ifMatch !== '"' + serverRev + '"') {
      return jsonResp(412, { error: { code: "precondition_failed", message: "rules revision does not match If-Match" } });
    }
    const body = JSON.parse(opts.body);
    serverRev++;
    serverRules = {
      schema_version: 1,
      rules: body.rules.map((r, idx) => Object.assign({ id: r.id || ("00000000-0000-4000-8000-" + String(serverRev * 100 + idx).padStart(12, "0")) }, r))
    };
    return jsonRespWithHeaders(200, { ruleset: serverRules, revision: serverRev, prediction: predFor(serverRev) }, { etag: '"' + serverRev + '"' });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document, localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }), fetch: fakeFetch,
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  location: { hash: "#overview", reload() {} }, addEventListener: () => {}
};
const context = vm.createContext({ window: windowObj, document, URLSearchParams, navigator: {}, Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Set });
vm.runInContext(appCode, context);
function flush() { return new Promise((resolve) => setImmediate(resolve)); }
async function settle() { for (let i = 0; i < 20; i++) await flush(); }

(async () => {
  await settle();
  const getCountBefore = getRulesCount;

  // Another browser updates server rules to revision 6 behind our back.
  serverRev = 6;
  serverRules = {
    schema_version: 1,
    rules: [{ id: "00000000-0000-4000-8000-000000000006", kind: "drop_metric", enabled: true, metric: "other_browser_metric", match_type: "exact" }]
  };

  // User selects browser_metric and clicks Bulk Drop while still holding ETag "5".
  const row = getOrCreate("metrics-tbody").children[0];
  if (!row) throw new Error("expected metric row");
  const cb = row.querySelectorAll("input")[0];
  const bulkDropBtn = getOrCreate("btn-bulk-drop");
  cb.checked = true;
  cb.dispatch("change");
  bulkDropBtn.dispatch("click");
  await settle();

  const revAfterConflict = getOrCreate("rules-rev-label").textContent;
  const textAfterConflict = getOrCreate("rules-list").textContent;
  const getCountAfterConflict = getRulesCount;

  // Now user clicks Bulk Drop again; UI should send refreshed If-Match: "6" and succeed.
  cb.checked = true;
  cb.dispatch("change");
  bulkDropBtn.dispatch("click");
  await settle();

  process.stdout.write(JSON.stringify({
    putIfMatches,
    getCountBefore,
    getCountAfterConflict,
    revAfterConflict,
    hasOtherBrowserMetric: textAfterConflict.includes("other_browser_metric"),
    revAfterRetry: getOrCreate("rules-rev-label").textContent,
    finalRules: serverRules.rules.map((r) => r.metric)
  }));
})().catch((err) => { process.stderr.write(String(err && err.stack || err) + "\n"); process.exit(1); });
`

	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("node 412 harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}
	var res struct {
		PutIfMatches          []string `json:"putIfMatches"`
		GetCountBefore        int      `json:"getCountBefore"`
		GetCountAfterConflict int      `json:"getCountAfterConflict"`
		RevAfterConflict      string   `json:"revAfterConflict"`
		HasOtherBrowserMetric bool     `json:"hasOtherBrowserMetric"`
		RevAfterRetry         string   `json:"revAfterRetry"`
		FinalRules            []string `json:"finalRules"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}
	if len(res.PutIfMatches) != 2 || res.PutIfMatches[0] != `"5"` || res.PutIfMatches[1] != `"6"` {
		t.Fatalf("put If-Match headers = %v, want [\"5\" \"6\"]", res.PutIfMatches)
	}
	if res.GetCountAfterConflict <= res.GetCountBefore {
		t.Errorf("expected GET /api/v1/rules reload after 412 (before=%d, after=%d)", res.GetCountBefore, res.GetCountAfterConflict)
	}
	if res.RevAfterConflict != "Revision 6" || !res.HasOtherBrowserMetric {
		t.Errorf("after 412 reload: rev=%q hasOtherBrowserMetric=%v, want Revision 6 and true", res.RevAfterConflict, res.HasOtherBrowserMetric)
	}
	if res.RevAfterRetry != "Revision 7" {
		t.Errorf("after retry: rev=%q, want Revision 7", res.RevAfterRetry)
	}
	if len(res.FinalRules) != 2 || res.FinalRules[0] != "other_browser_metric" || res.FinalRules[1] != "browser_metric" {
		t.Errorf("final server rules = %v, want [other_browser_metric browser_metric]", res.FinalRules)
	}
}

func TestAppJSBootstrapPollingAndSearchCoordination(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	runBootCount := func(hash string) map[string]int {
		harness := uiHarnessPrelude + "\nconst bootHash = " + strconv.Quote(hash) + ";\n" + `
const counts = { summary: 0, rules: 0, metrics: 0, labels: 0, labelDetail: 0, alloy: 0 };
async function fetch(path) {
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/summary") {
    counts.summary++;
    return jsonResp(200, {
      workspace: { included_dpm: 1, started_at: "2026-12-26T00:00:00Z" },
      ingest: { metric_count: 1, captured_series: 2 },
      prediction: { rules_revision: 0, dropped_by_rule: {}, collapsed_by_rule: {}, mutated_by_rule: {}, collision_warnings: [] }
    });
  }
  if (path === "/api/v1/rules") {
    counts.rules++;
    return jsonResp(200, { revision: 0, ruleset: { schema_version: 1, rules: [] } });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    counts.metrics++;
    return jsonResp(200, { total: 1, items: [{ metric_id: 1, name: "m1", type: "counter", active_series: 2, after_series: 2 }] });
  }
  if (path.startsWith("/api/v1/labels?")) {
    counts.labels++;
    return jsonResp(200, { total: 1, items: [{ label_id: 1, name: "env", distinct_values: 2, metric_count: 1 }] });
  }
  if (path.startsWith("/api/v1/labels/1?")) {
    counts.labelDetail++;
    return jsonResp(200, { label: { label_id: 1, name: "env", distinct_values: 2, metric_count: 1 }, top_values: [], metrics: [] });
  }
  if (path.startsWith("/api/v1/emit/alloy")) {
    counts.alloy++;
    return jsonResp(200, { content: "// alloy" });
  }
  throw new Error("unexpected request: " + path);
}
const windowObj = {
  document,
  fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: bootHash, origin: "http://127.0.0.1:8080" },
  addEventListener: () => {}
};
vm.runInNewContext(appCode, {
  window: windowObj, document, URLSearchParams, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Date, AbortController
});
const flush = () => new Promise((r) => setImmediate(r));
(async () => {
  for (let i = 0; i < 20; i++) await flush();
  process.stdout.write(JSON.stringify(counts));
})().catch((err) => { process.stderr.write(String(err && err.stack || err) + "\n"); process.exit(1); });
`

		cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
		cmd.Stdin = bytes.NewReader(appJSBody)
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout = &outBuf
		cmd.Stderr = &errBuf
		if err := cmd.Run(); err != nil {
			t.Fatalf("boot harness %s failed: %v\nstderr:\n%s", hash, err, errBuf.String())
		}
		var counts map[string]int
		if err := json.Unmarshal(outBuf.Bytes(), &counts); err != nil {
			t.Fatalf("decode boot counts for %s (%q): %v", hash, outBuf.String(), err)
		}
		return counts
	}

	if got := runBootCount("#overview"); got["metrics"] != 1 {
		t.Errorf("#overview bootstrap metrics requests = %d, want 1", got["metrics"])
	}
	if got := runBootCount("#labels"); got["labels"] != 1 {
		t.Errorf("#labels bootstrap labels requests = %d, want 1", got["labels"])
	}
	if got := runBootCount("#output"); got["alloy"] != 1 {
		t.Errorf("#output bootstrap alloy requests = %d, want 1", got["alloy"])
	}
	if got := runBootCount("#rules"); got["rules"] != 1 {
		t.Errorf("#rules bootstrap rules requests = %d, want 1", got["rules"])
	}

	// Main coordination scenario: polling single-flight, visibilitychange coalescing,
	// server restart serialisation, debounced search, AbortController cancellation,
	// stale out-of-order response discard, and workspace reset abort.
	mainHarness := uiHarnessPrelude + `
const docListeners = Object.create(null);
document.addEventListener = (ev, fn) => {
  if (!docListeners[ev]) docListeners[ev] = [];
  docListeners[ev].push(fn);
};
getOrCreate("labels-sort").value = "values_desc";

let pollCallback = null;
let nextTimerId = 1;
const pendingTimers = new Map();
function runDebounceTimers() {
  const toRun = [];
  for (const [id, entry] of pendingTimers.entries()) {
    if (entry.ms >= 150 && entry.ms <= 500) {
      pendingTimers.delete(id);
      toRun.push(entry.fn);
    }
  }
  for (const fn of toRun) fn();
}
function debounceTimerCount() {
  let n = 0;
  for (const entry of pendingTimers.values()) {
    if (entry.ms >= 150 && entry.ms <= 500) n++;
  }
  return n;
}

let startedAt = "2026-12-26T00:00:00Z";
let summaryCount = 0;
let inFlightSummary = 0;
let maxConcurrentSummary = 0;
let summaryGate = null;

const metricsReqs = [];
const labelsReqs = [];
const gatedMetrics = new Map();
const gatedLabels = new Map();

function makeMetricItem(id, name) {
  return { metric_id: id, name, type: "counter", active_series: 4, after_series: 4 };
}
function makeLabelItem(id, name) {
  return { label_id: id, name, distinct_values: 4, metric_count: 1 };
}

async function fetch(path, opts) {
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/workspace/reset" && opts?.method === "POST") return jsonResp(200, {});
  if (path === "/api/v1/summary") {
    summaryCount++;
    inFlightSummary++;
    if (inFlightSummary > maxConcurrentSummary) maxConcurrentSummary = inFlightSummary;
    try {
      if (summaryGate) {
        await summaryGate;
      }
      return jsonResp(200, {
        workspace: { included_dpm: 1, started_at: startedAt },
        ingest: { metric_count: 2, captured_series: 8 },
        prediction: { rules_revision: 0, dropped_by_rule: {}, collapsed_by_rule: {}, mutated_by_rule: {}, collision_warnings: [] }
      });
    } finally {
      inFlightSummary--;
    }
  }
  if (path === "/api/v1/rules") {
    return jsonResp(200, { revision: 0, ruleset: { schema_version: 1, rules: [] } });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    const q = new URLSearchParams(path.split("?")[1]).get("q") || "";
    const rec = { path, q, signal: opts?.signal || null };
    metricsReqs.push(rec);
    if (gatedMetrics.has(q)) {
      const gate = gatedMetrics.get(q);
      gatedMetrics.delete(q);
      await gate;
    }
    return jsonResp(200, { total: 1, items: [makeMetricItem(q.length + 1, "metric_" + (q || "all"))] });
  }
  if (path.startsWith("/api/v1/labels?")) {
    const q = new URLSearchParams(path.split("?")[1]).get("q") || "";
    const rec = { path, q, signal: opts?.signal || null };
    labelsReqs.push(rec);
    if (gatedLabels.has(q)) {
      const gate = gatedLabels.get(q);
      gatedLabels.delete(q);
      await gate;
    }
    return jsonResp(200, { total: 1, items: [makeLabelItem(q.length + 1, "label_" + (q || "all"))] });
  }
  if (path.startsWith("/api/v1/labels/")) {
    return jsonResp(200, { label: makeLabelItem(1, "label_all"), top_values: [], metrics: [] });
  }
  throw new Error("unexpected request: " + path);
}

const windowObj = {
  document,
  fetch,
  AbortController,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: (fn, ms) => { if (ms === 5000) pollCallback = fn; return 1; },
  clearInterval: () => {},
  setTimeout: (fn, ms) => { const id = nextTimerId++; pendingTimers.set(id, { fn, ms }); return id; },
  clearTimeout: (id) => { pendingTimers.delete(id); },
  location: { hash: "#overview", origin: "http://127.0.0.1:8080" },
  addEventListener: () => {}
};

vm.runInNewContext(appCode, {
  window: windowObj, document, URLSearchParams, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Date, AbortController
});

const flush = () => new Promise((r) => setImmediate(r));
async function settle(n = 20) { for (let i = 0; i < n; i++) await flush(); }

(async () => {
  await settle();
  if (typeof pollCallback !== "function") throw new Error("expected 5s poll callback");

  // 1. Slow refreshAll + poll ticks + visibilitychange coalescing.
  let releaseSlowSummary;
  summaryGate = new Promise((r) => { releaseSlowSummary = r; });
  const summaryBeforeSlow = summaryCount;
  pollCallback();
  await flush();
  pollCallback();
  pollCallback();
  for (let i = 0; i < 3; i++) {
    for (const fn of (docListeners["visibilitychange"] || [])) fn();
  }
  await flush();
  const concurrentWhileSlow = maxConcurrentSummary;
  summaryGate = null;
  releaseSlowSummary();
  await settle();
  const summaryAfterSlow = summaryCount - summaryBeforeSlow;

  // 2. Server restart inside loadSummary must reset and complete one clean follow-up refresh.
  const summaryBeforeRestart = summaryCount;
  startedAt = "2026-12-26T01:00:00Z";
  pollCallback();
  await settle();
  const summaryAfterRestart = summaryCount - summaryBeforeRestart;
  const restartBannerHidden = getOrCreate("banner-error").hidden;
  const restartPollText = getOrCreate("poll-status").textContent;

  // 3. Metrics search debounce + AbortController + stale response discard + discrete action cancel.
  metricsReqs.length = 0;
  const mSearch = getOrCreate("metrics-search");
  for (const v of ["a", "ab", "abc"]) {
    mSearch.value = v;
    mSearch.dispatch("input");
  }
  const metricsReqsBeforeDebounce = metricsReqs.length;
  runDebounceTimers();
  await settle();
  const metricsQueriesAfterDebounce = metricsReqs.map((r) => r.q);

  metricsReqs.length = 0;
  let releaseSlowMetric;
  gatedMetrics.set("slow1", new Promise((r) => { releaseSlowMetric = r; }));
  mSearch.value = "slow1";
  mSearch.dispatch("input");
  runDebounceTimers();
  await flush();
  const slowMetricSignal = metricsReqs[0]?.signal;

  mSearch.value = "fast2";
  mSearch.dispatch("input");
  runDebounceTimers();
  await settle();
  const slowMetricAbortedOnNewSearch = Boolean(slowMetricSignal && slowMetricSignal.aborted);
  // Now resolve stale "slow1" response AFTER "fast2" already rendered (simulating late arrival).
  releaseSlowMetric();
  await settle();
  const metricsTextAfterLateStale = getOrCreate("metrics-tbody").textContent;
  const metricsErrorBannerHidden = getOrCreate("banner-error").hidden;

  // Discrete filter cancels pending search timer without duplicating request.
  metricsReqs.length = 0;
  mSearch.value = "xyz";
  mSearch.dispatch("input");
  const pendingBeforeDiscrete = debounceTimerCount();
  getOrCreate("btn-metrics-overflow-only").dispatch("click");
  await settle();
  const pendingAfterDiscrete = debounceTimerCount();
  runDebounceTimers();
  await settle();
  const metricsReqsAfterDiscrete = metricsReqs.map((r) => r.q);

  // 4. Labels search debounce + AbortController + stale discard.
  getOrCreate("tab-labels").dispatch("click");
  await settle();
  labelsReqs.length = 0;
  const lSearch = getOrCreate("labels-search");
  for (const v of ["e", "en", "env"]) {
    lSearch.value = v;
    lSearch.dispatch("input");
  }
  const labelsReqsBeforeDebounce = labelsReqs.length;
  runDebounceTimers();
  await settle();
  const labelsQueriesAfterDebounce = labelsReqs.map((r) => r.q);

  labelsReqs.length = 0;
  let releaseSlowLabel;
  gatedLabels.set("slow_lbl", new Promise((r) => { releaseSlowLabel = r; }));
  lSearch.value = "slow_lbl";
  lSearch.dispatch("input");
  runDebounceTimers();
  await flush();
  const slowLabelSignal = labelsReqs[0]?.signal;

  lSearch.value = "fast_lbl";
  lSearch.dispatch("input");
  runDebounceTimers();
  await settle();
  const slowLabelAbortedOnNewSearch = Boolean(slowLabelSignal && slowLabelSignal.aborted);
  releaseSlowLabel();
  await settle();
  const labelsTextAfterLateStale = getOrCreate("labels-tbody").textContent;
  const labelsErrorBannerHidden = getOrCreate("banner-error").hidden;

  // 5. Workspace reset aborts in-flight search request cleanly with no error banner.
  getOrCreate("tab-overview").dispatch("click");
  await settle();
  metricsReqs.length = 0;
  let releaseResetMetric;
  gatedMetrics.set("inflight_reset", new Promise((r) => { releaseResetMetric = r; }));
  mSearch.value = "inflight_reset";
  mSearch.dispatch("input");
  runDebounceTimers();
  await flush();
  const resetSignal = metricsReqs[0]?.signal;
  getOrCreate("btn-confirm-reset").dispatch("click");
  await settle();
  const abortedOnReset = Boolean(resetSignal && resetSignal.aborted);
  releaseResetMetric();
  await settle();
  const resetErrorBannerHidden = getOrCreate("banner-error").hidden;

  process.stdout.write(JSON.stringify({
    concurrentWhileSlow,
    summaryAfterSlow,
    summaryAfterRestart,
    restartBannerHidden,
    restartPollText,
    metricsReqsBeforeDebounce,
    metricsQueriesAfterDebounce,
    slowMetricAbortedOnNewSearch,
    metricsTextAfterLateStale,
    metricsErrorBannerHidden,
    pendingBeforeDiscrete,
    pendingAfterDiscrete,
    metricsReqsAfterDiscrete,
    labelsReqsBeforeDebounce,
    labelsQueriesAfterDebounce,
    slowLabelAbortedOnNewSearch,
    labelsTextAfterLateStale,
    labelsErrorBannerHidden,
    abortedOnReset,
    resetErrorBannerHidden
  }));
})().catch((err) => { process.stderr.write(String(err && err.stack || err) + "\n"); process.exit(1); });
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", mainHarness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("main coordination harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		ConcurrentWhileSlow          int      `json:"concurrentWhileSlow"`
		SummaryAfterSlow             int      `json:"summaryAfterSlow"`
		SummaryAfterRestart          int      `json:"summaryAfterRestart"`
		RestartBannerHidden          bool     `json:"restartBannerHidden"`
		RestartPollText              string   `json:"restartPollText"`
		MetricsReqsBeforeDebounce    int      `json:"metricsReqsBeforeDebounce"`
		MetricsQueriesAfterDebounce  []string `json:"metricsQueriesAfterDebounce"`
		SlowMetricAbortedOnNewSearch bool     `json:"slowMetricAbortedOnNewSearch"`
		MetricsTextAfterLateStale    string   `json:"metricsTextAfterLateStale"`
		MetricsErrorBannerHidden     bool     `json:"metricsErrorBannerHidden"`
		PendingBeforeDiscrete        int      `json:"pendingBeforeDiscrete"`
		PendingAfterDiscrete         int      `json:"pendingAfterDiscrete"`
		MetricsReqsAfterDiscrete     []string `json:"metricsReqsAfterDiscrete"`
		LabelsReqsBeforeDebounce     int      `json:"labelsReqsBeforeDebounce"`
		LabelsQueriesAfterDebounce   []string `json:"labelsQueriesAfterDebounce"`
		SlowLabelAbortedOnNewSearch  bool     `json:"slowLabelAbortedOnNewSearch"`
		LabelsTextAfterLateStale     string   `json:"labelsTextAfterLateStale"`
		LabelsErrorBannerHidden      bool     `json:"labelsErrorBannerHidden"`
		AbortedOnReset               bool     `json:"abortedOnReset"`
		ResetErrorBannerHidden       bool     `json:"resetErrorBannerHidden"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode main coordination output %q: %v", outBuf.String(), err)
	}

	if res.ConcurrentWhileSlow != 1 {
		t.Errorf("max concurrent summary requests during slow poll = %d, want 1", res.ConcurrentWhileSlow)
	}
	if res.SummaryAfterSlow != 2 {
		t.Errorf("summary requests across slow poll + coalesced visibilitychange = %d, want 2", res.SummaryAfterSlow)
	}
	if res.SummaryAfterRestart != 2 || !res.RestartBannerHidden || !strings.Contains(res.RestartPollText, "Live") {
		t.Errorf("server restart refresh: count=%d bannerHidden=%v poll=%q, want 2/true/Live",
			res.SummaryAfterRestart, res.RestartBannerHidden, res.RestartPollText)
	}
	if res.MetricsReqsBeforeDebounce != 0 {
		t.Errorf("metrics requests before debounce timer = %d, want 0", res.MetricsReqsBeforeDebounce)
	}
	if len(res.MetricsQueriesAfterDebounce) != 1 || res.MetricsQueriesAfterDebounce[0] != "abc" {
		t.Errorf("metrics queries after debounce = %v, want [abc]", res.MetricsQueriesAfterDebounce)
	}
	if !res.SlowMetricAbortedOnNewSearch {
		t.Errorf("expected superseded metrics search request to be aborted")
	}
	if !strings.Contains(res.MetricsTextAfterLateStale, "metric_fast2") || strings.Contains(res.MetricsTextAfterLateStale, "metric_slow1") {
		t.Errorf("metrics table after late stale response = %q, want metric_fast2 without metric_slow1", res.MetricsTextAfterLateStale)
	}
	if !res.MetricsErrorBannerHidden {
		t.Errorf("expected error banner hidden after aborted metrics search")
	}
	if res.PendingBeforeDiscrete != 1 || res.PendingAfterDiscrete != 0 || len(res.MetricsReqsAfterDiscrete) != 1 || res.MetricsReqsAfterDiscrete[0] != "xyz" {
		t.Errorf("discrete cancel: before=%d after=%d reqs=%v, want 1/0/[xyz]",
			res.PendingBeforeDiscrete, res.PendingAfterDiscrete, res.MetricsReqsAfterDiscrete)
	}
	if res.LabelsReqsBeforeDebounce != 0 {
		t.Errorf("labels requests before debounce timer = %d, want 0", res.LabelsReqsBeforeDebounce)
	}
	if len(res.LabelsQueriesAfterDebounce) != 1 || res.LabelsQueriesAfterDebounce[0] != "env" {
		t.Errorf("labels queries after debounce = %v, want [env]", res.LabelsQueriesAfterDebounce)
	}
	if !res.SlowLabelAbortedOnNewSearch {
		t.Errorf("expected superseded labels search request to be aborted")
	}
	if !strings.Contains(res.LabelsTextAfterLateStale, "label_fast_lbl") || strings.Contains(res.LabelsTextAfterLateStale, "label_slow_lbl") {
		t.Errorf("labels table after late stale response = %q, want label_fast_lbl without label_slow_lbl", res.LabelsTextAfterLateStale)
	}
	if !res.LabelsErrorBannerHidden {
		t.Errorf("expected error banner hidden after aborted labels search")
	}
	if !res.AbortedOnReset || !res.ResetErrorBannerHidden {
		t.Errorf("workspace reset abort: aborted=%v bannerHidden=%v, want true/true",
			res.AbortedOnReset, res.ResetErrorBannerHidden)
	}

	// Verify monotonic sequence fallback when AbortController is absent.
	noAbortHarness := uiHarnessPrelude + `
let gatedSlow;
async function fetch(path) {
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1, started_at: "2026-12-26T00:00:00Z" },
      ingest: { metric_count: 1, captured_series: 2 },
      prediction: { rules_revision: 0, dropped_by_rule: {}, collapsed_by_rule: {}, mutated_by_rule: {}, collision_warnings: [] }
    });
  }
  if (path === "/api/v1/rules") return jsonResp(200, { revision: 0, ruleset: { schema_version: 1, rules: [] } });
  if (path.startsWith("/api/v1/metrics?")) {
    const q = new URLSearchParams(path.split("?")[1]).get("q") || "";
    if (q === "slow") await new Promise((r) => { gatedSlow = r; });
    return jsonResp(200, { total: 1, items: [{ metric_id: 1, name: "metric_" + (q || "init"), type: "counter", active_series: 2, after_series: 2 }] });
  }
  throw new Error("unexpected request: " + path);
}
const timers = [];
const windowObj = {
  document, fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1, clearInterval: () => {},
  setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; },
  clearTimeout: () => {},
  location: { hash: "#overview", origin: "http://127.0.0.1:8080" },
  addEventListener: () => {}
};
vm.runInNewContext(appCode, {
  window: windowObj, document, URLSearchParams, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Date
});
const flush = () => new Promise((r) => setImmediate(r));
(async () => {
  for (let i = 0; i < 15; i++) await flush();
  const s = getOrCreate("metrics-search");
  s.value = "slow"; s.dispatch("input");
  timers.splice(0).forEach((t) => { if (t.ms < 1000) t.fn(); });
  await flush();
  s.value = "fast"; s.dispatch("input");
  timers.splice(0).forEach((t) => { if (t.ms < 1000) t.fn(); });
  for (let i = 0; i < 15; i++) await flush();
  gatedSlow();
  for (let i = 0; i < 15; i++) await flush();
  process.stdout.write(getOrCreate("metrics-tbody").textContent);
})().catch((err) => { process.stderr.write(String(err && err.stack || err) + "\n"); process.exit(1); });
`
	noAbortCmd := exec.CommandContext(t.Context(), nodeBin, "-e", noAbortHarness)
	noAbortCmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := noAbortCmd.CombinedOutput(); err != nil {
		t.Fatalf("no-AbortController harness failed: %v\n%s", err, out)
	} else if !strings.Contains(string(out), "metric_fast") || strings.Contains(string(out), "metric_slow") {
		t.Errorf("without AbortController, metrics table = %q, want metric_fast without metric_slow", string(out))
	}
}

func TestAppJSRulesDeleteAndMoveFocus(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	harness := uiHarnessPrelude + `
const replaceChildren = FakeElement.prototype.replaceChildren;
FakeElement.prototype.focus = function () {
  if (!this.disabled && !this.hidden) document.activeElement = this;
};
FakeElement.prototype.replaceChildren = function (...nodes) {
  if (this !== document.activeElement && this.contains(document.activeElement)) {
    document.activeElement = document.body;
  }
  replaceChildren.call(this, ...nodes);
};
const querySelectorAll = FakeElement.prototype.querySelectorAll;
FakeElement.prototype.querySelectorAll = function (selector) {
  const attr = /^\[([\w-]+)\]$/.exec(selector);
  if (!attr) return querySelectorAll.call(this, selector);
  const matches = [];
  const walk = (node) => {
    for (const child of node.children) {
      if (typeof child === "string") continue;
      if (child.getAttribute(attr[1]) !== null) matches.push(child);
      walk(child);
    }
  };
  walk(this);
  return matches;
};

let serverRev = 0;
let serverRules = {
  schema_version: 1,
  rules: [
    { id: "r0", kind: "drop_metric", metric: "m0", match_type: "exact", enabled: true },
    { id: "r1", kind: "drop_metric", metric: "m1", match_type: "exact", enabled: true },
    { id: "r2", kind: "drop_metric", metric: "m2", match_type: "exact", enabled: true }
  ]
};
let putGate = null;
let pollCallback = null;

async function fetch(path, opts) {
  const method = (opts?.method || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1, started_at: "2026-12-26T00:00:00Z", last_reset_at: null },
      ingest: { metric_count: 3, captured_series: 3 },
      prediction: { rules_revision: serverRev, dropped_by_rule: {}, collapsed_by_rule: {}, mutated_by_rule: {}, collision_warnings: [] }
    });
  }
  if (path === "/api/v1/rules" && method === "GET") {
    return jsonResp(200, { revision: serverRev, ruleset: serverRules });
  }
  if (path === "/api/v1/rules" && method === "PUT") {
    if (putGate) {
      const g = putGate;
      putGate = null;
      await g;
    }
    const body = JSON.parse(opts.body);
    serverRev++;
    serverRules = { schema_version: 1, rules: body.rules };
    return jsonResp(200, {
      revision: serverRev,
      ruleset: serverRules,
      prediction: { rules_revision: serverRev, dropped_by_rule: {}, collapsed_by_rule: {}, mutated_by_rule: {}, collision_warnings: [] }
    });
  }
  throw new Error("unexpected request: " + path);
}

const windowObj = {
  document,
  fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: (fn, ms) => { if (ms === 5000) pollCallback = fn; return 1; },
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  location: { hash: "#rules", origin: "http://127.0.0.1:8080" },
  addEventListener: () => {}
};

vm.runInNewContext(appCode, {
  window: windowObj, document, URLSearchParams, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Date
});

const flush = () => new Promise((r) => setImmediate(r));
async function settle(n = 20) { for (let i = 0; i < n; i++) await flush(); }

function ruleFocusKey() {
  return document.activeElement?.getAttribute?.("data-table-focus") || document.activeElement?.id || "";
}
function findRuleControl(key) {
  return getOrCreate("rules-list").querySelectorAll("[data-table-focus]").find((el) => el.getAttribute("data-table-focus") === key);
}

(async () => {
  await settle();

  // 1. Delete middle rule (r1): focus moves to next rule's Delete button (delete:r2).
  const delR1 = findRuleControl("delete:r1");
  delR1.focus();
  delR1.dispatch("click");
  await settle();
  const afterDeleteMiddle = ruleFocusKey();

  // 2. Delete last rule (r2): focus moves to previous rule's Delete button (delete:r0).
  const delR2 = findRuleControl("delete:r2");
  delR2.focus();
  delR2.dispatch("click");
  await settle();
  const afterDeleteLast = ruleFocusKey();

  // 3. Delete only remaining rule (r0): focus moves to Undo delete (visible).
  const delR0 = findRuleControl("delete:r0");
  delR0.focus();
  delR0.dispatch("click");
  await settle();
  const afterDeleteOnly = ruleFocusKey();

  // 4. Remote empty update when Undo is hidden: focus falls back to Add rule (#btn-toggle-add-rule).
  serverRev++;
  serverRules = { schema_version: 1, rules: [{ id: "r9", kind: "drop_metric", metric: "m9", match_type: "exact", enabled: true }] };
  pollCallback();
  await settle();
  const delR9 = findRuleControl("delete:r9");
  delR9.focus();
  serverRev++;
  serverRules = { schema_version: 1, rules: [] };
  pollCallback();
  await settle();
  const afterRemoteEmpty = ruleFocusKey();

  // 5. Move focus away while DELETE PUT is in flight: focus is not stolen back into the table.
  serverRev++;
  serverRules = {
    schema_version: 1,
    rules: [
      { id: "rA", kind: "drop_metric", metric: "mA", match_type: "exact", enabled: true },
      { id: "rB", kind: "drop_metric", metric: "mB", match_type: "exact", enabled: true }
    ]
  };
  pollCallback();
  await settle();
  const delRA = findRuleControl("delete:rA");
  delRA.focus();
  let releasePut;
  putGate = new Promise((r) => { releasePut = r; });
  delRA.dispatch("click");
  await flush();
  getOrCreate("btn-refresh").focus();
  releasePut();
  await settle();
  const afterMovedFocusAway = ruleFocusKey();

  // 6. Move-up reaching index 0 disables up:rD; focus moves to down:rD instead of document.body.
  serverRev++;
  serverRules = {
    schema_version: 1,
    rules: [
      { id: "rC", kind: "drop_metric", metric: "mC", match_type: "exact", enabled: true },
      { id: "rD", kind: "drop_metric", metric: "mD", match_type: "exact", enabled: true }
    ]
  };
  pollCallback();
  await settle();
  const upRD = findRuleControl("up:rD");
  upRD.focus();
  upRD.dispatch("click");
  await settle();
  const afterMoveUpToTop = ruleFocusKey();

  // 7. Move-down reaching last index disables down:rD; focus moves to up:rD instead of document.body.
  const downRD = findRuleControl("down:rD");
  downRD.focus();
  downRD.dispatch("click");
  await settle();
  const afterMoveDownToBottom = ruleFocusKey();

  process.stdout.write(JSON.stringify({
    afterDeleteMiddle,
    afterDeleteLast,
    afterDeleteOnly,
    afterRemoteEmpty,
    afterMovedFocusAway,
    afterMoveUpToTop,
    afterMoveDownToBottom
  }));
})().catch((err) => { process.stderr.write(String(err && err.stack || err) + "\n"); process.exit(1); });
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("rules focus harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		AfterDeleteMiddle     string `json:"afterDeleteMiddle"`
		AfterDeleteLast       string `json:"afterDeleteLast"`
		AfterDeleteOnly       string `json:"afterDeleteOnly"`
		AfterRemoteEmpty      string `json:"afterRemoteEmpty"`
		AfterMovedFocusAway   string `json:"afterMovedFocusAway"`
		AfterMoveUpToTop      string `json:"afterMoveUpToTop"`
		AfterMoveDownToBottom string `json:"afterMoveDownToBottom"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode rules focus output %q: %v", outBuf.String(), err)
	}

	if res.AfterDeleteMiddle != "delete:r2" {
		t.Errorf("after deleting middle rule, focus = %q, want %q", res.AfterDeleteMiddle, "delete:r2")
	}
	if res.AfterDeleteLast != "delete:r0" {
		t.Errorf("after deleting last rule, focus = %q, want %q", res.AfterDeleteLast, "delete:r0")
	}
	if res.AfterDeleteOnly != "btn-undo-delete-rule" {
		t.Errorf("after deleting only rule, focus = %q, want %q", res.AfterDeleteOnly, "btn-undo-delete-rule")
	}
	if res.AfterRemoteEmpty != "btn-toggle-add-rule" {
		t.Errorf("after remote empty update, focus = %q, want %q", res.AfterRemoteEmpty, "btn-toggle-add-rule")
	}
	if res.AfterMovedFocusAway != "btn-refresh" {
		t.Errorf("after moving focus away before PUT completed, focus = %q, want %q", res.AfterMovedFocusAway, "btn-refresh")
	}
	if res.AfterMoveUpToTop != "down:rD" {
		t.Errorf("after moving rule up to top, focus = %q, want %q", res.AfterMoveUpToTop, "down:rD")
	}
	if res.AfterMoveDownToBottom != "up:rD" {
		t.Errorf("after moving rule down to bottom, focus = %q, want %q", res.AfterMoveDownToBottom, "up:rD")
	}
}

func TestAppJSStickySelectionBarRevealsFocusedControls(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	harness := uiHarnessPrelude + `
const replaceChildren = FakeElement.prototype.replaceChildren;
FakeElement.prototype.focus = function () {
  if (!this.disabled && !this.hidden) document.activeElement = this;
};
FakeElement.prototype.replaceChildren = function (...nodes) {
  if (this !== document.activeElement && this.contains(document.activeElement)) {
    document.activeElement = document.body;
  }
  replaceChildren.call(this, ...nodes);
};

const overview = getOrCreate("view-overview");
const tableWrap = getOrCreate("metrics-table-wrap");
const tableScroller = new FakeElement("div", "");
tableScroller.className = "table-wrap";
tableScroller.setAttribute("tabindex", "0");
const selectAll = getOrCreate("metrics-select-all");
selectAll.tagName = "INPUT";
selectAll.type = "checkbox";
const tbody = getOrCreate("metrics-tbody");
tbody.tagName = "TBODY";
tableScroller.append(selectAll, tbody);
tableWrap.append(tableScroller);
const pager = getOrCreate("metrics-pager");
const selectionBar = getOrCreate("metrics-selection-bar");
selectionBar.hidden = true;
overview.append(tableWrap, pager, selectionBar);

const heightUpdates = [];
overview.style.setProperty = (property, value) => {
  if (property === "--selection-bar-height") heightUpdates.push(value);
};

let barHeight = 60;
let barRectHeight = 60;
let barTop = 660;
let barBottom = 720;
Object.defineProperty(selectionBar, "offsetHeight", {
  get() { return selectionBar.hidden ? 0 : barHeight; }
});
selectionBar.getBoundingClientRect = () =>
  selectionBar.hidden
    ? { top: 0, bottom: 0, height: 0 }
    : { top: barTop, bottom: barBottom, height: barRectHeight };

const scrollCalls = [];
FakeElement.prototype.scrollIntoView = function (opts) {
  scrollCalls.push({
    target: this.getAttribute("data-table-focus") || this.id || this.className || this.tagName,
    block: opts?.block || ""
  });
};

let resizeCallback = null;
class ResizeObserver {
  constructor(cb) { this.cb = cb; }
  observe(el) { if (el === selectionBar) resizeCallback = () => this.cb(); }
}

const items = [
  { metric_id: 1, name: "metric_alpha", type: "counter", active_series: 10, after_series: 10 },
  { metric_id: 2, name: "metric_beta", type: "counter", active_series: 8, after_series: 8 }
];

async function fetch(path) {
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1, started_at: "2026-12-26T00:00:00Z", last_reset_at: null },
      ingest: { metric_count: items.length, captured_series: 18 },
      prediction: { rules_revision: 0, dropped_by_rule: {}, collapsed_by_rule: {}, mutated_by_rule: {}, collision_warnings: [] }
    });
  }
  if (path === "/api/v1/rules") return jsonResp(200, { revision: 0, ruleset: { schema_version: 1, rules: [] } });
  if (path.startsWith("/api/v1/metrics?")) return jsonResp(200, { total: items.length, items });
  throw new Error("unexpected request: " + path);
}

const windowObj = {
  document,
  fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: () => 1,
  clearTimeout: () => {},
  ResizeObserver,
  location: { hash: "#overview", origin: "http://127.0.0.1:8080" },
  addEventListener: () => {}
};

vm.runInNewContext(appCode, {
  window: windowObj, document, URLSearchParams, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Date
});

const flush = () => new Promise((r) => setImmediate(r));
async function settle(n = 20) { for (let i = 0; i < n; i++) await flush(); }
function findControl(key) {
  for (const row of tbody.children) {
    for (const el of row.querySelectorAll("input").concat(row.querySelectorAll("a"))) {
      if (el.getAttribute("data-table-focus") === key) return el;
    }
  }
  return null;
}

(async () => {
  await settle();

  // 1. Checking a row checkbox near the bottom of the viewport synchronously updates
  // --selection-bar-height and scrolls the obscured checkbox into view.
  const cbBottom = findControl("select:2");
  cbBottom.getBoundingClientRect = () => ({ top: 668, bottom: 684, height: 16 });
  cbBottom.focus();
  cbBottom.checked = true;
  cbBottom.dispatch("change");
  const syncHeightOnShow = heightUpdates[heightUpdates.length - 1] || "";
  const scrollOnShow = scrollCalls.slice();

  // 2. Checking a checkbox well above the sticky bar does not scroll.
  getOrCreate("btn-bulk-clear").dispatch("click");
  scrollCalls.length = 0;
  const cbTop = findControl("select:1");
  cbTop.getBoundingClientRect = () => ({ top: 180, bottom: 196, height: 16 });
  cbTop.focus();
  cbTop.checked = true;
  cbTop.dispatch("change");
  const scrollWhenClear = scrollCalls.slice();

  // 3. Toggling select-all near the bottom of the viewport also reveals it.
  getOrCreate("btn-bulk-clear").dispatch("click");
  scrollCalls.length = 0;
  selectAll.getBoundingClientRect = () => ({ top: 665, bottom: 681, height: 16 });
  selectAll.focus();
  selectAll.checked = true;
  selectAll.dispatch("change");
  const scrollOnSelectAll = scrollCalls.slice();

  // 4. When the selection bar grows taller and covers a focused link, ResizeObserver reveals it.
  scrollCalls.length = 0;
  const linkBottom = findControl("open:1");
  linkBottom.getBoundingClientRect = () => ({ top: 632, bottom: 652, height: 20 });
  linkBottom.focus();
  barHeight = 100;
  barRectHeight = 100;
  barTop = 620;
  resizeCallback?.();
  const heightAfterGrow = heightUpdates[heightUpdates.length - 1] || "";
  const scrollOnGrow = scrollCalls.slice();

  // 5. Subpixel selection bar height rounds up, and focusing .table-wrap itself does not scroll.
  scrollCalls.length = 0;
  barHeight = 99;
  barRectHeight = 99.4;
  barTop = 620.6;
  tableScroller.getBoundingClientRect = () => ({ top: 180, bottom: 710, height: 530 });
  tableScroller.focus();
  resizeCallback?.();
  const heightAfterSubpixel = heightUpdates[heightUpdates.length - 1] || "";
  const scrollOnTableWrap = scrollCalls.slice();

  process.stdout.write(JSON.stringify({
    syncHeightOnShow,
    scrollOnShow,
    scrollWhenClear,
    scrollOnSelectAll,
    heightAfterGrow,
    scrollOnGrow,
    heightAfterSubpixel,
    scrollOnTableWrap
  }));
})().catch((err) => { process.stderr.write(String(err && err.stack || err) + "\n"); process.exit(1); });
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("sticky selection bar focus harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		SyncHeightOnShow string `json:"syncHeightOnShow"`
		ScrollOnShow     []struct {
			Target string `json:"target"`
			Block  string `json:"block"`
		} `json:"scrollOnShow"`
		ScrollWhenClear []struct {
			Target string `json:"target"`
			Block  string `json:"block"`
		} `json:"scrollWhenClear"`
		ScrollOnSelectAll []struct {
			Target string `json:"target"`
			Block  string `json:"block"`
		} `json:"scrollOnSelectAll"`
		HeightAfterGrow string `json:"heightAfterGrow"`
		ScrollOnGrow    []struct {
			Target string `json:"target"`
			Block  string `json:"block"`
		} `json:"scrollOnGrow"`
		HeightAfterSubpixel string `json:"heightAfterSubpixel"`
		ScrollOnTableWrap   []struct {
			Target string `json:"target"`
			Block  string `json:"block"`
		} `json:"scrollOnTableWrap"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode sticky selection bar output %q: %v", outBuf.String(), err)
	}

	if res.SyncHeightOnShow != "60px" {
		t.Errorf("sync --selection-bar-height on show = %q, want %q", res.SyncHeightOnShow, "60px")
	}
	if len(res.ScrollOnShow) != 1 || res.ScrollOnShow[0].Target != "select:2" || res.ScrollOnShow[0].Block != "nearest" {
		t.Errorf("scroll on showing bar over focused checkbox = %+v, want [{Target:select:2 Block:nearest}]", res.ScrollOnShow)
	}
	if len(res.ScrollWhenClear) != 0 {
		t.Errorf("expected no scroll when focused checkbox is clear of bar, got %+v", res.ScrollWhenClear)
	}
	if len(res.ScrollOnSelectAll) != 1 || res.ScrollOnSelectAll[0].Target != "metrics-select-all" || res.ScrollOnSelectAll[0].Block != "nearest" {
		t.Errorf("scroll on select-all covered by bar = %+v, want [{Target:metrics-select-all Block:nearest}]", res.ScrollOnSelectAll)
	}
	if res.HeightAfterGrow != "100px" {
		t.Errorf("height after selection bar grew = %q, want %q", res.HeightAfterGrow, "100px")
	}
	if len(res.ScrollOnGrow) != 1 || res.ScrollOnGrow[0].Target != "open:1" || res.ScrollOnGrow[0].Block != "nearest" {
		t.Errorf("scroll when bar grew over focused link = %+v, want [{Target:open:1 Block:nearest}]", res.ScrollOnGrow)
	}
	if res.HeightAfterSubpixel != "100px" {
		t.Errorf("subpixel height rounded = %q, want %q", res.HeightAfterSubpixel, "100px")
	}
	if len(res.ScrollOnTableWrap) != 0 {
		t.Errorf("expected no scroll when .table-wrap container is focused, got %+v", res.ScrollOnTableWrap)
	}
}

func TestOverviewPasteAndEmptyCatalogueBehavior(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for overview paste/empty test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	h := NewHandler(Options{})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / = %d, want 200", rec.Code)
	}
	indexHTML := rec.Body.String()
	for _, tok := range []string{
		`id="banner-paste-warning"`,
		`id="banner-paste-warning-text"`,
		`id="btn-dismiss-paste-warning"`,
	} {
		if !strings.Contains(indexHTML, tok) {
			t.Errorf("index HTML missing %q", tok)
		}
	}

	harness := uiHarnessPrelude + `
const timeouts = new Map();
let nextTimeoutId = 1;
const flush = () => new Promise((r) => setImmediate(r));
async function settle(rounds = 20) {
  for (let i = 0; i < rounds; i++) await flush();
}
async function flushTimeouts() {
  const fns = Array.from(timeouts.values());
  timeouts.clear();
  for (const fn of fns) fn();
  await settle();
}

let catalog = [];
const predictionEmpty = {
  rules_revision: 0, before_series: 0, dropped_series: 0, collapsed_series: 0, after_series: 0,
  reduction_percent: 0, before_billable_series_equiv: 0, alloy_projected_dpm: null,
  alloy_billable_series_equiv: 0, am_projected_series: null, am_projected_dpm: null,
  am_billable_series_equiv: null, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
};

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: false, scrape_enabled: true });
  }
  if (path === "/api/v1/summary") {
    const count = catalog.length;
    return jsonResp(200, {
      workspace: { included_dpm: 1, enforce_forwarding: false, started_at: "2026-12-26T00:00:00Z", last_reset_at: null },
      ingest: {
        active_window_seconds: 1200, cap_reached: false, cap_reason: "",
        captured_series: count * 2, overflow_estimated_series: 0, metric_count: count,
        estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0
      },
      prediction: Object.assign({}, predictionEmpty, {
        before_series: count * 2, after_series: count * 2,
        before_billable_series_equiv: count * 2, alloy_billable_series_equiv: count * 2
      })
    });
  }
  if (path === "/api/v1/rules") {
    return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 0 });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    const url = new URL(path, "http://example.com");
    const q = (url.searchParams.get("q") || "").toLowerCase();
    const items = catalog.filter((m) => !q || m.name.toLowerCase().includes(q));
    return jsonResp(200, { total: items.length, page: 1, limit: 50, items });
  }
  if (path === "/api/v1/ingest/exposition" && method === "POST") {
    const body = String(opts.body || "");
    if (body.includes("invalid_metric")) {
      return jsonResp(400, { error: { code: "invalid_exposition", message: "unexpected token at line 1" } });
    }
    const dropped = body.includes("1000") ? 3 : 0;
    catalog = [{
      metric_id: 1, name: "pasted_requests_total", type: "counter", help: "Requests",
      active_series: 2, percent_of_total: 100, estimated_dpm: null, after_series: 2,
      rule_outcome: "kept", affecting_rules: [], out_of_order_samples: 0,
      duplicate_timestamp_samples: 0, overflow_samples: 0, overflowing: false
    }];
    return jsonResp(200, { series_ingested: 2, metrics_updated: 1, history_samples_dropped_out_of_window: dropped });
  }
  if (path === "/api/v1/workspace/reset" && method === "POST") {
    catalog = [];
    return jsonResp(200, { reset: true });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: () => 1,
  clearInterval: () => {},
  setTimeout: (fn) => {
    const id = nextTimeoutId++;
    timeouts.set(id, fn);
    return id;
  },
  clearTimeout: (id) => { timeouts.delete(id); },
  location: { hash: "#overview", origin: "http://127.0.0.1:8080", reload: () => {}, assign: () => {} },
  addEventListener: () => {}
};

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, URL, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Set, isFinite, parseFloat
}));

function snapshotEmptyView() {
  return {
    emptyHidden: getOrCreate("metrics-empty").hidden,
    filterHidden: getOrCreate("metrics-filter-bar").hidden,
    tableHidden: getOrCreate("metrics-table-wrap").hidden,
    pagerHidden: getOrCreate("metrics-pager").hidden,
    pasteBtnHidden: getOrCreate("btn-open-exposition-modal").hidden,
    emptyPasteHidden: getOrCreate("btn-empty-paste").hidden,
    scrapeBtnHidden: getOrCreate("btn-open-scrape-modal").hidden,
    exportBtnHidden: getOrCreate("btn-open-snapshot-export").hidden,
    importBtnHidden: getOrCreate("btn-open-snapshot-import").hidden,
    resetBtnHidden: getOrCreate("btn-reset-workspace").hidden,
    copyAlloyHidden: getOrCreate("btn-overview-copy-alloy").hidden
  };
}

getOrCreate("banner-paste-warning").hidden = true;
getOrCreate("metrics-filter-bar").hidden = true;
getOrCreate("metrics-empty").hidden = true;
getOrCreate("metrics-table-wrap").hidden = true;
getOrCreate("metrics-pager").hidden = true;

(async () => {
  await settle();

  // 1. Genuinely unfiltered empty catalogue hides filter & pager while keeping ingest/recovery/snapshot actions.
  const initialEmpty = snapshotEmptyView();

  // 2. Paste error keeps modal open and preserves pasted text for editing and retry.
  getOrCreate("btn-empty-paste").dispatch("click");
  const backdrop = getOrCreate("exposition-modal-backdrop");
  const text = getOrCreate("exposition-text");
  const feedback = getOrCreate("exposition-feedback");
  const submitBtn = getOrCreate("btn-submit-exposition");
  const form = getOrCreate("exposition-form");
  text.value = "invalid_metric{{{";
  form.dispatch("submit");
  await settle();
  const afterError = {
    modalOpen: !backdrop.hidden,
    textPreserved: text.value,
    feedbackVisible: !feedback.hidden,
    feedbackClass: feedback.className,
    feedbackText: feedback.textContent,
    submitDisabled: submitBtn.disabled
  };

  // 3. Edit and resubmit successfully without dropped samples: clears text, closes modal, shows catalogue.
  text.value = "pasted_requests_total 1";
  form.dispatch("submit");
  await settle();
  const afterCleanPaste = {
    modalClosed: backdrop.hidden,
    textCleared: text.value === "",
    warningBannerHidden: getOrCreate("banner-paste-warning").hidden,
    tbodyText: getOrCreate("metrics-tbody").textContent,
    view: snapshotEmptyView()
  };

  // 4. Filter yielding 0 matches on non-empty catalogue keeps filter controls visible.
  const search = getOrCreate("metrics-search");
  search.value = "no_such_metric";
  search.dispatch("input");
  await flushTimeouts();
  const afterZeroMatchFilter = {
    emptyHidden: getOrCreate("metrics-empty").hidden,
    filterHidden: getOrCreate("metrics-filter-bar").hidden,
    tableHidden: getOrCreate("metrics-table-wrap").hidden,
    pagerHidden: getOrCreate("metrics-pager").hidden,
    tbodyText: getOrCreate("metrics-tbody").textContent
  };

  // Clear filter restores rows.
  search.value = "";
  search.dispatch("input");
  await flushTimeouts();
  const afterClearFilter = {
    tbodyText: getOrCreate("metrics-tbody").textContent
  };

  // 5. Successful paste with dropped out-of-window samples closes modal, clears text, and keeps warning in Overview.
  getOrCreate("btn-open-exposition-modal").dispatch("click");
  text.value = "pasted_requests_total 1 1000";
  form.dispatch("submit");
  await settle();
  const warnBanner = getOrCreate("banner-paste-warning");
  const warnBannerText = getOrCreate("banner-paste-warning-text");
  const afterDroppedPaste = {
    modalClosed: backdrop.hidden,
    textCleared: text.value === "",
    warningBannerVisible: !warnBanner.hidden,
    warningBannerText: warnBannerText.textContent
  };

  // Re-opening modal starts clean without stale draft or feedback.
  getOrCreate("btn-open-exposition-modal").dispatch("click");
  const reopenedModal = {
    textEmpty: text.value === "",
    feedbackHidden: feedback.hidden
  };
  getOrCreate("btn-cancel-exposition").dispatch("click");

  // Dismiss button hides warning banner.
  getOrCreate("btn-dismiss-paste-warning").dispatch("click");
  const afterDismiss = {
    warningBannerHidden: warnBanner.hidden,
    warningBannerText: warnBannerText.textContent
  };

  // 6. Dropped warning followed by clean paste clears warning; another dropped warning followed by reset clears filter & warning.
  getOrCreate("btn-open-exposition-modal").dispatch("click");
  text.value = "pasted_requests_total 2 1000";
  form.dispatch("submit");
  await settle();
  const rewarnVisible = !warnBanner.hidden;
  getOrCreate("btn-open-exposition-modal").dispatch("click");
  text.value = "pasted_requests_total 3";
  form.dispatch("submit");
  await settle();
  const clearedByCleanPaste = warnBanner.hidden;

  // Trigger warning again, apply filter, then reset workspace: filter and warning clear, empty state returns.
  getOrCreate("btn-open-exposition-modal").dispatch("click");
  text.value = "pasted_requests_total 4 1000";
  form.dispatch("submit");
  await settle();
  search.value = "pasted";
  search.dispatch("input");
  await flushTimeouts();
  getOrCreate("btn-reset-workspace").dispatch("click");
  getOrCreate("btn-confirm-reset").dispatch("click");
  await settle();
  const afterResetWithFilter = {
    searchValue: search.value,
    warningBannerHidden: warnBanner.hidden,
    view: snapshotEmptyView()
  };

  // 7. Stale summary (metric_count: 0) with non-empty /api/v1/metrics response still shows catalogue.
  windowObj.Cardiscope.state.metrics.q = "";
  windowObj.Cardiscope.state.summary = { ingest: { metric_count: 0 } };
  windowObj.Cardiscope.renderMetricsTable({
    total: 1,
    items: [{ metric_id: 2, name: "fresh_metric", type: "gauge", active_series: 1, after_series: 1 }]
  });
  const afterStaleSummary = {
    emptyHidden: getOrCreate("metrics-empty").hidden,
    filterHidden: getOrCreate("metrics-filter-bar").hidden,
    tableHidden: getOrCreate("metrics-table-wrap").hidden
  };

  process.stdout.write(JSON.stringify({
    initialEmpty,
    afterError,
    afterCleanPaste,
    afterZeroMatchFilter,
    afterClearFilter,
    afterDroppedPaste,
    reopenedModal,
    afterDismiss,
    rewarnVisible,
    clearedByCleanPaste,
    afterResetWithFilter,
    afterStaleSummary
  }));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("overview paste/empty harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	type emptyView struct {
		EmptyHidden      bool `json:"emptyHidden"`
		FilterHidden     bool `json:"filterHidden"`
		TableHidden      bool `json:"tableHidden"`
		PagerHidden      bool `json:"pagerHidden"`
		PasteBtnHidden   bool `json:"pasteBtnHidden"`
		EmptyPasteHidden bool `json:"emptyPasteHidden"`
		ScrapeBtnHidden  bool `json:"scrapeBtnHidden"`
		ExportBtnHidden  bool `json:"exportBtnHidden"`
		ImportBtnHidden  bool `json:"importBtnHidden"`
		ResetBtnHidden   bool `json:"resetBtnHidden"`
		CopyAlloyHidden  bool `json:"copyAlloyHidden"`
	}
	var res struct {
		InitialEmpty emptyView `json:"initialEmpty"`
		AfterError   struct {
			ModalOpen       bool   `json:"modalOpen"`
			TextPreserved   string `json:"textPreserved"`
			FeedbackVisible bool   `json:"feedbackVisible"`
			FeedbackClass   string `json:"feedbackClass"`
			FeedbackText    string `json:"feedbackText"`
			SubmitDisabled  bool   `json:"submitDisabled"`
		} `json:"afterError"`
		AfterCleanPaste struct {
			ModalClosed         bool      `json:"modalClosed"`
			TextCleared         bool      `json:"textCleared"`
			WarningBannerHidden bool      `json:"warningBannerHidden"`
			TbodyText           string    `json:"tbodyText"`
			View                emptyView `json:"view"`
		} `json:"afterCleanPaste"`
		AfterZeroMatchFilter struct {
			EmptyHidden  bool   `json:"emptyHidden"`
			FilterHidden bool   `json:"filterHidden"`
			TableHidden  bool   `json:"tableHidden"`
			PagerHidden  bool   `json:"pagerHidden"`
			TbodyText    string `json:"tbodyText"`
		} `json:"afterZeroMatchFilter"`
		AfterClearFilter struct {
			TbodyText string `json:"tbodyText"`
		} `json:"afterClearFilter"`
		AfterDroppedPaste struct {
			ModalClosed          bool   `json:"modalClosed"`
			TextCleared          bool   `json:"textCleared"`
			WarningBannerVisible bool   `json:"warningBannerVisible"`
			WarningBannerText    string `json:"warningBannerText"`
		} `json:"afterDroppedPaste"`
		ReopenedModal struct {
			TextEmpty      bool `json:"textEmpty"`
			FeedbackHidden bool `json:"feedbackHidden"`
		} `json:"reopenedModal"`
		AfterDismiss struct {
			WarningBannerHidden bool   `json:"warningBannerHidden"`
			WarningBannerText   string `json:"warningBannerText"`
		} `json:"afterDismiss"`
		RewarnVisible        bool `json:"rewarnVisible"`
		ClearedByCleanPaste  bool `json:"clearedByCleanPaste"`
		AfterResetWithFilter struct {
			SearchValue         string    `json:"searchValue"`
			WarningBannerHidden bool      `json:"warningBannerHidden"`
			View                emptyView `json:"view"`
		} `json:"afterResetWithFilter"`
		AfterStaleSummary struct {
			EmptyHidden  bool `json:"emptyHidden"`
			FilterHidden bool `json:"filterHidden"`
			TableHidden  bool `json:"tableHidden"`
		} `json:"afterStaleSummary"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode overview paste/empty output %q: %v", outBuf.String(), err)
	}

	checkEmpty := func(label string, v emptyView) {
		t.Helper()
		if v.EmptyHidden || !v.FilterHidden || !v.TableHidden || !v.PagerHidden {
			t.Errorf("%s: empty=%v filter=%v table=%v pager=%v, want empty=false and filter/table/pager=true",
				label, v.EmptyHidden, v.FilterHidden, v.TableHidden, v.PagerHidden)
		}
		if v.PasteBtnHidden || v.EmptyPasteHidden || v.ScrapeBtnHidden || v.ExportBtnHidden || v.ImportBtnHidden || v.ResetBtnHidden || v.CopyAlloyHidden {
			t.Errorf("%s: ingest/recovery/snapshot actions unexpectedly hidden: %+v", label, v)
		}
	}

	checkEmpty("initialEmpty", res.InitialEmpty)

	if !res.AfterError.ModalOpen || res.AfterError.TextPreserved != "invalid_metric{{{" ||
		!res.AfterError.FeedbackVisible || !strings.Contains(res.AfterError.FeedbackClass, "banner-fail") ||
		!strings.Contains(res.AfterError.FeedbackText, "unexpected token at line 1") || res.AfterError.SubmitDisabled {
		t.Errorf("afterError = %+v, want open modal with preserved text, error banner, and enabled submit", res.AfterError)
	}

	if !res.AfterCleanPaste.ModalClosed || !res.AfterCleanPaste.TextCleared || !res.AfterCleanPaste.WarningBannerHidden ||
		!strings.Contains(res.AfterCleanPaste.TbodyText, "pasted_requests_total") {
		t.Errorf("afterCleanPaste = %+v, want closed modal, cleared text, hidden warning, and metric row", res.AfterCleanPaste)
	}
	if !res.AfterCleanPaste.View.EmptyHidden || res.AfterCleanPaste.View.FilterHidden ||
		res.AfterCleanPaste.View.TableHidden || res.AfterCleanPaste.View.PagerHidden {
		t.Errorf("afterCleanPaste view = %+v, want empty=true and filter/table/pager=false", res.AfterCleanPaste.View)
	}

	if !res.AfterZeroMatchFilter.EmptyHidden || res.AfterZeroMatchFilter.FilterHidden ||
		res.AfterZeroMatchFilter.TableHidden || res.AfterZeroMatchFilter.PagerHidden ||
		!strings.Contains(res.AfterZeroMatchFilter.TbodyText, "No metrics match the current filter.") {
		t.Errorf("afterZeroMatchFilter = %+v, want filter/table/pager visible with no-match row", res.AfterZeroMatchFilter)
	}
	if !strings.Contains(res.AfterClearFilter.TbodyText, "pasted_requests_total") {
		t.Errorf("afterClearFilter = %q, want pasted_requests_total restored", res.AfterClearFilter.TbodyText)
	}

	if !res.AfterDroppedPaste.ModalClosed || !res.AfterDroppedPaste.TextCleared ||
		!res.AfterDroppedPaste.WarningBannerVisible ||
		!strings.Contains(res.AfterDroppedPaste.WarningBannerText, "3 out-of-window sample(s) dropped from history") {
		t.Errorf("afterDroppedPaste = %+v, want closed modal, cleared text, and visible Overview warning banner", res.AfterDroppedPaste)
	}
	if !res.ReopenedModal.TextEmpty || !res.ReopenedModal.FeedbackHidden {
		t.Errorf("reopenedModal = %+v, want empty textarea and hidden modal feedback", res.ReopenedModal)
	}
	if !res.AfterDismiss.WarningBannerHidden || res.AfterDismiss.WarningBannerText != "" {
		t.Errorf("afterDismiss = %+v, want warning banner hidden and cleared", res.AfterDismiss)
	}
	if !res.RewarnVisible || !res.ClearedByCleanPaste {
		t.Errorf("rewarnVisible=%v clearedByCleanPaste=%v, want both true", res.RewarnVisible, res.ClearedByCleanPaste)
	}
	if res.AfterResetWithFilter.SearchValue != "" || !res.AfterResetWithFilter.WarningBannerHidden {
		t.Errorf("afterResetWithFilter = %+v, want search cleared and warning banner hidden", res.AfterResetWithFilter)
	}
	checkEmpty("afterResetWithFilter", res.AfterResetWithFilter.View)

	if !res.AfterStaleSummary.EmptyHidden || res.AfterStaleSummary.FilterHidden || res.AfterStaleSummary.TableHidden {
		t.Errorf("afterStaleSummary = %+v, want empty=true and filter/table=false", res.AfterStaleSummary)
	}
}

func TestAppJSSkipLinkSidebarAndOutputKeyboardNavigation(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	markup, err := renderIndexForTest(t)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Direct keyboard route, tablist metadata, and sidebar toggle semantics in rendered HTML.
	skipIdx := strings.Index(markup, `id="skip-to-main"`)
	asideIdx := strings.Index(markup, `<aside class="sidebar"`)
	mainIdx := strings.Index(markup, `id="main-content"`)
	if skipIdx < 0 || asideIdx < 0 || mainIdx < 0 || skipIdx >= asideIdx || asideIdx >= mainIdx {
		t.Errorf("expected skip-to-main (%d) before sidebar (%d) and main-content (%d)", skipIdx, asideIdx, mainIdx)
	}
	for _, want := range []string{
		`href="#main-content"`,
		`<main class="workspace-main" id="main-content" tabindex="-1">`,
		`<nav class="sidebar-nav" role="tablist" aria-label="Workbench views" aria-orientation="vertical">`,
		`id="tab-overview" data-tab="overview" aria-selected="true" tabindex="0"`,
		`<div class="subtab-bar" role="tablist" aria-label="Output format" aria-orientation="horizontal">`,
		`id="subtab-alloy" data-output-tab="alloy" aria-selected="true" tabindex="0"`,
		`id="subtab-relabel-yaml" data-output-tab="relabel-yaml" aria-selected="false" tabindex="-1" aria-controls="output-panel-relabel-yaml"`,
		`href="/api/v1/emit/relabel-yaml?download=true"`,
		`id="btn-poll-toggle" type="button" aria-label="Pause auto-refresh"`,
		`id="theme-toggle" type="button" aria-label="Dark theme" aria-pressed="false"`,
	} {
		if !strings.Contains(markup, want) {
			t.Errorf("index HTML missing %q", want)
		}
	}

	loginHandler := NewHandler(Options{
		ListenAddr:  "127.0.0.1:8080",
		AuthChecker: func(*http.Request) bool { return false },
	})
	loginRec := httptest.NewRecorder()
	loginHandler.ServeHTTP(loginRec, httptest.NewRequest(http.MethodGet, "/", nil))
	if loginRec.Code != http.StatusOK {
		t.Fatalf("GET / login status = %d, want 200", loginRec.Code)
	}
	if !strings.Contains(loginRec.Body.String(), `id="theme-toggle" type="button" aria-label="Dark theme" aria-pressed="false"`) {
		t.Error("login HTML missing accessible name/state on #theme-toggle")
	}

	// 2. Behavioural checks in Node VM for skip link, tablists, theme/poll toggles, and Output picker focus.
	const harness = uiHarnessPrelude + `
const E = getOrCreate;
const parentOf = new Map();
function attach(parent, tag, id) {
  const node = E(id);
  node.tagName = tag.toUpperCase();
  parent.append(node);
  parentOf.set(node, parent);
  return node;
}
function ancestors(node) {
  const path = [];
  for (let el = node; el; el = parentOf.get(el)) path.push(el);
  return path;
}
FakeElement.prototype.closest = function (selector) {
  return ancestors(this).find((el) => selector.split(",").some((s) =>
    (s.trim() === "[hidden]" && el.hidden) || (s.trim() === "[inert]" && el.inert))) || null;
};
FakeElement.prototype.matches = function (selector) { return selector === ":disabled" && this.disabled; };
Object.defineProperties(FakeElement.prototype, {
  isConnected: { get() { return ancestors(this).includes(document.body); } },
  tabIndex: {
    get() {
      const a = this.getAttribute("tabindex");
      if (a !== null) return Number(a);
      return /^(BUTTON|INPUT|TEXTAREA|SELECT)$/.test(this.tagName) || (this.tagName === "A" && this.getAttribute("href")) ? 0 : -1;
    },
    set(value) { this.setAttribute("tabindex", value); }
  },
  hidden: {
    get() { return Boolean(this._hidden); },
    set(value) {
      this._hidden = Boolean(value);
      if (value && this.contains(document.activeElement)) document.activeElement = document.body;
    }
  }
});
FakeElement.prototype.focus = function () {
  if ((this.tabIndex >= 0 || this.getAttribute("tabindex") !== null) && !this.disabled && !this.closest("[hidden], [inert]")) {
    document.activeElement = this;
  }
};
const rawAppend = FakeElement.prototype.append;
FakeElement.prototype.append = function (...nodes) {
  for (const n of nodes) {
    if (n && typeof n === "object") parentOf.set(n, this);
  }
  return rawAppend.apply(this, nodes);
};
const rawReplaceChildren = FakeElement.prototype.replaceChildren;
FakeElement.prototype.replaceChildren = function (...nodes) {
  const hadFocus = this !== document.activeElement && this.contains(document.activeElement);
  rawReplaceChildren.apply(this, nodes);
  if (hadFocus && !this.contains(document.activeElement)) document.activeElement = document.body;
};

const shell = attach(document.body, "div", "app-shell");
const skipLink = attach(shell, "a", "skip-to-main");
skipLink.setAttribute("href", "#main-content");
const aside = attach(shell, "aside", "sidebar");
const nav = attach(aside, "nav", "sidebar-nav");
for (const name of ["overview", "explore", "labels", "rules", "output"]) {
  const btn = attach(nav, "button", "tab-" + name);
  btn.className = "tab-btn";
  btn.setAttribute("data-tab", name);
  btn.setAttribute("aria-selected", name === "overview" ? "true" : "false");
  btn.setAttribute("tabindex", name === "overview" ? "0" : "-1");
}
const pollBtn = attach(aside, "button", "btn-poll-toggle");
pollBtn.textContent = "Pause";
const themeBtn = attach(aside, "button", "theme-toggle");
themeBtn.textContent = "Theme";

const mainEl = attach(shell, "main", "main-content");
mainEl.setAttribute("tabindex", "-1");
for (const name of ["overview", "metric", "explore", "labels", "rules"]) {
  const sec = attach(mainEl, "section", "view-" + name);
  sec.hidden = name !== "overview";
}
const viewOutput = attach(mainEl, "section", "view-output");
viewOutput.hidden = true;
const subtabBar = attach(viewOutput, "div", "subtab-bar");
const subtabNames = ["alloy", "relabel-yaml", "otel", "adaptive", "terraform", "summary"];
const subtabBtns = subtabNames.map((name) => {
  const btn = attach(subtabBar, "button", "subtab-" + name);
  btn.className = "subtab-btn";
  btn.setAttribute("data-output-tab", name);
  btn.setAttribute("aria-selected", name === "alloy" ? "true" : "false");
  btn.setAttribute("tabindex", name === "alloy" ? "0" : "-1");
  return btn;
});
for (const name of subtabNames) {
  const panel = attach(viewOutput, "div", "output-panel-" + name);
  panel.hidden = name !== "alloy";
  if (name === "relabel-yaml") attach(panel, "pre", "relabel-yaml-output");
  if (name === "adaptive") {
    const tbody = attach(panel, "tbody", "am-expressibility-tbody");
    tbody.tagName = "TBODY";
    attach(panel, "button", "btn-copy-am").textContent = "Copy JSON";
  }
}

document.querySelectorAll = (sel) => {
  if (sel === ".tab-btn") return tabBtns;
  if (sel === ".subtab-btn") return subtabBtns;
  if (sel === ".seg-btn[data-outcome]") return outcomeBtns;
  return [];
};

let rulesState = {
  ruleset: {
    schema_version: 1,
    rules: [
      { id: "r1", kind: "drop_metric_label", metric: "m1", match_type: "exact", label: "pod", enabled: true },
      { id: "r2", kind: "drop_metric_label", metric: "m2", match_type: "exact", label: "instance", enabled: true }
    ]
  },
  revision: 1,
  prediction: {}
};
let amPollPhase = 1;
async function fetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") return jsonResp(200, {});
  if (path === "/api/v1/summary") return jsonResp(200, { workspace: { included_dpm: 1 }, ingest: { metric_count: 0 }, prediction: {} });
  if (path === "/api/v1/rules" && method === "GET") return jsonResp(200, rulesState);
  if (path === "/api/v1/rules" && method === "PUT") {
    const body = JSON.parse(opts.body);
    rulesState = { ruleset: body, revision: rulesState.revision + 1, prediction: {} };
    return jsonResp(200, rulesState);
  }
  if (path.startsWith("/api/v1/metrics?")) return jsonResp(200, { total: 0, items: [] });
  if (path.startsWith("/api/v1/labels?")) return jsonResp(200, { total: 0, items: [] });
  if (path.startsWith("/api/v1/emit/alloy")) return jsonResp(200, { content: "// alloy" });
  if (path === "/api/v1/emit/relabel-yaml") return jsonResp(200, { content: '- action: "drop"\n' });
  if (path.startsWith("/api/v1/emit/otel")) return jsonResp(200, { content: "# otel", expressibility: { items: [] } });
  if (path.startsWith("/api/v1/emit/terraform")) return jsonResp(200, { content: "# tf", expressibility: { items: [] } });
  if (path === "/api/v1/emit/summary") return jsonResp(200, { markdown: "# summary" });
  if (path === "/api/v1/emit/adaptive-metrics") {
    const items = rulesState.ruleset.rules.map((r, idx) => ({
      rule_id: r.id,
      status: Array.isArray(r.aggregations) && r.aggregations.length > 0 ? "exact" : "needs_aggregation_choice",
      reason: amPollPhase === 2 && idx === 0 ? "updated reason" : "choose aggregation"
    }));
    return jsonResp(200, { rules: [], expressibility: { items } });
  }
  throw new Error("unexpected request: " + path);
}

let darkPref = true;
let mqlChange = null;
const storage = Object.create(null);
const location = { hash: "#output" };
const window = {
  document, fetch, location,
  localStorage: {
    getItem: (k) => (Object.prototype.hasOwnProperty.call(storage, k) ? storage[k] : null),
    setItem: (k, v) => { storage[k] = String(v); }
  },
  matchMedia: () => ({
    get matches() { return darkPref; },
    addEventListener: (ev, fn) => { if (ev === "change") mqlChange = fn; }
  }),
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  addEventListener: () => {}
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, navigator: {} });
const flush = () => new Promise((resolve) => setImmediate(resolve));
async function settle() { for (let i = 0; i < 20; i++) await flush(); }
function keyEvent(key) {
  return {
    key,
    preventDefault() { this.defaultPrevented = true; },
    stopPropagation() {}
  };
}

const errors = [];
const check = (ok, msg) => { if (!ok) errors.push(msg); };

(async () => {
  await settle();

  // A. Theme toggle reflects OS preference, OS change when unsaved, and explicit toggle.
  check(themeBtn.getAttribute("aria-label") === "Dark theme", "themeBtn aria-label = " + themeBtn.getAttribute("aria-label"));
  check(themeBtn.getAttribute("aria-pressed") === "true", "themeBtn initial aria-pressed = " + themeBtn.getAttribute("aria-pressed"));
  check(!document.documentElement.getAttribute("data-theme"), "OS theme init should not force data-theme attribute");
  if (mqlChange) {
    darkPref = false;
    mqlChange();
    check(themeBtn.getAttribute("aria-pressed") === "false", "themeBtn did not update on OS light change");
  } else {
    errors.push("initTheme did not subscribe to OS theme preference changes");
    darkPref = false;
  }
  themeBtn.dispatch("click");
  check(document.documentElement.getAttribute("data-theme") === "dark", "click did not switch to dark theme");
  check(themeBtn.getAttribute("aria-pressed") === "true", "click did not update themeBtn aria-pressed to true");
  themeBtn.dispatch("click");
  check(document.documentElement.getAttribute("data-theme") === "light", "second click did not switch to light theme");
  check(themeBtn.getAttribute("aria-pressed") === "false", "second click did not update themeBtn aria-pressed to false");

  // B. Poll toggle updates contextual aria-label alongside visible label.
  pollBtn.dispatch("click");
  check(pollBtn.textContent === "Resume" && pollBtn.getAttribute("aria-label") === "Resume auto-refresh",
    "paused pollBtn label/aria-label = " + pollBtn.textContent + " / " + pollBtn.getAttribute("aria-label"));
  pollBtn.dispatch("click");
  await settle();
  check(pollBtn.textContent === "Pause" && pollBtn.getAttribute("aria-label") === "Pause auto-refresh",
    "resumed pollBtn label/aria-label = " + pollBtn.textContent + " / " + pollBtn.getAttribute("aria-label"));

  // C. Skip link preserves active #output hash and moves focus into #main-content.
  skipLink.focus();
  let skipPrevented = false;
  skipLink.dispatch("click", { preventDefault: () => { skipPrevented = true; } });
  check(skipPrevented && location.hash === "#output", "skip link changed hash or did not preventDefault");
  check(document.activeElement === mainEl, "skip link did not focus #main-content");

  // D. Sidebar tablist keyboard navigation (ArrowDown, ArrowUp, End, Home + roving tabindex).
  E("tab-output").focus();
  const evDown = keyEvent("ArrowDown");
  E("tab-output").dispatch("keydown", evDown);
  await settle();
  check(evDown.defaultPrevented && document.activeElement === E("tab-overview"), "ArrowDown from last tab did not wrap to Overview");
  check(tabBtns.filter((b) => b.tabIndex === 0).map((b) => b.id).join() === "tab-overview", "sidebar roving tabindex after wrap");
  const evEnd = keyEvent("End");
  E("tab-overview").dispatch("keydown", evEnd);
  await settle();
  check(evEnd.defaultPrevented && document.activeElement === E("tab-output"), "End did not move focus to last sidebar tab");
  const evHome = keyEvent("Home");
  E("tab-output").dispatch("keydown", evHome);
  await settle();
  check(evHome.defaultPrevented && document.activeElement === E("tab-overview"), "Home did not move focus to first sidebar tab");
  const evUp = keyEvent("ArrowUp");
  E("tab-overview").dispatch("keydown", evUp);
  await settle();
  check(evUp.defaultPrevented && document.activeElement === E("tab-output"), "ArrowUp from first tab did not wrap to Output");

  // E. Output subtab-bar keyboard navigation (ArrowRight, ArrowLeft, End, Home + roving tabindex).
  E("subtab-alloy").focus();
  const right1 = keyEvent("ArrowRight");
  E("subtab-alloy").dispatch("keydown", right1);
  await settle();
  check(right1.defaultPrevented && document.activeElement === E("subtab-relabel-yaml") && !E("output-panel-relabel-yaml").hidden,
    "ArrowRight did not switch Output subtab to Prometheus relabel YAML");
  check(subtabBtns.filter((b) => b.tabIndex === 0).map((b) => b.id).join() === "subtab-relabel-yaml",
    "Output roving tabindex did not isolate subtab-relabel-yaml");
  check(E("relabel-yaml-output").textContent === '- action: "drop"\n', "Relabel YAML subtab did not render the API response");
  E("subtab-relabel-yaml").dispatch("keydown", keyEvent("ArrowRight"));
  await settle();
  check(document.activeElement === E("subtab-otel") && !E("output-panel-otel").hidden && E("output-panel-relabel-yaml").hidden,
    "ArrowRight did not switch from Prometheus relabel YAML to OTel");
  E("subtab-otel").dispatch("keydown", keyEvent("ArrowRight"));
  await settle();
  check(document.activeElement === E("subtab-adaptive") && !E("output-panel-adaptive").hidden,
    "ArrowRight did not switch from OTel to Adaptive Metrics");
  const endOut = keyEvent("End");
  E("subtab-adaptive").dispatch("keydown", endOut);
  await settle();
  check(document.activeElement === E("subtab-summary") && !E("output-panel-summary").hidden,
    "End did not reach Markdown summary subtab");
  const homeOut = keyEvent("Home");
  E("subtab-summary").dispatch("keydown", homeOut);
  await settle();
  check(document.activeElement === E("subtab-alloy") && !E("output-panel-alloy").hidden,
    "Home did not return to Alloy subtab");
  const leftWrap = keyEvent("ArrowLeft");
  E("subtab-alloy").dispatch("keydown", leftWrap);
  await settle();
  check(document.activeElement === E("subtab-summary"), "ArrowLeft from first subtab did not wrap to Summary");

  // F. Output expressibility picker accessible labels and focus preservation across poll & Apply.
  E("subtab-adaptive").dispatch("click");
  await settle();
  const tbody = E("am-expressibility-tbody");
  const row1Apply = tbody.children[0].querySelectorAll("button").find((b) => b.textContent === "Apply");
  const row2Apply = tbody.children[1].querySelectorAll("button").find((b) => b.textContent === "Apply");
  check(row1Apply?.getAttribute("aria-label") === "Apply aggregations for rule 1",
    "row 1 Apply aria-label = " + row1Apply?.getAttribute("aria-label"));
  check(row2Apply?.getAttribute("aria-label") === "Apply aggregations for rule 2",
    "row 2 Apply aria-label = " + row2Apply?.getAttribute("aria-label"));

  const r1Sum = tbody.children[0].querySelectorAll("input").find((i) => i.value === "sum");
  r1Sum.checked = true;
  r1Sum.dispatch("change");
  r1Sum.focus();
  amPollPhase = 2;
  E("btn-refresh").dispatch("click");
  await settle();
  const liveR1Sum = tbody.children[0].querySelectorAll("input").find((i) => i.value === "sum");
  check(document.activeElement === liveR1Sum, "changed poll dropped focus instead of restoring rule 1 sum checkbox");

  const liveR1Apply = tbody.children[0].querySelectorAll("button").find((b) => b.textContent === "Apply");
  liveR1Apply.focus();
  liveR1Apply.dispatch("click");
  await settle();
  check((rulesState.ruleset.rules[0].aggregations || []).join() === "sum", "Apply on rule 1 did not save sum aggregation");
  check(document.activeElement === tbody.children[0].querySelector("button"),
    "Apply on rule 1 did not restore focus to its Apply button");

  const r2Sum = tbody.children[1].querySelectorAll("input").find((i) => i.value === "sum");
  r2Sum.checked = true;
  r2Sum.dispatch("change");
  const liveR2Apply = tbody.children[1].querySelectorAll("button").find((b) => b.textContent === "Apply");
  liveR2Apply.focus();
  liveR2Apply.dispatch("click");
  await settle();
  check((rulesState.ruleset.rules[1].aggregations || []).join() === "sum", "Apply on rule 2 did not save sum aggregation");
  check(document.activeElement === tbody.children[1].querySelector("button"),
    "Apply on rule 2 did not restore focus to its Apply button");

  if (errors.length) throw new Error(errors.join("\n"));
})().catch((err) => { console.error(err); process.exitCode = 1; });
`

	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("skip link, sidebar, and output keyboard navigation: %v\n%s", err, out)
	}
}
