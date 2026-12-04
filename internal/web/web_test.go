// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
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

	for _, tok := range []string{
		`id="exposition-modal"`,
		`id="subtab-adaptive"`,
		`id="subtab-summary"`,
		`id="btn-logout"`,
		`id="session-selector"`,
		`id="create-session-form"`,
		`id="session-tokens-modal"`,
		`id="history-status-banner"`,
		`id="stat-history"`,
		`id="stat-history-sub"`,
	} {
		if !strings.Contains(body, tok) {
			t.Errorf("index HTML missing expected element %q", tok)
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
		if strings.HasPrefix(tc.path, "/assets/app.js") {
			jsBody := assetRec.Body.String()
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
					t.Errorf("app.js must not use CSP-unsafe pattern %q", banned)
				}
			}
			for _, endpoint := range []string{
				"/ingest/exposition",
				"/emit/adaptive-metrics",
				"/emit/summary",
				"/api/v1/auth/login",
				"/api/v1/auth/logout",
				"/api/v1/auth/me",
				"/api/v1/sessions",
			} {
				if !strings.Contains(jsBody, endpoint) {
					t.Errorf("app.js missing endpoint %q", endpoint)
				}
			}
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

func TestLoginViewUnauthenticatedVsWorkbenchAuthenticated(t *testing.T) {
	authed := false
	h := SecurityHeaders(NewHandler(Options{
		ListenAddr:  "198.51.100.10:8080",
		AuthChecker: func(*http.Request) bool { return authed },
	}))

	// 1. Unauthenticated GET / serves login.html.tmpl with zero session data under strict CSP.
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
	for _, want := range []string{`data-page="login"`, `id="login-form"`, `id="login-token"`, `/assets/app.css?v=`, `/assets/app.js?v=`} {
		if !strings.Contains(loginBody, want) {
			t.Errorf("login view missing %q", want)
		}
	}
	for _, forbidden := range []string{`metrics-tbody`, `rules-list`, `session: default`, `198.51.100.10:8080`, `<style`, `uplot`, `charts.js`} {
		if strings.Contains(strings.ToLower(loginBody), strings.ToLower(forbidden)) {
			t.Errorf("login view must not contain %q", forbidden)
		}
	}
	if matched, _ := regexp.MatchString(`(?i)\bon[a-z]+\s*=`, loginBody); matched {
		t.Error("login HTML must not contain inline on*= event handler attributes")
	}

	// 2. /assets/* remains loadable unauthenticated under strict CSP.
	for _, asset := range []string{"/assets/app.css", "/assets/app.js"} {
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
      add: (c) => { this.className = (this.className + " " + c).trim(); }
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

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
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
    return jsonResp(200, { auth_enabled: false, scope: "loopback", session_id: "default" });
  }
  if (path === "/api/v1/sessions/default/summary") {
    return jsonResp(200, {
      session: { id: "default", included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: null, captured_series: 2, metric_count: 2 },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 2, overflow_estimated_series: 0, metric_count: 2, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(serverRev)
    });
  }
  if (path.startsWith("/api/v1/sessions/default/metrics?")) {
    return jsonResp(200, {
      total: 2, page: 1, limit: 50,
      items: [
        { metric_id: 1, name: "metric_alpha", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 50, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
        { metric_id: 2, name: "metric_beta", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 50, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
      ]
    });
  }
  if (path.startsWith("/api/v1/sessions/default/metrics/1?")) {
    return jsonResp(200, {
      metric: { metric_id: 1, name: "metric_alpha", type: "counter", help: "", unit: "", active_series: 2, percent_of_total: 100, estimated_dpm: null, after_series: 2, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
      labels: [
        { label_id: 10, name: "env", distinct_values: 2, top_values: [{ value: "", series_count: 1 }, { value: "prod.eu+1", series_count: 1 }] }
      ]
    });
  }
  if (path === "/api/v1/sessions/default/rules" && method === "GET") {
    return jsonResp(200, { ruleset: serverRules, revision: serverRev });
  }
  if (path === "/api/v1/sessions/default/rules" && method === "PUT") {
    inFlightPuts++;
    if (inFlightPuts > maxConcurrentPuts) maxConcurrentPuts = inFlightPuts;
    const body = JSON.parse(opts.body);
    putHistory.push(body);
    if (nextPutGate) {
      const gate = nextPutGate;
      nextPutGate = null;
      await gate;
    }
    inFlightPuts--;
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
    return jsonResp(200, { ruleset: serverRules, revision: serverRev, prediction: emptyPrediction(serverRev) });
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

  // 1. Overlapping clicks on two Drop buttons while first PUT is pending.
  const rows = byIdMap.get("metrics-tbody").children;
  if (rows.length !== 2) throw new Error("expected 2 rendered metric rows, got " + rows.length);
  const dropAlpha = rows[0].querySelectorAll("button").find((b) => b.textContent === "Drop");
  const dropBeta = rows[1].querySelectorAll("button").find((b) => b.textContent === "Drop");

  let releaseFirstPut;
  nextPutGate = new Promise((r) => { releaseFirstPut = r; });

  dropAlpha.dispatch("click");
  await flush();
  dropBeta.dispatch("click");
  await flush();

  const putsWhileFirstPending = putHistory.length;
  releaseFirstPut();
  for (let i = 0; i < 20; i++) await flush();

  // 2. Failure recovery: first edit fails with 422, queued second edit still succeeds.
  failNextPutStatus = 422;
  const clearBtn = byIdMap.get("btn-clear-rules");
  let releaseFailPut;
  nextPutGate = new Promise((r) => { releaseFailPut = r; });
  clearBtn.dispatch("click");
  await flush();
  const keepAlpha = byIdMap.get("metrics-tbody").children[0].querySelectorAll("button").find((b) => b.textContent === "Keep");
  keepAlpha.dispatch("click");
  await flush();
  releaseFailPut();
  for (let i = 0; i < 20; i++) await flush();
  const rulesAfterRecovery = serverRules.rules.slice();

  // 3. Empty label value emits ^$ and non-empty escapes RE2 metacharacters.
  const inspectAlpha = byIdMap.get("metrics-tbody").children[0].querySelectorAll("button").find((b) => b.textContent === "Inspect");
  inspectAlpha.dispatch("click");
  for (let i = 0; i < 15; i++) await flush();

  const drawerButtons = byIdMap.get("metric-drawer-labels").querySelectorAll("button").filter((b) => b.textContent === "Drop series matching value");
  if (drawerButtons.length !== 2) throw new Error("expected 2 Drop series matching value buttons, got " + drawerButtons.length);

  drawerButtons[0].dispatch("click"); // value === ""
  drawerButtons[1].dispatch("click"); // value === "prod.eu+1"
  for (let i = 0; i < 25; i++) await flush();

  process.stdout.write(JSON.stringify({
    maxConcurrentPuts,
    putsWhileFirstPending,
    firstTwoPuts: putHistory.slice(0, 2),
    rulesAfterRecovery,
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

	// After failed Clear (422), the queued Keep on metric_alpha must still have removed metric_alpha's drop rule while keeping metric_beta.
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
      add: (c) => { this.className = (this.className + " " + c).trim(); }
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
let putPayloads = [];

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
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
    return jsonResp(200, { auth_enabled: false, scope: "loopback", session_id: "default" });
  }
  if (path === "/api/v1/sessions/default/summary") {
    return jsonResp(200, {
      session: { id: "default", included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: null, captured_series: 2, metric_count: 1 },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 2, overflow_estimated_series: 0, metric_count: 1, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(serverRev)
    });
  }
  if (path.startsWith("/api/v1/sessions/default/metrics?")) {
    return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  }
  if (path === "/api/v1/sessions/default/rules" && method === "GET") {
    return jsonResp(200, { ruleset: serverRules, revision: serverRev });
  }
  if (path === "/api/v1/sessions/default/rules" && method === "PUT") {
    const body = JSON.parse(opts.body);
    putPayloads.push(body);
    serverRev++;
    serverRules = body;
    amPhase = 3;
    return jsonResp(200, { ruleset: serverRules, revision: serverRev, prediction: emptyPrediction(serverRev) });
  }
  if (path === "/api/v1/sessions/default/emit/adaptive-metrics") {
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
    return jsonResp(200, {
      rules: [{ metric: "rpc_duration", drop_labels: ["pod"], aggregations: ["sum", "count"] }],
      expressibility: {
        items: [
          { rule_id: "rule-summary-1", status: "exact", reason: "exact" }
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

  const finalInputCount = tbody.children[0].querySelectorAll("input").length;

  process.stdout.write(JSON.stringify({
    identicalPollPreservedRow,
    identicalPollPreservedFocus,
    identicalPollChecked,
    changedPollRowCount,
    changedPollChecked,
    putPayloads,
    finalRowCount: tbody.children.length,
    finalInputCount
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
		FinalRowCount               int             `json:"finalRowCount"`
		FinalInputCount             int             `json:"finalInputCount"`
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
	if len(res.PutPayloads) != 1 || len(res.PutPayloads[0].Rules) != 1 {
		t.Fatalf("expected 1 PUT /rules payload, got %+v", res.PutPayloads)
	}
	if got := strings.Join(res.PutPayloads[0].Rules[0].Aggregations, ","); got != "sum,count" {
		t.Errorf("PUT aggregations = %q, want sum,count", got)
	}
	if res.FinalRowCount != 1 || res.FinalInputCount != 0 {
		t.Errorf("after Apply: rows=%d inputs=%d, want 1 row with 0 picker inputs", res.FinalRowCount, res.FinalInputCount)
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
      add: (c) => { this.className = (this.className + " " + c).trim(); }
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

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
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
    return jsonResp(200, { auth_enabled: false, scope: "loopback", session_id: "default" });
  }
  if (path === "/api/v1/sessions/default/summary") {
    return jsonResp(200, {
      session: { id: "default", included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: null, captured_series: 3, metric_count: 3 },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 3, overflow_estimated_series: 0, metric_count: 3, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(serverRev)
    });
  }
  if (path.startsWith("/api/v1/sessions/default/metrics?")) {
    return jsonResp(200, {
      total: 3, page: 1, limit: 50,
      items: [
        { metric_id: 1, name: "metric_alpha", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
        { metric_id: 2, name: "metric_beta", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
        { metric_id: 3, name: "metric_gamma", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 33.3, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
      ]
    });
  }
  if (path === "/api/v1/sessions/default/rules" && method === "GET") {
    if (delayedGetRuleHandler) {
      const handler = delayedGetRuleHandler;
      delayedGetRuleHandler = null;
      return await handler();
    }
    return jsonResp(200, { ruleset: serverRules, revision: serverRev });
  }
  if (path === "/api/v1/sessions/default/rules" && method === "PUT") {
    const body = JSON.parse(opts.body);
    serverRev++;
    serverRules = {
      schema_version: 1,
      rules: body.rules.map((r, idx) => Object.assign({ id: r.id || ("00000000-0000-4000-8000-" + String(serverRev * 100 + idx).padStart(12, "0")) }, r))
    };
    return jsonResp(200, { ruleset: serverRules, revision: serverRev, prediction: emptyPrediction(serverRev) });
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

  const dropAlpha = byIdMap.get("metrics-tbody").children[0].querySelectorAll("button").find((b) => b.textContent === "Drop");
  dropAlpha.dispatch("click"); // PUT -> rev 1 + post-save refresh (pendingRuleEdits returns to 0)
  for (let i = 0; i < 20; i++) await flush();

  const revLabelAfterAlpha = byIdMap.get("rules-rev-label").textContent;

  // Now release the stale pre-edit rev 0 GET /rules AFTER pendingRuleEdits is back to 0!
  releaseStaleRev0();
  for (let i = 0; i < 15; i++) await flush();

  const revLabelAfterStaleRev0 = byIdMap.get("rules-rev-label").textContent;

  // Next edit (Drop metric_beta) must still include metric_alpha.
  const dropBeta = byIdMap.get("metrics-tbody").children[1].querySelectorAll("button").find((b) => b.textContent === "Drop");
  dropBeta.dispatch("click");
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

  pollCallback(); // fast poll returns rev 5 immediately
  for (let i = 0; i < 15; i++) await flush();
  const revLabelAfterRev5 = byIdMap.get("rules-rev-label").textContent;

  // Delayed rev 2 poll finishes late.
  releaseStaleRev2();
  for (let i = 0; i < 15; i++) await flush();
  const revLabelAfterStaleRev2 = byIdMap.get("rules-rev-label").textContent;

  // Next edit (Drop metric_gamma) must preserve metric_external from rev 5.
  const dropGamma = byIdMap.get("metrics-tbody").children[2].querySelectorAll("button").find((b) => b.textContent === "Drop");
  dropGamma.dispatch("click");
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

func TestAppJSSessionSwitchEpochAndQueueIsolation(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js session isolation test: %v", err)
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
      add: (c) => { this.className = (this.className + " " + c).trim(); }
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
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
        else if (sel === ".tab-btn" && ch.className.split(" ").includes("tab-btn")) out.push(ch);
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
  querySelectorAll: () => [],
  addEventListener: () => {}
};

const sessionsData = {
  "team-alpha": {
    rules: {
      schema_version: 1,
      rules: [{ id: "00000000-0000-4000-8000-0000000000a1", kind: "drop_metric", enabled: true, metric: "alpha_secret_metric", match_type: "exact" }]
    },
    rev: 5,
    metrics: [
      { metric_id: 1, name: "alpha_m1", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 50, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 },
      { metric_id: 2, name: "alpha_m2", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 50, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
    ]
  },
  "team-beta": {
    rules: {
      schema_version: 1,
      rules: [{ id: "00000000-0000-4000-8000-0000000000b1", kind: "drop_metric", enabled: true, metric: "beta_existing_metric", match_type: "exact" }]
    },
    rev: 1,
    metrics: [
      { metric_id: 10, name: "beta_new_metric", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 100, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
    ]
  }
};

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPrediction(rev) {
  return {
    rules_revision: rev,
    before_series: 1, dropped_series: 0, collapsed_series: 0, after_series: 1,
    reduction_percent: 0, before_billable_series_equiv: 1, alloy_projected_dpm: null,
    alloy_billable_series_equiv: 1, am_projected_series: 1, am_projected_dpm: null,
    am_billable_series_equiv: 1, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

let delayNextAlphaRulesGet = false;
let releaseAlphaRulesGet = null;
let delayNextAlphaPut = false;
let releaseAlphaPut = null;
const putLog = [];

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: true, scope: "admin" });
  }
  if (path === "/api/v1/sessions") {
    return jsonResp(200, {
      sessions: [
        { id: "team-alpha", included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: "2026-12-04T00:00:00Z", captured_series: 2, metric_count: 2 },
        { id: "team-beta", included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: "2026-12-04T00:00:00Z", captured_series: 1, metric_count: 1 }
      ]
    });
  }
  const m = path.match(/^\/api\/v1\/sessions\/([^/?]+)\/(.+)$/);
  if (!m) return jsonResp(404, { error: { code: "not_found", message: "not found" } });
  const sid = decodeURIComponent(m[1]);
  const rest = m[2];
  const s = sessionsData[sid];
  if (!s) return jsonResp(404, { error: { code: "not_found", message: "session not found" } });

  if (rest === "summary") {
    return jsonResp(200, {
      session: { id: sid, included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: "2026-12-04T00:00:00Z", captured_series: s.metrics.length, metric_count: s.metrics.length },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: s.metrics.length, overflow_estimated_series: 0, metric_count: s.metrics.length, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(s.rev)
    });
  }
  if (rest.startsWith("metrics?")) {
    return jsonResp(200, { total: s.metrics.length, page: 1, limit: 50, items: s.metrics });
  }
  if (rest === "rules" && method === "GET") {
    if (sid === "team-alpha" && delayNextAlphaRulesGet) {
      delayNextAlphaRulesGet = false;
      await new Promise((r) => { releaseAlphaRulesGet = r; });
    }
    return jsonResp(200, { ruleset: s.rules, revision: s.rev });
  }
  if (rest === "rules" && method === "PUT") {
    const body = JSON.parse(opts.body);
    putLog.push({ session: sid, rules: body.rules });
    if (sid === "team-alpha" && delayNextAlphaPut) {
      delayNextAlphaPut = false;
      await new Promise((r) => { releaseAlphaPut = r; });
    }
    s.rev++;
    s.rules = {
      schema_version: 1,
      rules: body.rules.map((r, i) => Object.assign({ id: r.id || ("00000000-0000-4000-8000-" + String(s.rev * 100 + i).padStart(12, "0")) }, r))
    };
    return jsonResp(200, { ruleset: s.rules, revision: s.rev, prediction: emptyPrediction(s.rev) });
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
  location: { hash: "#overview", reload: () => {}, assign: () => {} },
  addEventListener: () => {}
};
const context = vm.createContext({
  window: windowObj, document, URLSearchParams, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Date
});

vm.runInContext(appCode, context);

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // Scenario 1: Trigger a delayed GET /team-alpha/rules via Refresh, switch to team-beta,
  // let team-beta finish loading, then resolve stale team-alpha GET, then click Drop on team-beta.
  delayNextAlphaRulesGet = true;
  byIdMap.get("btn-refresh").dispatch("click");
  await flush();
  if (!releaseAlphaRulesGet) throw new Error("expected delayed GET /team-alpha/rules");

  const selector = byIdMap.get("session-selector");
  selector.value = "team-beta";
  selector.dispatch("change", { target: selector });
  for (let i = 0; i < 15; i++) await flush();

  // Now resolve the stale team-alpha GET /rules AFTER team-beta has loaded!
  releaseAlphaRulesGet();
  for (let i = 0; i < 15; i++) await flush();

  // Click Drop on beta_new_metric in team-beta.
  const betaRows = byIdMap.get("metrics-tbody").children;
  if (betaRows.length !== 1) throw new Error("expected 1 beta metric row, got " + betaRows.length);
  const dropBeta = betaRows[0].querySelectorAll("button").find((b) => b.textContent === "Drop");
  dropBeta.dispatch("click");
  for (let i = 0; i < 20; i++) await flush();

  const betaRulesAfterDrop = sessionsData["team-beta"].rules.rules.map((r) => r.metric);

  // Scenario 2: Switch back to team-alpha, start a slow PUT on alpha_m1, queue a second edit on alpha_m2,
  // then switch to team-beta before the first PUT finishes. The queued alpha_m2 edit MUST NOT be PUT to team-beta!
  selector.value = "team-alpha";
  selector.dispatch("change", { target: selector });
  for (let i = 0; i < 15; i++) await flush();

  delayNextAlphaPut = true;
  const alphaRows = byIdMap.get("metrics-tbody").children;
  alphaRows[0].querySelectorAll("button").find((b) => b.textContent === "Drop").dispatch("click");
  await flush();
  alphaRows[1].querySelectorAll("button").find((b) => b.textContent === "Drop").dispatch("click");
  await flush();

  selector.value = "team-beta";
  selector.dispatch("change", { target: selector });
  await flush();
  if (releaseAlphaPut) releaseAlphaPut();
  for (let i = 0; i < 25; i++) await flush();

  process.stdout.write(JSON.stringify({
    betaRulesAfterDrop,
    finalBetaMetrics: sessionsData["team-beta"].rules.rules.map((r) => r.metric),
    putLog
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
		t.Fatalf("node session isolation harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		BetaRulesAfterDrop []string `json:"betaRulesAfterDrop"`
		FinalBetaMetrics   []string `json:"finalBetaMetrics"`
		PutLog             []struct {
			Session string       `json:"session"`
			Rules   []rules.Rule `json:"rules"`
		} `json:"putLog"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	wantBeta := []string{"beta_existing_metric", "beta_new_metric"}
	if len(res.BetaRulesAfterDrop) != len(wantBeta) ||
		res.BetaRulesAfterDrop[0] != wantBeta[0] ||
		res.BetaRulesAfterDrop[1] != wantBeta[1] {
		t.Errorf("team-beta rules after stale alpha response + Drop = %v, want %v", res.BetaRulesAfterDrop, wantBeta)
	}
	if len(res.FinalBetaMetrics) != len(wantBeta) ||
		res.FinalBetaMetrics[0] != wantBeta[0] ||
		res.FinalBetaMetrics[1] != wantBeta[1] {
		t.Errorf("queued alpha edit leaked into team-beta: finalBetaMetrics = %v, want %v (putLog=%+v)",
			res.FinalBetaMetrics, wantBeta, res.PutLog)
	}
	for _, entry := range res.PutLog {
		if entry.Session == "team-beta" {
			for _, r := range entry.Rules {
				if strings.HasPrefix(r.Metric, "alpha_") {
					t.Errorf("PUT to team-beta contained team-alpha rule %q", r.Metric)
				}
			}
		}
	}
}

func TestAppJSClearsViewsAndBlocksEditsUntilRulesLoad(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js slow-rules guard test: %v", err)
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
      add: (c) => { this.className = (this.className + " " + c).trim(); }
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
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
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
  querySelectorAll: () => [],
  addEventListener: () => {}
};

const sessionsData = {
  "team-alpha": {
    rules: {
      schema_version: 1,
      rules: [{ id: "00000000-0000-4000-8000-0000000000a1", kind: "drop_metric", enabled: true, metric: "alpha_existing_metric", match_type: "exact" }]
    },
    rev: 2,
    metrics: [
      { metric_id: 1, name: "alpha_m1", type: "counter", help: "", unit: "", active_series: 4, percent_of_total: 100, estimated_dpm: null, after_series: 4, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
    ]
  },
  "team-beta": {
    rules: {
      schema_version: 1,
      rules: [{ id: "00000000-0000-4000-8000-0000000000b1", kind: "drop_metric", enabled: true, metric: "beta_existing_metric", match_type: "exact" }]
    },
    rev: 3,
    metrics: [
      { metric_id: 10, name: "beta_m1", type: "counter", help: "", unit: "", active_series: 5, percent_of_total: 100, estimated_dpm: null, after_series: 5, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
    ]
  }
};

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}

function emptyPrediction(rev) {
  return {
    rules_revision: rev,
    before_series: 5, dropped_series: 0, collapsed_series: 0, after_series: 5,
    reduction_percent: 0, before_billable_series_equiv: 5, alloy_projected_dpm: null,
    alloy_billable_series_equiv: 5, am_projected_series: 5, am_projected_dpm: null,
    am_billable_series_equiv: 5, dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
  };
}

let delayNextBetaRulesGet = false;
let releaseBetaRulesGet = null;
const putLog = [];

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: true, scope: "admin" });
  }
  if (path === "/api/v1/sessions") {
    return jsonResp(200, {
      sessions: [
        { id: "team-alpha", included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: "2026-12-04T00:00:00Z", captured_series: 4, metric_count: 1 },
        { id: "team-beta", included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: "2026-12-04T00:00:00Z", captured_series: 5, metric_count: 1 }
      ]
    });
  }
  const m = path.match(/^\/api\/v1\/sessions\/([^/?]+)\/(.+)$/);
  if (!m) return jsonResp(404, { error: { code: "not_found", message: "not found" } });
  const sid = decodeURIComponent(m[1]);
  const rest = m[2];
  const s = sessionsData[sid];
  if (!s) return jsonResp(404, { error: { code: "not_found", message: "session not found" } });

  if (rest === "summary") {
    return jsonResp(200, {
      session: { id: sid, included_dpm: 1.0, created_at: "2026-12-03T20:00:00Z", expires_at: "2026-12-04T00:00:00Z", captured_series: 4, metric_count: s.metrics.length },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 4, overflow_estimated_series: 0, metric_count: s.metrics.length, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(s.rev)
    });
  }
  if (rest.startsWith("metrics?")) {
    return jsonResp(200, { total: s.metrics.length, page: 1, limit: 50, items: s.metrics });
  }
  if (rest === "rules" && method === "GET") {
    if (sid === "team-beta" && delayNextBetaRulesGet) {
      delayNextBetaRulesGet = false;
      await new Promise((r) => { releaseBetaRulesGet = r; });
    }
    return jsonResp(200, { ruleset: s.rules, revision: s.rev });
  }
  if (rest === "rules" && method === "PUT") {
    const body = JSON.parse(opts.body);
    putLog.push({ session: sid, rules: body.rules });
    s.rev++;
    s.rules = {
      schema_version: 1,
      rules: body.rules.map((r, i) => Object.assign({ id: r.id || ("00000000-0000-4000-8000-" + String(s.rev * 100 + i).padStart(12, "0")) }, r))
    };
    return jsonResp(200, { ruleset: s.rules, revision: s.rev, prediction: emptyPrediction(s.rev) });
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
  location: { hash: "#overview", reload: () => {}, assign: () => {} },
  addEventListener: () => {}
};
const context = vm.createContext({
  window: windowObj, document, URLSearchParams, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Date
});

vm.runInContext(appCode, context);

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

(async () => {
  for (let i = 0; i < 15; i++) await flush();

  // Populate stale views from team-alpha before switching.
  getOrCreate("labels-tbody").append(new FakeElement("tr"));
  getOrCreate("am-expressibility-tbody").append(new FakeElement("tr"));
  getOrCreate("alloy-output").textContent = "// stale alpha alloy";
  getOrCreate("am-output").textContent = "[{\"stale\":\"alpha\"}]";
  getOrCreate("summary-output").textContent = "# stale alpha summary";

  const alphaRows = getOrCreate("metrics-tbody").children;
  if (alphaRows.length !== 1) throw new Error("expected 1 alpha metric row before switch, got " + alphaRows.length);
  const staleAlphaDropBtn = alphaRows[0].querySelectorAll("button").find((b) => b.textContent === "Drop");
  if (!staleAlphaDropBtn) throw new Error("missing alpha Drop button");

  // Delay GET /api/v1/sessions/team-beta/rules while switching to team-beta.
  delayNextBetaRulesGet = true;
  const selector = getOrCreate("session-selector");
  selector.value = "team-beta";
  selector.dispatch("change", { target: selector });

  // Immediately after resetSessionContext (before any network response), stale views MUST be empty.
  const metricsRowsImmediatelyAfterSwitch = getOrCreate("metrics-tbody").children.length;
  const labelsRowsImmediatelyAfterSwitch = getOrCreate("labels-tbody").children.length;
  const rulesRowsImmediatelyAfterSwitch = getOrCreate("rules-list").children.length;
  const amExpRowsImmediatelyAfterSwitch = getOrCreate("am-expressibility-tbody").children.length;
  const alloyOutputImmediatelyAfterSwitch = getOrCreate("alloy-output").textContent;
  const amOutputImmediatelyAfterSwitch = getOrCreate("am-output").textContent;
  const summaryOutputImmediatelyAfterSwitch = getOrCreate("summary-output").textContent;

  for (let i = 0; i < 5; i++) await flush();
  if (!releaseBetaRulesGet) throw new Error("expected delayed GET /team-beta/rules");

  // Trigger stale Drop button, Clear Rules, AND Add Rule while team-beta rules are still loading.
  staleAlphaDropBtn.dispatch("click");
  getOrCreate("btn-clear-rules").dispatch("click");
  getOrCreate("rule-kind").value = "drop_metric";
  getOrCreate("rule-metric").value = "premature_metric";
  getOrCreate("rule-match-type").value = "exact";
  getOrCreate("add-rule-form").dispatch("submit", { preventDefault() {} });
  for (let i = 0; i < 10; i++) await flush();

  const putsWhileBetaLoading = putLog.length;
  const toastWhileBetaLoading = getOrCreate("toast").textContent;

  // Now resolve GET /team-beta/rules and allow team-beta's overview metrics to load.
  releaseBetaRulesGet();
  for (let i = 0; i < 20; i++) await flush();

  const betaRows = getOrCreate("metrics-tbody").children;
  if (betaRows.length !== 1) throw new Error("expected 1 beta metric row after load, got " + betaRows.length);
  const dropBetaBtn = betaRows[0].querySelectorAll("button").find((b) => b.textContent === "Drop");
  dropBetaBtn.dispatch("click");
  for (let i = 0; i < 20; i++) await flush();

  process.stdout.write(JSON.stringify({
    metricsRowsImmediatelyAfterSwitch,
    labelsRowsImmediatelyAfterSwitch,
    rulesRowsImmediatelyAfterSwitch,
    amExpRowsImmediatelyAfterSwitch,
    alloyOutputImmediatelyAfterSwitch,
    amOutputImmediatelyAfterSwitch,
    summaryOutputImmediatelyAfterSwitch,
    putsWhileBetaLoading,
    toastWhileBetaLoading,
    putLog,
    finalBetaRules: sessionsData["team-beta"].rules.rules.map((r) => r.metric)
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
		t.Fatalf("node slow-rules guard harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		MetricsRowsImmediatelyAfterSwitch   int    `json:"metricsRowsImmediatelyAfterSwitch"`
		LabelsRowsImmediatelyAfterSwitch    int    `json:"labelsRowsImmediatelyAfterSwitch"`
		RulesRowsImmediatelyAfterSwitch     int    `json:"rulesRowsImmediatelyAfterSwitch"`
		AMExpRowsImmediatelyAfterSwitch     int    `json:"amExpRowsImmediatelyAfterSwitch"`
		AlloyOutputImmediatelyAfterSwitch   string `json:"alloyOutputImmediatelyAfterSwitch"`
		AMOutputImmediatelyAfterSwitch      string `json:"amOutputImmediatelyAfterSwitch"`
		SummaryOutputImmediatelyAfterSwitch string `json:"summaryOutputImmediatelyAfterSwitch"`
		PutsWhileBetaLoading                int    `json:"putsWhileBetaLoading"`
		ToastWhileBetaLoading               string `json:"toastWhileBetaLoading"`
		PutLog                              []struct {
			Session string       `json:"session"`
			Rules   []rules.Rule `json:"rules"`
		} `json:"putLog"`
		FinalBetaRules []string `json:"finalBetaRules"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if res.MetricsRowsImmediatelyAfterSwitch != 0 {
		t.Errorf("metrics-tbody children immediately after switch = %d, want 0", res.MetricsRowsImmediatelyAfterSwitch)
	}
	if res.LabelsRowsImmediatelyAfterSwitch != 0 {
		t.Errorf("labels-tbody children immediately after switch = %d, want 0", res.LabelsRowsImmediatelyAfterSwitch)
	}
	if res.RulesRowsImmediatelyAfterSwitch != 0 {
		t.Errorf("rules-list children immediately after switch = %d, want 0", res.RulesRowsImmediatelyAfterSwitch)
	}
	if res.AMExpRowsImmediatelyAfterSwitch != 0 {
		t.Errorf("am-expressibility-tbody children immediately after switch = %d, want 0", res.AMExpRowsImmediatelyAfterSwitch)
	}
	if res.AlloyOutputImmediatelyAfterSwitch != "" || res.AMOutputImmediatelyAfterSwitch != "" || res.SummaryOutputImmediatelyAfterSwitch != "" {
		t.Errorf("stale output panes not cleared on switch: alloy=%q am=%q summary=%q",
			res.AlloyOutputImmediatelyAfterSwitch, res.AMOutputImmediatelyAfterSwitch, res.SummaryOutputImmediatelyAfterSwitch)
	}
	if res.PutsWhileBetaLoading != 0 {
		t.Errorf("PUT requests sent while team-beta rules were still loading = %d, want 0 (putLog=%+v)", res.PutsWhileBetaLoading, res.PutLog)
	}
	if res.ToastWhileBetaLoading != "Session rules are still loading" {
		t.Errorf("toast while loading = %q, want %q", res.ToastWhileBetaLoading, "Session rules are still loading")
	}
	wantBeta := []string{"beta_existing_metric", "beta_m1"}
	if len(res.FinalBetaRules) != len(wantBeta) || res.FinalBetaRules[0] != wantBeta[0] || res.FinalBetaRules[1] != wantBeta[1] {
		t.Errorf("final team-beta rules = %v, want %v (putLog=%+v)", res.FinalBetaRules, wantBeta, res.PutLog)
	}
}

func TestAppJSResetsWorkbenchOnRecreatedSessionSlug(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js recreated-slug test: %v", err)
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
      add: (c) => { this.className = (this.className + " " + c).trim(); }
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
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (sel === "button" && ch.tagName === "BUTTON") out.push(ch);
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
  querySelectorAll: () => [],
  addEventListener: () => {}
};

// Incarnation 1 of "team-alpha": revision 5 with old_metric.
let currentSession = {
  id: "team-alpha",
  created_at: "2026-12-03T20:00:00Z",
  expires_at: "2026-12-04T00:00:00Z",
  rev: 5,
  rules: {
    schema_version: 1,
    rules: [{ id: "00000000-0000-4000-8000-0000000000a1", kind: "drop_metric", enabled: true, metric: "old_metric", match_type: "exact" }]
  },
  metrics: [
    { metric_id: 1, name: "old_m1", type: "counter", help: "", unit: "", active_series: 2, percent_of_total: 100, estimated_dpm: null, after_series: 2, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
  ]
};

let staleSessionsListOnce = null;
let delayNextRulesGet = false;
let releaseNextRulesGet = null;
let pollCallback = null;
const putLog = [];

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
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

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  if (path === "/api/v1/auth/me") {
    return jsonResp(200, { auth_enabled: true, scope: "admin" });
  }
  if (path === "/api/v1/sessions") {
    if (staleSessionsListOnce) {
      const snap = staleSessionsListOnce;
      staleSessionsListOnce = null;
      return jsonResp(200, { sessions: [snap] });
    }
    return jsonResp(200, {
      sessions: [{
        id: currentSession.id,
        included_dpm: 1.0,
        created_at: currentSession.created_at,
        expires_at: currentSession.expires_at,
        captured_series: currentSession.metrics.length,
        metric_count: currentSession.metrics.length
      }]
    });
  }
  if (path === "/api/v1/sessions/team-alpha/summary") {
    return jsonResp(200, {
      session: {
        id: currentSession.id,
        included_dpm: 1.0,
        created_at: currentSession.created_at,
        expires_at: currentSession.expires_at,
        captured_series: currentSession.metrics.length,
        metric_count: currentSession.metrics.length
      },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: currentSession.metrics.length, overflow_estimated_series: 0, metric_count: currentSession.metrics.length, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(currentSession.rev)
    });
  }
  if (path.startsWith("/api/v1/sessions/team-alpha/metrics?")) {
    return jsonResp(200, { total: currentSession.metrics.length, page: 1, limit: 50, items: currentSession.metrics });
  }
  if (path === "/api/v1/sessions/team-alpha/rules" && method === "GET") {
    if (delayNextRulesGet) {
      delayNextRulesGet = false;
      await new Promise((r) => { releaseNextRulesGet = r; });
    }
    return jsonResp(200, { ruleset: currentSession.rules, revision: currentSession.rev });
  }
  if (path === "/api/v1/sessions/team-alpha/rules" && method === "PUT") {
    const body = JSON.parse(opts.body);
    putLog.push({ created_at: currentSession.created_at, rules: body.rules });
    currentSession.rev++;
    currentSession.rules = {
      schema_version: 1,
      rules: body.rules.map((r, i) => Object.assign({ id: r.id || ("00000000-0000-4000-8000-" + String(currentSession.rev * 100 + i).padStart(12, "0")) }, r))
    };
    return jsonResp(200, { ruleset: currentSession.rules, revision: currentSession.rev, prediction: emptyPrediction(currentSession.rev) });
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
  location: { hash: "#overview", reload: () => {}, assign: () => {} },
  addEventListener: () => {}
};
const context = vm.createContext({
  window: windowObj, document, URLSearchParams, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, Date
});

vm.runInContext(appCode, context);

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

(async () => {
  for (let i = 0; i < 15; i++) await flush();
  if (typeof pollCallback !== "function") throw new Error("expected setInterval poll callback");

  const revBeforeRecreate = getOrCreate("rules-rev-label").textContent;
  const staleOldDropBtn = getOrCreate("metrics-tbody").children[0].querySelectorAll("button").find((b) => b.textContent === "Drop");
  if (!staleOldDropBtn) throw new Error("missing initial Drop button");

  // Scenario 1: Another admin deletes and recreates "team-alpha" with lower revision (1 < 5)
  // and different rules ([drop replacement_metric]), detected via loadSessions() on poll.
  currentSession = {
    id: "team-alpha",
    created_at: "2026-12-03T20:05:00Z",
    expires_at: "2026-12-04T00:05:00Z",
    rev: 1,
    rules: {
      schema_version: 1,
      rules: [{ id: "00000000-0000-4000-8000-0000000000b1", kind: "drop_metric", enabled: true, metric: "replacement_metric", match_type: "exact" }]
    },
    metrics: [
      { metric_id: 2, name: "new_metric", type: "counter", help: "", unit: "", active_series: 3, percent_of_total: 100, estimated_dpm: null, after_series: 3, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
    ]
  };
  delayNextRulesGet = true;

  pollCallback();
  for (let i = 0; i < 6; i++) await flush();
  if (!releaseNextRulesGet) throw new Error("expected delayed GET /rules for recreated session");

  // While replacement rules are still loading: stale DOM rows must be cleared and edits blocked.
  const metricsRowsWhileReloading = getOrCreate("metrics-tbody").children.length;
  staleOldDropBtn.dispatch("click");
  getOrCreate("btn-clear-rules").dispatch("click");
  for (let i = 0; i < 8; i++) await flush();
  const putsWhileReloading = putLog.length;

  // Release replacement GET /rules (revision 1).
  releaseNextRulesGet();
  releaseNextRulesGet = null;
  for (let i = 0; i < 20; i++) await flush();

  const revAfterRecreate = getOrCreate("rules-rev-label").textContent;

  // Click Drop on new_metric in the recreated session.
  const dropNewBtn = getOrCreate("metrics-tbody").children[0].querySelectorAll("button").find((b) => b.textContent === "Drop");
  if (!dropNewBtn) throw new Error("missing Drop button for new_metric");
  dropNewBtn.dispatch("click");
  for (let i = 0; i < 20; i++) await flush();

  const incarnation2RulesAfterDrop = currentSession.rules.rules.map((r) => r.metric);

  // Scenario 2: Slug recreated between GET /api/v1/sessions and GET /summary (incarnation 3, rev 0).
  staleSessionsListOnce = {
    id: "team-alpha",
    included_dpm: 1.0,
    created_at: currentSession.created_at,
    expires_at: currentSession.expires_at,
    captured_series: 1,
    metric_count: 1
  };
  currentSession = {
    id: "team-alpha",
    created_at: "2026-12-03T20:10:00Z",
    expires_at: "2026-12-04T00:10:00Z",
    rev: 0,
    rules: { schema_version: 1, rules: [] },
    metrics: [
      { metric_id: 3, name: "third_metric", type: "counter", help: "", unit: "", active_series: 1, percent_of_total: 100, estimated_dpm: null, after_series: 1, has_native_histogram: false, out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0 }
    ]
  };

  pollCallback();
  for (let i = 0; i < 25; i++) await flush();

  const revAfterSummaryRecreate = getOrCreate("rules-rev-label").textContent;
  const dropThirdBtn = getOrCreate("metrics-tbody").children[0].querySelectorAll("button").find((b) => b.textContent === "Drop");
  if (!dropThirdBtn) throw new Error("missing Drop button for third_metric");
  dropThirdBtn.dispatch("click");
  for (let i = 0; i < 20; i++) await flush();

  const incarnation3RulesAfterDrop = currentSession.rules.rules.map((r) => r.metric);

  process.stdout.write(JSON.stringify({
    revBeforeRecreate,
    metricsRowsWhileReloading,
    putsWhileReloading,
    revAfterRecreate,
    incarnation2RulesAfterDrop,
    revAfterSummaryRecreate,
    incarnation3RulesAfterDrop,
    putLog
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
		t.Fatalf("node recreated-slug harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	var res struct {
		RevBeforeRecreate          string   `json:"revBeforeRecreate"`
		MetricsRowsWhileReloading  int      `json:"metricsRowsWhileReloading"`
		PutsWhileReloading         int      `json:"putsWhileReloading"`
		RevAfterRecreate           string   `json:"revAfterRecreate"`
		Incarnation2RulesAfterDrop []string `json:"incarnation2RulesAfterDrop"`
		RevAfterSummaryRecreate    string   `json:"revAfterSummaryRecreate"`
		Incarnation3RulesAfterDrop []string `json:"incarnation3RulesAfterDrop"`
		PutLog                     []struct {
			CreatedAt string       `json:"created_at"`
			Rules     []rules.Rule `json:"rules"`
		} `json:"putLog"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}

	if res.RevBeforeRecreate != "Revision 5" {
		t.Errorf("revBeforeRecreate = %q, want %q", res.RevBeforeRecreate, "Revision 5")
	}
	if res.MetricsRowsWhileReloading != 0 {
		t.Errorf("metricsRowsWhileReloading = %d, want 0 (stale rows not cleared on slug recreation)", res.MetricsRowsWhileReloading)
	}
	if res.PutsWhileReloading != 0 {
		t.Errorf("putsWhileReloading = %d, want 0 (edits allowed before recreated rules loaded; putLog=%+v)", res.PutsWhileReloading, res.PutLog)
	}
	if res.RevAfterRecreate != "Revision 1" {
		t.Errorf("revAfterRecreate = %q, want %q (recreated session rev 1 rejected as < 5)", res.RevAfterRecreate, "Revision 1")
	}
	wantInc2 := []string{"replacement_metric", "new_metric"}
	if len(res.Incarnation2RulesAfterDrop) != len(wantInc2) ||
		res.Incarnation2RulesAfterDrop[0] != wantInc2[0] ||
		res.Incarnation2RulesAfterDrop[1] != wantInc2[1] {
		t.Errorf("incarnation 2 rules after Drop = %v, want %v (putLog=%+v)", res.Incarnation2RulesAfterDrop, wantInc2, res.PutLog)
	}
	if res.RevAfterSummaryRecreate != "Revision 0" {
		t.Errorf("revAfterSummaryRecreate = %q, want %q (summary-detected recreation did not reset revision)", res.RevAfterSummaryRecreate, "Revision 0")
	}
	wantInc3 := []string{"third_metric"}
	if len(res.Incarnation3RulesAfterDrop) != len(wantInc3) || res.Incarnation3RulesAfterDrop[0] != wantInc3[0] {
		t.Errorf("incarnation 3 rules after Drop = %v, want %v (putLog=%+v)", res.Incarnation3RulesAfterDrop, wantInc3, res.PutLog)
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

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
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
    return jsonResp(200, { auth_enabled: false, scope: "loopback", session_id: "default" });
  }
  if (path === "/api/v1/sessions") {
    return jsonResp(200, {
      sessions: [{ id: "default", included_dpm: 1.0, created_at: "2026-12-04T12:00:00Z", expires_at: null, captured_series: 10, metric_count: 2 }]
    });
  }
  if (path === "/api/v1/sessions/default/summary") {
    return jsonResp(200, {
      session: { id: "default", included_dpm: 1.0, created_at: "2026-12-04T12:00:00Z", expires_at: null, captured_series: 10, metric_count: 2 },
      ingest: { active_window_seconds: 1200, cap_reached: false, cap_reason: "", captured_series: 10, overflow_estimated_series: 0, metric_count: 2, estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0 },
      prediction: emptyPrediction(),
      history: currentHistory
    });
  }
  if (path.startsWith("/api/v1/sessions/default/metrics?")) {
    return jsonResp(200, { total: 0, page: 1, limit: 50, items: [] });
  }
  if (path === "/api/v1/sessions/default/rules") {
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
		{"/assets/vendor/uplot.min.css", "text/css; charset=utf-8", nil},
		{"/assets/vendor/uplot.iife.min.js", "text/javascript; charset=utf-8", nil},
		{"/assets/charts.js", "text/javascript; charset=utf-8", nil},
		{"/assets/fonts/HankenGrotesk-Variable.woff2", "font/woff2", []byte("wOF2")},
		{"/assets/fonts/JetBrainsMono-Regular.woff2", "font/woff2", []byte("wOF2")},
		{"/assets/fonts/JetBrainsMono-SemiBold.woff2", "font/woff2", []byte("wOF2")},
	}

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

	// Verify assetHash covers all routed assets: app.css + app.js + every vendor/chart/font route.
	allBodies := make([][]byte, 0, 2+len(routedBodies))
	allBodies = append(allBodies, appCSSBody, appJSBody)
	allBodies = append(allBodies, routedBodies...)
	wantHash := computeAssetHash(allBodies...)
	if assetHash != wantHash {
		t.Errorf("assetHash = %q, want %q computed over all routed assets", assetHash, wantHash)
	}

	// Licence files, directory roots, and path traversal attempts must never be served.
	unrouted := []string{
		"/assets/vendor/uPlot.LICENSE",
		"/assets/fonts/HankenGrotesk.OFL.txt",
		"/assets/fonts/JetBrainsMono.OFL.txt",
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
		`font-family: "Hanken Grotesk"`,
		`font-family: "JetBrains Mono"`,
		`font-display: swap`,
		`/assets/fonts/HankenGrotesk-Variable.woff2`,
		`/assets/fonts/JetBrainsMono-Regular.woff2`,
		`/assets/fonts/JetBrainsMono-SemiBold.woff2`,
	} {
		if !strings.Contains(css, want) {
			t.Errorf("app.css missing %q", want)
		}
	}
	for _, forbidden := range []string{"fonts.googleapis.com", "fonts.gstatic.com", "http://", "https://"} {
		if strings.Contains(strings.ToLower(css), forbidden) {
			t.Errorf("app.css must not reference external URL %q", forbidden)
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
	for _, route := range []string{"/assets/vendor/uplot.iife.min.js", "/assets/charts.js"} {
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
const ctx = vm.createContext({ window: win, Object });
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
