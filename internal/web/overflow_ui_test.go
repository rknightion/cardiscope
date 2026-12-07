// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// overflowUIHarness drives app.js in a node vm with a fake DOM and a fake API
// through the #19 overflow states (docs/design.md Section 14, Embedded Web UI).
const overflowUIHarness = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

let styleAttrWrites = 0;
let innerHTMLWrites = 0;

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.href = "";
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
        const parts = this.className ? this.className.split(/\s+/).filter((p) => p !== c) : [];
        this.className = parts.join(" ");
      },
      contains: (c) => (this.className || "").split(/\s+/).includes(c),
      toggle: (c, on) => {
        if (on === undefined) on = !this.classList.contains(c);
        if (on) this.classList.add(c); else this.classList.remove(c);
      }
    };
  }
  set innerHTML(v) { innerHTMLWrites++; }
  get innerHTML() { return ""; }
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
  removeAttribute(k) { delete this.attrs[k]; }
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
        if (sel.startsWith(".")) {
          if (ch.className.split(/\s+/).includes(sel.slice(1))) out.push(ch);
        } else if (ch.tagName === sel.toUpperCase()) {
          out.push(ch);
        }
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
    if (id === "metrics-sort") node.value = "series_desc";
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}
const outcomeBtns = ["all", "kept", "collapsed", "dropped"].map((o) => getOrCreate("outcome-btn-" + o));
const tabBtns = ["overview", "explore", "labels", "rules", "output"].map((t) => getOrCreate("tab-" + t));

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: new FakeElement("body", "body"),
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => {
    if (sel === ".tab-btn") return tabBtns;
    if (sel === ".seg-btn[data-outcome]") return outcomeBtns;
    return [];
  },
  addEventListener: () => {}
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

const EVIL = "<img src=x onerror=alert(1)>_total";
const FLOOD = "example_request_duration_seconds_bucket";

function limitsAtDefaults() {
  return {
    metric_series_limit: { flag: "-max-series-per-metric-percent", env: "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT", value: 50, max: 100, raisable: true },
    series_limit: { flag: "-max-series", env: "CARDISCOPE_MAX_SERIES", value: 1000000, max: 1000000, raisable: false },
    label_pair_limit: { flag: "-max-series", env: "CARDISCOPE_MAX_SERIES", value: 1000000, max: 1000000, raisable: false },
    label_name_limit: { flag: "", env: "", value: 0, max: 0, raisable: false },
    string_memory: { flag: "", env: "", value: 0, max: 0, raisable: false },
    metric_limit: { flag: "", env: "", value: 0, max: 0, raisable: false }
  };
}

function overflow(fields) {
  return Object.assign({
    metrics_overflowing: 0, metrics_estimated: 0, cap_overflowing: false, cap_overflow_reason: "",
    max_series_per_metric: 500000, top: [], limits: limitsAtDefaults()
  }, fields);
}

let ingestState = null;
function setIngest(capReached, capReason, ov) {
  ingestState = {
    active_window_seconds: 1200, cap_reached: capReached, cap_reason: capReason,
    captured_series: 1000000, overflow_estimated_series: 50000, metric_count: 3,
    estimated_dpm: null, out_of_order_samples: 0, duplicate_timestamp_samples: 0, downstream_rejected_batches: 0
  };
  if (ov !== undefined) ingestState.overflow = ov;
}

const rows = [
  {
    metric_id: 7, name: FLOOD, type: "histogram", help: "", unit: "", active_series: 500000, percent_of_total: 50,
    estimated_dpm: null, after_series: 500000, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false,
    out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 48120,
    overflowing: true, overflow_estimated_series: 48120, overflow_estimate_partial: false, overflow_reason: "metric_series_limit"
  },
  {
    metric_id: 8, name: EVIL, type: "counter", help: "", unit: "", active_series: 20, percent_of_total: 0.1,
    estimated_dpm: null, after_series: 20, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false,
    out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 3,
    overflowing: true, overflow_estimated_series: null, overflow_estimate_partial: false, overflow_reason: "metric_series_limit"
  },
  {
    metric_id: 9, name: "example_quiet_total", type: "counter", help: "", unit: "", active_series: 30, percent_of_total: 0.1,
    estimated_dpm: null, after_series: 30, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false,
    out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0,
    overflowing: false, overflow_estimated_series: null, overflow_estimate_partial: false, overflow_reason: ""
  }
];

const fetchLog = [];
async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  fetchLog.push({ method, path });
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false, scrape_enabled: false });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-07T12:00:00Z", last_reset_at: null },
      ingest: ingestState,
      prediction: {
        rules_revision: 0, before_series: 1000000, dropped_series: 0, collapsed_series: 0, after_series: 1000000,
        reduction_percent: 0, before_billable_series_equiv: 1000000, alloy_projected_dpm: null, alloy_billable_series_equiv: 1000000,
        am_projected_series: null, am_projected_dpm: null, am_billable_series_equiv: null,
        dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
      },
      history: {
        enabled: true, storage_mode: "disk", configured_retention_seconds: 3600, effective_retention_start_ms: null,
        effective_retention_seconds: 0, disk_used_bytes: 0, disk_cap_bytes: 1073741824, disk_cap_evictions_total: 0,
        truncated_by_disk_cap: false, degraded_disk_error: "", segment_count: 0
      },
      forwarding: { configured: false, active: false, mode: "preview", protocol: "" }
    });
  }
  if (path.startsWith("/api/v1/metrics?")) {
    const qs = new URLSearchParams(path.split("?")[1]);
    const items = qs.get("overflow") === "only" ? rows.filter((r) => r.overflowing) : rows;
    return jsonResp(200, { total: items.length, page: 1, limit: 50, items });
  }
  if (path.startsWith("/api/v1/metrics/7?")) {
    return jsonResp(200, { metric: rows[0], labels: [{ label_id: 1, name: "le", distinct_values: 12, top_values: [] }] });
  }
  if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { schema_version: 1, rules: [] }, revision: 0 });
  if (path === "/api/v1/history/series" && method === "POST") {
    return jsonResp(200, {
      total: 0, page: 1, limit: 50, rules_revision: 0, cap_reached: false, overflow_estimated_series: 0,
      metrics_overflowing: 2,
      history: { enabled: true, storage_mode: "disk", configured_retention_seconds: 3600, effective_retention_start_ms: null, effective_retention_seconds: 0, disk_used_bytes: 0, disk_cap_bytes: 1073741824, disk_cap_evictions_total: 0, truncated_by_disk_cap: false, degraded_disk_error: "", segment_count: 0 },
      items: []
    });
  }
  if (path.startsWith("/api/v1/prom/api/v1/")) {
    return jsonResp(200, { status: "success", data: { resultType: "matrix", result: [] } });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

let pollCallback = null;
let nextIntervalId = 1;
const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: (fn, ms) => { if (ms === 5000) pollCallback = fn; return nextIntervalId++; },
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

function flush() { return new Promise((r) => setImmediate(r)); }
async function settle(n) { for (let i = 0; i < (n || 20); i++) await flush(); }

function bannerSnapshot() {
  const banner = getOrCreate("banner-overflow");
  const badge = banner.querySelector(".status-badge");
  const line = getOrCreate("sidebar-overflow-line");
  return {
    hidden: banner.hidden,
    className: banner.className,
    role: banner.getAttribute("role"),
    badge: badge ? badge.textContent : "",
    badgeClass: badge ? badge.className : "",
    text: banner.textContent,
    buttons: banner.querySelectorAll("button").map((b) => b.textContent),
    codeTexts: banner.querySelectorAll("code").map((c) => c.textContent),
    sidebarHidden: line.hidden,
    sidebarText: line.textContent,
    sidebarBadgeClass: (line.querySelector(".status-badge") || { className: "" }).className
  };
}

async function scenario(capReached, capReason, ov) {
  setIngest(capReached, capReason, ov);
  pollCallback();
  await settle();
  return bannerSnapshot();
}

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, Date, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, isFinite, parseFloat
}));

const topLive = [
  { metric_id: 7, name: FLOOD, captured_series: 500000, estimated_series: 48120, estimate_partial: false, reason: "series_limit" },
  { metric_id: 8, name: EVIL, captured_series: 20, estimated_series: null, estimate_partial: false, reason: "series_limit" }
];

(async () => {
  setIngest(true, "series_limit", overflow({
    cap_overflowing: true, cap_overflow_reason: "series_limit", metrics_overflowing: 2, metrics_estimated: 1, top: topLive
  }));
  await settle(30);
  if (typeof pollCallback !== "function") throw new Error("expected the 5s poll callback");
  const out = {};
  out.liveSeries = bannerSnapshot();
  out.overviewText = getOrCreate("metrics-tbody").textContent;
  const toggle = getOrCreate("btn-metrics-overflow-only");
  out.toggleText = toggle.textContent;
  out.toggleHidden = toggle.hidden;

  // Show overflowing metrics: Overview filtered and sorted by overflow.
  const showBtn = getOrCreate("banner-overflow").querySelectorAll("button").find((b) => b.textContent === "Show overflowing metrics");
  if (!showBtn) throw new Error("no Show overflowing metrics button in the live banner");
  showBtn.dispatch("click");
  await settle();
  const lastList = fetchLog.filter((f) => f.path.startsWith("/api/v1/metrics?")).pop();
  out.showFetch = lastList ? lastList.path : "";
  out.sortValue = getOrCreate("metrics-sort").value;
  out.togglePressed = toggle.getAttribute("aria-pressed");
  out.overviewTextFiltered = getOrCreate("metrics-tbody").textContent;
  toggle.dispatch("click");
  await settle();
  const afterToggle = fetchLog.filter((f) => f.path.startsWith("/api/v1/metrics?")).pop();
  out.toggleOffFetch = afterToggle ? afterToggle.path : "";
  out.togglePressedOff = toggle.getAttribute("aria-pressed");

  out.liveLabelPair = await scenario(true, "series_limit", overflow({
    cap_overflowing: true, cap_overflow_reason: "label_pair_limit", metrics_overflowing: 1, metrics_estimated: 1,
    top: [{ metric_id: 7, name: FLOOD, captured_series: 900, estimated_series: 12, estimate_partial: false, reason: "label_pair_limit" }],
    limits: Object.assign(limitsAtDefaults(), {
      label_pair_limit: { flag: "-max-series", env: "CARDISCOPE_MAX_SERIES", value: 100000, max: 1000000, raisable: true }
    })
  }));
  out.liveFixed = await scenario(true, "label_name_limit", overflow({
    cap_overflowing: true, cap_overflow_reason: "label_name_limit", metrics_overflowing: 1, metrics_estimated: 0,
    top: [{ metric_id: 7, name: FLOOD, captured_series: 900, estimated_series: null, estimate_partial: false, reason: "label_name_limit" }]
  }));
  out.perMetric = await scenario(false, "", overflow({
    metrics_overflowing: 3, metrics_estimated: 2,
    top: [
      { metric_id: 7, name: FLOOD, captured_series: 500000, estimated_series: 48120, estimate_partial: false, reason: "metric_series_limit" },
      { metric_id: 10, name: "example_partial_bucket", captured_series: 500000, estimated_series: 1200, estimate_partial: true, reason: "metric_series_limit" },
      { metric_id: 8, name: EVIL, captured_series: 20, estimated_series: null, estimate_partial: false, reason: "metric_series_limit" }
    ]
  }));
  out.perMetricToggleText = getOrCreate("btn-metrics-overflow-only").textContent;
  out.historical = await scenario(true, "series_limit", overflow({}));
  out.historicalNoOverflowField = await scenario(true, "series_limit", undefined);
  out.clear = await scenario(false, "", overflow({}));

  // Metric Detail: the Active series card and the Series table warn.
  setIngest(false, "", overflow({ metrics_overflowing: 2, metrics_estimated: 1, top: topLive.map((m) => Object.assign({}, m, { reason: "metric_series_limit" })) }));
  pollCallback();
  await settle();
  const link = getOrCreate("metrics-tbody").querySelectorAll("a").find((a) => a.textContent === FLOOD);
  if (!link) throw new Error("no link for the flooding metric");
  link.dispatch("click");
  await settle(40);
  const card = getOrCreate("md-stat-active-overflow");
  out.detailCardHidden = card.hidden;
  out.detailCardText = card.textContent;
  const note = getOrCreate("metric-series-overflow-note");
  out.seriesNoteHidden = note.hidden;
  out.seriesNoteText = note.textContent;

  out.styleAttrWrites = styleAttrWrites;
  out.innerHTMLWrites = innerHTMLWrites;
  process.stdout.write(JSON.stringify(out));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

type overflowBannerState struct {
	Hidden            bool     `json:"hidden"`
	ClassName         string   `json:"className"`
	Role              string   `json:"role"`
	Badge             string   `json:"badge"`
	BadgeClass        string   `json:"badgeClass"`
	Text              string   `json:"text"`
	Buttons           []string `json:"buttons"`
	CodeTexts         []string `json:"codeTexts"`
	SidebarHidden     bool     `json:"sidebarHidden"`
	SidebarText       string   `json:"sidebarText"`
	SidebarBadgeClass string   `json:"sidebarBadgeClass"`
}

type overflowUIResult struct {
	LiveSeries                overflowBannerState `json:"liveSeries"`
	OverviewText              string              `json:"overviewText"`
	ToggleText                string              `json:"toggleText"`
	ToggleHidden              bool                `json:"toggleHidden"`
	ShowFetch                 string              `json:"showFetch"`
	SortValue                 string              `json:"sortValue"`
	TogglePressed             string              `json:"togglePressed"`
	OverviewTextFiltered      string              `json:"overviewTextFiltered"`
	ToggleOffFetch            string              `json:"toggleOffFetch"`
	TogglePressedOff          string              `json:"togglePressedOff"`
	LiveLabelPair             overflowBannerState `json:"liveLabelPair"`
	LiveFixed                 overflowBannerState `json:"liveFixed"`
	PerMetric                 overflowBannerState `json:"perMetric"`
	PerMetricToggleText       string              `json:"perMetricToggleText"`
	Historical                overflowBannerState `json:"historical"`
	HistoricalNoOverflowField overflowBannerState `json:"historicalNoOverflowField"`
	Clear                     overflowBannerState `json:"clear"`
	DetailCardHidden          bool                `json:"detailCardHidden"`
	DetailCardText            string              `json:"detailCardText"`
	SeriesNoteHidden          bool                `json:"seriesNoteHidden"`
	SeriesNoteText            string              `json:"seriesNoteText"`
	StyleAttrWrites           int                 `json:"styleAttrWrites"`
	InnerHTMLWrites           int                 `json:"innerHTMLWrites"`
}

func runOverflowUIHarness(t *testing.T) overflowUIResult {
	t.Helper()
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}
	cmd := exec.Command(nodeBin, "-e", overflowUIHarness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("overflow UI harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}
	var res overflowUIResult
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}
	return res
}

func wantContains(t *testing.T, what, got string, toks ...string) {
	t.Helper()
	for _, tok := range toks {
		if !strings.Contains(got, tok) {
			t.Errorf("%s lacks %q:\n%s", what, tok, got)
		}
	}
}

func wantLacks(t *testing.T, what, got string, toks ...string) {
	t.Helper()
	for _, tok := range toks {
		if strings.Contains(got, tok) {
			t.Errorf("%s contains %q:\n%s", what, tok, got)
		}
	}
}

func wantFail(t *testing.T, what string, s overflowBannerState) {
	t.Helper()
	if s.Hidden || !strings.Contains(s.ClassName, "banner-fail") || strings.Contains(s.ClassName, "banner-warn") || s.Role != "alert" {
		t.Errorf("%s banner = hidden %v, class %q, role %q; want visible banner-fail with role alert", what, s.Hidden, s.ClassName, s.Role)
	}
	if !strings.Contains(s.Badge, "\u25CF") || !strings.Contains(s.Badge, "FAIL") || !strings.Contains(s.BadgeClass, "status-fail") {
		t.Errorf("%s badge = %q (%q), want the circle shape, FAIL and status-fail", what, s.Badge, s.BadgeClass)
	}
	if s.SidebarHidden || !strings.Contains(s.SidebarText, "FAIL") || !strings.Contains(s.SidebarBadgeClass, "status-fail") {
		t.Errorf("%s sidebar line = hidden %v, %q (%q); want a visible FAIL line", what, s.SidebarHidden, s.SidebarText, s.SidebarBadgeClass)
	}
}

func wantWarn(t *testing.T, what string, s overflowBannerState) {
	t.Helper()
	if s.Hidden || !strings.Contains(s.ClassName, "banner-warn") || strings.Contains(s.ClassName, "banner-fail") || s.Role != "status" {
		t.Errorf("%s banner = hidden %v, class %q, role %q; want visible banner-warn with role status", what, s.Hidden, s.ClassName, s.Role)
	}
	if !strings.Contains(s.Badge, "\u25C6") || !strings.Contains(s.Badge, "WARN") || !strings.Contains(s.BadgeClass, "status-warn") {
		t.Errorf("%s badge = %q (%q), want the diamond shape, WARN and status-warn", what, s.Badge, s.BadgeClass)
	}
	if s.SidebarHidden || !strings.Contains(s.SidebarText, "WARN") || !strings.Contains(s.SidebarBadgeClass, "status-warn") {
		t.Errorf("%s sidebar line = hidden %v, %q (%q); want a visible WARN line", what, s.SidebarHidden, s.SidebarText, s.SidebarBadgeClass)
	}
}

func TestAppJSOverflowBannerStates(t *testing.T) {
	res := runOverflowUIHarness(t)
	evil := "<img src=x onerror=alert(1)>_total"
	flood := "example_request_duration_seconds_bucket"

	if res.StyleAttrWrites != 0 || res.InnerHTMLWrites != 0 {
		t.Errorf("style attribute writes = %d, innerHTML writes = %d; want 0 and 0", res.StyleAttrWrites, res.InnerHTMLWrites)
	}

	// 1. Live FAIL from cap_overflowing, worded for the series cap.
	live := res.LiveSeries
	wantFail(t, "live series_limit", live)
	wantContains(t, "live series_limit banner", live.Text,
		"Series cap reached: new series of every metric are being refused",
		"15 minutes",
		flood+": about 48,120 series not captured (500,000 captured)",
		evil+": count not estimated (20 captured)",
		"cover captured series only",
		"-max-series is already at its maximum (1,000,000)", "cannot be raised",
		"two cardiscope instances", "drop series in Alloy")
	wantContains(t, "live series_limit sidebar", live.SidebarText, "Series cap")
	if !containsString(live.CodeTexts, evil) || !containsString(live.CodeTexts, flood) {
		t.Errorf("live banner names %v, want both metric names as text nodes", live.CodeTexts)
	}
	if !containsString(live.Buttons, "Show overflowing metrics") {
		t.Errorf("live banner buttons = %v, want Show overflowing metrics", live.Buttons)
	}

	// 2. Other workspace limits are named, and only series needing more of them are refused.
	lp := res.LiveLabelPair
	wantFail(t, "live label_pair_limit", lp)
	wantContains(t, "live label_pair_limit banner", lp.Text,
		"Label-pair limit reached (label_pair_limit)", "only new series that need new label pairs are being refused",
		"Restart with -max-series (CARDISCOPE_MAX_SERIES) above 100,000", "export rules first")
	wantLacks(t, "live label_pair_limit banner", lp.Text, "every metric", "cannot be raised")
	wantContains(t, "live label_pair_limit sidebar", lp.SidebarText, "Label-pair limit")

	fixed := res.LiveFixed
	wantFail(t, "live label_name_limit", fixed)
	wantContains(t, "live label_name_limit banner", fixed.Text,
		"Label-name limit reached (label_name_limit)", "being refused",
		"label_name_limit is a fixed limit and cannot be raised", "two cardiscope instances")
	wantLacks(t, "live label_name_limit banner", fixed.Text, "Restart with")

	// 3. Per-metric WARN.
	pm := res.PerMetric
	wantWarn(t, "per-metric", pm)
	wantContains(t, "per-metric banner", pm.Text,
		"3 metrics over the per-metric cap",
		flood+": about 48,120 series not captured (500,000 captured)",
		"example_partial_bucket: at least 1,200 series not captured (500,000 captured)",
		evil+": count not estimated (20 captured)",
		"Restart with -max-series-per-metric-percent (CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT) above 50",
		"a restart clears captured data and rules, so export rules first")
	wantContains(t, "per-metric sidebar", pm.SidebarText, "Overflow: 3 metrics")
	if !containsString(pm.Buttons, "Show overflowing metrics") {
		t.Errorf("per-metric banner buttons = %v, want Show overflowing metrics", pm.Buttons)
	}
	if res.PerMetricToggleText != "Overflowing only (3)" {
		t.Errorf("toggle text = %q, want %q", res.PerMetricToggleText, "Overflowing only (3)")
	}

	// 4. Historical WARN from cap_reached alone: past tense, no reset offered as the fix.
	for name, h := range map[string]overflowBannerState{"historical": res.Historical, "historical without overflow field": res.HistoricalNoOverflowField} {
		wantWarn(t, name, h)
		wantContains(t, name+" banner", h.Text,
			"A workspace limit (series_limit) was reached earlier", "may be incomplete",
			"No series has been refused for 15 minutes", "No reset is needed for capture to continue")
		wantLacks(t, name+" banner", h.Text, "being refused", "Restart with")
		if len(h.Buttons) != 0 {
			t.Errorf("%s banner buttons = %v, want none (reset is not the fix)", name, h.Buttons)
		}
		wantContains(t, name+" sidebar", h.SidebarText, "Limit reached earlier")
	}

	// 5. Nothing to report: banner and sidebar line hidden.
	if !res.Clear.Hidden || !res.Clear.SidebarHidden {
		t.Errorf("clear state: banner hidden %v, sidebar hidden %v; want both hidden", res.Clear.Hidden, res.Clear.SidebarHidden)
	}
}

func TestAppJSOverflowOverviewAndDetail(t *testing.T) {
	res := runOverflowUIHarness(t)
	evil := "<img src=x onerror=alert(1)>_total"

	wantContains(t, "Overview rows", res.OverviewText, "\u25C6 OVERFLOW ~48k", "\u25C6 OVERFLOW not estimated", evil)
	wantLacks(t, "Overview rows", res.OverviewText, "OVF:48120")
	if res.ToggleHidden || res.ToggleText != "Overflowing only (2)" {
		t.Errorf("toggle = hidden %v, %q; want visible \"Overflowing only (2)\"", res.ToggleHidden, res.ToggleText)
	}

	for _, tok := range []string{"overflow=only", "sort=overflow_desc"} {
		if !strings.Contains(res.ShowFetch, tok) {
			t.Errorf("Show overflowing metrics fetched %q, want %s", res.ShowFetch, tok)
		}
	}
	if res.SortValue != "overflow_desc" || res.TogglePressed != "true" {
		t.Errorf("after Show overflowing metrics: sort = %q, toggle aria-pressed = %q; want overflow_desc, true", res.SortValue, res.TogglePressed)
	}
	wantLacks(t, "filtered Overview rows", res.OverviewTextFiltered, "example_quiet_total")
	if strings.Contains(res.ToggleOffFetch, "overflow=") || res.TogglePressedOff != "false" {
		t.Errorf("toggle off fetched %q with aria-pressed %q; want no overflow filter and false", res.ToggleOffFetch, res.TogglePressedOff)
	}

	if res.DetailCardHidden {
		t.Error("Metric Detail overflow line hidden for an overflowing metric")
	}
	wantContains(t, "Metric Detail Active series card", res.DetailCardText,
		"WARN", "about 48,120 more not captured", "-max-series-per-metric-percent", "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT", "above 50")
	if res.SeriesNoteHidden {
		t.Error("Series table overflow note hidden while metrics_overflowing is 2")
	}
	wantContains(t, "Series table note", res.SeriesNoteText, "WARN", "2 metrics", "not stored in history")
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

// The served page carries the overflow controls app.js drives.
func TestIndexHasOverflowControls(t *testing.T) {
	h := NewHandler(Options{ListenAddr: "127.0.0.1:8080"})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	body, _ := io.ReadAll(rec.Body)
	page := string(body)
	for _, tok := range []string{
		`id="banner-overflow"`,
		`id="sidebar-overflow-line"`,
		`id="btn-metrics-overflow-only"`,
		`<option value="overflow_desc">`,
		`id="md-stat-active-overflow"`,
		`id="metric-series-overflow-note"`,
	} {
		if !strings.Contains(page, tok) {
			t.Errorf("index page lacks %s", tok)
		}
	}
}
