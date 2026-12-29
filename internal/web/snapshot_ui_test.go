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

// snapshotUIHarness drives app.js in a node vm with a fake DOM and a fake API
// through the #18 snapshot dialogues and read-only state (docs/design.md
// Section 15, Embedded Web UI).
const snapshotUIHarness = uiHarnessPrelude + `
const assert = require("node:assert/strict");
const EVIL_VERSION = "<img src=x onerror=alert(1)>";

let wsState = "live";
let rulesList = [];
let lastResetAt = null;
const fetchLog = [];
let pendingImport = null;

function workspaceJSON() {
  const ws = { included_dpm: 1.0, enforce_forwarding: false, started_at: "2026-12-07T12:00:00Z", last_reset_at: lastResetAt };
  if (wsState === "importing") ws.importing = true;
  if (wsState === "snapshot") {
    ws.snapshot = {
      captured_at: "2026-12-07T11:00:00Z", exported_at: "2026-12-07T11:05:00Z", imported_at: "2026-12-07T12:30:00Z",
      source_version: EVIL_VERSION, format_version: 1
    };
  }
  return ws;
}

function ingestJSON() {
  const snap = wsState === "snapshot";
  return {
    active_window_seconds: 1200, cap_reached: snap, cap_reason: snap ? "series_limit" : "",
    captured_series: 2, overflow_estimated_series: snap ? 50000 : 0, metric_count: 1,
    estimated_dpm: 8, out_of_order_samples: 0, duplicate_timestamp_samples: 0, downstream_rejected_batches: 0,
    overflow: {
      metrics_overflowing: 0, metrics_estimated: 0, cap_overflowing: false, cap_overflow_reason: "",
      max_series_per_metric: 500000, top: [], limits: {}
    }
  };
}

const metricRow = {
  metric_id: 7, name: "example_requests_total", type: "counter", help: "", unit: "", active_series: 2, percent_of_total: 100,
  estimated_dpm: 8, after_series: 2, rule_outcome: "kept", affecting_rules: [], has_native_histogram: false,
  out_of_order_samples: 0, duplicate_timestamp_samples: 0, overflow_samples: 0,
  overflowing: false, overflow_estimated_series: null, overflow_estimate_partial: false, overflow_reason: ""
};

async function fakeFetch(path, opts) {
  const method = ((opts && opts.method) || "GET").toUpperCase();
  const headers = (opts && opts.headers) || {};
  fetchLog.push({ method, path, headers, body: opts && opts.body });
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false, scrape_enabled: true });
  if (path === "/api/v1/summary") {
    return jsonResp(200, {
      workspace: workspaceJSON(),
      ingest: ingestJSON(),
      prediction: {
        rules_revision: 0, before_series: 2, dropped_series: 0, collapsed_series: 0, after_series: 2,
        reduction_percent: 0, before_billable_series_equiv: 2, alloy_projected_dpm: 8, alloy_billable_series_equiv: 2,
        am_projected_series: null, am_projected_dpm: null, am_billable_series_equiv: null,
        dropped_by_rule: {}, collapsed_by_rule: {}, collision_warnings: []
      },
      history: {
        enabled: true, storage_mode: "disk", configured_retention_seconds: 3600, effective_retention_start_ms: null,
        effective_retention_seconds: 0, disk_used_bytes: 0, disk_cap_bytes: 1073741824, disk_cap_evictions_total: 0,
        truncated_by_disk_cap: false, degraded_disk_error: "", segment_count: 0
      },
      forwarding: { configured: true, active: false, mode: "preview", protocol: "" }
    });
  }
  if (path.startsWith("/api/v1/metrics?") || path.startsWith("/api/v1/labels?")) {
    const url = new URL(path, "http://example.com");
    const q = (url.searchParams.get("q") || "").toLowerCase();
    const rows = url.pathname.endsWith("/metrics") ? [metricRow] : [{ name: "instance_zone" }];
    const items = rows.filter((row) => row.name.toLowerCase().includes(q));
    return jsonResp(200, { total: items.length, page: 1, limit: 50, items });
  }
  if (path.startsWith("/api/v1/metrics/7?")) {
    return jsonResp(200, { metric: metricRow, labels: [{ label_id: 1, name: "job", distinct_values: 1, top_values: [] }] });
  }
  if (path === "/api/v1/rules" && method === "PUT") {
    rulesList = JSON.parse(opts.body).rules;
    return jsonResp(200, { ruleset: { schema_version: 1, rules: rulesList }, revision: rulesList.length, prediction: {} });
  }
  if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { schema_version: 1, rules: rulesList }, revision: rulesList.length });
  if (path === "/api/v1/history/series" && method === "POST") {
    return jsonResp(200, {
      total: 1, page: 1, limit: 50, rules_revision: 0, cap_reached: wsState === "snapshot", overflow_estimated_series: 0,
      metrics_overflowing: 0,
      history: { enabled: true, storage_mode: "disk", configured_retention_seconds: 3600, effective_retention_start_ms: null, effective_retention_seconds: 0, disk_used_bytes: 0, disk_cap_bytes: 1073741824, disk_cap_evictions_total: 0, truncated_by_disk_cap: false, degraded_disk_error: "", segment_count: 0 },
      items: [{ labels: { __name__: "example_requests_total", job: "api" }, active_in_catalogue: true, rule_outcome: "kept", latest_value: null, last_timestamp_ms: 0 }]
    });
  }
  if (path.startsWith("/api/v1/prom/api/v1/")) {
    return jsonResp(200, { status: "success", data: { resultType: "matrix", result: [] } });
  }
  if (path.startsWith("/api/v1/workspace/import") && method === "POST") {
    return new Promise((resolve) => { pendingImport = resolve; });
  }
  if (path === "/api/v1/workspace/reset" && method === "POST") {
    wsState = "live";
    lastResetAt = "2026-12-07T13:00:00Z";
    return jsonResp(200, { reset: true });
  }
  return jsonResp(404, { error: { code: "not_found", message: "not found" } });
}

let pollCallback = null;
let nextIntervalId = 1;
let nextTimeoutId = 1;
const timeouts = new Map();
const windowObj = {
  document,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  fetch: fakeFetch,
  setInterval: (fn, ms) => { if (ms === 5000) pollCallback = fn; return nextIntervalId++; },
  clearInterval: () => {},
  setTimeout: (fn) => { const id = nextTimeoutId++; timeouts.set(id, fn); return id; },
  clearTimeout: (id) => { timeouts.delete(id); },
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
async function poll() { pollCallback(); await settle(); }

const E = (id) => getOrCreate(id);
for (const id of ["rule-metric", "rule-label", "rule-target-label"]) {
  E(id).setAttribute("list", id + "-suggestions");
}
function typeName(id, value) {
  E(id).value = value;
  E(id).dispatch("input");
}
function suggestions(id) {
  return E(E(id).getAttribute("list")).querySelectorAll("option").map((option) => option.value);
}
async function finishTyping() {
  const callbacks = Array.from(timeouts.values());
  timeouts.clear();
  for (const fn of callbacks) await fn();
}
function readOnlyView() {
  const banner = E("banner-snapshot");
  const line = E("sidebar-snapshot-line");
  const ovBanner = E("banner-overflow");
  const ovLine = E("sidebar-overflow-line");
  return {
    bannerHidden: banner.hidden,
    bannerText: banner.textContent,
    bannerButtons: banner.querySelectorAll("button").map((b) => b.textContent),
    badgeHidden: line.hidden,
    badgeText: line.textContent,
    badgeClass: (line.querySelector(".status-badge") || { className: "" }).className,
    pasteHidden: E("btn-open-exposition-modal").hidden,
    emptyPasteHidden: E("btn-empty-paste").hidden,
    scrapeHidden: E("btn-open-scrape-modal").hidden,
    forwardingToggleHidden: E("btn-forwarding-toggle").hidden,
    exportHidden: E("btn-open-snapshot-export").hidden,
    importHidden: E("btn-open-snapshot-import").hidden,
    overflowHidden: ovBanner.hidden,
    overflowText: ovBanner.textContent,
    overflowLine: ovLine.textContent,
    historyBadge: E("sidebar-history-badge").textContent,
    historySub: E("stat-history-sub").textContent
  };
}
function importDialog() {
  return {
    open: !E("snapshot-import-modal-backdrop").hidden,
    replaceChecked: E("snapshot-import-rules-replace").checked,
    keepChecked: E("snapshot-import-rules-keep").checked,
    progressHidden: E("snapshot-import-progress").hidden,
    submitDisabled: E("btn-submit-snapshot-import").disabled,
    feedbackHidden: E("snapshot-import-feedback").hidden,
    feedback: E("snapshot-import-feedback").textContent,
    errorsHidden: E("snapshot-import-errors").hidden,
    errors: E("snapshot-import-errors").querySelectorAll("li").map((li) => li.textContent)
  };
}
function resolveImport(resp) {
  if (typeof pendingImport !== "function") throw new Error("no import request is pending");
  const r = pendingImport;
  pendingImport = null;
  r(resp);
}
function importCalls() { return fetchLog.filter((f) => f.path.startsWith("/api/v1/workspace/import")); }
function promCalls() { return fetchLog.filter((f) => f.path.startsWith("/api/v1/prom/")).length; }

vm.runInContext(appCode, vm.createContext({
  window: windowObj, document, URLSearchParams, Date, navigator: {},
  Promise, JSON, Array, Object, Number, String, Boolean, Math, Error, isFinite, parseFloat
}));

(async () => {
  await settle(30);
  if (typeof pollCallback !== "function") throw new Error("expected the 5s poll callback");
  const out = {};
  out.live = readOnlyView();

  // Live Explore history stays on this page and belongs to the current workspace.
  E("tab-explore").dispatch("click");
  await settle();
  const input = E("explore-query-input");
  const history = E("explore-history");
  const recent = () => history.querySelectorAll("option").map(o => o.value).filter(Boolean);
  async function runQuery(query) {
    input.value = query;
    E("btn-explore-run").dispatch("click");
    await settle();
  }
  for (let i = 0; i <= 10; i++) await runQuery("example_metric_" + i);
  await runQuery("example_metric_5");
  assert.deepEqual(recent(), [5, 10, 9, 8, 7, 6, 4, 3, 2, 1].map(i => "example_metric_" + i));
  const callsBeforeRecall = promCalls();
  assert.ok(callsBeforeRecall > 0);
  history.value = recent()[1];
  history.dispatch("change");
  assert.equal(input.value, "example_metric_10");
  E("btn-explore-clear-history").dispatch("click");
  assert.deepEqual(recent(), []);
  assert.equal(input.value, "example_metric_10");
  assert.equal(promCalls(), callsBeforeRecall);
  await runQuery("example_metric_1");
  assert.deepEqual(recent(), ["example_metric_1"]);
  E("tab-overview").dispatch("click");
  await settle();

  // Export dialog: opens, and following the download link closes it.
  E("btn-open-snapshot-export").dispatch("click");
  out.exportOpen = !E("snapshot-export-modal-backdrop").hidden;
  E("btn-snapshot-download").dispatch("click");
  out.exportClosedByDownload = E("snapshot-export-modal-backdrop").hidden;

  // Import dialog rules default: no rules preselects the snapshot's.
  E("btn-open-snapshot-import").dispatch("click");
  await settle();
  out.defaultNoRules = importDialog();
  E("btn-cancel-snapshot-import").dispatch("click");
  rulesList = [{ id: "r1", action: "drop_metrics", enabled: true, metric_regex: "example_.*" }];
  await poll();
  E("btn-open-snapshot-import").dispatch("click");
  await settle();
  out.defaultWithRules = importDialog();

  // Submitting without a file sends nothing.
  E("snapshot-import-form").dispatch("submit");
  await settle();
  out.noFile = importDialog();
  out.noFileCalls = importCalls().length;

  // A malformed Included DPM sends nothing.
  const file = { name: "cardiscope-snapshot.v1.ndjson.gz", size: 1234, type: "application/gzip" };
  E("snapshot-import-file").files = [file];
  E("snapshot-import-dpm").value = "abc";
  E("snapshot-import-form").dispatch("submit");
  await settle();
  out.badDPM = importDialog();
  out.badDPMCalls = importCalls().length;

  // Keep current rules with an Included DPM; the server rejects the file after the reset.
  E("snapshot-import-dpm").value = "2";
  E("snapshot-import-rules-keep").checked = true;
  E("snapshot-import-rules-replace").checked = false;
  E("snapshot-import-form").dispatch("submit");
  await settle();
  out.pending = importDialog();
  const call1 = importCalls()[0] || {};
  out.call1 = { method: call1.method, path: call1.path, contentType: (call1.headers || {})["Content-Type"], csrf: (call1.headers || {})["X-Cardiscope-CSRF"], bodyIsFile: call1.body === file };
  const before = fetchLog.length;
  lastResetAt = "2026-12-07T12:20:00Z";
  resolveImport(jsonResp(422, {
    error: { code: "validation_failed", message: "snapshot rejected; workspace reset and empty" },
    field_errors: [
      { field: "series.labels", message: "invalid_label at line 4" },
      { field: "end.series", message: "count_mismatch at line 9" }
    ]
  }));
  await settle(40);
  out.rejected = importDialog();
  out.summaryReloadedAfterReject = fetchLog.slice(before).some((f) => f.path === "/api/v1/summary");

  // Use the snapshot's rules, blank Included DPM; the import commits.
  E("snapshot-import-dpm").value = "";
  E("snapshot-import-rules-replace").checked = true;
  E("snapshot-import-rules-keep").checked = false;
  E("snapshot-import-form").dispatch("submit");
  await settle();
  out.call2Path = (importCalls()[1] || {}).path || "";
  wsState = "snapshot";
  lastResetAt = "2026-12-07T12:30:00Z";
  resolveImport(jsonResp(200, { workspace: workspaceJSON(), series: 2, metrics: 1 }));
  await settle(60);
  out.afterImport = importDialog();
  out.snapshot = readOnlyView();
  out.toast = E("toast").textContent;

  // Metric Detail: the chart shows the history-off state and queries nothing.
  const promBefore = promCalls();
  const link = E("metrics-tbody").querySelectorAll("a").find((a) => a.textContent === "example_requests_total");
  if (!link) throw new Error("no Overview link for example_requests_total");
  link.dispatch("click");
  await settle(40);
  out.chartWarnHidden = E("metric-chart-warning").hidden;
  out.chartWarn = E("metric-chart-warning-text").textContent;
  out.chartBody = E("metric-chart-container").textContent;
  out.seriesNoteHidden = E("metric-series-overflow-note").hidden;
  out.seriesNote = E("metric-series-overflow-note").textContent;

  // Explore: a query is not sent and the history-off state shows.
  E("tab-explore").dispatch("click");
  await settle();
  E("explore-query-input").value = "rate(example_requests_total[5m])";
  E("btn-explore-run").dispatch("click");
  await settle(40);
  out.exploreWarnHidden = E("explore-warnings").hidden;
  out.exploreWarn = E("explore-warnings-text").textContent;
  out.promCallsInSnapshot = promCalls() - promBefore;
  assert.deepEqual(recent(), [], "import must discard live history and snapshot queries must not be saved");
  // Rule suggestions use the imported catalogue, not sample history.
  E("tab-rules").dispatch("click");
  E("rule-kind").value = "drop_metric_label";
  E("rule-kind").dispatch("change");
  E("rule-match-type").value = "exact";
  const beforeTyping = fetchLog.length;
  typeName("rule-metric", "req");
  typeName("rule-metric", "quests");
  await finishTyping();
  assert.deepEqual(suggestions("rule-metric"), ["example_requests_total"]);
  typeName("rule-label", "zone");
  await finishTyping();
  assert.deepEqual(suggestions("rule-label"), ["instance_zone"]);
  typeName("rule-label", "unseen_label");
  await finishTyping();
  assert.deepEqual(suggestions("rule-label"), []);
  const typingCalls = fetchLog.slice(beforeTyping);
  assert.deepEqual(typingCalls.map(({ method, path }) => {
    const url = new URL(path, "http://example.com");
    assert.ok(Number(url.searchParams.get("limit")) > 0 && Number(url.searchParams.get("limit")) < 50);
    return [method, url.pathname, url.searchParams.get("q")];
  }), [
    ["GET", "/api/v1/metrics", "quests"],
    ["GET", "/api/v1/labels", "zone"],
    ["GET", "/api/v1/labels", "unseen_label"]
  ]);
  E("rule-metric").value = "example_requests_total";
  E("add-rule-form").dispatch("submit");
  await settle();
  assert.equal(rulesList.at(-1).label, "unseen_label");
  E("tab-overview").dispatch("click");
  await settle();

  // Another browser's import in progress.
  wsState = "importing";
  await poll();
  out.importing = readOnlyView();

  // Reset returns the workspace to live.
  wsState = "live";
  await poll();
  out.reset = readOnlyView();

  out.styleAttrWrites = styleAttrWrites;
  out.innerHTMLWrites = innerHTMLWrites;
  process.stdout.write(JSON.stringify(out));
})().catch((err) => {
  process.stderr.write(String(err && err.stack || err) + "\n");
  process.exit(1);
});
`

type snapshotView struct {
	BannerHidden           bool     `json:"bannerHidden"`
	BannerText             string   `json:"bannerText"`
	BannerButtons          []string `json:"bannerButtons"`
	BadgeHidden            bool     `json:"badgeHidden"`
	BadgeText              string   `json:"badgeText"`
	BadgeClass             string   `json:"badgeClass"`
	PasteHidden            bool     `json:"pasteHidden"`
	EmptyPasteHidden       bool     `json:"emptyPasteHidden"`
	ScrapeHidden           bool     `json:"scrapeHidden"`
	ForwardingToggleHidden bool     `json:"forwardingToggleHidden"`
	ExportHidden           bool     `json:"exportHidden"`
	ImportHidden           bool     `json:"importHidden"`
	OverflowHidden         bool     `json:"overflowHidden"`
	OverflowText           string   `json:"overflowText"`
	OverflowLine           string   `json:"overflowLine"`
	HistoryBadge           string   `json:"historyBadge"`
	HistorySub             string   `json:"historySub"`
}

type importDialogState struct {
	Open           bool     `json:"open"`
	ReplaceChecked bool     `json:"replaceChecked"`
	KeepChecked    bool     `json:"keepChecked"`
	ProgressHidden bool     `json:"progressHidden"`
	SubmitDisabled bool     `json:"submitDisabled"`
	FeedbackHidden bool     `json:"feedbackHidden"`
	Feedback       string   `json:"feedback"`
	ErrorsHidden   bool     `json:"errorsHidden"`
	Errors         []string `json:"errors"`
}

type importCall struct {
	Method      string `json:"method"`
	Path        string `json:"path"`
	ContentType string `json:"contentType"`
	CSRF        string `json:"csrf"`
	BodyIsFile  bool   `json:"bodyIsFile"`
}

type snapshotUIResult struct {
	Live                       snapshotView      `json:"live"`
	ExportOpen                 bool              `json:"exportOpen"`
	ExportClosedByDownload     bool              `json:"exportClosedByDownload"`
	DefaultNoRules             importDialogState `json:"defaultNoRules"`
	DefaultWithRules           importDialogState `json:"defaultWithRules"`
	NoFile                     importDialogState `json:"noFile"`
	NoFileCalls                int               `json:"noFileCalls"`
	BadDPM                     importDialogState `json:"badDPM"`
	BadDPMCalls                int               `json:"badDPMCalls"`
	Pending                    importDialogState `json:"pending"`
	Call1                      importCall        `json:"call1"`
	Rejected                   importDialogState `json:"rejected"`
	SummaryReloadedAfterReject bool              `json:"summaryReloadedAfterReject"`
	Call2Path                  string            `json:"call2Path"`
	AfterImport                importDialogState `json:"afterImport"`
	Snapshot                   snapshotView      `json:"snapshot"`
	Toast                      string            `json:"toast"`
	ChartWarnHidden            bool              `json:"chartWarnHidden"`
	ChartWarn                  string            `json:"chartWarn"`
	ChartBody                  string            `json:"chartBody"`
	SeriesNoteHidden           bool              `json:"seriesNoteHidden"`
	SeriesNote                 string            `json:"seriesNote"`
	ExploreWarnHidden          bool              `json:"exploreWarnHidden"`
	ExploreWarn                string            `json:"exploreWarn"`
	PromCallsInSnapshot        int               `json:"promCallsInSnapshot"`
	Importing                  snapshotView      `json:"importing"`
	Reset                      snapshotView      `json:"reset"`
	StyleAttrWrites            int               `json:"styleAttrWrites"`
	InnerHTMLWrites            int               `json:"innerHTMLWrites"`
}

func runSnapshotUIHarness(t *testing.T) snapshotUIResult {
	t.Helper()
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI for app.js behaviour test: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}
	cmd := exec.Command(nodeBin, "-e", snapshotUIHarness)
	cmd.Stdin = bytes.NewReader(appJSBody)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("snapshot UI harness failed: %v\nstderr:\n%s", err, errBuf.String())
	}
	var res snapshotUIResult
	if err := json.Unmarshal(outBuf.Bytes(), &res); err != nil {
		t.Fatalf("decode harness output %q: %v", outBuf.String(), err)
	}
	return res
}

// wantLive checks the live workspace: no snapshot badge or banner, and every
// ingest control offered.
func wantLive(t *testing.T, what string, v snapshotView) {
	t.Helper()
	if !v.BannerHidden || !v.BadgeHidden {
		t.Errorf("%s: snapshot banner hidden %v, badge hidden %v; want both hidden", what, v.BannerHidden, v.BadgeHidden)
	}
	if v.PasteHidden || v.EmptyPasteHidden || v.ScrapeHidden || v.ForwardingToggleHidden {
		t.Errorf("%s: paste hidden %v, empty-state paste hidden %v, scrape hidden %v, forwarding toggle hidden %v; want all shown",
			what, v.PasteHidden, v.EmptyPasteHidden, v.ScrapeHidden, v.ForwardingToggleHidden)
	}
	if v.ExportHidden || v.ImportHidden {
		t.Errorf("%s: Download snapshot hidden %v, Import snapshot hidden %v; want both shown", what, v.ExportHidden, v.ImportHidden)
	}
}

func wantIngestControlsHidden(t *testing.T, what string, v snapshotView) {
	t.Helper()
	if !v.PasteHidden || !v.EmptyPasteHidden || !v.ScrapeHidden || !v.ForwardingToggleHidden {
		t.Errorf("%s: paste hidden %v, empty-state paste hidden %v, scrape hidden %v, forwarding toggle hidden %v; want all hidden",
			what, v.PasteHidden, v.EmptyPasteHidden, v.ScrapeHidden, v.ForwardingToggleHidden)
	}
}

func TestAppJSSnapshotDialogs(t *testing.T) {
	res := runSnapshotUIHarness(t)

	if !res.ExportOpen || !res.ExportClosedByDownload {
		t.Errorf("export dialog opened %v, closed by Download %v; want true, true", res.ExportOpen, res.ExportClosedByDownload)
	}

	// Rules default: the snapshot's rules when the workspace has none, else keep.
	if !res.DefaultNoRules.Open || !res.DefaultNoRules.ReplaceChecked || res.DefaultNoRules.KeepChecked {
		t.Errorf("import dialog with no rules = %+v; want open with Use the snapshot's rules selected", res.DefaultNoRules)
	}
	if !res.DefaultWithRules.Open || res.DefaultWithRules.ReplaceChecked || !res.DefaultWithRules.KeepChecked {
		t.Errorf("import dialog with rules = %+v; want open with Keep current rules selected", res.DefaultWithRules)
	}

	// Client-side refusals send nothing.
	if res.NoFileCalls != 0 || res.NoFile.ErrorsHidden || len(res.NoFile.Errors) != 1 || !strings.Contains(res.NoFile.Errors[0], "Choose a snapshot file") {
		t.Errorf("submit without a file: %d import calls, errors %v (hidden %v); want 0 calls and one error naming the file", res.NoFileCalls, res.NoFile.Errors, res.NoFile.ErrorsHidden)
	}
	if res.BadDPMCalls != 0 || len(res.BadDPM.Errors) != 1 || !strings.Contains(res.BadDPM.Errors[0], "Included DPM") {
		t.Errorf("submit with Included DPM abc: %d import calls, errors %v; want 0 calls and one Included DPM error", res.BadDPMCalls, res.BadDPM.Errors)
	}

	// The upload: gzip body, CSRF header, the chosen rules and Included DPM.
	want := importCall{Method: "POST", Path: "/api/v1/workspace/import?rules=keep&included_dpm=2", ContentType: "application/gzip", CSRF: "1", BodyIsFile: true}
	if res.Call1 != want {
		t.Errorf("import request = %+v, want %+v", res.Call1, want)
	}
	if res.Call2Path != "/api/v1/workspace/import?rules=replace" {
		t.Errorf("import with the snapshot's rules and no Included DPM = %q, want /api/v1/workspace/import?rules=replace", res.Call2Path)
	}

	// Progress while the request runs.
	if res.Pending.ProgressHidden || !res.Pending.SubmitDisabled {
		t.Errorf("while importing: progress hidden %v, submit disabled %v; want progress shown and submit disabled", res.Pending.ProgressHidden, res.Pending.SubmitDisabled)
	}

	// A rejected file: the message, each field error by line and reason, and the summary reloaded.
	rej := res.Rejected
	if !rej.Open || !rej.ProgressHidden || rej.SubmitDisabled {
		t.Errorf("after a rejection: open %v, progress hidden %v, submit disabled %v; want open, hidden, enabled", rej.Open, rej.ProgressHidden, rej.SubmitDisabled)
	}
	if rej.FeedbackHidden || !strings.Contains(rej.Feedback, "snapshot rejected; workspace reset and empty") {
		t.Errorf("rejection feedback = %q (hidden %v); want the server's message", rej.Feedback, rej.FeedbackHidden)
	}
	wantErrs := []string{"series.labels: invalid_label at line 4", "end.series: count_mismatch at line 9"}
	if rej.ErrorsHidden || strings.Join(rej.Errors, "|") != strings.Join(wantErrs, "|") {
		t.Errorf("rejection field errors = %v (hidden %v), want %v", rej.Errors, rej.ErrorsHidden, wantErrs)
	}
	if !res.SummaryReloadedAfterReject {
		t.Error("summary not reloaded after a rejected import")
	}

	// A committed import closes the dialog.
	if res.AfterImport.Open {
		t.Error("import dialog still open after a committed import")
	}
	wantContains(t, "import toast", res.Toast, "2 series", "1 metric")

	if res.StyleAttrWrites != 0 || res.InnerHTMLWrites != 0 {
		t.Errorf("style attribute writes = %d, innerHTML writes = %d; want 0 and 0", res.StyleAttrWrites, res.InnerHTMLWrites)
	}
}

func TestAppJSSnapshotReadOnlyState(t *testing.T) {
	res := runSnapshotUIHarness(t)
	evil := "<img src=x onerror=alert(1)>"

	wantLive(t, "live", res.Live)

	s := res.Snapshot
	if s.BannerHidden {
		t.Fatal("snapshot banner hidden after a committed import")
	}
	wantContains(t, "snapshot banner", s.BannerText,
		"Imported snapshot captured 2026-12-07 11:00:00Z by cardiscope "+evil,
		"Read-only: no ingest and no sample history.",
		"Samples per minute are frozen at capture.",
		"Reset the workspace to receive live data again.")
	if !containsString(s.BannerButtons, "Reset workspace") {
		t.Errorf("snapshot banner buttons = %v, want Reset workspace", s.BannerButtons)
	}
	if s.BadgeHidden || !strings.Contains(s.BadgeText, "□") || !strings.Contains(s.BadgeText, "SNAPSHOT") || !strings.Contains(s.BadgeClass, "status-neutral") {
		t.Errorf("snapshot badge = hidden %v, %q (%q); want the square outline, SNAPSHOT and status-neutral", s.BadgeHidden, s.BadgeText, s.BadgeClass)
	}
	wantIngestControlsHidden(t, "snapshot", s)
	if s.ExportHidden || s.ImportHidden {
		t.Errorf("snapshot: Download snapshot hidden %v, Import snapshot hidden %v; want both shown", s.ExportHidden, s.ImportHidden)
	}

	// The source's cap, worded for the source.
	if s.OverflowHidden {
		t.Error("cap_reached banner hidden for a snapshot whose source hit a cap")
	}
	wantContains(t, "snapshot cap banner", s.OverflowText,
		"The source hit series_limit; about 50,000 series were not captured and are not in this snapshot")
	wantLacks(t, "snapshot cap banner", s.OverflowText, "was reached earlier", "No reset is needed")
	wantContains(t, "snapshot cap sidebar line", s.OverflowLine, "Source hit a limit")

	// History-off state: the sidebar, the chart, the series table, and Explore.
	if !strings.Contains(s.HistoryBadge, "OFF") {
		t.Errorf("sidebar history badge = %q in a snapshot, want OFF", s.HistoryBadge)
	}
	if res.ChartWarnHidden || !strings.Contains(res.ChartWarn, "imported snapshot") || !strings.Contains(res.ChartBody, "no sample history") {
		t.Errorf("Metric Detail chart = warning hidden %v %q, body %q; want the snapshot history-off state", res.ChartWarnHidden, res.ChartWarn, res.ChartBody)
	}
	if res.SeriesNoteHidden || !strings.Contains(res.SeriesNote, "imported snapshot") {
		t.Errorf("series table note = hidden %v, %q; want the snapshot history-off note", res.SeriesNoteHidden, res.SeriesNote)
	}
	if res.ExploreWarnHidden || !strings.Contains(res.ExploreWarn, "imported snapshot") {
		t.Errorf("Explore warning = hidden %v, %q; want the snapshot history-off state", res.ExploreWarnHidden, res.ExploreWarn)
	}
	if res.PromCallsInSnapshot != 0 {
		t.Errorf("history queries sent in a snapshot = %d, want 0", res.PromCallsInSnapshot)
	}

	// Importing (another browser): ingest controls and export hidden.
	im := res.Importing
	if im.BannerHidden || !strings.Contains(im.BannerText, "snapshot import is in progress") {
		t.Errorf("importing banner = hidden %v, %q; want the import-in-progress notice", im.BannerHidden, im.BannerText)
	}
	wantIngestControlsHidden(t, "importing", im)
	if !im.ExportHidden {
		t.Error("Download snapshot shown while an import is in progress")
	}

	// Reset: live again.
	wantLive(t, "after reset", res.Reset)
	if !res.Reset.OverflowHidden {
		t.Errorf("cap banner still shown after reset: %q", res.Reset.OverflowText)
	}
}

// The served page carries the snapshot controls app.js drives.
func TestIndexHasSnapshotControls(t *testing.T) {
	h := NewHandler(Options{ListenAddr: "127.0.0.1:8080"})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	body, _ := io.ReadAll(rec.Body)
	page := string(body)
	for _, tok := range []string{
		`id="btn-open-snapshot-export"`,
		`id="btn-open-snapshot-import"`,
		`id="snapshot-export-modal-backdrop"`,
		`id="btn-snapshot-download" href="/api/v1/workspace/snapshot"`,
		`id="snapshot-import-modal-backdrop"`,
		`id="snapshot-import-form"`,
		`id="snapshot-import-file" type="file" accept=".gz,application/gzip"`,
		`id="snapshot-import-rules-replace"`,
		`id="snapshot-import-rules-keep"`,
		`id="snapshot-import-dpm"`,
		`id="snapshot-import-progress"`,
		`id="snapshot-import-feedback"`,
		`id="snapshot-import-errors"`,
		`id="btn-submit-snapshot-import"`,
		`id="banner-snapshot"`,
		`id="sidebar-snapshot-line"`,
	} {
		if !strings.Contains(page, tok) {
			t.Errorf("index page lacks %s", tok)
		}
	}
}
