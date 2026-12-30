// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
)

func runFocusUIHarness(t *testing.T, scenario string) {
	t.Helper()
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}
	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", uiHarnessPrelude+scenario)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("focus UI harness: %v\n%s", err, out)
	}
}

func TestAppJSExploreHistoryFocus(t *testing.T) {
	runPreviewUIHarness(t, `
FakeElement.prototype.focus = function () { if (!this.disabled) document.activeElement = this; };
async function scenario() {
  click("tab-explore");
  const input = getOrCreate("explore-query-input");
  const history = getOrCreate("explore-history");
  const clear = getOrCreate("btn-explore-clear-history");
  function run(query) {
    input.value = query;
    click("btn-explore-run");
    take(rangePath);
  }
  run("sample_first");
  run("sample_second");
  history.focus();
  for (const query of ["sample_second", "sample_first"]) {
    history.value = query;
    history.dispatch("change");
    assert.equal(input.value, query);
    assert.equal(history.value, query, "recall reset the selection");
    assert.ok(document.activeElement === history, "recall moved focus");
  }
  input.value = "edited";
  input.dispatch("input");
  assert.equal(history.value, "", "editing must allow the same query to be selected again");
  history.value = "sample_first";
  history.dispatch("change");
  assert.equal(input.value, "sample_first");
  assert.equal(requests.length, 0, "recall issued another request");
  clear.focus();
  click("btn-explore-clear-history");
  assert.ok(history.disabled && clear.disabled);
  assert.ok(document.activeElement === input, "clearing lost focus");

  for (const control of [history, getOrCreate("tab-overview")]) {
    run("sample_first");
    control.focus();
    window.Cardiscope.resetWorkspaceContext();
    assert.ok(history.disabled && clear.disabled);
    assert.ok(document.activeElement === (control === history ? input : control), "wrong focus after reset");
  }
}
`)
}

func TestAppJSFailedLoginReturnsFocus(t *testing.T) {
	runFocusUIHarness(t, `
document.body.setAttribute("data-page", "login");
FakeElement.prototype.focus = function () { if (!this.disabled) document.activeElement = this; };
const tokenField = getOrCreate("login-token");
const submit = getOrCreate("btn-login-submit");
let disabled = false;
Object.defineProperty(submit, "disabled", {
  get: () => disabled,
  set: (value) => {
    disabled = value;
    if (disabled && document.activeElement === submit) document.activeElement = document.body;
  }
});
const window = {
  document,
  localStorage: { getItem: () => null },
  location: { assign: () => { throw new Error("unexpected sign-in redirect"); } },
  fetch: async (path, opts) => {
    if (path !== "/api/v1/auth/login" || opts.method !== "POST") throw new Error("unexpected sign-in request");
    return jsonResp(401, { error: { message: "Access token declined" } });
  }
};
vm.runInNewContext(appCode, { window, document });

(async () => {
  tokenField.value = "example-input";
  submit.focus();
  getOrCreate("login-form").dispatch("submit");
  if (!submit.disabled) throw new Error("expected submit to be disabled while sign-in is pending");
  await new Promise((resolve) => setImmediate(resolve));
  if (submit.disabled || getOrCreate("login-error").hidden || getOrCreate("login-error-text").textContent !== "Access token declined") {
    throw new Error("expected the failed sign-in message and an enabled submit button");
  }
  if (document.activeElement !== tokenField) throw new Error("failed sign-in did not return focus to the token field");
})().catch((err) => { console.error(err); process.exitCode = 1; });
`)
}

func TestAppJSRulesSearch(t *testing.T) {
	rec := httptest.NewRecorder()
	NewHandler(Options{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	searchInput := regexp.MustCompile(`<input\b[^>]*\bid="rules-search"[^>]*>`).FindString(rec.Body.String())
	if rec.Code != http.StatusOK || !strings.Contains(searchInput, `type="search"`) {
		t.Fatalf("workbench did not serve the rules search field (HTTP %d)", rec.Code)
	}

	runFocusUIHarness(t, `
const assert = require("node:assert/strict");
const keys = new FakeElement("document");
document.addEventListener = keys.addEventListener.bind(keys);
FakeElement.prototype.focus = function () { if (!this.disabled) document.activeElement = this; };
const replaceChildren = FakeElement.prototype.replaceChildren;
FakeElement.prototype.replaceChildren = function (...nodes) {
  if (this !== document.activeElement && this.contains(document.activeElement)) document.activeElement = document.body;
  replaceChildren.call(this, ...nodes);
};
const querySelectorAll = FakeElement.prototype.querySelectorAll;
FakeElement.prototype.querySelectorAll = function (sel) {
  if (sel === "[data-table-focus]") {
    return [...this.querySelectorAll("button"), ...this.querySelectorAll("input")]
      .filter((el) => el.getAttribute("data-table-focus") !== null);
  }
  return querySelectorAll.call(this, sel);
};
const search = new FakeElement("input", "rules-search");
byIdMap.set(search.id, search);
const comment = new FakeElement("input", "rule-comment");
byIdMap.set(comment.id, comment);

let revision = 1;
let ruleset = { schema_version: 1, rules: [
  { id: "base", kind: "drop_metric", metric: "app_requests_total", match_type: "exact", enabled: true },
  { id: "debug", kind: "drop_metric", metric: "app_debug_total", match_type: "exact", comment: "Temporary diagnostics", enabled: true },
  { id: "queue", kind: "drop_metric", metric: "app_queue_depth", match_type: "exact", comment: "Diagnostics only", enabled: false }
] };
const prediction = () => ({ rules_revision: revision, dropped_by_rule: { debug: 7 } });
const writes = [];
const window = {
  document,
  fetch: async (path, opts) => {
    if (path === "/api/v1/auth/me") return jsonResp(200, {});
    if (path === "/api/v1/summary") return jsonResp(200, { workspace: {}, ingest: {}, prediction: prediction() });
    if (path === "/api/v1/rules") {
      if (opts?.method === "PUT") {
        ruleset = JSON.parse(opts.body);
        writes.push(ruleset.rules.map((r) => r.id));
        revision++;
      }
      return jsonResp(200, { ruleset, revision, prediction: prediction() });
    }
    throw new Error("unexpected request: " + path);
  },
  localStorage: { getItem: () => null },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  location: { hash: "#rules", origin: "https://example.com" },
  addEventListener: () => {}
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, navigator: {} });
const flush = () => new Promise((resolve) => setImmediate(resolve));
const list = getOrCreate("rules-list");
const rows = () => list.querySelectorAll("tr").filter((row) => row.querySelector("button"));
const matches = () => rows().map((row) => row.children[2].textContent);
const button = (name) => list.querySelectorAll("button").find((el) => el.getAttribute("aria-label") === name);
const type = (value) => { search.value = value; search.dispatch("input"); };
function slash() {
  let prevented = false;
  keys.dispatch("keydown", { key: "/", preventDefault: () => { prevented = true; } });
  return prevented;
}

(async () => {
  await flush();
  const all = ["exact: app_requests_total", "exact: app_debug_total", "exact: app_queue_depth"];
  assert.deepEqual(matches(), all);
  const staleMove = button("Move rule 2 up");
  comment.focus();
  assert.equal(slash(), false, "slash is not captured in a rule form field");
  assert.equal(document.activeElement, comment);
  document.body.focus();
  assert.equal(slash(), true, "slash is captured outside a form field");
  assert.equal(document.activeElement, search, "slash focuses rules search");

  type("  TEMPorary  ");
  assert.deepEqual(matches(), [all[1]], "search matches comments without case or outer whitespace");
  assert.equal(document.activeElement, search, "filtering keeps focus in the search field");
  assert.match(rows()[0].textContent, /7 dropped/, "the visible rule keeps its own effects");
  for (const name of ["Move rule 2 up", "Move rule 2 down"]) {
    assert.equal(button(name)?.disabled, true, "filtered rows keep their rule number and cannot move");
    button(name).dispatch("click");
  }
  staleMove.dispatch("click");
  await flush();
  assert.deepEqual(writes, [], "move events while filtering do not save an order");

  type("QUEUE_DEPTH");
  assert.deepEqual(matches(), [all[2]], "a match description can find a disabled rule");
  type("absent");
  assert.deepEqual(matches(), []);
  assert.match(getOrCreate("rules-search-status").textContent, /0 of 3/);
  type("exact");
  assert.deepEqual(matches(), all);
  assert.equal(button("Move rule 2 down")?.disabled, true, "even a search matching every row locks reordering");
  type("");
  assert.deepEqual(matches(), all, "clearing restores the full list in saved order");
  assert.equal(button("Move rule 2 up")?.disabled, false);
  button("Move rule 2 up").dispatch("click");
  await flush();
  assert.deepEqual(writes, [["debug", "base", "queue"]], "reordering again saves the full ruleset");
  assert.deepEqual(matches(), [all[1], all[0], all[2]]);

  type("diagnostics");
  const remove = button("Delete rule 1");
  remove.focus();
  remove.dispatch("click");
  await flush();
  assert.deepEqual(writes[1], ["base", "queue"], "deleting a filtered row preserves hidden rules");
  assert.deepEqual(matches(), [all[2]], "the search survives a rule edit");
  assert.equal(document.activeElement, button("Delete rule 2"), "delete focus skips hidden rows");
})().catch((err) => { console.error(err); process.exitCode = 1; });
`)
}

func TestAppJSDynamicTableKeyboardFocus(t *testing.T) {
	runFocusUIHarness(t, `
FakeElement.prototype.focus = function () { document.activeElement = this; };
const replaceChildren = FakeElement.prototype.replaceChildren;
FakeElement.prototype.replaceChildren = function (...nodes) {
  if (this !== document.activeElement && this.contains(document.activeElement)) {
    document.activeElement = document.body;
  }
  replaceChildren.call(this, ...nodes);
};

const region = { label_id: 2, name: "region", distinct_values: 1, metric_count: 1 };
const regionValues = [{ value: "north", series_count: 24 }];
async function fetch(path) {
  if (path === "/api/v1/auth/me") return jsonResp(200, {});
  if (path === "/api/v1/summary") return jsonResp(200, { workspace: {}, ingest: {}, prediction: {} });
  if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { rules: [] }, revision: 0 });
  if (path === "/api/v1/metrics/1?top_k=20") return jsonResp(200, {
    metric: { metric_id: 1, name: "sample_total", type: "counter", active_series: 24 },
    labels: [
      { label_id: 1, name: "method", distinct_values: 1, top_values: [{ value: "GET", series_count: 24 }] },
      { ...region, top_values: regionValues },
      { label_id: 3, name: "request_id", distinct_values: 24, top_values: Array.from({ length: 20 }, (_, i) => ({ value: "sample-" + i, series_count: 1 })) }
    ]
  });
  if (path.startsWith("/api/v1/labels?")) return jsonResp(200, { total: 1, items: [region] });
  if (path === "/api/v1/labels/2?top_k=20") return jsonResp(200, {
    label: region, top_values: regionValues, metrics: ["sample_total"], metric_ids: [1]
  });
  if (path.startsWith("/api/v1/history/") || path.startsWith("/api/v1/prom/")) return jsonResp(200, { items: [], data: { result: [] } });
  throw new Error("unexpected request: " + path);
}
const window = {
  document, fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  location: { hash: "#metric/1", origin: "https://example.com" },
  addEventListener: (type, fn) => { if (type === "hashchange") window.hashchange = fn; }
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, navigator: {} });
const flush = () => new Promise((resolve) => setImmediate(resolve));
const errors = [];
const check = (ok, message) => { if (!ok) errors.push(message); };

(async () => {
  await flush();
  const metricLabels = getOrCreate("metric-detail-labels");
  const findToggle = (name) => metricLabels.querySelectorAll("button").find((b) => b.getAttribute("data-expand-label") === name);
  function toggle(name, text, expanded) {
    const before = findToggle(name);
    if (!before || before.textContent !== text) throw new Error(name + ": missing " + text);
    before.focus();
    before.dispatch("click");
    const after = findToggle(name);
    check(after?.getAttribute("aria-expanded") === expanded, name + ": " + text + " did not change expansion");
    check(after && document.activeElement === after, name + ": " + text + " did not restore focus");
  }
  toggle("request_id", "Show 20", "true");
  toggle("request_id", "Hide values", "false");
  toggle("region", "Show values", "true");
  toggle("region", "Hide values", "false");
  check(metricLabels.querySelector(".table-wrap")?.getAttribute("tabindex") === "0", "metric labels table wrapper is not keyboard focusable");

  window.location.hash = "#labels/2";
  window.hashchange();
  await flush();
  const wrappers = getOrCreate("label-detail-body").querySelectorAll(".table-wrap");
  check(wrappers.length === 2 && wrappers.every((wrapper) => wrapper.getAttribute("tabindex") === "0"), "label detail table wrappers are not both keyboard focusable");
  if (errors.length) throw new Error(errors.join("\n"));
})().catch((err) => { console.error(err); process.exitCode = 1; });
`)
}
