// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"os"
	"os/exec"
	"testing"
)

func TestAppJSShareableViewHistory(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}
	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", uiHarnessPrelude+shareableViewHistory)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("shareable view history: %v\n%s", err, out)
	}
}

const shareableViewHistory = `
const assert = require("node:assert/strict");
const E = getOrCreate;
const flush = () => new Promise((resolve) => setImmediate(resolve));
const rangeRequests = [];
const outputRequests = [];
const prom = "/api/v1/prom/api/v1/";
async function fetch(path, options) {
  if (path === "/api/v1/auth/me") return jsonResp(200, {});
  if (path === "/api/v1/summary") return jsonResp(200, { workspace: {}, ingest: {}, prediction: {} });
  if (path === "/api/v1/rules") return jsonResp(200, { revision: 1, ruleset: { rules: [
    { id: "sample", kind: "drop_metric", metric: "sample_total", match_type: "exact", enabled: true }
  ] } });
  if (path === prom + "query_range") rangeRequests.push(new URLSearchParams(options.body));
  if (path === prom + "query") return jsonResp(200, { data: { resultType: "scalar", result: [1, "42"] } });
  if (path.startsWith(prom)) return jsonResp(200, { data: { result: [] } });
  if (path.startsWith("/api/v1/emit/")) {
    outputRequests.push(path);
    return jsonResp(200, { markdown: "Synthetic summary" });
  }
  throw new Error("unexpected request: " + path);
}

const entries = ["#explore"];
let cursor = 0;
let onHashChange;
const location = {
  get hash() { return entries[cursor]; },
  set hash(value) {
    const hash = new URL(value, "https://example.com/").hash;
    if (hash === this.hash) return;
    entries.splice(++cursor, Infinity, hash);
    setImmediate(onHashChange);
  }
};
function traverse(offset) {
  const next = cursor + offset;
  assert.ok(next >= 0 && next < entries.length, "history entry does not exist");
  cursor = next;
  setImmediate(onHashChange);
  return flush();
}
const history = {
  back: () => traverse(-1),
  forward: () => traverse(1),
  replaceState: (_state, _unused, hash) => { entries[cursor] = new URL(hash, "https://example.com/").hash; }
};

function bootPage() {
  byIdMap.clear();
  tabBtns.splice(0, tabBtns.length, ...["overview", "explore", "labels", "rules", "output"].map((tab) => E("tab-" + tab)));
  const buttons = (prefix, attr, values) => values.map((value) => {
    const button = E(prefix + value);
    button.setAttribute(attr, value);
    return button;
  });
  const modeButtons = buttons("explore-mode-", "data-rule-mode", ["before", "after"]);
  const subtabButtons = buttons("subtab-", "data-output-tab", ["alloy", "summary"]);
  subtabButtons[0].setAttribute("aria-selected", "true");
  E("output-panel-summary").hidden = true;
  document.querySelectorAll = (selector) => {
    if (selector === ".tab-btn") return tabBtns;
    if (selector === ".explore-mode-btn") return modeButtons;
    if (selector === ".subtab-btn") return subtabButtons;
    return [];
  };
  // Assigning an unsupported value to a browser select clears its selection.
  for (const [id, initial, choices] of [
    ["explore-range", "3600", ["300", "900", "3600"]],
    ["explore-step", "auto", ["auto", "15s", "1m"]]
  ]) {
    const select = E(id);
    let value = initial;
    Object.defineProperty(select, "value", {
      get: () => value,
      set: (requested) => { value = choices.includes(requested) ? requested : ""; }
    });
  }
  const window = {
    document, fetch, location, history,
    localStorage: { getItem: () => null },
    setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
    addEventListener: (type, fn) => { if (type === "hashchange") onHashChange = fn; }
  };
  vm.runInNewContext(appCode, { window, document, URLSearchParams, AbortController });
  return flush();
}

function edit(id, value, event = "change") {
  E(id).value = value;
  E(id).dispatch(event);
}
const click = (id) => E(id).dispatch("click");
function checkExplore(query, range, step, mode) {
  assert.equal(E("view-explore").hidden, false, "Explore was not restored");
  assert.equal(E("explore-query-input").value, query, "Explore query was not restored");
  assert.equal(E("explore-range").value, range, "Explore range was not restored");
  assert.equal(E("explore-step").value, step, "Explore step was not restored");
  assert.equal(E("explore-mode-" + mode).getAttribute("aria-pressed"), "true", "Explore rule mode was not restored");
}
function checkOutput(tab) {
  assert.equal(E("view-output").hidden, false, "Output was not restored");
  assert.equal(E("output-panel-" + tab).hidden, false, "Output panel was not restored: " + tab);
  assert.equal(E("subtab-" + tab).getAttribute("aria-selected"), "true");
}

(async () => {
  await bootPage();
  const query = 'sum(\n  sample_total{tag="a+b/#%&=α?"}\n)';
  edit("explore-query-input", "sample_draft", "input");
  edit("explore-query-input", query, "input");
  edit("explore-range", "900");
  edit("explore-step", "1m");
  click("explore-mode-after");
  await flush();
  await bootPage(); // Full reload of the URL written by the controls, with a fresh editor.
  checkExplore(query, "900", "1m", "after");
  assert.equal(rangeRequests.length, 3, "restoring Explore should not submit the linked query");
  click("btn-explore-run");
  await flush();
  const request = rangeRequests.at(-1);
  assert.equal(request.get("query"), query);
  assert.equal(request.get("step"), "1m");
  assert.equal(request.get("rule_mode"), "after");
  assert.equal(Number(request.get("end")) - Number(request.get("start")), 900);
  assert.equal(E("explore-instant-wrap").hidden, false, "the submitted query should show its result");
  await history.back();
  checkExplore(query, "900", "1m", "before");
  assert.equal(E("explore-instant-wrap").hidden, true, "history should not show the previous query's result");
  await history.back();
  checkExplore(query, "900", "auto", "before");
  await history.back();
  checkExplore(query, "3600", "auto", "before");
  await history.back();
  checkExplore("", "3600", "auto", "before"); // No entry for each keystroke.
  await history.forward();
  checkExplore(query, "3600", "auto", "before");

  click("tab-rules");
  await flush();
  edit("rules-search", "sample_missing", "input");
  assert.match(E("rules-search-status").textContent, /0 of 1/);
  click("tab-output");
  await flush();
  checkOutput("alloy");
  const requestsBefore = outputRequests.length;
  click("subtab-summary");
  await flush();
  checkOutput("summary");
  assert.deepEqual(outputRequests.slice(requestsBefore), ["/api/v1/emit/summary"], "one sub-tab change should load once");
  await history.back();
  checkOutput("alloy");
  await history.back();
  assert.equal(E("rules-search").value, "sample_missing", "navigation lost the Rules search");
  assert.match(E("rules-search-status").textContent, /0 of 1/);
  await history.forward();
  await history.forward();
  checkOutput("summary");
  click("tab-rules");
  await flush();
  click("tab-output");
  await flush();
  checkOutput("summary"); // Preserve the selected format when opening the tab again.
  await bootPage();
  checkOutput("summary");
  assert.equal(E("summary-output").textContent, "Synthetic summary");

  location.hash = "#output/not-a-format";
  await flush();
  checkOutput("alloy");
  location.hash = "#explore?q=sample_other&range=0&step=invalid&rule_mode=invalid";
  await flush();
  checkExplore("sample_other", "3600", "auto", "before");
  const queryCount = rangeRequests.length;
  location.hash = "#explore?q=%E0%A4&range=900";
  await flush();
  checkExplore("", "3600", "auto", "before");
  assert.equal(rangeRequests.length, queryCount, "malformed links should not run an Explore query");
})().catch((err) => { console.error(err); process.exitCode = 1; });
`
