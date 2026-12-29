// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"os"
	"os/exec"
	"testing"
)

func TestAppJSPreviewCancellation(t *testing.T) {
	t.Run("MetricDetail", func(t *testing.T) { runPreviewUIHarness(t, metricPreviewCancellation) })
	t.Run("Explore", func(t *testing.T) { runPreviewUIHarness(t, explorePreviewCancellation) })
}

func TestAppJSPreviewRequestContext(t *testing.T) {
	t.Run("ExploreRuleMode", func(t *testing.T) { runPreviewUIHarness(t, exploreSubmittedRuleMode) })
	t.Run("MetricMetadataError", func(t *testing.T) { runPreviewUIHarness(t, obsoleteMetricMetadataError) })
}

func TestAppJSExploreRangeStepChanges(t *testing.T) {
	runPreviewUIHarness(t, exploreRangeStepChanges)
}

func runPreviewUIHarness(t *testing.T, scenario string) {
	t.Helper()
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}
	cmd := exec.CommandContext(t.Context(), nodeBin, "-e", uiHarnessPrelude+previewHarness+scenario+previewHarnessRun)
	cmd.Stdin = bytes.NewReader(appJSBody)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("preview UI harness: %v\n%s", err, out)
	}
}

const previewHarness = `
const assert = require("node:assert/strict");
const seriesPath = "/api/v1/history/series";
const deferredMetadataPath = "/api/v1/metrics/3?top_k=20";
const promPath = "/api/v1/prom/api/v1/";
const rangePath = promPath + "query_range";
const instantPath = promPath + "query";
const exemplarsPath = promPath + "query_exemplars";
const requests = [];
const abortError = () => new DOMException("Synthetic request aborted", "AbortError");
const flush = () => new Promise((resolve) => setImmediate(resolve));

const afterMode = new FakeElement("button");
afterMode.setAttribute("data-rule-mode", "after");
const exploreAfterMode = new FakeElement("button");
exploreAfterMode.setAttribute("data-rule-mode", "after");
const querySelectorAll = document.querySelectorAll;
document.querySelectorAll = (selector) => {
  if (selector === ".metric-mode-btn") return [afterMode];
  if (selector === ".explore-mode-btn") return [exploreAfterMode];
  return querySelectorAll(selector);
};

function fetch(path, { body, signal } = {}) {
  if (path === seriesPath || path.startsWith(promPath) || path === deferredMetadataPath) {
    return new Promise((resolve, reject) => {
      const req = { path, body, resolve, reject, aborted: false };
      requests.push(req);
      signal?.addEventListener("abort", () => {
        req.aborted = true;
        reject(abortError());
      }, { once: true });
    });
  }
  if (path === "/api/v1/auth/me" || path === "/api/v1/workspace/reset") return jsonResp(200, {});
  if (path === "/api/v1/summary") return jsonResp(200, { workspace: {}, ingest: {}, prediction: {} });
  if (path === "/api/v1/rules") return jsonResp(200, { ruleset: { rules: [] }, revision: 0 });
  if (path.startsWith("/api/v1/metrics?")) return jsonResp(200, { total: 0, items: [] });
  const metric = path.match(/^\/api\/v1\/metrics\/(\d+)\?top_k=20$/);
  if (metric) return jsonResp(200, {
    metric: { metric_id: Number(metric[1]), name: "sample_total_" + metric[1], type: "counter", active_series: 1 },
    labels: []
  });
  throw new Error("unexpected request: " + path);
}

const window = {
  document, fetch,
  localStorage: { getItem: () => null },
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  location: { hash: "#overview", origin: "https://example.com" },
  addEventListener: (type, fn) => { if (type === "hashchange") window.hashchange = fn; }
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, AbortController });

const click = (id) => getOrCreate(id).dispatch("click");
function navigate(hash) {
  window.location.hash = hash;
  window.hashchange();
}
function take(path) {
  const i = requests.findIndex((req) => req.path === path);
  assert.notEqual(i, -1, "no preview request to " + path);
  const [req] = requests.splice(i, 1);
  assert.equal(req.aborted, false, "new preview was already aborted at " + path);
  return req;
}
const emptyMatrix = () => jsonResp(200, { data: { result: [] } });
`

const metricPreviewCancellation = `
async function scenario() {
  navigate("#metric/1");
  await flush();
  const firstSeries = take(seriesPath);
  take(rangePath).resolve(emptyMatrix());
  await flush();
  const fallback = take(rangePath);

  afterMode.dispatch("click");
  assert.equal(fallback.aborted, true, "superseded Metric Detail chart fallback was not aborted");
  assert.equal(firstSeries.aborted, true, "superseded Metric Detail series request was not aborted");
  const secondChart = take(rangePath);
  const secondSeries = take(seriesPath);
  await flush();
  assert.equal(getOrCreate("metric-chart-warning").hidden, true, "chart abort displayed a warning");
  assert.equal(getOrCreate("metric-series-info").textContent, "", "series abort changed the result status");

  navigate("#metric/2");
  assert.equal(secondChart.aborted, true, "changing metric did not abort the previous chart request");
  assert.equal(secondSeries.aborted, true, "changing metric did not abort the previous series request");
  await flush();
  const thirdChart = take(rangePath);
  const thirdSeries = take(seriesPath);
  click("btn-metric-back");
  assert.equal(thirdChart.aborted, true, "leaving Metric Detail did not abort its chart request");
  assert.equal(thirdSeries.aborted, true, "leaving Metric Detail did not abort its series request");
}
`

const explorePreviewCancellation = `
async function scenario() {
  click("tab-explore");
  function run(query) {
    getOrCreate("explore-query-input").value = query;
    click("btn-explore-run");
  }
  run("sample_first");
  const firstRange = take(rangePath);
  run("sample_second");
  assert.equal(firstRange.aborted, true, "superseded Explore range request was not aborted");
  take(rangePath).resolve(emptyMatrix());
  await flush();
  const instant = take(instantPath);

  run("sample_third");
  assert.equal(instant.aborted, true, "superseded Explore instant request was not aborted");
  take(rangePath).resolve(emptyMatrix());
  await flush();
  take(instantPath).resolve(jsonResp(200, { data: { resultType: "scalar", result: [1, "42"] } }));
  await flush();
  assert.match(getOrCreate("explore-instant-tbody").textContent, /42/, "latest Explore result did not render");
  assert.equal(getOrCreate("explore-error").hidden, true, "superseded query displayed an error");
  const firstExemplars = take(exemplarsPath);

  const rawHistogram = () => jsonResp(200, { data: { result: [{ histograms: [[1, null]] }] } });
  run("sample_fourth");
  assert.equal(firstExemplars.aborted, true, "superseded Explore exemplar request was not aborted");
  take(rangePath).resolve(rawHistogram());
  await flush();
  take(exemplarsPath).reject(abortError());
  await flush();
  assert.equal(getOrCreate("explore-exemplars-tbody").textContent, "", "exemplar abort displayed an error row");

  run("sample_fifth");
  take(rangePath).reject(abortError());
  await flush();
  assert.equal(getOrCreate("explore-error").hidden, true, "active query abort displayed an error");
  run("sample_sixth");
  take(rangePath).resolve(jsonResp(503, { error: "Synthetic query unavailable" }));
  await flush();
  assert.equal(getOrCreate("explore-error").hidden, false, "ordinary query failure was hidden");
  assert.equal(getOrCreate("explore-error-text").textContent, "Synthetic query unavailable");

  run("sample_seventh");
  take(rangePath).resolve(rawHistogram());
  await flush();
  const leavingExemplars = take(exemplarsPath);
  click("tab-overview");
  assert.equal(leavingExemplars.aborted, true, "leaving Explore did not abort its exemplar request");

  click("tab-explore");
  run("sample_eighth");
  const resetRange = take(rangePath);
  click("btn-confirm-reset");
  await flush();
  assert.equal(resetRange.aborted, true, "resetting the workspace did not abort its Explore request");
  assert.equal(getOrCreate("explore-error").hidden, true, "workspace reset displayed an abort error");
}
`

const exploreRangeStepChanges = `
async function scenario() {
  click("tab-explore");
  const input = getOrCreate("explore-query-input");
  const range = getOrCreate("explore-range");
  const step = getOrCreate("explore-step");
  const change = (control, value) => {
    control.value = value;
    control.dispatch("change");
  };
  input.value = "sample_initial";
  range.value = "3600";
  step.value = "15s";
  click("btn-explore-run");
  let pending = take(rangePath);

  input.value = "  sample_current  ";
  for (const [label, control, value, rangeSeconds, stepValue] of [
    ["Range", range, "900", 900, "15s"],
    ["Step", step, "1m", 900, "1m"],
  ]) {
    change(control, value);
    await flush();
    assert.equal(requests.length, 1, label + " change should submit exactly one Explore query");
    assert.equal(pending.aborted, true, label + " change did not abort the superseded query");
    pending = take(rangePath);
    const params = new URLSearchParams(pending.body);
    assert.equal(params.get("query"), "sample_current", label + " change did not use the current query");
    assert.equal(Number(params.get("end")) - Number(params.get("start")), rangeSeconds);
    assert.equal(params.get("step"), stepValue);
  }

  input.value = "";
  change(range, "300");
  input.value = " \n ";
  change(step, "auto");
  await flush();
  assert.equal(requests.length, 0, "Range or Step change submitted a blank query");
  assert.equal(pending.aborted, false, "blank query edit interrupted the in-flight query");
  assert.equal(getOrCreate("explore-error").hidden, true, "blank query edit displayed a query error");
  click("tab-overview");
}
`

const exploreSubmittedRuleMode = `
async function scenario() {
  click("tab-explore");
  const input = getOrCreate("explore-query-input");
  input.value = "sample_total";
  click("btn-explore-run");
  const range = take(rangePath);

  // Changing the mode with an empty editor does not submit a replacement query.
  input.value = "";
  exploreAfterMode.dispatch("click");
  assert.equal(exploreAfterMode.getAttribute("aria-pressed"), "true", "mode control did not change");
  range.resolve(emptyMatrix());
  await flush();
  const instant = take(instantPath);
  instant.resolve(jsonResp(200, { data: { resultType: "scalar", result: [1, "42"] } }));
  await flush();
  const exemplars = take(exemplarsPath);

  const mode = (req) => new URLSearchParams(req.body).get("rule_mode");
  assert.deepEqual([mode(range), mode(instant), mode(exemplars)], ["before", "before", "before"],
    "Explore stages did not retain the submitted rule mode");
  exemplars.resolve(jsonResp(200, { data: [] }));
  await flush();

  input.value = "sample_total";
  click("btn-explore-run");
  assert.equal(mode(take(rangePath)), "after", "next Explore run did not use the newly selected mode");
  click("tab-overview");
}
`

const obsoleteMetricMetadataError = `
async function scenario() {
  const toast = getOrCreate("toast");
  toast.hidden = true;
  navigate("#metric/3");
  const request = take(deferredMetadataPath);
  const title = getOrCreate("metric-detail-title");
  const loadingTitle = title.textContent;
  click("btn-metric-back");
  assert.equal(getOrCreate("view-metric").hidden, true, "Metric Detail is still active");

  const unavailable = () => jsonResp(503, { error: "Synthetic metric unavailable" });
  request.resolve(unavailable());
  await flush();
  assert.equal(toast.hidden, true, "obsolete Metric Detail metadata failure displayed a toast");
  assert.equal(title.textContent, loadingTitle, "obsolete metadata failure rewrote the hidden view");

  navigate("#metric/3");
  take(deferredMetadataPath).resolve(unavailable());
  await flush();
  assert.equal(toast.hidden, false, "active Metric Detail metadata failure did not display a toast");
  assert.match(toast.textContent, /Synthetic metric unavailable/);
  assert.equal(title.textContent, "Metric unavailable");
}
`

const previewHarnessRun = `
flush().then(scenario).catch((err) => { console.error(err); process.exitCode = 1; });
`
