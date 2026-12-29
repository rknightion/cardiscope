// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"os"
	"os/exec"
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
