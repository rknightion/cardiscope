// SPDX-License-Identifier: Apache-2.0

package web

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"
)

func TestWorkbenchAccessibility(t *testing.T) {
	t.Run("live_region_markup", func(t *testing.T) {
		rec := httptest.NewRecorder()
		NewHandler(Options{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET / status = %d, want %d", rec.Code, http.StatusOK)
		}
		for _, id := range []string{"metric-labels-dryrun-out", "explore-result-meta", "rules-collisions"} {
			region := regexp.MustCompile(`<[^>]+\bid="` + id + `"[^>]*>`).FindString(rec.Body.String())
			if !regexp.MustCompile(`\brole="status"`).MatchString(region) || regexp.MustCompile(`\shidden[\s=>]`).MatchString(region) {
				t.Errorf("%s has no mounted status region", id)
			}
		}
	})

	t.Run("rule_validation", func(t *testing.T) {
		runFocusUIHarness(t, accessibilityFixture+`
(async () => {
  await settle();
  click("tab-rules");
  const errors = E("rule-form-errors");
  const metric = E("rule-metric");
  const kind = E("rule-kind");
  const regex = E("rule-regex");
  regex.setAttribute("aria-describedby", "example-regex-hint");
  const describe = (field) => (field.getAttribute("aria-describedby") || "").split(/\s+/);
  function expectInvalid(field, message) {
    check(!errors.hidden && errors.textContent.includes(message), "error list did not show " + message);
    check(document.activeElement === errors, "validation errors did not receive focus");
    check(field.getAttribute("aria-invalid") === "true", field.id + " was not marked invalid");
    check(describe(field).includes(errors.id), field.id + " was not linked to its errors");
  }
  function expectCleared(field) {
    check(field.getAttribute("aria-invalid") === null && !describe(field).includes(errors.id),
      field.id + " retained stale validation ARIA");
  }

  click("btn-validate-rule");
  await settle();
  expectInvalid(metric, "metric is required");
  expectCleared(regex);
  kind.value = "drop_label";
  kind.dispatch("change");
  expectCleared(metric);

  regex.value = "[";
  E("add-rule-form").dispatch("submit");
  await settle();
  expectInvalid(regex, "invalid regular expression");
  check(describe(regex).includes("example-regex-hint"), "validation replaced the existing hint");

  regex.value = "region";
  click("btn-validate-rule");
  await settle();
  expectCleared(regex);
  check(errors.hidden, "successful validation left errors visible");
  check(regex.getAttribute("aria-describedby") === "example-regex-hint", "clearing validation removed the hint");
  finish();
})().catch(fail);
`)
	})

	t.Run("view_titles_and_row_actions", func(t *testing.T) {
		runFocusUIHarness(t, accessibilityFixture+`
function expectTitle(subject) {
  check(document.title?.includes(subject) && document.title?.includes("cardiscope"),
    "page title did not identify " + subject);
}
function expectActions(container, text, targets) {
  const actions = E(container).querySelectorAll("button").filter((b) => b.textContent === text);
  const names = actions.map((b) => b.getAttribute("aria-label") || "");
  check(names.length === targets.length && new Set(names).size === targets.length &&
    targets.every((target, i) => names[i].startsWith(text) && names[i].includes(target)),
    container + ": " + text + " buttons lacked distinct row names");
}

(async () => {
  await settle();
  expectTitle("Overview");
  expectActions("metrics-tbody", "Keep", metrics.map((m) => m.name));
  for (const tab of ["explore", "labels", "rules", "output"]) {
    click("tab-" + tab);
    expectTitle(tab[0].toUpperCase() + tab.slice(1));
    await settle();
  }
  expectActions("rules-list", "Edit", ["rule 1", "rule 2"]);
  expectActions("rules-list", "Delete", ["rule 1", "rule 2"]);

  await navigate("#metric/1");
  expectTitle(metrics[0].name);
  expectActions("metric-series-tbody", "Trace rules", ["north", "south"]);
  expectActions("metric-detail-labels", "Show values", ["region"]);
  expectActions("metric-detail-labels", "Drop label on this metric", ["region"]);
  E("metric-detail-labels").querySelectorAll("button").find((b) => b.textContent === "Show values").dispatch("click");
  expectActions("metric-detail-labels", "Drop series on this metric", ["north", "south"]);
  expectActions("metric-detail-labels", "Drop series on all metrics", ["north", "south"]);
  await navigate("#metric/2");
  expectTitle(metrics[1].name);
  click("btn-metric-back");
  expectTitle("Overview");

  await navigate("#labels/2");
  expectTitle("Labels");
  expectActions("label-detail-body", "Drop series matching value", ["north", "south"]);
  expectActions("label-detail-body", "Drop on this metric", metrics.map((m) => m.name));
  const affected = E("label-detail-body").querySelectorAll("table")[1];
  check(affected?.querySelectorAll("th")[1]?.textContent === "Action", "affected metrics action column has no header");

  click("btn-open-scrape-modal");
  await settle();
  expectActions("scrape-targets-tbody", "Stop", ["north.example.com", "south.example.com"]);
  finish();
})().catch(fail);
`)
	})

	t.Run("live_region_updates", func(t *testing.T) {
		runFocusUIHarness(t, accessibilityFixture+`
const selectAll = FakeElement.prototype.querySelectorAll;
FakeElement.prototype.querySelectorAll = function (selector) {
  if (selector === "input[data-keep-label]") {
    return selectAll.call(this, "input").filter((el) => el.getAttribute("data-keep-label") !== null);
  }
  return selectAll.call(this, selector);
};
(async () => {
  await settle();
  await navigate("#metric/1");
  const label = E("metric-detail-labels").querySelector("input[data-keep-label]");
  label.checked = false;
  label.dispatch("change");
  click("btn-metric-labels-dryrun");
  await settle();
  check(E("metric-labels-dryrun-out").textContent.includes("2 -> 1 series"), "dry-run status did not describe the result");
  check(document.activeElement === E("btn-metric-labels-dryrun"), "dry-run status stole focus");

  click("tab-explore");
  E("explore-query-input").value = "1 + 1";
  click("btn-explore-run");
  await settle();
  check(E("explore-result-meta").textContent.includes("Scalar result"), "Explore status did not identify the scalar result");
  check(document.activeElement === E("btn-explore-run"), "Explore status stole focus");

  click("tab-rules");
  warnings = [{ metric: metrics[0].name, series_count: 2, dropped_labels: ["region"] }];
  click("btn-refresh");
  await settle();
  const list = E("rules-collisions-list");
  const warning = list.querySelector("div");
  check(warning?.textContent.includes(metrics[0].name) && warning.textContent.includes("2 collapsed"),
    "collision status did not describe the warning");
  click("btn-refresh");
  await settle();
  check(list.querySelector("div") === warning, "unchanged collision warning was announced again");
  check(document.activeElement === E("btn-refresh"), "collision warning stole focus");
  finish();
})().catch(fail);
`)
	})
}

const accessibilityFixture = `
const E = getOrCreate;
FakeElement.prototype.focus = function () { document.activeElement = this; };
E("rule-kind").value = "drop_metric";
E("rule-match-type").value = "exact";
E("scrape-modal-backdrop").hidden = true;
const metrics = ["preview_widgets_total", "preview_gadgets_total"].map((name, i) => ({
  metric_id: i + 1, name, type: "counter", active_series: 4, after_series: 0
}));
const ruleset = { schema_version: 1, rules: metrics.map((m, i) => ({
  id: "fixture-rule-" + (i + 1), kind: "drop_metric", enabled: true, match_type: "exact", metric: m.name
})) };
const values = ["north", "south"].map((value) => ({ value, series_count: 2 }));
const label = { label_id: 2, name: "region", distinct_values: 2, metric_count: 2, top_values: values };
let warnings = [];
async function fetch(path, opts) {
  if (path === "/api/v1/auth/me") return jsonResp(200, { scrape_enabled: true });
  if (path === "/api/v1/summary") return jsonResp(200, {
    workspace: {}, ingest: { metric_count: metrics.length }, prediction: { collision_warnings: warnings }
  });
  if (path === "/api/v1/rules" && opts.method === "GET") return jsonResp(200, { ruleset, revision: 1 });
  if (path === "/api/v1/rules" || path === "/api/v1/rules/validate") {
    const draft = JSON.parse(opts.body).rules.at(-1);
    const field = draft.kind === "drop_metric" && !draft.metric ? "metric" : draft.regex === "[" ? "regex" : null;
    if (field) {
      const field_errors = [{ field, message: field === "metric" ? "metric is required" : "invalid regular expression" }];
      return opts.method === "PUT" ? jsonResp(422, { field_errors }) : jsonResp(200, { valid: false, field_errors });
    }
    return jsonResp(200, { valid: true, prediction: { before_series: 2, after_series: 1 } });
  }
  if (path.startsWith("/api/v1/metrics?")) return jsonResp(200, { total: metrics.length, items: metrics });
  if (path.startsWith("/api/v1/metrics/")) return jsonResp(200, {
    metric: metrics[Number(path.match(/metrics\/(\d+)/)[1]) - 1], labels: [label]
  });
  if (path === "/api/v1/history/series") return jsonResp(200, {
    page: 1, limit: 20, total: 2, items: values.map((v) => ({ labels: { region: v.value }, active_in_catalogue: true }))
  });
  if (path.startsWith("/api/v1/labels?")) return jsonResp(200, { total: 1, items: [label] });
  if (path === "/api/v1/labels/2?top_k=20") return jsonResp(200, {
    label, top_values: values, metrics: metrics.map((m) => m.name), metric_ids: [1, 2]
  });
  if (path === "/api/v1/prom/api/v1/query_range") return jsonResp(200, { data: { resultType: "matrix", result: [] } });
  if (path === "/api/v1/prom/api/v1/query") return jsonResp(200, { data: { resultType: "scalar", result: [1, "2"] } });
  if (path === "/api/v1/prom/api/v1/query_exemplars") return jsonResp(200, { data: [] });
  if (path === "/api/v1/scrape/targets") return jsonResp(200, {
    targets: values.map((v, i) => ({ id: String(i), url: "https://" + v.value + ".example.com/metrics" }))
  });
  if (path.startsWith("/api/v1/export/")) return jsonResp(200, { content: "" });
  throw new Error("unexpected request: " + path);
}
const window = {
  document, fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  location: { hash: "#overview", origin: "https://example.com" },
  addEventListener: (type, fn) => { if (type === "hashchange") window.hashchange = fn; }
};
vm.runInNewContext(appCode, { window, document, URLSearchParams, navigator: {}, AbortController });
const settle = () => new Promise((resolve) => setImmediate(resolve));
const click = (id) => { E(id).focus(); E(id).dispatch("click"); };
const navigate = (hash) => { window.location.hash = hash; window.hashchange(); return settle(); };
const errorsFound = [];
const check = (ok, message) => { if (!ok) errorsFound.push(message); };
const finish = () => { if (errorsFound.length) throw new Error(errorsFound.join("\n")); };
const fail = (err) => { console.error(err); process.exitCode = 1; };
`
