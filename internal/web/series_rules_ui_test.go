// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"testing"

	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

func TestUIReplaceTargetBadge(t *testing.T) {
	runPreviewUIHarness(t, `
async function scenario() {
  const C = window.Cardiscope;
  for (const [target, expected] of [
    ["cost$$centre", true], ["tier$$$$1", true], ["env", false], ["__name__", false],
    ["$1", false], ["cost$$$1", false], ["cost$", false]
  ]) {
    const rule = { id: "rename", enabled: true, kind: "replace", source_labels: ["env"], target_label: target };
    C.state.ruleset = { schema_version: 1, rules: [rule] };
    C.renderRulesList();
    const rows = getOrCreate("rules-list");
    assert.ok(rows.textContent.includes(target), "missing rule for " + target);
    assert.equal(rows.textContent.includes("UTF-8"), expected, "badge for " + target);
  }
}
`)
}

func TestUISeriesValueRules(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatalf("node binary is required in CI: %v", err)
		}
		t.Skipf("node binary not found on PATH: %v", err)
	}

	const harness = uiHarnessPrelude + `
const scenario = process.argv[1];
const scoped = scenario === "scoped";
const keep = scenario === "joined_keep";
let revision = 1;
let ruleset = { schema_version: 1, rules: [scoped
  ? { id: "prior", kind: "replace", enabled: true, source_labels: ["__name__"],
      target_label: "__name__", regex: "other_total", replacement: "sample_total" }
  : { id: "joined", kind: keep ? "keep_series" : "drop_series", enabled: true,
      source_labels: ["env", "region"], separator: keep ? "" : "\n", regex: keep ? "prodwest" : "prod\\nwest" }
] };

// Text inputs discard line breaks, including when assigning their value from JS.
const separator = getOrCreate("rule-separator");
let separatorText = "";
Object.defineProperty(separator, "value", {
  get: () => separatorText,
  set: (value) => { separatorText = String(value).replace(/[\r\n]/g, ""); }
});

let scopedRequest;
const prediction = () => ({ rules_revision: revision, collision_warnings: [] });
async function fetch(path, opts) {
  if (path === "/api/v1/auth/me") return jsonResp(200, { auth_enabled: false });
  if (path === "/api/v1/summary") return jsonResp(200, {
    workspace: { included_dpm: 1 }, ingest: {}, prediction: prediction()
  });
  if (path === "/api/v1/rules/scoped-values" && opts.method === "POST") {
    scopedRequest = JSON.parse(opts.body);
    return jsonResp(200, { ruleset: JSON.parse(process.argv[2]) });
  }
  if (path === "/api/v1/rules") {
    if (opts.method === "PUT") {
      if (opts.headers["If-Match"] !== '"' + revision + '"') return jsonResp(412, {});
      ruleset = JSON.parse(opts.body);
      revision++;
    }
    return jsonResp(200, { revision, ruleset, prediction: prediction() });
  }
  if (path === "/api/v1/metrics/1?top_k=20") return jsonResp(200, {
    metric: { metric_id: 1, name: "sample_total", active_series: 2 },
    labels: [{ name: "env", distinct_values: 1, top_values: [{ value: "", series_count: 2 }] }]
  });
  return jsonResp(200, { items: [], data: { result: [] } });
}
const windowObj = {
  document, fetch,
  localStorage: { getItem: () => null, setItem: () => {} },
  matchMedia: () => ({ matches: false }),
  setInterval: () => 1, clearInterval: () => {}, setTimeout: () => 1, clearTimeout: () => {},
  location: { hash: scoped ? "#metric/1" : "#rules", origin: "http://127.0.0.1:8080" },
  addEventListener: () => {}
};
vm.runInNewContext(appCode, { window: windowObj, document, URLSearchParams, navigator: {} });
const settle = () => new Promise((resolve) => setImmediate(resolve));
const buttons = (id) => getOrCreate(id).querySelectorAll("button");

(async () => {
  await settle();
  if (scoped) {
    buttons("metric-detail-labels").find((b) => b.textContent === "Show values").dispatch("click");
    const choices = buttons("metric-detail-labels");
    const onMetric = choices.find((b) => b.textContent.includes("on this metric") && b.textContent.includes("series"));
    const onAllMetrics = choices.find((b) => b.textContent.includes("on all metrics"));
    if (!onMetric || !onAllMetrics) throw new Error("Missing scoped or clearly labelled global series drop action");
    onMetric.dispatch("click");
    await settle();
    if (scopedRequest?.mode !== "exclude" || scopedRequest?.label !== "env" ||
        scopedRequest?.metrics?.length !== 1 || scopedRequest.metrics[0] !== "sample_total" ||
        scopedRequest?.values?.length !== 1 || scopedRequest.values[0] !== "") {
      throw new Error("Scoped drop did not send the selected metric, label and empty value");
    }
  } else {
    const rows = getOrCreate("rules-list");
    if (rows.textContent.includes("undefined") || !rows.textContent.includes("env") || !rows.textContent.includes("region")) {
      throw new Error("Joined series rule does not show its source labels");
    }
    buttons("rules-list").find((b) => b.textContent === "Edit").dispatch("click");
    if (getOrCreate("field-source-labels").hidden || getOrCreate("field-separator").hidden) {
      throw new Error("Joined series fields are hidden in the editor");
    }
    getOrCreate("rule-source-labels").value = "tier, region";
    if (keep) {
      separator.value = "|";
      getOrCreate("rule-regex").value = "prod\\|west";
    }
    getOrCreate("add-rule-form").dispatch("submit");
    await settle();
  }
  process.stdout.write(JSON.stringify(ruleset));
})().catch((err) => { console.error(err); process.exit(1); });
`

	scoped, errs := rules.ScopedValueRules([]string{"sample_total"}, "env", "exclude", []string{""})
	if len(errs) != 0 {
		t.Fatalf("compile fixture for scoped route: %v", errs)
	}
	compiledJSON, err := json.Marshal(scoped)
	if err != nil {
		t.Fatal(err)
	}

	for _, scenario := range []string{"scoped", "joined_drop", "joined_keep"} {
		t.Run(scenario, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), nodeBin, "-e", harness, scenario, string(compiledJSON))
			cmd.Stdin = bytes.NewReader(appJSBody)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("series value rule UI harness failed: %v\n%s", err, stderr.String())
			}
			var got rules.RuleSet
			if err := json.Unmarshal(out, &got); err != nil {
				t.Fatalf("decode saved ruleset: %v", err)
			}
			compiled, err := rules.Compile(got)
			if err != nil {
				t.Fatalf("compile saved ruleset: %v", err)
			}
			if scenario == "scoped" {
				if len(got.Rules) != 4 || got.Rules[3].ID != "prior" {
					t.Fatalf("expected the entire scoped block before the existing rename, got %+v", got.Rules)
				}
				for _, tc := range []struct {
					metric string
					value  string
					keep   bool
				}{
					{"sample_total", "", false},
					{"sample_total", "prod", true},
					{"other_total", "", true},
				} {
					if res := compiled.Eval([]pipeline.LabelPair{{Name: "__name__", Value: tc.metric}, {Name: "env", Value: tc.value}}); res.Keep != tc.keep {
						t.Errorf("metric %s with env %q: keep = %v, want %v", tc.metric, tc.value, res.Keep, tc.keep)
					}
				}
				return
			}

			if len(got.Rules) != 1 || got.Rules[0].ID != "joined" {
				t.Fatalf("expected the joined rule to be edited in place, got %+v", got.Rules)
			}
			for _, tier := range []string{"prod", "dev"} {
				wantKeep := (tier == "prod") == (scenario == "joined_keep")
				labels := []pipeline.LabelPair{{Name: "__name__", Value: "sample_total"}, {Name: "region", Value: "west"}, {Name: "tier", Value: tier}}
				if res := compiled.Eval(labels); res.Keep != wantKeep {
					t.Errorf("edited rule with tier %q: keep = %v, want %v", tier, res.Keep, wantKeep)
				}
			}
		})
	}
}
