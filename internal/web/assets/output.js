/* SPDX-License-Identifier: Apache-2.0 */
/* Output views: Alloy, OpenTelemetry Collector, Adaptive Metrics, Terraform HCL, and Markdown summary. */
(() => {
  "use strict";

  const C = window.Cardiscope;

  function buildAlloyURL(download) {
    const params = new URLSearchParams();
    const comp = (C.byId("alloy-component-label").value || "").trim();
    const fwd = (C.byId("alloy-forward-to").value || "").trim();
    const fleet = Boolean(C.byId("alloy-fleet-pipeline").checked);
    const pipeName = (C.byId("alloy-pipeline-name").value || "").trim();
    const matchers = (C.byId("alloy-matchers").value || "")
      .split(/\r?\n/)
      .map((s) => s.trim())
      .filter(Boolean);

    if (comp) {
      params.set("component_label", comp);
    }
    if (fwd) {
      params.set("forward_to", fwd);
    }
    if (fleet) {
      params.set("fleet_pipeline", "true");
      if (pipeName) {
        params.set("pipeline_name", pipeName);
      }
      matchers.forEach((m) => {
        params.append("matcher", m);
      });
    }
    if (download) {
      params.set("download", "true");
    }
    const qs = params.toString();
    return `/api/v1/emit/alloy${qs ? `?${qs}` : ""}`;
  }

  async function loadAlloyOutput() {
    const seq = ++C.state.outputSeqs.alloy;
    const reqEpoch = C.state.workspaceEpoch;
    updateExportLinks();
    const out = C.byId("alloy-output");
    try {
      const resp = await C.apiFetch(buildAlloyURL(false));
      if (!C.isCurrentWorkspace(reqEpoch) || seq !== C.state.outputSeqs.alloy) {
        return;
      }
      out.textContent = resp.content || "";
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch) && seq === C.state.outputSeqs.alloy) {
        out.textContent = `// Error generating Alloy configuration: ${err.message}`;
      }
    }
  }

  async function quickCopyAlloyRules() {
    try {
      const resp = await C.apiFetch(buildAlloyURL(false));
      const text = resp?.content || "";
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
        C.showToast("Copied Alloy relabel rules to clipboard");
      } else {
        C.switchTab("output", true);
        C.showToast("Opened Output view (clipboard unavailable)");
      }
    } catch (err) {
      C.showToast(`Copy Alloy failed: ${err.message}`);
    }
  }

  function expressibilityBadge(status) {
    if (status === "exact") {
      return C.statusBadge("ok", "\u25A0", "exact");
    }
    if (status === "warning" || status === "needs_aggregation_choice") {
      return C.statusBadge("warn", "\u25C6", status);
    }
    return C.statusBadge("fail", "\u25CF", status);
  }

  function findRuleByID(ruleID) {
    const rulesList = C.state.ruleset?.rules || [];
    for (let i = 0; i < rulesList.length; i++) {
      if (rulesList[i].id === ruleID) {
        return { rule: rulesList[i], index: i };
      }
    }
    return null;
  }

  async function applyRuleAggregations(ruleID, selected) {
    return C.enqueueRuleEdit((next) => {
      const rule = next.rules.find((r) => r.id === ruleID && r.kind === "drop_metric_label");
      if (!rule) {
        C.showToast("Rule not found in current ruleset");
        return null;
      }
      const clearing = selected.length === 0;
      if (clearing) {
        if (!rule.aggregations?.length) {
          C.showToast("Select at least one aggregation function");
          return null;
        }
        delete rule.aggregations;
      } else {
        rule.aggregations = selected.slice();
      }
      return {
        ruleset: next,
        toast: clearing
          ? "Cleared Adaptive Metrics aggregations"
          : "Updated Adaptive Metrics aggregations",
        onSuccess: () => {
          delete C.state.amDraftAggs[ruleID];
          C.state.lastExpressibilityKeys = Object.create(null);
        }
      };
    });
  }

  function hasAggregationPicker(item, rule) {
    return (
      rule?.kind === "drop_metric_label" &&
      (item.status === "needs_aggregation_choice" || rule.aggregations?.length > 0)
    );
  }

  function pruneAMDrafts(items) {
    const keep = Object.create(null);
    items.forEach((item) => {
      if (hasAggregationPicker(item, findRuleByID(item.rule_id)?.rule)) {
        keep[item.rule_id] = true;
      }
    });
    Object.keys(C.state.amDraftAggs).forEach((id) => {
      if (!keep[id]) {
        delete C.state.amDraftAggs[id];
      }
    });
  }

  function renderChoiceBanner(bannerId, textId, items, outputLabel) {
    const needChoiceCount = items.filter((i) => i.status === "needs_aggregation_choice").length;
    const choiceBanner = C.byId(bannerId);
    const choiceText = C.byId(textId);
    if (choiceBanner && choiceText) {
      if (needChoiceCount > 0) {
        choiceText.textContent = `${needChoiceCount} rule${needChoiceCount === 1 ? " needs" : "s need"} an aggregation choice. Until chosen, it is omitted from the ${outputLabel} and estimate.`;
        choiceBanner.hidden = false;
      } else {
        choiceBanner.hidden = true;
      }
    }
  }

  function renderExpressibilityTable(tbodyId, items, showAggPicker) {
    const tbody = C.byId(tbodyId);
    if (!tbody) {
      return;
    }

    const expKey = JSON.stringify({ rev: C.state.rulesRevision, items: items });
    if (expKey === C.state.lastExpressibilityKeys[tbodyId]) {
      return;
    }
    if (showAggPicker) {
      pruneAMDrafts(items);
    }
    C.state.lastExpressibilityKeys[tbodyId] = expKey;

    const active = document.activeElement;
    const activeInside =
      typeof tbody.contains === "function" && Boolean(active && tbody.contains(active));
    const focusRule = activeInside ? active.getAttribute?.("data-agg-rule") : null;
    const focusControl = activeInside ? active.getAttribute?.("data-agg-control") : null;

    tbody.replaceChildren();
    if (items.length === 0) {
      const emptyTr = C.el("tr");
      const emptyTd = C.el("td", "meta", "No enabled rules to translate.");
      emptyTd.setAttribute("colspan", showAggPicker ? "4" : "3");
      emptyTr.append(emptyTd);
      tbody.append(emptyTr);
      return;
    }

    items.forEach((item) => {
      const tr = C.el("tr");
      const found = findRuleByID(item.rule_id);
      const ruleText = found
        ? `${String(found.index + 1)} \u00b7 ${C.describeRule(found.rule)}`
        : item.rule_id;

      tr.append(C.el("td", "mono-cell", ruleText));

      const statusTd = C.el("td");
      statusTd.append(expressibilityBadge(item.status));
      tr.append(statusTd);

      let detailText = item.reason || "";
      if (item.guidance) {
        detailText = detailText ? `${detailText} - ${item.guidance}` : item.guidance;
      }
      tr.append(C.el("td", "helper-note", detailText));

      if (showAggPicker) {
        const actionTd = C.el("td");
        if (hasAggregationPicker(item, found?.rule)) {
          const picker = C.el("div", "agg-picker");
          const saved = found.rule.aggregations || [];
          const existing = C.state.amDraftAggs[item.rule_id] ?? saved;
          const checks = [];
          const chosenAggregations = () => checks.filter((c) => c.checked).map((c) => c.value);
          const ruleLabel = `rule ${found.index + 1}`;
          const applyBtn = C.el("button", "btn btn-sm btn-primary");
          applyBtn.type = "button";
          applyBtn.setAttribute("data-agg-rule", item.rule_id);
          applyBtn.setAttribute("data-agg-control", "apply");
          const updateApplyLabel = (chosen) => {
            const action = saved.length > 0 && chosen.length === 0 ? "Clear" : "Apply";
            applyBtn.textContent = action;
            applyBtn.setAttribute("aria-label", `${action} aggregations for ${ruleLabel}`);
          };
          C.AM_AGGREGATION_CHOICES.forEach((fn) => {
            const lbl = C.el("label", "agg-option");
            const cb = C.el("input");
            cb.type = "checkbox";
            cb.value = fn;
            cb.checked = existing.indexOf(fn) !== -1;
            cb.setAttribute("data-agg-rule", item.rule_id);
            cb.setAttribute("data-agg-control", fn);
            cb.addEventListener("change", () => {
              const chosen = chosenAggregations();
              C.state.amDraftAggs[item.rule_id] = chosen;
              updateApplyLabel(chosen);
            });
            checks.push(cb);
            lbl.append(cb, fn);
            picker.append(lbl);
          });
          updateApplyLabel(chosenAggregations());
          applyBtn.addEventListener("click", () => {
            applyRuleAggregations(item.rule_id, chosenAggregations());
          });
          picker.append(applyBtn);
          actionTd.append(picker);
        } else {
          actionTd.append(C.el("span", "meta", "-"));
        }
        tr.append(actionTd);
      }

      tbody.append(tr);
    });

    if (activeInside) {
      const controls = Array.from(tbody.querySelectorAll("input")).concat(
        Array.from(tbody.querySelectorAll("button"))
      );
      const exact =
        focusRule && focusControl
          ? controls.find(
              (el) =>
                el.getAttribute?.("data-agg-rule") === focusRule &&
                el.getAttribute?.("data-agg-control") === focusControl
            )
          : null;
      const fallbackId = tbodyId === "am-expressibility-tbody" ? "btn-copy-am" : "btn-copy-tf";
      const target = exact || controls[0] || C.byId(fallbackId);
      target?.focus?.({ preventScroll: true });
    }
  }

  function buildOTelURL(download) {
    const params = new URLSearchParams();
    const proc = C.state.otelOptions?.processorName || "";
    if (proc) {
      params.set("processor_name", proc);
    }
    if (download) {
      params.set("download", "true");
    }
    const qs = params.toString();
    return `/api/v1/emit/otel${qs ? `?${qs}` : ""}`;
  }

  function renderOTelOutput(resp) {
    const out = C.byId("otel-output");
    if (out) {
      out.textContent = resp?.content || "";
    }
    const items = resp?.expressibility?.items || [];
    const warnCount = items.filter(
      (i) => i.status === "warning" || i.status === "unsupported"
    ).length;
    const warnBanner = C.byId("otel-warn-banner");
    const warnText = C.byId("otel-warn-banner-text");
    if (warnBanner && warnText) {
      if (warnCount > 0) {
        warnText.textContent = `${warnCount} rule${warnCount === 1 ? " has" : "s have"} warnings or cannot be translated to OpenTelemetry Collector OTTL. Review details below.`;
        warnBanner.hidden = false;
      } else {
        warnBanner.hidden = true;
      }
    }
    renderExpressibilityTable("otel-expressibility-tbody", items, false);
  }

  async function loadOTelOutput() {
    const seq = ++C.state.outputSeqs.otel;
    const reqEpoch = C.state.workspaceEpoch;
    updateExportLinks();
    const out = C.byId("otel-output");
    try {
      const resp = await C.apiFetch(buildOTelURL(false));
      if (!C.isCurrentWorkspace(reqEpoch) || seq !== C.state.outputSeqs.otel) {
        return;
      }
      renderOTelOutput(resp);
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch) && seq === C.state.outputSeqs.otel && out) {
        out.textContent = `# Error generating OpenTelemetry Collector YAML: ${err.message}`;
      }
    }
  }

  function buildTerraformURL(download) {
    const params = new URLSearchParams();
    const seg = C.state.tfOptions?.segment || "";
    const incProv = Boolean(C.state.tfOptions?.includeProvider);
    if (seg) {
      params.set("segment", seg);
    }
    if (incProv) {
      params.set("include_provider", "true");
    }
    if (download) {
      params.set("download", "true");
    }
    const qs = params.toString();
    return `/api/v1/emit/terraform${qs ? `?${qs}` : ""}`;
  }

  function renderTerraformOutput(resp) {
    const out = C.byId("tf-output");
    if (out) {
      out.textContent = resp?.content || "";
    }
    const items = resp?.expressibility?.items || [];
    renderChoiceBanner("tf-choice-banner", "tf-choice-banner-text", items, "HCL");
    renderExpressibilityTable("tf-expressibility-tbody", items, true);
  }

  async function loadTerraformOutput() {
    const seq = ++C.state.outputSeqs.tf;
    const reqEpoch = C.state.workspaceEpoch;
    updateExportLinks();
    const out = C.byId("tf-output");
    try {
      const resp = await C.apiFetch(buildTerraformURL(false));
      if (!C.isCurrentWorkspace(reqEpoch) || seq !== C.state.outputSeqs.tf) {
        return;
      }
      renderTerraformOutput(resp);
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch) && seq === C.state.outputSeqs.tf && out) {
        out.textContent = `# Error generating Terraform HCL: ${err.message}`;
      }
    }
  }

  function renderAdaptiveMetricsOutput(resp) {
    const out = C.byId("am-output");
    const rulesArr = resp?.rules || [];
    out.textContent = JSON.stringify(rulesArr, null, 2);

    const items = resp?.expressibility?.items || [];
    renderChoiceBanner("am-choice-banner", "am-choice-banner-text", items, "JSON");
    renderExpressibilityTable("am-expressibility-tbody", items, true);
  }

  async function loadAdaptiveMetricsOutput() {
    const seq = ++C.state.outputSeqs.am;
    const reqEpoch = C.state.workspaceEpoch;
    updateExportLinks();
    const out = C.byId("am-output");
    try {
      const resp = await C.apiFetch("/api/v1/emit/adaptive-metrics");
      if (!C.isCurrentWorkspace(reqEpoch) || seq !== C.state.outputSeqs.am) {
        return;
      }
      renderAdaptiveMetricsOutput(resp);
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch) && seq === C.state.outputSeqs.am) {
        out.textContent = `// Error generating Adaptive Metrics JSON: ${err.message}`;
      }
    }
  }

  async function loadSummaryOutput() {
    const seq = ++C.state.outputSeqs.summary;
    const reqEpoch = C.state.workspaceEpoch;
    updateExportLinks();
    const out = C.byId("summary-output");
    try {
      const resp = await C.apiFetch("/api/v1/emit/summary");
      if (!C.isCurrentWorkspace(reqEpoch) || seq !== C.state.outputSeqs.summary) {
        return;
      }
      out.textContent = resp?.markdown || "";
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch) && seq === C.state.outputSeqs.summary) {
        out.textContent = `# Error generating summary\n\n${err.message}`;
      }
    }
  }

  function updateExportLinks() {
    const expRules = C.byId("btn-export-rules");
    if (expRules) {
      expRules.setAttribute("href", "/api/v1/rules?download=true");
    }
    const dlAlloy = C.byId("btn-download-alloy");
    if (dlAlloy) {
      dlAlloy.setAttribute("href", buildAlloyURL(true));
    }
    const dlOTel = C.byId("btn-download-otel");
    if (dlOTel) {
      dlOTel.setAttribute("href", buildOTelURL(true));
    }
    const dlAM = C.byId("btn-download-am");
    if (dlAM) {
      dlAM.setAttribute("href", "/api/v1/emit/adaptive-metrics?download=true");
    }
    const dlTF = C.byId("btn-download-tf");
    if (dlTF) {
      dlTF.setAttribute("href", buildTerraformURL(true));
    }
    const dlSum = C.byId("btn-download-summary");
    if (dlSum) {
      dlSum.setAttribute("href", "/api/v1/emit/summary?download=true");
    }
  }

  function switchOutputSubTab(subtab) {
    let target = subtab;
    if (
      target !== "alloy" &&
      target !== "otel" &&
      target !== "adaptive" &&
      target !== "terraform" &&
      target !== "summary"
    ) {
      target = "alloy";
    }
    C.state.outputSubTab = target;
    document.querySelectorAll(".subtab-btn").forEach((btn) => {
      const selected = btn.getAttribute("data-output-tab") === target;
      btn.setAttribute("aria-selected", selected ? "true" : "false");
      btn.tabIndex = selected ? 0 : -1;
    });
    ["alloy", "otel", "adaptive", "terraform", "summary"].forEach((name) => {
      const panel = C.byId(`output-panel-${name}`);
      if (panel) {
        panel.hidden = name !== target;
      }
    });
    refreshOutputSubTab();
  }

  async function refreshOutputSubTab() {
    if (C.state.outputSubTab === "otel") {
      await loadOTelOutput();
    } else if (C.state.outputSubTab === "adaptive") {
      await loadAdaptiveMetricsOutput();
    } else if (C.state.outputSubTab === "terraform") {
      await loadTerraformOutput();
    } else if (C.state.outputSubTab === "summary") {
      await loadSummaryOutput();
    } else {
      await loadAlloyOutput();
    }
  }

  Object.assign(C, {
    buildAlloyURL: buildAlloyURL,
    loadAlloyOutput: loadAlloyOutput,
    quickCopyAlloyRules: quickCopyAlloyRules,
    expressibilityBadge: expressibilityBadge,
    findRuleByID: findRuleByID,
    applyRuleAggregations: applyRuleAggregations,
    pruneAMDrafts: pruneAMDrafts,
    renderChoiceBanner: renderChoiceBanner,
    renderExpressibilityTable: renderExpressibilityTable,
    buildOTelURL: buildOTelURL,
    renderOTelOutput: renderOTelOutput,
    loadOTelOutput: loadOTelOutput,
    buildTerraformURL: buildTerraformURL,
    renderTerraformOutput: renderTerraformOutput,
    loadTerraformOutput: loadTerraformOutput,
    renderAdaptiveMetricsOutput: renderAdaptiveMetricsOutput,
    loadAdaptiveMetricsOutput: loadAdaptiveMetricsOutput,
    loadSummaryOutput: loadSummaryOutput,
    updateExportLinks: updateExportLinks,
    switchOutputSubTab: switchOutputSubTab,
    refreshOutputSubTab: refreshOutputSubTab
  });
})();
