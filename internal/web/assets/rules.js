/* SPDX-License-Identifier: Apache-2.0 */
/* Rules Workbench: rule list, serialised edit queue, rule actions, and add/edit form. */
(() => {
  "use strict";

  const C = window.Cardiscope;

  let ruleEditQueue = Promise.resolve();
  let deletedRule = null;
  const latestDryRun = new WeakMap();

  function isCurrentRuleRevision({ epoch, revision, resetAt }) {
    return (
      C.isCurrentWorkspace(epoch) &&
      C.state.rulesRevision === revision &&
      (C.state.summary?.workspace?.last_reset_at ?? null) === resetAt
    );
  }

  function undoDeleteRule() {
    const deletion = deletedRule;
    if (!deletion) {
      return;
    }
    enqueueRuleEdit((next) => {
      if (deletedRule !== deletion || !isCurrentRuleRevision(deletion)) {
        return null;
      }
      next.rules.splice(deletion.index, 0, deletion.rule);
      return { ruleset: next, toast: "Deleted rule restored" };
    });
  }

  function ruleUsesNonLegacyName(r) {
    let names = [];
    if (r.metric && r.match_type !== "regex") {
      names.push(r.metric);
    }
    if (Array.isArray(r.metrics)) {
      names = names.concat(r.metrics);
    }
    if (r.label) {
      names.push(r.label);
    }
    if (Array.isArray(r.source_labels)) {
      names = names.concat(r.source_labels);
    }
    // Ignore escaped pairs when looking for captures. A literal $ is itself non-legacy.
    if (r.target_label && !r.target_label.replaceAll("$$", "").includes("$")) {
      names.push(r.target_label);
    }
    for (let i = 0; i < names.length; i++) {
      if (names[i] && !C.LEGACY_LABEL_RE.test(names[i])) {
        return true;
      }
    }
    return false;
  }

  function describeRule(r) {
    switch (r.kind) {
      case "drop_metric":
        return `${r.match_type}: ${r.metric}`;
      case "keep_metrics":
        return `metrics (${(r.metrics || []).length}): ${(r.metrics || []).join(", ")}`;
      case "drop_metric_label":
        return `${r.match_type}: ${r.metric} -> drop label ${r.label}`;
      case "drop_label":
      case "keep_labels":
        return `regex: ${r.regex}`;
      case "drop_series":
      case "keep_series":
        return r.label
          ? `${r.label} =~ /${r.regex}/`
          : `[${(r.source_labels || []).join(", ")}] joined with ${JSON.stringify(r.separator ?? ";")} =~ /${r.regex}/`;
      case "replace":
        return `[${(r.source_labels || []).join(", ")}] =~ /${r.regex}/ -> ${r.target_label} = ${
          r.replacement === undefined || r.replacement === null
            ? "$1"
            : JSON.stringify(r.replacement)
        }`;
      default:
        return r.kind;
    }
  }

  const ruleFormFields = new Set([
    "kind",
    "metric",
    "match-type",
    "metrics",
    "label",
    "source-labels",
    "separator",
    "regex",
    "target-label",
    "replacement",
    "comment"
  ]);
  const invalidRuleInputs = new Set();

  function clearRuleFormInvalidInputs(listId) {
    for (const input of invalidRuleInputs) {
      input.removeAttribute("aria-invalid");
      const descriptions = (input.getAttribute("aria-describedby") || "")
        .split(/\s+/)
        .filter((id) => id && id !== listId);
      if (descriptions.length) {
        input.setAttribute("aria-describedby", descriptions.join(" "));
      } else {
        input.removeAttribute("aria-describedby");
      }
    }
    invalidRuleInputs.clear();
  }

  function markRuleFormInputInvalid({ field, rule_id: ruleId }, listId) {
    const fieldName = field?.replaceAll("_", "-");
    const editingId = C.state.editingRuleId;
    if (
      !ruleFormFields.has(fieldName) ||
      C.byId(`field-${fieldName}`)?.hidden ||
      (editingId && ruleId && editingId !== ruleId)
    ) {
      return;
    }
    const input = C.byId(`rule-${fieldName}`);
    if (!input || invalidRuleInputs.has(input)) {
      return;
    }
    const hint = input.getAttribute("aria-describedby");
    input.setAttribute("aria-invalid", "true");
    input.setAttribute("aria-describedby", hint ? `${hint} ${listId}` : listId);
    invalidRuleInputs.add(input);
  }

  function renderValidationErrors(fieldErrors, listId) {
    const list = C.byId(listId);
    if (!list) {
      return;
    }
    const ruleForm = listId === "rule-form-errors";
    if (ruleForm) {
      clearRuleFormInvalidInputs(listId);
    }
    list.replaceChildren();
    if (!fieldErrors || fieldErrors.length === 0) {
      list.hidden = true;
      return;
    }
    fieldErrors.forEach((fe) => {
      const prefix = fe.rule_id ? `[${fe.rule_id}] ` : "";
      const detail = fe.field ? `${fe.field}: ${fe.message}` : fe.message;
      list.append(C.el("li", "", `${prefix}${detail}`));
      if (ruleForm) {
        markRuleFormInputInvalid(fe, listId);
      }
    });
    list.hidden = false;
    list.focus();
  }

  function startEditRule(rule) {
    C.state.editingRuleId = rule.id;
    C.byId("add-rule-heading").textContent = "Edit rule";
    C.byId("btn-submit-rule").textContent = "Save changes";
    C.byId("btn-cancel-add-rule").hidden = false;
    C.byId("rule-kind").value = rule.kind;
    updateRuleFormFields();
    C.byId("rule-metric").value = rule.metric || "";
    C.byId("rule-match-type").value = rule.match_type || "exact";
    C.byId("rule-metrics").value = Array.isArray(rule.metrics) ? rule.metrics.join("\n") : "";
    C.byId("rule-label").value = rule.label || "";
    C.byId("rule-regex").value = rule.regex || "";
    const sources = !isSeriesRule(rule.kind) || !rule.label ? rule.source_labels || [] : [];
    const csv = sources.join(",");
    C.byId("rule-source-labels").value =
      csv.startsWith("[") || sources.some((s) => s.includes(",") || s !== s.trim())
        ? JSON.stringify(sources)
        : csv;
    const sep = sources.length ? rule.separator : undefined;
    // The single-line field strips literal line breaks, including the separator in scoped rules.
    C.byId("rule-separator").value =
      typeof sep === "string" && (sep === "" || sep.startsWith('"') || /[\r\n]/.test(sep))
        ? JSON.stringify(sep)
        : (sep ?? "");
    C.byId("rule-target-label").value = rule.target_label || "";
    C.byId("rule-replacement").value = typeof rule.replacement === "string" ? rule.replacement : "";
    C.byId("rule-comment").value = rule.comment || "";
    C.byId("rule-dryrun-summary").textContent = "";
    C.byId("rule-kind").focus();
  }

  function cancelEditRule() {
    clearRuleNameSuggestions();
    C.state.editingRuleId = null;
    C.byId("add-rule-heading").textContent = "Add rule";
    C.byId("btn-submit-rule").textContent = "Add rule";
    C.byId("btn-cancel-add-rule").hidden = true;
    C.byId("rule-dryrun-summary").textContent = "";
    renderValidationErrors([], "rule-form-errors");
  }

  function resolveRuleFocusFallback(focusKey, controls, rows) {
    const findControl = (key) =>
      controls.find((el) => !el.disabled && el.getAttribute("data-table-focus") === key);

    if (focusKey.startsWith("up:") || focusKey.startsWith("down:")) {
      const isUp = focusKey.startsWith("up:");
      const ruleId = focusKey.slice(isUp ? 3 : 5);
      const pairedKey = `${isUp ? "down" : "up"}:${ruleId}`;
      return (
        findControl(pairedKey) ||
        findControl(`toggle:${ruleId}`) ||
        findControl(`edit:${ruleId}`) ||
        findControl(`delete:${ruleId}`)
      );
    }
    if (focusKey.startsWith("delete:")) {
      if (rows.length > 0) {
        const target =
          deletedRule && focusKey === `delete:${deletedRule.rule.id}`
            ? rows.find(({ idx }) => idx >= deletedRule.index) || rows.at(-1)
            : rows[0];
        return findControl(`delete:${target.rule.id}`);
      }
      const undoBtn = C.byId("btn-undo-delete-rule");
      if (undoBtn && !undoBtn.hidden && !undoBtn.disabled) {
        return undoBtn;
      }
      const addBtn = C.byId("btn-toggle-add-rule");
      if (addBtn && !addBtn.hidden && !addBtn.disabled) {
        return addBtn;
      }
    }
    return null;
  }

  function ruleSearchQuery() {
    return (C.byId("rules-search")?.value || "").trim().toLowerCase();
  }

  function renderRulesList() {
    C.renderRulesSummaryBadges();
    const container = C.byId("rules-list");
    if (!container) {
      return;
    }
    const rules = C.state.rulesLoaded ? C.state.ruleset?.rules || [] : null;
    if (deletedRule && !isCurrentRuleRevision(deletedRule)) {
      deletedRule = null;
    }
    const clear = C.byId("btn-clear-rules");
    const undo = C.byId("btn-undo-delete-rule");
    if (clear) {
      clear.disabled = !rules?.length;
    }
    if (undo) {
      undo.hidden = !deletedRule;
    }
    const pred = C.state.summary?.prediction;
    const effects = rules?.map((r) => [
      pred?.dropped_by_rule?.[r.id] || 0,
      pred?.collapsed_by_rule?.[r.id] || 0,
      pred?.mutated_by_rule?.[r.id] || 0
    ]);
    const query = ruleSearchQuery();
    const restore = C.beginTableUpdate(container, [rules, effects, query]);
    if (!restore) {
      return;
    }
    const rows = (rules || [])
      .map((rule, idx) => ({ rule, idx, match: describeRule(rule) }))
      .filter(
        ({ rule, match }) =>
          !query ||
          match.toLowerCase().includes(query) ||
          (rule.comment || "").toLowerCase().includes(query)
      );
    const searchStatus = C.byId("rules-search-status");
    const note =
      query && rules ? `${rows.length} of ${rules.length} rules · Clear search to reorder.` : "";
    if (searchStatus.textContent !== note) {
      searchStatus.textContent = note;
    }
    if (rules) {
      renderRuleRows(container, rows, effects, rules.length, Boolean(query));
      restore((focusKey, controls) => resolveRuleFocusFallback(focusKey, controls, rows));
    }
  }

  function renderRuleRows(container, rows, effects, ruleCount, filtered) {
    if (rows.length === 0) {
      const trEmpty = C.el("tr");
      const tdEmpty = C.el(
        "td",
        "meta",
        ruleCount > 0
          ? "No rules match your search."
          : "No rules configured yet. Use Overview actions, Metric Detail, or Add rule below."
      );
      tdEmpty.setAttribute("colspan", "7");
      trEmpty.append(tdEmpty);
      container.append(trEmpty);
      return;
    }

    rows.forEach(({ rule: r, idx, match }) => {
      const ruleId = r.id;
      const tr = C.el("tr", r.enabled ? "" : "row-disabled");

      // Order + up/down
      const ordTd = C.el("td", "mono-cell col-nowrap");
      ordTd.append(C.el("span", "", `${String(idx + 1)} `));
      const upBtn = C.el("button", "btn btn-icon", "\u2191");
      upBtn.type = "button";
      upBtn.setAttribute("aria-label", `Move rule ${idx + 1} up`);
      upBtn.setAttribute("data-table-focus", `up:${ruleId}`);
      upBtn.disabled = filtered || idx === 0;
      upBtn.addEventListener("click", () => {
        if (upBtn.disabled || ruleSearchQuery()) {
          return;
        }
        enqueueRuleEdit((next) => {
          const targetIdx = findRuleIndex(next.rules, ruleId, idx);
          if (targetIdx <= 0) {
            return null;
          }
          const tmp = next.rules[targetIdx - 1];
          next.rules[targetIdx - 1] = next.rules[targetIdx];
          next.rules[targetIdx] = tmp;
          return { ruleset: next, toast: "Rule moved up" };
        });
      });
      const downBtn = C.el("button", "btn btn-icon", "\u2193");
      downBtn.type = "button";
      downBtn.setAttribute("aria-label", `Move rule ${idx + 1} down`);
      downBtn.setAttribute("data-table-focus", `down:${ruleId}`);
      downBtn.disabled = filtered || idx === ruleCount - 1;
      downBtn.addEventListener("click", () => {
        if (downBtn.disabled || ruleSearchQuery()) {
          return;
        }
        enqueueRuleEdit((next) => {
          const targetIdx = findRuleIndex(next.rules, ruleId, idx);
          if (targetIdx < 0 || targetIdx >= next.rules.length - 1) {
            return null;
          }
          const tmp = next.rules[targetIdx + 1];
          next.rules[targetIdx + 1] = next.rules[targetIdx];
          next.rules[targetIdx] = tmp;
          return { ruleset: next, toast: "Rule moved down" };
        });
      });
      ordTd.append(upBtn, " ", downBtn);

      const kindTd = C.el("td", "mono-cell col-nowrap", r.kind);
      if (ruleUsesNonLegacyName(r)) {
        kindTd.append(" ", C.el("span", "mini-badge mini-badge-accent", "UTF-8"));
      }
      const matchTd = C.el("td", "mono-cell", match);
      const commentTd = C.el("td", "type-text", r.comment || "");

      const effTd = C.el("td", "col-nowrap");
      const [droppedN, collN, mutatedN] = effects[idx];
      if (droppedN > 0) {
        effTd.append(
          C.statusBadge("fail", "\u25CF", "DROPPED"),
          " ",
          C.el("span", "mono", `${C.formatInt(droppedN)} dropped`)
        );
      }
      if (collN > 0) {
        const collapsed = C.el("div");
        collapsed.append(
          C.outcomeBadge("collapsed"),
          " ",
          C.el("span", "mono", `${C.formatInt(collN)} collapsed`)
        );
        effTd.append(collapsed);
      }
      if (mutatedN > 0) {
        const mutated = C.el("div");
        mutated.append(
          C.outcomeBadge("mutated"),
          " ",
          C.el("span", "mono", `${C.formatInt(mutatedN)} mutated`)
        );
        effTd.append(mutated);
      }
      if (droppedN === 0 && collN === 0 && mutatedN === 0) {
        effTd.append(C.el("span", "meta", r.enabled ? "0 affected" : "Disabled"));
      }

      const onTd = C.el("td");
      const toggle = C.el("input");
      toggle.type = "checkbox";
      toggle.checked = Boolean(r.enabled);
      toggle.setAttribute("aria-label", `Toggle rule ${idx + 1}`);
      toggle.setAttribute("data-table-focus", `toggle:${ruleId}`);
      toggle.addEventListener("change", () => {
        const desired = toggle.checked;
        enqueueRuleEdit((next) => {
          const targetIdx = findRuleIndex(next.rules, ruleId, idx);
          if (targetIdx < 0) {
            return null;
          }
          next.rules[targetIdx].enabled = desired;
          return { ruleset: next, toast: desired ? "Rule enabled" : "Rule disabled" };
        }).then((ok) => {
          if (!ok) {
            toggle.checked = Boolean(r.enabled);
          }
        });
      });
      onTd.append(toggle);

      const actTd = C.el("td", "actions-cell");
      const editBtn = C.el("button", "btn btn-sm btn-ghost", "Edit");
      editBtn.type = "button";
      editBtn.setAttribute("aria-label", `Edit rule ${idx + 1}`);
      editBtn.setAttribute("data-table-focus", `edit:${ruleId}`);
      editBtn.addEventListener("click", () => {
        startEditRule(r);
      });
      const delBtn = C.el("button", "btn btn-sm btn-ghost", "Delete");
      delBtn.type = "button";
      delBtn.setAttribute("aria-label", `Delete rule ${idx + 1}`);
      delBtn.setAttribute("data-table-focus", `delete:${ruleId}`);
      delBtn.addEventListener("click", () => {
        enqueueRuleEdit((next) => {
          const targetIdx = findRuleIndex(next.rules, ruleId, idx);
          if (targetIdx < 0) {
            return null;
          }
          const [rule] = next.rules.splice(targetIdx, 1);
          return { ruleset: next, toast: "Rule deleted", deletion: { rule, index: targetIdx } };
        });
      });
      actTd.append(editBtn, delBtn);

      tr.append(ordTd, kindTd, matchTd, commentTd, effTd, onTd, actTd);
      container.append(tr);
    });
  }

  function findRuleIndex(list, ruleId, fallbackIdx) {
    if (ruleId) {
      for (let i = 0; i < list.length; i++) {
        if (list[i].id === ruleId) {
          return i;
        }
      }
      return -1;
    }
    return fallbackIdx >= 0 && fallbackIdx < list.length ? fallbackIdx : -1;
  }

  function cloneRules() {
    const copy = JSON.parse(JSON.stringify(C.state.ruleset || { schema_version: 1, rules: [] }));
    copy.schema_version = 1;
    if (!Array.isArray(copy.rules)) {
      copy.rules = [];
    }
    return copy;
  }

  function epochPendingEdits(epoch) {
    return C.state.pendingRuleEditsByEpoch[epoch] || 0;
  }

  function enqueueRuleEdit(mutatorFn) {
    const editEpoch = C.state.workspaceEpoch;
    if (!C.state.rulesLoaded) {
      C.showToast("Rules are still loading");
      return Promise.resolve(false);
    }
    C.state.pendingRuleEditsByEpoch[editEpoch] = epochPendingEdits(editEpoch) + 1;
    C.state.rulesMutationSeq++;
    const run = ruleEditQueue.then(async () => {
      try {
        if (!C.state.rulesLoaded || !C.isCurrentWorkspace(editEpoch)) {
          return false;
        }
        const current = cloneRules();
        const plan = await mutatorFn(current);
        if (!plan?.ruleset) {
          return false;
        }
        if (!C.state.rulesLoaded || !C.isCurrentWorkspace(editEpoch)) {
          return false;
        }
        const ok = await saveRules(plan, editEpoch);
        if (ok && C.isCurrentWorkspace(editEpoch)) {
          if (typeof plan.onSuccess === "function") {
            plan.onSuccess();
          }
          C.state.needsPostEditRefresh = true;
        }
        return ok;
      } catch (err) {
        if (C.isCurrentWorkspace(editEpoch)) {
          C.showToast(`Failed to save rules: ${err?.message ? err.message : String(err)}`);
        }
        return false;
      } finally {
        const remaining = Math.max(0, epochPendingEdits(editEpoch) - 1);
        if (remaining === 0) {
          delete C.state.pendingRuleEditsByEpoch[editEpoch];
        } else {
          C.state.pendingRuleEditsByEpoch[editEpoch] = remaining;
        }
        if (remaining === 0 && C.state.needsPostEditRefresh && C.isCurrentWorkspace(editEpoch)) {
          C.state.needsPostEditRefresh = false;
          await C.refreshAll();
          if (
            C.state.activeTab === "metric" &&
            C.state.metricDetail.metricId !== null &&
            C.isCurrentWorkspace(editEpoch)
          ) {
            await C.openMetricDetail(C.state.metricDetail.metricId, false);
          }
        }
      }
    });
    ruleEditQueue = run.then(
      () => {},
      () => {}
    );
    return run;
  }

  async function saveRules({ ruleset, toast, deletion, errorsId }, targetEpoch) {
    if (!C.isCurrentWorkspace(targetEpoch)) {
      return false;
    }
    if (errorsId) {
      renderValidationErrors([], errorsId);
    }
    let respETag = "";
    const ifMatch = C.state.rulesETag || `"${String(C.state.rulesRevision)}"`;
    const resetAt = C.state.summary?.workspace?.last_reset_at ?? null;
    try {
      const resp = await C.apiFetch("/api/v1/rules", {
        method: "PUT",
        headers: { "If-Match": ifMatch },
        json: ruleset,
        onResponse: (r) => {
          if (r?.headers && typeof r.headers.get === "function") {
            respETag = r.headers.get("ETag") || r.headers.get("etag") || "";
          }
        }
      });
      if (!C.isCurrentWorkspace(targetEpoch)) {
        return false;
      }
      C.state.ruleset = resp.ruleset;
      C.state.rulesRevision = Number(resp.revision || 0);
      C.state.rulesETag = respETag || `"${String(C.state.rulesRevision)}"`;
      deletedRule = deletion
        ? { ...deletion, epoch: targetEpoch, revision: C.state.rulesRevision, resetAt }
        : null;
      C.state.rulesMutationSeq++;
      if (C.state.summary) {
        C.state.summary.prediction = resp.prediction;
        C.renderSummary(C.state.summary);
      }
      renderRulesList();
      if (toast) {
        C.showToast(toast);
      }
      return true;
    } catch (err) {
      if (!C.isCurrentWorkspace(targetEpoch)) {
        return false;
      }
      if (err.status === 412) {
        deletedRule = null;
        renderRulesList();
        C.state.needsPostEditRefresh = true;
        try {
          await loadRules(true);
          C.showToast("Rules changed elsewhere; reloaded latest rules");
        } catch (reloadErr) {
          C.showToast(`Rules changed elsewhere; failed to reload: ${reloadErr.message}`);
        }
        return false;
      }
      if (errorsId) {
        renderValidationErrors(err.payload?.field_errors || [{ message: err.message }], errorsId);
      } else if (err.status === 422) {
        C.showToast("Rule validation failed");
      } else {
        C.showToast(`Failed to save rules: ${err.message}`);
      }
      return false;
    }
  }

  async function loadRules(force) {
    const reqEpoch = C.state.workspaceEpoch;
    const reqSeq = C.state.rulesMutationSeq;
    let respETag = "";
    const data = await C.apiFetch("/api/v1/rules", {
      onResponse: (r) => {
        if (r?.headers && typeof r.headers.get === "function") {
          respETag = r.headers.get("ETag") || r.headers.get("etag") || "";
        }
      }
    });
    const incomingRev = Number(data.revision || 0);
    if (
      !C.isCurrentWorkspace(reqEpoch) ||
      (!force &&
        (epochPendingEdits(reqEpoch) > 0 ||
          reqSeq !== C.state.rulesMutationSeq ||
          incomingRev < C.state.rulesRevision))
    ) {
      return;
    }
    C.state.ruleset = data.ruleset || { schema_version: 1, rules: [] };
    C.state.rulesRevision = incomingRev;
    C.state.rulesETag = respETag || `"${String(incomingRev)}"`;
    C.state.rulesLoaded = true;
    if (force) {
      C.state.rulesMutationSeq++;
    }
    renderRulesList();
  }

  /* Rule actions */
  function actionDropMetric(metricName) {
    return enqueueRuleEdit((next) => {
      const already = next.rules.some(
        (r) =>
          r.enabled &&
          r.kind === "drop_metric" &&
          r.match_type === "exact" &&
          r.metric === metricName
      );
      if (already) {
        C.showToast(`Drop rule already exists for ${metricName}`);
        return null;
      }
      next.rules.push({
        kind: "drop_metric",
        enabled: true,
        metric: metricName,
        match_type: "exact",
        comment: `Drop metric ${metricName}`
      });
      return { ruleset: next, toast: `Added drop rule for ${metricName}` };
    });
  }

  function actionBulkDropMetrics(names) {
    if (!names || names.length === 0) {
      return Promise.resolve(false);
    }
    return enqueueRuleEdit((next) => {
      let added = 0;
      names.forEach((metricName) => {
        const already = next.rules.some(
          (r) =>
            r.enabled &&
            r.kind === "drop_metric" &&
            r.match_type === "exact" &&
            r.metric === metricName
        );
        if (!already) {
          next.rules.push({
            kind: "drop_metric",
            enabled: true,
            metric: metricName,
            match_type: "exact",
            comment: `Drop metric ${metricName}`
          });
          added++;
        }
      });
      if (added === 0) {
        C.showToast("Selected metrics already have drop rules");
        return null;
      }
      return {
        ruleset: next,
        toast: `Added ${added} drop_metric rule(s)`,
        onSuccess: () => {
          C.state.selectedMetrics = Object.create(null);
          const selectAll = C.byId("metrics-select-all");
          if (selectAll) {
            selectAll.checked = false;
          }
          C.updateSelectionBar();
        }
      };
    });
  }

  function actionBulkKeepOnlyMetrics(names) {
    if (!names || names.length === 0) {
      return Promise.resolve(false);
    }
    const seen = Object.create(null);
    const uniqueNames = [];
    names.forEach((n) => {
      const name = String(n || "").trim();
      if (name && !seen[name]) {
        seen[name] = true;
        uniqueNames.push(name);
      }
    });
    uniqueNames.sort();
    if (uniqueNames.length === 0) {
      return Promise.resolve(false);
    }
    return enqueueRuleEdit((next) => {
      let existing = null;
      for (let i = 0; i < next.rules.length; i++) {
        if (next.rules[i]?.enabled && next.rules[i].kind === "keep_metrics") {
          existing = next.rules[i];
          break;
        }
      }
      let toastMsg;
      if (existing) {
        existing.metrics = uniqueNames.slice();
        toastMsg = `Updated keep_metrics allowlist with ${uniqueNames.length} metric(s)`;
      } else {
        next.rules.push({
          kind: "keep_metrics",
          enabled: true,
          metrics: uniqueNames.slice(),
          comment: "Keep only selected metrics"
        });
        toastMsg = `Added keep_metrics allowlist for ${uniqueNames.length} metric(s)`;
      }
      return {
        ruleset: next,
        toast: toastMsg,
        onSuccess: () => {
          C.state.selectedMetrics = Object.create(null);
          const selectAll = C.byId("metrics-select-all");
          if (selectAll) {
            selectAll.checked = false;
          }
          C.updateSelectionBar();
        }
      };
    });
  }

  function actionKeepMetric(metricName) {
    return enqueueRuleEdit((next) => {
      let removedDrop = false;
      next.rules = next.rules.filter((r) => {
        if (
          r.enabled &&
          r.kind === "drop_metric" &&
          r.match_type === "exact" &&
          r.metric === metricName
        ) {
          removedDrop = true;
          return false;
        }
        return true;
      });
      if (removedDrop) {
        return { ruleset: next, toast: `Removed drop rule for ${metricName}` };
      }

      let keepRule = null;
      for (let i = 0; i < next.rules.length; i++) {
        if (next.rules[i].enabled && next.rules[i].kind === "keep_metrics") {
          keepRule = next.rules[i];
          break;
        }
      }
      if (keepRule) {
        if (!Array.isArray(keepRule.metrics)) {
          keepRule.metrics = [];
        }
        if (keepRule.metrics.indexOf(metricName) === -1) {
          keepRule.metrics.push(metricName);
        } else {
          C.showToast(`${metricName} is already in keep_metrics allowlist`);
          return null;
        }
      } else {
        next.rules.push({
          kind: "keep_metrics",
          enabled: true,
          metrics: [metricName],
          comment: "Keep selected metrics"
        });
      }
      return { ruleset: next, toast: `Added ${metricName} to keep_metrics allowlist` };
    });
  }

  function actionDropMetricLabel(metricName, labelName) {
    return enqueueRuleEdit((next) => {
      const exists = next.rules.some(
        (r) =>
          r.enabled &&
          r.kind === "drop_metric_label" &&
          r.match_type === "exact" &&
          r.metric === metricName &&
          r.label === labelName
      );
      if (exists) {
        C.showToast(`Label ${labelName} is already dropped on ${metricName}`);
        return null;
      }
      next.rules.push({
        kind: "drop_metric_label",
        enabled: true,
        metric: metricName,
        match_type: "exact",
        label: labelName,
        comment: `Drop label ${labelName} on ${metricName}`
      });
      return { ruleset: next, toast: `Added drop_metric_label for ${labelName}` };
    });
  }

  function collectUnselectedMetricLabels() {
    const container = C.byId("metric-detail-labels");
    if (!container) {
      return [];
    }
    const checks = container.querySelectorAll("input[data-keep-label]");
    const unselected = [];
    checks.forEach((cb) => {
      if (!cb.checked) {
        const name = cb.getAttribute("data-keep-label");
        if (name && name !== "__name__") {
          unselected.push(name);
        }
      }
    });
    return unselected;
  }

  function actionKeepOnlySelectedLabels() {
    if (!C.state.metricDetail.data) {
      return;
    }
    const metricName = C.state.metricDetail.data.metric.name;
    const unselected = collectUnselectedMetricLabels();
    if (unselected.length === 0) {
      C.showToast("Untick at least one label to drop unselected labels");
      return;
    }
    return enqueueRuleEdit((next) => {
      let added = 0;
      unselected.forEach((labelName) => {
        const exists = next.rules.some(
          (r) =>
            r.enabled &&
            r.kind === "drop_metric_label" &&
            r.match_type === "exact" &&
            r.metric === metricName &&
            r.label === labelName
        );
        if (!exists) {
          next.rules.push({
            kind: "drop_metric_label",
            enabled: true,
            metric: metricName,
            match_type: "exact",
            label: labelName,
            comment: `Keep only ticked labels on ${metricName}`
          });
          added++;
        }
      });
      if (added === 0) {
        C.showToast("All unticked labels already have drop rules");
        return null;
      }
      return {
        ruleset: next,
        toast: `Added ${added} drop_metric_label rule(s). Future labels are not dropped automatically.`
      };
    });
  }

  function actionDryRunMetricLabels() {
    if (!C.state.metricDetail.data || !C.state.rulesLoaded) {
      return;
    }
    const metricName = C.state.metricDetail.data.metric.name;
    const unselected = collectUnselectedMetricLabels();
    if (unselected.length === 0) {
      C.byId("metric-labels-dryrun-out").textContent = "Untick a label first to preview.";
      return;
    }
    const candidate = cloneRules();
    unselected.forEach((labelName) => {
      candidate.rules.push({
        kind: "drop_metric_label",
        enabled: true,
        metric: metricName,
        match_type: "exact",
        label: labelName
      });
    });
    dryRunValidate(candidate, "metric-labels-dryrun-out");
  }

  function actionDropSeriesValue(labelName, value) {
    return enqueueRuleEdit((next) => {
      next.rules.push({
        kind: "drop_series",
        enabled: true,
        label: labelName,
        regex: C.exactValueRegex(value),
        comment: `Drop series matching ${labelName} value`
      });
      return { ruleset: next, toast: `Added drop_series rule for ${labelName}` };
    });
  }

  function actionDropScopedSeriesValue(metricName, labelName, value) {
    return enqueueRuleEdit(async (next) => {
      const { ruleset } = await C.apiFetch("/api/v1/rules/scoped-values", {
        method: "POST",
        json: { metrics: [metricName], label: labelName, mode: "exclude", values: [value] }
      });
      // Match the received name and value shown in Metric Detail, before any relabel rules alter them.
      next.rules.unshift(...ruleset.rules);
      return { ruleset: next, toast: `Added series drop for ${metricName} only` };
    });
  }

  function actionDropLabelGlobally(labelName) {
    if (labelName === "__name__") {
      C.showToast("Cannot drop __name__");
      return;
    }
    return enqueueRuleEdit((next) => {
      next.rules.push({
        kind: "drop_label",
        enabled: true,
        regex: C.escapeRE2(labelName),
        comment: `Drop label ${labelName} globally`
      });
      return { ruleset: next, toast: `Added global drop_label rule for ${labelName}` };
    });
  }

  /* Add / Edit rule form */
  const ruleNameSuggestionLimit = 20;
  const clearNameSuggestions = [];

  function clearRuleNameSuggestions() {
    for (const clear of clearNameSuggestions) {
      clear();
    }
  }

  function bindRuleNameSuggestions() {
    [
      ["rule-metric", "metrics"],
      ["rule-label", "labels"],
      ["rule-target-label", "labels"]
    ].forEach(([id, catalogue]) => {
      const input = C.byId(id);
      const listId = input?.getAttribute("list");
      const list = listId ? C.byId(listId) : null;
      if (!list) {
        return;
      }
      let timer;
      let seq = 0;
      const clear = () => {
        seq++;
        window.clearTimeout(timer);
        list.replaceChildren();
      };
      clearNameSuggestions.push(clear);
      input.addEventListener("blur", clear);
      input.addEventListener("input", () => {
        clear();
        const q = input.value.trim();
        if (!q || (catalogue === "metrics" && C.byId("rule-match-type").value === "regex")) {
          return;
        }
        const epoch = C.state.workspaceEpoch;
        const requestSeq = seq;
        const isCurrent = () => requestSeq === seq && C.isCurrentWorkspace(epoch);
        timer = window.setTimeout(async () => {
          if (!isCurrent()) {
            return;
          }
          const params = new URLSearchParams({ q, limit: String(ruleNameSuggestionLimit) });
          try {
            const { items } = await C.apiFetch(`/api/v1/${catalogue}?${params}`);
            if (!isCurrent()) {
              return;
            }
            list.replaceChildren(
              ...(items || []).map(({ name }) => {
                const option = C.el("option");
                option.value = name;
                return option;
              })
            );
          } catch (_err) {
            // A failed lookup must not interfere with typing or saving a rule.
          }
        }, 180);
      });
    });
    C.byId("rule-match-type").addEventListener("change", clearRuleNameSuggestions);
  }

  const ruleKindHints = new Map([
    ["drop_metric", "Drop all series whose metric name matches."],
    ["keep_metrics", "Keep only series from the metric names you list."],
    ["drop_metric_label", "Remove one named label from matching metrics."],
    ["drop_label", "Remove labels whose names match the regex."],
    ["keep_labels", "Keep only labels whose names match the regex. The metric name is retained."],
    ["drop_series", "Drop matching series. If supplied, Source labels take the place of Label."],
    ["keep_series", "Keep matching series. If supplied, Source labels take the place of Label."],
    ["replace", "Match the joined source label values, then set or remove the target label."]
  ]);

  function isSeriesRule(kind) {
    return kind === "drop_series" || kind === "keep_series";
  }

  function updateRuleFormFields() {
    clearRuleNameSuggestions();
    renderValidationErrors([], "rule-form-errors");
    const kind = C.byId("rule-kind").value;
    const series = isSeriesRule(kind);
    C.byId("rule-kind-hint").textContent = ruleKindHints.get(kind) || "";
    C.byId("field-metric").hidden = !(kind === "drop_metric" || kind === "drop_metric_label");
    C.byId("field-match-type").hidden = !(kind === "drop_metric" || kind === "drop_metric_label");
    C.byId("field-metrics").hidden = kind !== "keep_metrics";
    C.byId("field-label").hidden = !(kind === "drop_metric_label" || series);
    C.byId("field-regex").hidden = !(
      kind === "drop_label" ||
      kind === "keep_labels" ||
      series ||
      kind === "replace"
    );
    C.byId("field-source-labels").hidden = !(kind === "replace" || series);
    C.byId("field-separator").hidden = !(kind === "replace" || series);
    C.byId("field-target-label").hidden = kind !== "replace";
    C.byId("field-replacement").hidden = kind !== "replace";

    const matchSelect = C.byId("rule-match-type");
    const regexOpt = matchSelect.querySelector('option[value="regex"]');
    if (regexOpt) {
      regexOpt.disabled = kind === "drop_metric_label";
      if (kind === "drop_metric_label" && matchSelect.value === "regex") {
        matchSelect.value = "exact";
      }
    }
  }

  function mergeEditedRule(existing, draft) {
    if (!existing || !draft) {
      return draft;
    }
    if (typeof existing.enabled === "boolean") {
      draft.enabled = existing.enabled;
    }
    if (
      draft.kind === "drop_metric_label" &&
      Array.isArray(existing.aggregations) &&
      existing.aggregations.length > 0
    ) {
      draft.aggregations = existing.aggregations.slice();
    }
    if (existing.kind === draft.kind) {
      // Textareas normalise carriage returns; retain them if the text was not edited.
      for (const field of ["regex", "replacement"]) {
        if (
          typeof existing[field] === "string" &&
          draft[field] === existing[field].replace(/\r\n?/g, "\n")
        ) {
          draft[field] = existing[field];
        }
      }
      if (
        draft.kind === "replace" &&
        draft.replacement === undefined &&
        existing.replacement === ""
      ) {
        draft.replacement = "";
      }
    }
    return draft;
  }

  function readSourceLabels() {
    const text = C.byId("rule-source-labels").value.trim();
    if (text.startsWith("[")) {
      try {
        const labels = JSON.parse(text);
        if (Array.isArray(labels) && labels.every((label) => typeof label === "string")) {
          return labels;
        }
      } catch (_err) {
        // Not a JSON array; interpret the field as comma-separated names.
      }
    }
    return text
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
  }

  function readSeparator() {
    const text = C.byId("rule-separator").value;
    if (text.startsWith('"')) {
      try {
        return JSON.parse(text);
      } catch (_err) {
        // An unquoted separator can include a literal quote.
      }
    }
    return text || undefined;
  }

  function buildRuleFromForm() {
    const kind = C.byId("rule-kind").value;
    const series = isSeriesRule(kind);
    const r = { kind: kind, enabled: true };
    if (C.state.editingRuleId) {
      r.id = C.state.editingRuleId;
    }
    const comment = C.byId("rule-comment").value.trim();
    if (comment) {
      r.comment = comment;
    }
    if (kind === "drop_metric" || kind === "drop_metric_label") {
      r.metric = C.byId("rule-metric").value.trim();
      r.match_type = C.byId("rule-match-type").value;
    }
    if (kind === "keep_metrics") {
      r.metrics = C.byId("rule-metrics")
        .value.split(/\r?\n/)
        .map((s) => s.trim())
        .filter(Boolean);
    }
    const sources = kind === "replace" || series ? readSourceLabels() : [];
    if (kind === "replace" || sources.length) {
      r.source_labels = sources;
      r.separator = readSeparator();
    } else if (kind === "drop_metric_label" || series) {
      r.label = C.byId("rule-label").value.trim();
    }
    if (kind === "drop_label" || kind === "keep_labels" || series || kind === "replace") {
      r.regex = C.byId("rule-regex").value;
    }
    if (kind === "replace") {
      r.target_label = C.byId("rule-target-label").value.trim();
      const rep = C.byId("rule-replacement").value;
      if (rep !== "") {
        r.replacement = rep;
      }
    }
    return r;
  }

  async function dryRunValidate(ruleset, targetSummaryId, errorsId) {
    const epoch = C.state.workspaceEpoch;
    const target = C.byId(targetSummaryId);
    const request = {};
    latestDryRun.set(target, request);
    const isCurrent = () => C.isCurrentWorkspace(epoch) && latestDryRun.get(target) === request;
    if (errorsId) {
      renderValidationErrors([], errorsId);
    }
    target.textContent = "";
    try {
      const res = await C.apiFetch("/api/v1/rules/validate", {
        method: "POST",
        json: ruleset
      });
      if (!isCurrent()) {
        return false;
      }
      if (!res.valid) {
        if (errorsId) {
          renderValidationErrors(res.field_errors, errorsId);
        } else {
          target.textContent = `Invalid (${res.field_errors.length} error(s))`;
        }
        return false;
      }
      target.textContent = `Dry run: ${C.formatInt(res.prediction.before_series)} -> ${C.formatInt(res.prediction.after_series)} series (${Number(res.prediction.reduction_percent || 0).toFixed(1)}% reduction)`;
      return true;
    } catch (err) {
      if (isCurrent()) {
        if (errorsId) {
          renderValidationErrors([{ message: err.message }], errorsId);
        } else {
          target.textContent = `Error: ${err.message}`;
        }
      }
      return false;
    }
  }

  Object.assign(C, {
    ruleUsesNonLegacyName: ruleUsesNonLegacyName,
    describeRule: describeRule,
    renderValidationErrors: renderValidationErrors,
    startEditRule: startEditRule,
    cancelEditRule: cancelEditRule,
    renderRulesList: renderRulesList,
    findRuleIndex: findRuleIndex,
    cloneRules: cloneRules,
    epochPendingEdits: epochPendingEdits,
    enqueueRuleEdit: enqueueRuleEdit,
    undoDeleteRule: undoDeleteRule,
    loadRules: loadRules,
    actionDropMetric: actionDropMetric,
    actionBulkDropMetrics: actionBulkDropMetrics,
    actionBulkKeepOnlyMetrics: actionBulkKeepOnlyMetrics,
    actionKeepMetric: actionKeepMetric,
    actionDropMetricLabel: actionDropMetricLabel,
    collectUnselectedMetricLabels: collectUnselectedMetricLabels,
    actionKeepOnlySelectedLabels: actionKeepOnlySelectedLabels,
    actionDryRunMetricLabels: actionDryRunMetricLabels,
    actionDropSeriesValue: actionDropSeriesValue,
    actionDropScopedSeriesValue: actionDropScopedSeriesValue,
    actionDropLabelGlobally: actionDropLabelGlobally,
    updateRuleFormFields: updateRuleFormFields,
    bindRuleNameSuggestions: bindRuleNameSuggestions,
    mergeEditedRule: mergeEditedRule,
    buildRuleFromForm: buildRuleFromForm,
    dryRunValidate: dryRunValidate
  });
})();
