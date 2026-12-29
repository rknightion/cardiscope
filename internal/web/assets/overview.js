/* SPDX-License-Identifier: Apache-2.0 */
/* Overview summary cards, series-share bar, and paginated metrics catalogue table. */
(() => {
  "use strict";

  const C = window.Cardiscope;
  const metricsRequest = C.createLatestRequest();

  function abortMetricsRequest() {
    metricsRequest.abort();
  }

  function renderSummary(data) {
    C.state.summary = data;
    const ingest = data.ingest;
    const pred = data.prediction;

    const dpmInput = C.byId("included-dpm-input");
    if (dpmInput && document.activeElement !== dpmInput) {
      dpmInput.value = String(data.workspace.included_dpm);
    }
    const navOv = C.byId("nav-count-overview");
    if (navOv) {
      navOv.textContent = String(ingest.metric_count || 0);
    }

    const statBefore = C.byId("stat-series-before");
    if (statBefore) {
      statBefore.textContent = C.formatInt(pred.before_series);
    }
    const statSeriesSub = C.byId("stat-series-sub");
    if (statSeriesSub) {
      statSeriesSub.textContent = `${C.formatInt(ingest.metric_count)}${ingest.metric_count === 1 ? " metric before rules" : " metrics before rules"}`;
    }
    const statAfter = C.byId("stat-series-after");
    if (statAfter) {
      statAfter.textContent = C.formatInt(pred.after_series);
    }
    const statRedSub = C.byId("stat-reduction-sub");
    if (statRedSub) {
      statRedSub.textContent = `${Number(pred.reduction_percent || 0).toFixed(1)}% fewer · ${C.formatInt(pred.dropped_series)} dropped, ${C.formatInt(pred.collapsed_series)} collapsed`;
    }

    const statBill = C.byId("stat-billable");
    const statDpmSub = C.byId("stat-dpm-sub");
    if (statBill && statDpmSub) {
      if (ingest.estimated_dpm === null || ingest.estimated_dpm === undefined) {
        statBill.textContent = `${C.formatFloat(pred.before_billable_series_equiv)} -> ${C.formatFloat(pred.alloy_billable_series_equiv)}`;
        statDpmSub.textContent = "Estimated DPM: N/A (single scrape or idle)";
      } else {
        statBill.textContent = `${C.formatFloat(pred.before_billable_series_equiv)} -> ${C.formatFloat(pred.alloy_billable_series_equiv)}`;
        statDpmSub.textContent = `Est. DPM: ${C.formatFloat(ingest.estimated_dpm)} -> ${C.formatFloat(pred.alloy_projected_dpm)} (div ${C.formatFloat(data.workspace.included_dpm)})`;
      }
    }

    const statAM = C.byId("stat-am");
    const statAMSub = C.byId("stat-am-sub");
    if (statAM && statAMSub) {
      if (pred.am_billable_series_equiv === null || pred.am_billable_series_equiv === undefined) {
        statAM.textContent = "N/A";
        statAMSub.textContent = "Adaptive Metrics estimate unavailable";
      } else {
        statAM.textContent = C.formatFloat(pred.am_billable_series_equiv);
        statAMSub.textContent = `${C.formatInt(pred.am_projected_series)} projected series${pred.am_projected_dpm !== null && pred.am_projected_dpm !== undefined ? ` · ${C.formatFloat(pred.am_projected_dpm)} DPM` : ""}`;
      }
    }

    // Rules view impact strip
    const rBefore = C.byId("rules-stat-before");
    if (rBefore) {
      rBefore.textContent = C.formatInt(pred.before_series);
    }
    const rDropped = C.byId("rules-stat-dropped");
    if (rDropped) {
      rDropped.textContent = C.formatInt(pred.dropped_series);
    }
    const rDroppedSub = C.byId("rules-stat-dropped-sub");
    if (rDroppedSub) {
      const dropRuleCount = Object.keys(pred.dropped_by_rule || {}).filter(
        (k) => pred.dropped_by_rule[k] > 0
      ).length;
      rDroppedSub.textContent = `By ${dropRuleCount} rule${dropRuleCount === 1 ? "" : "s"}`;
    }
    const rColl = C.byId("rules-stat-collapsed");
    if (rColl) {
      rColl.textContent = C.formatInt(pred.collapsed_series);
    }
    const rCollSub = C.byId("rules-stat-collapsed-sub");
    if (rCollSub) {
      const collRuleCount = Object.keys(pred.collapsed_by_rule || {}).filter(
        (k) => pred.collapsed_by_rule[k] > 0
      ).length;
      rCollSub.textContent = `By ${collRuleCount} rule${collRuleCount === 1 ? "" : "s"}`;
    }
    const rAfter = C.byId("rules-stat-after");
    if (rAfter) {
      rAfter.textContent = C.formatInt(pred.after_series);
    }
    const rAfterSub = C.byId("rules-stat-after-sub");
    if (rAfterSub) {
      rAfterSub.textContent = `${Number(pred.reduction_percent || 0).toFixed(1)}% fewer`;
    }

    C.renderOverflow(ingest);

    if (C.workspaceReadOnly()) {
      C.renderSnapshotHistoryStatus();
    } else {
      C.renderHistoryStatus(data.history);
    }
    C.renderForwardingStatus(data.forwarding, ingest);
    C.renderSnapshotState(data.workspace);
    renderRulesSummaryBadges();
    renderCollisions(pred.collision_warnings || []);
  }

  function renderRulesSummaryBadges() {
    const rules = C.state.ruleset?.rules || [];
    let enabledCount = 0;
    let hasAllowlist = false;
    for (let i = 0; i < rules.length; i++) {
      if (rules[i].enabled) {
        enabledCount++;
        if (rules[i].kind === "keep_metrics") {
          hasAllowlist = true;
        }
      }
    }
    const tabCount = C.byId("rules-tab-count");
    if (tabCount) {
      tabCount.textContent = String(enabledCount);
    }
    const revLabel = C.byId("rules-rev-label");
    if (revLabel) {
      revLabel.textContent = `Revision ${C.state.rulesRevision}`;
    }
    const outSub = C.byId("output-rev-sub");
    if (outSub) {
      outSub.textContent = `Generated from rules revision ${C.state.rulesRevision}`;
    }
    const allowBanner = C.byId("banner-allowlist");
    if (allowBanner) {
      allowBanner.hidden = !hasAllowlist;
    }
  }

  function renderCollisions(warnings) {
    const box = C.byId("rules-collisions-banner");
    const list = C.byId("rules-collisions-list");
    if (!box || !list) {
      return;
    }
    const messages = (warnings || []).map(
      (cw) =>
        `${cw.metric}: ${C.formatInt(cw.series_count)} collapsed series after dropping [${(cw.dropped_labels || []).join(", ")}]`
    );
    const hidden = messages.length === 0;
    if (box.hidden !== hidden) {
      box.hidden = hidden;
    }
    // Polling should not reannounce an unchanged warning.
    if (
      list.children.length === messages.length &&
      messages.every((message, i) => list.children[i].textContent === message)
    ) {
      return;
    }
    list.replaceChildren(...messages.map((message) => C.el("div", "", message)));
  }

  function formatAffectingRulesText(affecting) {
    if (!Array.isArray(affecting) || affecting.length === 0) {
      return "";
    }
    const orders = affecting.map((r) => String(r.order));
    if (orders.length === 1) {
      return `by rule ${orders[0]}`;
    }
    return `by rules ${orders.join(", ")}`;
  }

  function renderSeriesShareBar(items, totalMetrics) {
    const sec = C.byId("series-share-section");
    const bar = C.byId("series-share-bar");
    const legend = C.byId("series-share-legend");
    if (!sec || !bar || !legend) {
      return;
    }
    if (
      !items ||
      items.length === 0 ||
      C.state.metrics.q ||
      C.state.metrics.type ||
      C.state.metrics.outcome !== "all"
    ) {
      sec.hidden = true;
      return;
    }
    const sorted = items
      .slice()
      .sort((a, b) => (b.percent_of_total || 0) - (a.percent_of_total || 0));
    const top = sorted.slice(0, 3);
    let sumPct = 0;
    bar.replaceChildren();
    legend.replaceChildren();

    top.forEach((m, idx) => {
      const pct = Math.max(0, Number(m.percent_of_total || 0));
      sumPct += pct;
      const seg = C.el("div", `share-bar-seg share-seg-${idx}`);
      C.setStyleProp(seg, "width", `${Math.min(100, pct).toFixed(1)}%`);
      bar.append(seg);

      const leg = C.el("span");
      const dot = C.el("span", `share-dot-${idx}`, "\u25A0 ");
      dot.setAttribute("aria-hidden", "true");
      leg.append(dot, `${m.name} ${pct.toFixed(1)}%`);
      legend.append(leg);
    });

    const remPct = Math.max(0, 100 - sumPct);
    const otherCount = Math.max(0, (totalMetrics || items.length) - top.length);
    if (otherCount > 0 && remPct > 0.05) {
      const otherSeg = C.el("div", "share-bar-seg share-seg-other");
      C.setStyleProp(otherSeg, "width", `${remPct.toFixed(1)}%`);
      bar.append(otherSeg);

      const oLeg = C.el("span");
      const oDot = C.el("span", "share-dot-other", "\u25A0 ");
      oDot.setAttribute("aria-hidden", "true");
      oLeg.append(oDot, `${C.formatInt(otherCount)} others ${remPct.toFixed(1)}%`);
      legend.append(oLeg);
    }
    sec.hidden = false;
  }

  const selectionBar = C.byId("metrics-selection-bar");
  const overviewView = C.byId("view-overview");
  let lastSelectionBarHeight = 0;

  function syncSelectionBarHeight() {
    if (!selectionBar || !overviewView) {
      return;
    }
    const rawHeight = selectionBar.hidden
      ? 0
      : selectionBar.getBoundingClientRect?.().height || selectionBar.offsetHeight || 0;
    const height = Math.ceil(rawHeight);
    if (height === lastSelectionBarHeight) {
      return;
    }
    lastSelectionBarHeight = height;
    overviewView.style?.setProperty?.("--selection-bar-height", `${height}px`);
  }

  function revealFocusedOverviewControl() {
    if (!selectionBar || selectionBar.hidden || !overviewView || overviewView.hidden) {
      return;
    }
    const active = document.activeElement;
    if (
      !active ||
      (active.tagName !== "A" && active.tagName !== "BUTTON" && active.tagName !== "INPUT")
    ) {
      return;
    }
    const tableWrap = C.byId("metrics-table-wrap");
    const pager = C.byId("metrics-pager");
    if (!tableWrap?.contains(active) && !pager?.contains(active)) {
      return;
    }
    const barRect = selectionBar.getBoundingClientRect?.();
    const activeRect = active.getBoundingClientRect?.();
    if (!barRect || !activeRect || barRect.height <= 0 || activeRect.height <= 0) {
      return;
    }
    // Keep 4px (--space-1) clearance for the 2px focus outline + 2px offset.
    const focusClearancePx = 4;
    if (activeRect.bottom > barRect.top - focusClearancePx && activeRect.top < barRect.bottom) {
      active.scrollIntoView?.({ block: "nearest" });
    }
  }

  if (selectionBar && window.ResizeObserver) {
    const observer = new window.ResizeObserver(() => {
      syncSelectionBarHeight();
      revealFocusedOverviewControl();
    });
    observer.observe(selectionBar, { box: "border-box" });
  }

  function updateSelectionBar() {
    const bar = selectionBar;
    const countEl = C.byId("metrics-selection-count");
    if (!bar || !countEl) {
      return;
    }
    const selected = Object.keys(C.state.selectedMetrics).filter((k) =>
      Boolean(C.state.selectedMetrics[k])
    );
    if (selected.length === 0) {
      bar.hidden = true;
      syncSelectionBarHeight();
      const selectAll = C.byId("metrics-select-all");
      if (selectAll) {
        selectAll.checked = false;
      }
      return;
    }
    const wasHidden = bar.hidden;
    const prevHeight = lastSelectionBarHeight;
    countEl.textContent = `${selected.length}${selected.length === 1 ? " metric selected" : " metrics selected"}`;
    bar.hidden = false;
    syncSelectionBarHeight();
    if (wasHidden || lastSelectionBarHeight > prevHeight) {
      revealFocusedOverviewControl();
    }
  }

  let lastMetricSelection;

  function renderMetricsTable(resp, forceRows = false) {
    C.state.metrics.total = resp.total;
    C.state.metrics.items = resp.items || [];

    const hasFilters = Boolean(
      C.state.metrics.q ||
        C.state.metrics.type ||
        C.state.metrics.outcome !== "all" ||
        C.state.metrics.overflow === "only"
    );
    const summaryCount = C.state.summary ? Number(C.state.summary.ingest?.metric_count || 0) : 0;
    const totalCaptured = C.state.summary ? Math.max(summaryCount, resp.total) : resp.total;
    const showEmpty = totalCaptured === 0 && !hasFilters;
    C.byId("metrics-empty").hidden = !showEmpty;
    for (const id of ["metrics-filter-bar", "metrics-table-wrap", "metrics-pager"]) {
      C.byId(id).hidden = showEmpty;
    }

    const countLbl = C.byId("metrics-count-label");
    if (countLbl) {
      countLbl.textContent = `${C.formatInt(resp.total)}${resp.total === 1 ? " metric" : " metrics"}`;
    }
    renderSeriesShareBar(C.state.metrics.items, totalCaptured);

    const exactDrops = new Set(
      (C.state.ruleset?.rules || [])
        .filter((r) => r?.enabled && r.kind === "drop_metric" && r.match_type === "exact")
        .map((r) => r.metric)
    );
    const items = C.state.metrics.items;
    const tbody = C.byId("metrics-tbody");
    const restore = C.beginTableUpdate(
      tbody,
      [items, items.map((m) => exactDrops.has(m.name))],
      forceRows || lastMetricSelection !== C.state.selectedMetrics
    );
    if (restore) {
      renderMetricsRows(tbody, items, exactDrops);
      restore();
      lastMetricSelection = C.state.selectedMetrics;
    }

    const totalPages = Math.max(1, Math.ceil(resp.total / C.state.metrics.limit));
    C.byId("metrics-page-info").textContent = `Page ${C.state.metrics.page} of ${totalPages}`;
    C.byId("metrics-prev").disabled = C.state.metrics.page <= 1;
    C.byId("metrics-next").disabled = C.state.metrics.page >= totalPages;
    updateSelectionBar();
  }

  function renderMetricsRows(tbody, items, exactDrops) {
    if (items.length === 0) {
      const emptyRow = C.el("tr");
      const td = C.el("td", "meta", "No metrics match the current filter.");
      td.setAttribute("colspan", "8");
      emptyRow.append(td);
      tbody.append(emptyRow);
    } else {
      items.forEach((m) => {
        const tr = C.el("tr", "row-clickable");
        if (C.state.selectedMetrics[m.name]) {
          tr.classList.add("row-selected");
        }
        tr.addEventListener("click", (ev) => {
          const target = ev?.target;
          if (
            target &&
            (target.tagName === "INPUT" || target.tagName === "BUTTON" || target.tagName === "A")
          ) {
            return;
          }
          C.openMetricDetail(m.metric_id, true);
        });

        const checkTd = C.el("td", "col-check");
        const cb = C.el("input");
        cb.type = "checkbox";
        cb.checked = Boolean(C.state.selectedMetrics[m.name]);
        cb.setAttribute("data-select-metric", m.name);
        cb.setAttribute("data-table-focus", `select:${m.metric_id}`);
        cb.setAttribute("aria-label", `Select ${m.name}`);
        cb.addEventListener("change", () => {
          if (cb.checked) {
            C.state.selectedMetrics[m.name] = true;
            tr.classList.add("row-selected");
          } else {
            delete C.state.selectedMetrics[m.name];
            tr.classList.remove("row-selected");
          }
          updateSelectionBar();
        });
        checkTd.append(cb);

        const nameTd = C.el("td", "mono-cell");
        const link = C.el("a", "metric-link", m.name);
        link.setAttribute("href", `#metric/${m.metric_id}`);
        link.setAttribute("data-table-focus", `open:${m.metric_id}`);
        link.addEventListener("click", (ev) => {
          ev.preventDefault();
          C.openMetricDetail(m.metric_id, true);
        });
        nameTd.append(link);
        if (m.help) {
          nameTd.append(C.el("span", "metric-help-inline", m.help));
        }

        const anomalies = C.el("span", "badge-group");
        let hasAnom = false;
        if (m.out_of_order_samples > 0) {
          anomalies.append(
            C.el("span", "mini-badge mini-badge-warn", `OOO:${m.out_of_order_samples}`)
          );
          hasAnom = true;
        }
        if (m.duplicate_timestamp_samples > 0) {
          anomalies.append(
            C.el("span", "mini-badge mini-badge-warn", `DUP:${m.duplicate_timestamp_samples}`)
          );
          hasAnom = true;
        }
        if (m.overflowing) {
          const ovfText = C.hasEstimate(m.overflow_estimated_series)
            ? `${m.overflow_estimate_partial ? "\u2265" : "~"}${C.formatCompactCount(m.overflow_estimated_series)}`
            : "not estimated";
          const ovfBadge = C.el("span", "mini-badge mini-badge-warn", `\u25C6 OVERFLOW ${ovfText}`);
          ovfBadge.title = C.hasEstimate(m.overflow_estimated_series)
            ? `${m.overflow_estimate_partial ? "At least " : "About "}${C.formatInt(m.overflow_estimated_series)} series not captured (${m.overflow_reason || "overflow"})`
            : `Series not captured; count not estimated (${m.overflow_reason || "overflow"})`;
          anomalies.append(ovfBadge);
          hasAnom = true;
        } else if (m.overflow_samples > 0) {
          anomalies.append(C.el("span", "mini-badge mini-badge-warn", `OVF:${m.overflow_samples}`));
          hasAnom = true;
        }
        if (hasAnom) {
          nameTd.append(anomalies);
        }

        const typeText = m.has_native_histogram ? `${m.type} \u00b7 native` : m.type;
        const typeTd = C.el("td", "type-text", typeText);

        const seriesTd = C.el("td", "col-num", C.formatInt(m.active_series));

        const shareTd = C.el("td", "col-num");
        const pctVal = Math.max(0, Math.min(100, Number(m.percent_of_total || 0)));
        const track = C.el("span", "mini-bar-track");
        const fill = C.el("span", "mini-bar-fill");
        C.setStyleProp(fill, "width", `${pctVal.toFixed(1)}%`);
        track.append(fill);
        shareTd.append(track, `${pctVal.toFixed(1)}%`);

        const dpmTd = C.el(
          "td",
          "col-num",
          m.estimated_dpm === null || m.estimated_dpm === undefined
            ? "N/A"
            : C.formatFloat(m.estimated_dpm)
        );
        const afterTd = C.el("td", "col-num", C.formatInt(m.after_series));

        const rulesTd = C.el("td", "col-nowrap");
        const outcome =
          m.rule_outcome ||
          (m.after_series === 0 && m.active_series > 0
            ? "dropped"
            : m.after_series < m.active_series
              ? "collapsed"
              : "kept");
        rulesTd.append(C.outcomeBadge(outcome));
        const affText = formatAffectingRulesText(m.affecting_rules);
        if (affText) {
          rulesTd.append(C.el("span", "rule-ref-text", affText));
        }
        const hasDropRule =
          outcome === "dropped" ||
          (Array.isArray(m.affecting_rules) &&
            m.affecting_rules.some((ar) => ar?.kind === "drop_metric")) ||
          exactDrops.has(m.name);
        if (hasDropRule) {
          const keepBtn = C.el("button", "btn btn-sm rule-keep-inline", "Keep");
          keepBtn.type = "button";
          keepBtn.setAttribute("aria-label", `Keep ${m.name}`);
          keepBtn.setAttribute("data-table-focus", `keep:${m.metric_id}`);
          keepBtn.addEventListener("click", (ev) => {
            C.stopEv(ev);
            C.actionKeepMetric(m.name);
          });
          rulesTd.append(keepBtn);
        }

        tr.append(checkTd, nameTd, typeTd, seriesTd, shareTd, dpmTd, afterTd, rulesTd);
        tbody.append(tr);
      });
    }
  }

  async function loadSummary() {
    const reqEpoch = C.state.workspaceEpoch;
    const data = await C.apiFetch("/api/v1/summary");
    if (!C.isCurrentWorkspace(reqEpoch)) {
      return;
    }
    // A different started_at means the server restarted: its rules revision
    // counts from 0 again, so drop everything held for the old workspace.
    const startedAt = data?.workspace ? String(data.workspace.started_at || "") : "";
    if (startedAt && C.state.workspaceStartedAt && startedAt !== C.state.workspaceStartedAt) {
      C.state.workspaceStartedAt = startedAt;
      C.resetWorkspaceContext();
      if (C.isRefreshInFlight?.()) {
        C.refreshAll();
      } else {
        await C.refreshAll();
      }
      return;
    }
    if (startedAt) {
      C.state.workspaceStartedAt = startedAt;
    }
    renderSummary(data);
  }

  async function loadMetrics() {
    C.cancelMetricsSearchDebounce?.();
    const req = metricsRequest.next(C.state.workspaceEpoch);
    const p = new URLSearchParams();
    if (C.state.metrics.q) {
      p.set("q", C.state.metrics.q);
    }
    if (C.state.metrics.type) {
      p.set("type", C.state.metrics.type);
    }
    if (C.state.metrics.outcome && C.state.metrics.outcome !== "all") {
      p.set("outcome", C.state.metrics.outcome);
    }
    if (C.state.metrics.overflow === "only") {
      p.set("overflow", "only");
    }
    p.set("sort", C.state.metrics.sort);
    p.set("page", String(C.state.metrics.page));
    p.set("limit", String(C.state.metrics.limit));
    try {
      const fetchOpts = req.signal ? { signal: req.signal } : undefined;
      const resp = await C.apiFetch(`/api/v1/metrics?${p.toString()}`, fetchOpts);
      if (!req.isCurrent()) {
        return;
      }
      renderMetricsTable(resp);
    } catch (err) {
      if (req.wasAborted(err)) {
        return;
      }
      throw err;
    } finally {
      req.finish();
    }
  }

  Object.assign(C, {
    renderSummary: renderSummary,
    renderRulesSummaryBadges: renderRulesSummaryBadges,
    renderCollisions: renderCollisions,
    formatAffectingRulesText: formatAffectingRulesText,
    renderSeriesShareBar: renderSeriesShareBar,
    updateSelectionBar: updateSelectionBar,
    renderMetricsTable: renderMetricsTable,
    loadSummary: loadSummary,
    loadMetrics: loadMetrics,
    abortMetricsRequest: abortMetricsRequest
  });
})();
