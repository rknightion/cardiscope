/* SPDX-License-Identifier: Apache-2.0 */
/* Explore PromQL workbench: examples, range/instant queries, auto-refresh, and exemplars. */
(() => {
  "use strict";

  const C = window.Cardiscope;
  const exploreRequest = C.createLatestRequest();
  const defaultRange = "3600";
  const defaultStep = "auto";

  // The recent-query list is page-local; the active editor is shared via the URL fragment.
  const historyLimit = 10;
  let recentQueries = [];

  function updateExploreHistory(query) {
    recentQueries = query
      ? [query, ...recentQueries.filter((q) => q !== query)].slice(0, historyLimit)
      : [];
    const select = C.byId("explore-history");
    const prompt = C.el("option", "", "Load a recent query...");
    prompt.value = "";
    select.replaceChildren(prompt);
    for (const q of recentQueries) {
      const option = C.el("option", "", q);
      option.value = q;
      select.append(option);
    }
    const clear = C.byId("btn-explore-clear-history");
    const empty = recentQueries.length === 0;
    if (empty && (document.activeElement === select || document.activeElement === clear)) {
      C.byId("explore-query-input").focus();
    }
    select.disabled = empty;
    clear.disabled = empty;
  }

  function populateExploreExamples() {
    const sel = C.byId("explore-examples");
    if (!sel) {
      return;
    }
    const prevVal = sel.value;
    sel.replaceChildren(C.el("option", "", "Choose an example query..."));
    const items = C.state.metrics.items || [];
    let added = 0;
    for (let i = 0; i < items.length && added < 6; i++) {
      const m = items[i];
      let q;
      let label;
      if (m.has_native_histogram) {
        q = `histogram_quantile(0.95, rate(${C.formatMetricSelector(m.name)}[5m]))`;
        label = `p95 ${m.name}`;
      } else if (C.isClassicHistogramBucket(m)) {
        q = `histogram_quantile(0.95, sum by (le) (rate(${C.formatMetricSelector(m.name)}[5m])))`;
        label = `p95 ${m.name}`;
      } else if (m.type === "counter" || m.type === "histogram") {
        q = `rate(${C.formatMetricSelector(m.name)}[5m])`;
        label = `rate ${m.name}`;
      } else {
        q = C.formatMetricSelector(m.name);
        label = m.name;
      }
      const opt = C.el("option", "", label);
      opt.value = q;
      sel.append(opt);
      added++;
    }
    const countOpt = C.el("option", "", "Series count per metric");
    countOpt.value = 'count by (__name__) ({__name__=~".+"})';
    sel.append(countOpt);
    if (prevVal) {
      sel.value = prevVal;
    }
  }

  function updateExploreModeButtons() {
    document.querySelectorAll(".explore-mode-btn").forEach((btn) => {
      const mode = btn.getAttribute("data-rule-mode");
      btn.setAttribute("aria-pressed", mode === C.state.explore.ruleMode ? "true" : "false");
    });
  }

  function readExploreControls() {
    return {
      query: C.byId("explore-query-input").value,
      range: C.byId("explore-range").value || defaultRange,
      step: C.byId("explore-step").value || defaultStep,
      ruleMode: C.state.explore.ruleMode
    };
  }

  function buildExploreHash() {
    const { query, range, step, ruleMode } = readExploreControls();
    const params = new URLSearchParams();
    if (query) params.set("q", query);
    if (range !== defaultRange) params.set("range", range);
    if (step !== defaultStep) params.set("step", step);
    if (ruleMode !== "before") params.set("rule_mode", ruleMode);
    const encoded = params.toString();
    return encoded ? `#explore?${encoded}` : "#explore";
  }

  function restoreExploreHash(encoded) {
    let params = new URLSearchParams();
    try {
      // URLSearchParams alone would silently accept broken percent or UTF-8 escapes.
      decodeURIComponent(encoded);
      params = new URLSearchParams(encoded);
    } catch {
      // Keep Explore open with its defaults for a malformed link.
    }

    const previous = readExploreControls();
    C.byId("explore-query-input").value = params.get("q") || "";
    for (const [key, fallback] of [
      ["range", defaultRange],
      ["step", defaultStep]
    ]) {
      const select = C.byId(`explore-${key}`);
      select.value = params.get(key) || fallback;
      // A value missing from the select's options leaves it with no selection.
      if (!select.value) select.value = fallback;
    }
    C.state.explore.ruleMode = params.get("rule_mode") === "after" ? "after" : "before";
    updateExploreModeButtons();
    const current = readExploreControls();
    if (Object.keys(current).some((key) => current[key] !== previous[key])) {
      clearExploreResults();
    }
  }

  function clearExploreResults() {
    exploreRequest.abort();
    destroyExploreChart();
    C.state.explore.zoomed = false;
    C.state.explore.zoomBounds = null;
    C.state.explore.lastFormatted = null;
    C.byId("btn-explore-reset-zoom").disabled = true;
    for (const id of ["warnings", "error", "instant-wrap", "stats-wrap", "histogram-section"]) {
      C.byId(`explore-${id}`).hidden = true;
    }
    C.byId("explore-chart-container").replaceChildren(
      C.el(
        "div",
        "chart-empty-note",
        "Enter a PromQL expression and press Ctrl+Enter or click Run query."
      )
    );
    C.byId("explore-exemplars-tbody").replaceChildren();
    C.byId("explore-result-meta").textContent = "Run a PromQL query to inspect samples";
  }

  function stopExploreAutoRefresh() {
    if (C.state.explore.refreshTimer) {
      window.clearInterval(C.state.explore.refreshTimer);
      C.state.explore.refreshTimer = null;
    }
  }

  function syncExploreAutoRefresh() {
    stopExploreAutoRefresh();
    if (!C.state.explore.autoRefresh) {
      return;
    }
    C.state.explore.refreshTimer = window.setInterval(() => {
      if (document.hidden || C.state.activeTab !== "explore" || C.state.explore.zoomed) {
        return;
      }
      if ((C.byId("explore-query-input").value || "").trim()) {
        runExploreQuery({ autoRefresh: true });
      }
    }, C.EXPLORE_REFRESH_MS);
  }

  function destroyExploreChart() {
    if (C.state.explore.chartHandle && window.CardiscopeCharts) {
      window.CardiscopeCharts.destroy(C.state.explore.chartHandle);
    }
    C.state.explore.chartHandle = null;
  }

  function mountExploreChart(formatted) {
    const container = C.byId("explore-chart-container");
    const resetBtn = C.byId("btn-explore-reset-zoom");
    const metaEl = C.byId("explore-result-meta");
    if (!container || !formatted || !window.CardiscopeCharts) {
      return;
    }
    destroyExploreChart();
    const handle = window.CardiscopeCharts.renderTimeSeries(container, formatted, {
      height: 300,
      initialBounds: C.state.explore.zoomBounds || null,
      resetButton: resetBtn,
      onZoom: (z) => {
        C.state.explore.zoomed = true;
        C.state.explore.zoomBounds = z ? { min: z.startSec, max: z.endSec } : null;
        if (resetBtn) {
          resetBtn.disabled = false;
        }
        if (metaEl) {
          metaEl.textContent = "Zoomed (auto-refresh paused) \u00b7 click Reset zoom";
        }
      }
    });
    C.state.explore.chartHandle = handle;
    if (resetBtn) {
      resetBtn.disabled = !C.state.explore.zoomed;
    }
    C.renderStatsTable("explore-stats-tbody", "explore-stats-wrap", formatted, handle);
  }

  async function runExploreQuery({ autoRefresh = false } = {}) {
    const { query, range, step: stepChoice, ruleMode } = readExploreControls();
    const queryStr = query.trim();
    const warnBox = C.byId("explore-warnings");
    const warnText = C.byId("explore-warnings-text");
    const errBox = C.byId("explore-error");
    const errText = C.byId("explore-error-text");
    const metaEl = C.byId("explore-result-meta");
    const container = C.byId("explore-chart-container");
    const instantWrap = C.byId("explore-instant-wrap");
    const instantBody = C.byId("explore-instant-tbody");
    const histSec = C.byId("explore-histogram-section");
    const resetBtn = C.byId("btn-explore-reset-zoom");

    warnBox.hidden = true;
    errBox.hidden = true;
    instantWrap.hidden = true;
    histSec.hidden = true;

    if (!queryStr) {
      exploreRequest.abort();
      errText.textContent = "Enter a PromQL query expression first.";
      errBox.hidden = false;
      return;
    }
    if (C.currentSnapshot()) {
      exploreRequest.abort();
      destroyExploreChart();
      warnText.textContent = C.SNAPSHOT_HISTORY_OFF;
      warnBox.hidden = false;
      metaEl.textContent = "No sample history in an imported snapshot";
      return;
    }

    if (!autoRefresh) {
      updateExploreHistory(queryStr);
    }
    const rangeSec = Number(range);
    const step = stepChoice === "auto" ? C.computeAutoStep(rangeSec) : stepChoice;
    const nowSec = Math.floor(Date.now() / 1000);
    const rangeParams = {
      query: queryStr,
      start: nowSec - rangeSec,
      end: nowSec,
      rule_mode: ruleMode
    };

    destroyExploreChart();
    C.state.explore.zoomed = false;
    C.state.explore.zoomBounds = null;
    C.state.explore.lastFormatted = null;
    resetBtn.disabled = true;

    const req = exploreRequest.next(C.state.workspaceEpoch);
    const isCurrent = () => req.isCurrent() && C.state.activeTab === "explore";
    const t0 = Date.now();
    try {
      const resp = await C.promPost(
        "query_range",
        { ...rangeParams, step },
        { signal: req.signal }
      );
      if (!isCurrent()) {
        return;
      }
      const durMs = Date.now() - t0;
      const warnings = resp?.warnings || [];
      if (warnings.length > 0) {
        warnText.textContent = warnings.join(" ");
        warnBox.hidden = false;
      }

      const data = resp?.data;
      const result = data?.result || [];
      const floatSeries = result.filter((r) => Array.isArray(r.values) && r.values.length > 0);
      const histSeries = result.filter(
        (r) => Array.isArray(r.histograms) && r.histograms.length > 0
      );

      if (floatSeries.length > 0 && window.CardiscopeCharts) {
        const formatted = window.CardiscopeCharts.formatPromMatrixToUPlot(floatSeries);
        C.state.explore.lastFormatted = formatted;
        const stepsCount = formatted.data[0] ? formatted.data[0].length : 0;
        metaEl.textContent = `${stepsCount} steps \u00b7 ${durMs} ms \u00b7 drag to zoom`;
        mountExploreChart(formatted);
      } else if (histSeries.length > 0) {
        destroyExploreChart();
        container.replaceChildren(
          C.el(
            "div",
            "chart-empty-note",
            "Raw native histogram matrix returned; latest buckets shown below."
          )
        );
        C.byId("explore-stats-wrap").hidden = true;
        const lastEntry = histSeries[0];
        const lastTuple = lastEntry.histograms[lastEntry.histograms.length - 1];
        const hObj = lastTuple?.[1];
        if (hObj) {
          histSec.hidden = false;
          C.renderHistogramBucketsTable(
            "explore-histogram-meta",
            "explore-histogram-tbody",
            {
              timestamp_ms: Math.round(Number(lastTuple[0]) * 1000),
              schema: hObj.schema || 0,
              count: hObj.count,
              sum: hObj.sum,
              buckets: hObj.buckets || []
            },
            false,
            C.formatLabelMap(lastEntry.metric, false)
          );
        }
        metaEl.textContent = `${histSeries.length} histogram series \u00b7 ${durMs} ms`;
      } else {
        // Fallback to instant query (e.g. scalar expression like 1+1 or instant vector)
        const inst = await C.promPost(
          "query",
          {
            query: queryStr,
            time: nowSec,
            rule_mode: ruleMode
          },
          { signal: req.signal }
        );
        if (!isCurrent()) {
          return;
        }
        destroyExploreChart();
        const instData = inst?.data;
        let summary = "No samples in this range";
        instantBody.replaceChildren();
        if (instData?.resultType === "scalar" && Array.isArray(instData.result)) {
          summary = "Scalar result";
          const sTr = C.el("tr");
          sTr.append(
            C.el("td", "mono-cell", "scalar"),
            C.el("td", "col-num", String(instData.result[1]))
          );
          instantBody.append(sTr);
          instantWrap.hidden = false;
          container.replaceChildren(
            C.el("div", "chart-empty-note", "Scalar result shown in table below.")
          );
        } else if (
          instData?.resultType === "vector" &&
          Array.isArray(instData.result) &&
          instData.result.length > 0
        ) {
          summary = `${C.formatInt(instData.result.length)} instant series`;
          instData.result.forEach((v) => {
            const vTr = C.el("tr");
            const valStr = v.value ? String(v.value[1]) : v.histogram ? "histogram" : "-";
            vTr.append(
              C.el("td", "mono-cell", C.formatLabelMap(v.metric, false)),
              C.el("td", "col-num", valStr)
            );
            instantBody.append(vTr);
          });
          instantWrap.hidden = false;
          container.replaceChildren(
            C.el("div", "chart-empty-note", "Instant vector shown in table below.")
          );
        } else {
          container.replaceChildren(
            C.el("div", "chart-empty-note", "Query returned no samples in this range.")
          );
        }
        C.byId("explore-stats-wrap").hidden = true;
        metaEl.textContent = `${summary} \u00b7 ${durMs} ms`;
      }

      // Keep the same request live until the best-effort exemplar fetch finishes.
      await loadExploreExemplars(rangeParams, req.signal, isCurrent);
    } catch (err) {
      if (C.isAbortError(err) || !isCurrent()) {
        return;
      }
      errText.textContent = err.message || "Query execution failed";
      errBox.hidden = false;
      container.replaceChildren(C.el("div", "chart-empty-note", "Query failed."));
      C.byId("explore-stats-wrap").hidden = true;
    } finally {
      req.finish();
    }
  }

  async function loadExploreExemplars(rangeParams, signal, isCurrent) {
    const tbody = C.byId("explore-exemplars-tbody");
    if (!tbody) {
      return;
    }
    try {
      const resp = await C.promPost("query_exemplars", rangeParams, { signal });
      if (!isCurrent()) {
        return;
      }
      const list = resp?.data || [];
      tbody.replaceChildren();
      let rowsAdded = 0;
      list.forEach((entry) => {
        const sLbl = C.formatLabelMap(entry.seriesLabels, false);
        (entry.exemplars || []).forEach((ex) => {
          const tr = C.el("tr");
          const exLbls = C.formatLabelMap(ex.labels, false);
          const ageText = ex.timestamp ? C.formatAgeMs(Number(ex.timestamp) * 1000) : "-";
          tr.append(
            C.el("td", "mono-cell", sLbl),
            C.el("td", "col-num", String(ex.value)),
            C.el("td", "mono-cell", exLbls),
            C.el("td", "col-num", ageText)
          );
          tbody.append(tr);
          rowsAdded++;
        });
      });
      if (rowsAdded === 0) {
        const emptyTr = C.el("tr");
        const emptyTd = C.el(
          "td",
          "meta",
          "No exemplars recorded for this query in the selected range."
        );
        emptyTd.setAttribute("colspan", "4");
        emptyTr.append(emptyTd);
        tbody.append(emptyTr);
      }
    } catch (err) {
      if (C.isAbortError(err) || !isCurrent()) {
        return;
      }
      tbody.replaceChildren();
      const tr = C.el("tr");
      const td = C.el("td", "meta", "Exemplars unavailable for this expression.");
      td.setAttribute("colspan", "4");
      tr.append(td);
      tbody.append(tr);
    }
  }

  Object.assign(C, {
    clearExploreHistory: () => updateExploreHistory(),
    buildExploreHash: buildExploreHash,
    restoreExploreHash: restoreExploreHash,
    populateExploreExamples: populateExploreExamples,
    updateExploreModeButtons: updateExploreModeButtons,
    stopExploreAutoRefresh: stopExploreAutoRefresh,
    syncExploreAutoRefresh: syncExploreAutoRefresh,
    destroyExploreChart: destroyExploreChart,
    mountExploreChart: mountExploreChart,
    runExploreQuery: runExploreQuery,
    abortExploreRequest: () => exploreRequest.abort()
  });
})();
