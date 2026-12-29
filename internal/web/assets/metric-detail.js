/* SPDX-License-Identifier: Apache-2.0 */
/* Full-page Metric Detail view, chart queries, histogram buckets, labels, and series table. */
(() => {
  "use strict";

  const C = window.Cardiscope;
  const chartRequest = C.createLatestRequest();
  const seriesRequest = C.createLatestRequest();
  let traceSeq = 0;

  function abortMetricDetailRequests() {
    chartRequest.abort();
    seriesRequest.abort();
    traceSeq++;
  }

  function isClassicHistogramBucket(metric) {
    return Boolean(
      metric &&
        !metric.has_native_histogram &&
        metric.type === "histogram" &&
        typeof metric.name === "string" &&
        metric.name.endsWith("_bucket")
    );
  }

  function pickDefaultGroupLabel(metric, labels, excludeLe) {
    if (!Array.isArray(labels) || labels.length === 0) {
      return "";
    }
    const active = Number(metric?.active_series || 0);
    let best = null;
    for (let i = 0; i < labels.length; i++) {
      const l = labels[i];
      if (excludeLe && l.name === "le") {
        continue;
      }
      if (active > 1 && l.distinct_values >= active) {
        continue;
      }
      if (l.distinct_values >= 2 && l.distinct_values <= 10) {
        if (!best || l.distinct_values > best.distinct_values) {
          best = l;
        }
      }
    }
    if (best) {
      return best.name;
    }
    for (let j = labels.length - 1; j >= 0; j--) {
      const cand = labels[j];
      if (excludeLe && cand.name === "le") {
        continue;
      }
      if (active > 1 && cand.distinct_values >= active) {
        continue;
      }
      if (cand.distinct_values >= 1 && cand.distinct_values <= 20) {
        return cand.name;
      }
    }
    return "";
  }

  function buildDefaultMetricQuery(metric, labels, useRawFallback) {
    const sel = C.formatMetricSelector(metric.name);
    if (metric.has_native_histogram) {
      const nativeGroup = pickDefaultGroupLabel(metric, labels, false);
      const nativeBy =
        nativeGroup && C.LEGACY_LABEL_RE.test(nativeGroup) ? ` by (${nativeGroup})` : "";
      if (useRawFallback) {
        return `histogram_quantile(0.95, sum${nativeBy} (${sel}))`;
      }
      return `histogram_quantile(0.95, sum${nativeBy} (rate(${sel}[5m])))`;
    }
    if (isClassicHistogramBucket(metric)) {
      const bucketGroup = pickDefaultGroupLabel(metric, labels, true);
      const bucketBy =
        bucketGroup && C.LEGACY_LABEL_RE.test(bucketGroup)
          ? ` by (le, ${bucketGroup})`
          : " by (le)";
      if (useRawFallback) {
        return `histogram_quantile(0.95, sum${bucketBy} (${sel}))`;
      }
      return `histogram_quantile(0.95, sum${bucketBy} (rate(${sel}[5m])))`;
    }
    if (metric.type === "counter" || metric.type === "histogram") {
      const groupLabel = pickDefaultGroupLabel(metric, labels, false);
      const byClause =
        groupLabel && C.LEGACY_LABEL_RE.test(groupLabel) ? ` by (${groupLabel})` : "";
      if (useRawFallback) {
        return byClause ? `sum${byClause} (${sel})` : sel;
      }
      return byClause ? `sum${byClause} (rate(${sel}[5m]))` : `rate(${sel}[5m])`;
    }
    return sel;
  }

  function updateMetricRangeButtons() {
    const cfgSec = C.state.summary?.history?.configured_retention_seconds
      ? C.state.summary.history.configured_retention_seconds
      : 3600;
    document.querySelectorAll(".metric-range-btn").forEach((btn) => {
      const val = Number(btn.getAttribute("data-range") || 3600);
      const exceeds = cfgSec > 0 && val > cfgSec && val > 900;
      btn.disabled = exceeds;
      btn.setAttribute("aria-pressed", val === C.state.metricDetail.rangeSec ? "true" : "false");
    });
  }

  function updateMetricModeButtons() {
    document.querySelectorAll(".metric-mode-btn").forEach((btn) => {
      const mode = btn.getAttribute("data-rule-mode");
      btn.setAttribute("aria-pressed", mode === C.state.metricDetail.ruleMode ? "true" : "false");
    });
  }

  function computeAutoStep(rangeSec) {
    if (rangeSec <= 300) {
      return "5s";
    }
    if (rangeSec <= 900) {
      return "15s";
    }
    if (rangeSec <= 3600) {
      return "30s";
    }
    if (rangeSec <= 21600) {
      return "2m";
    }
    return "5m";
  }

  function destroyMetricChart() {
    if (C.state.metricDetail.chartHandle && window.CardiscopeCharts) {
      window.CardiscopeCharts.destroy(C.state.metricDetail.chartHandle);
    }
    C.state.metricDetail.chartHandle = null;
  }

  function renderStatsTable(tbodyId, wrapId, formatted, chartHandle) {
    const tbody = C.byId(tbodyId);
    const wrap = C.byId(wrapId);
    if (!tbody || !wrap) {
      return;
    }
    tbody.replaceChildren();
    if (!formatted?.series || formatted.series.length === 0) {
      wrap.hidden = true;
      return;
    }
    const rows = [];
    function applyIsolationVisuals(isolatedIdx) {
      rows.forEach((row, idx) => {
        row.classList.remove("series-row-isolated");
        row.classList.remove("series-row-dimmed");
        if (isolatedIdx !== null && isolatedIdx !== undefined) {
          if (idx === isolatedIdx) {
            row.classList.add("series-row-isolated");
          } else {
            row.classList.add("series-row-dimmed");
          }
        }
      });
    }

    formatted.series.forEach((s, idx) => {
      const tr = C.el("tr", "row-clickable");
      tr.setAttribute("tabindex", "0");
      function toggleIsolate() {
        if (chartHandle && typeof chartHandle.isolateSeries === "function") {
          const nextIso = chartHandle.isolateSeries(idx);
          applyIsolationVisuals(nextIso);
        }
      }
      tr.addEventListener("click", toggleIsolate);
      tr.addEventListener("keydown", (ev) => {
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          toggleIsolate();
        }
      });

      const nameTd = C.el("td", "mono-cell");
      const sw = C.el(
        "span",
        `series-swatch ${s.swatchClass || "series-swatch-0"}`,
        s.dashGlyph || "\u2501"
      );
      sw.setAttribute("aria-hidden", "true");
      nameTd.append(sw, s.label);

      const st = s.stats || {};
      tr.append(
        nameTd,
        C.el("td", "col-num", C.formatStatValue(st.min)),
        C.el("td", "col-num", C.formatStatValue(st.avg)),
        C.el("td", "col-num", C.formatStatValue(st.max)),
        C.el("td", "col-num", C.formatStatValue(st.latest))
      );
      rows.push(tr);
      tbody.append(tr);
    });
    wrap.hidden = false;
  }

  function formatBucketBound(raw) {
    const s = String(raw);
    const n = parseFloat(s);
    if (!Number.isFinite(n)) {
      return s;
    }
    if (n === 0) {
      return "0";
    }
    const abs = Math.abs(n);
    if (abs >= 100) {
      return String(Number(n.toFixed(1)));
    }
    if (abs >= 1) {
      return String(Number(n.toFixed(3)));
    }
    if (abs >= 0.0001) {
      return String(Number(n.toPrecision(4)));
    }
    return n.toExponential(2);
  }

  function renderHistogramBucketsTable(metaId, tbodyId, hist, truncated, seriesLabel) {
    const metaEl = C.byId(metaId);
    const tbody = C.byId(tbodyId);
    if (!metaEl || !tbody) {
      return;
    }
    tbody.replaceChildren();
    if (!hist) {
      metaEl.textContent = "No native histogram sample retained in the active window.";
      return;
    }
    const parts = [];
    if (seriesLabel) {
      parts.push(seriesLabel);
    }
    parts.push(`count ${formatBucketBound(hist.count)}`);
    parts.push(`sum ${formatBucketBound(hist.sum)}`);
    parts.push(`schema ${hist.schema}`);
    if (hist.timestamp_ms) {
      parts.push(C.formatAgeMs(hist.timestamp_ms));
    }
    if (truncated) {
      parts.push("buckets truncated to page cap");
    }
    metaEl.textContent = parts.join(" \u00b7 ");

    const buckets = hist.buckets || [];
    if (buckets.length === 0) {
      const trEmpty = C.el("tr");
      const tdEmpty = C.el(
        "td",
        "meta",
        truncated
          ? "Bucket rows omitted because page bucket cap was reached."
          : "Zero populated buckets in latest histogram sample."
      );
      tdEmpty.setAttribute("colspan", "3");
      trEmpty.append(tdEmpty);
      tbody.append(trEmpty);
      return;
    }

    let maxCount = 0;
    buckets.forEach((b) => {
      const c = parseFloat(b[3]);
      if (Number.isFinite(c) && c > maxCount) {
        maxCount = c;
      }
    });

    buckets.forEach((b) => {
      const tr = C.el("tr");
      const left = formatBucketBound(b[1]);
      const right = formatBucketBound(b[2]);
      const cntNum = parseFloat(b[3]);
      const pct =
        maxCount > 0 && Number.isFinite(cntNum) ? Math.max(1, (cntNum / maxCount) * 100) : 0;

      const rangeTd = C.el("td", "mono-cell col-nowrap", `${left} \u2013 ${right}`);
      const barTd = C.el("td");
      const track = C.el("span", "bucket-bar-track");
      const fill = C.el("span", "bucket-bar-fill");
      C.setStyleProp(fill, "width", `${pct.toFixed(1)}%`);
      track.append(fill);
      barTd.append(track);
      const cntTd = C.el(
        "td",
        "col-num",
        Number.isFinite(cntNum) ? C.formatInt(cntNum) : String(b[3])
      );

      tr.append(rangeTd, barTd, cntTd);
      tbody.append(tr);
    });
  }

  async function loadMetricDetailChart() {
    const detail = C.state.metricDetail.data;
    if (!detail) {
      return;
    }
    const reqMetricId = C.state.metricDetail.metricId;
    const m = detail.metric;
    const container = C.byId("metric-chart-container");
    const warnBox = C.byId("metric-chart-warning");
    const warnText = C.byId("metric-chart-warning-text");
    const resetBtn = C.byId("btn-metric-reset-zoom");

    destroyMetricChart();
    C.state.metricDetail.zoomed = false;
    if (resetBtn) {
      resetBtn.disabled = true;
    }

    const queryStr = buildDefaultMetricQuery(m, detail.labels, false);
    C.byId("metric-chart-query").textContent = queryStr;
    C.byId("metric-chart-title").textContent =
      m.has_native_histogram || isClassicHistogramBucket(m)
        ? "p95 latency over time"
        : m.type === "counter" || m.type === "histogram"
          ? "Rate over time"
          : "Value over time";
    C.byId("metric-chart-caption").textContent =
      `Default query for ${m.type}. Click Open in Explore to customise.`;

    if (C.currentSnapshot()) {
      chartRequest.abort();
      warnText.textContent = C.SNAPSHOT_HISTORY_OFF;
      warnBox.hidden = false;
      container.replaceChildren(
        C.el("div", "chart-empty-note", "An imported snapshot has no sample history.")
      );
      C.byId("metric-chart-stats-wrap").hidden = true;
      return;
    }
    const histEnabled = !(C.state.summary?.history && !C.state.summary.history.enabled);
    if (!histEnabled) {
      chartRequest.abort();
      warnText.textContent =
        "History is off (-history-retention=0s), so charts have no time-series data. Restart with retention > 0s.";
      warnBox.hidden = false;
      container.replaceChildren(C.el("div", "chart-empty-note", "Sample history is disabled."));
      C.byId("metric-chart-stats-wrap").hidden = true;
      return;
    }

    const nowSec = Math.floor(Date.now() / 1000);
    const startSec = nowSec - C.state.metricDetail.rangeSec;
    const step = computeAutoStep(C.state.metricDetail.rangeSec);

    const req = chartRequest.next(C.state.workspaceEpoch);
    const isCurrent = () =>
      req.isCurrent() &&
      C.state.metricDetail.metricId === reqMetricId &&
      C.state.activeTab === "metric";
    try {
      let resp = await C.promPost(
        "query_range",
        {
          query: queryStr,
          start: startSec,
          end: nowSec,
          step: step,
          rule_mode: C.state.metricDetail.ruleMode
        },
        { signal: req.signal }
      );
      if (!isCurrent()) {
        return;
      }
      let result = resp?.data?.result || [];
      if (
        result.length === 0 &&
        (m.type === "counter" || m.has_native_histogram || m.type === "histogram")
      ) {
        const fallbackQuery = buildDefaultMetricQuery(m, detail.labels, true);
        const fbResp = await C.promPost(
          "query_range",
          {
            query: fallbackQuery,
            start: startSec,
            end: nowSec,
            step: step,
            rule_mode: C.state.metricDetail.ruleMode
          },
          { signal: req.signal }
        );
        if (!isCurrent()) {
          return;
        }
        const fbRes = fbResp?.data?.result || [];
        if (fbRes.length > 0) {
          resp = fbResp;
          result = fbRes;
          C.byId("metric-chart-query").textContent = fallbackQuery;
          C.byId("metric-chart-caption").textContent =
            "Showing raw values because fewer than two rate samples exist in this window.";
        }
      }

      const warnings = resp?.warnings || [];
      const warnMsgs = warnings.slice();
      if (C.state.metricDetail.ruleMode === "after" && m.after_series < m.active_series) {
        warnMsgs.unshift(
          `${C.formatInt(m.active_series)} series become ${C.formatInt(m.after_series)} after rules. Collapsed series are not summed: one sample wins per timestamp, previewing relabelling rather than Adaptive Metrics aggregation.`
        );
      }
      if (warnMsgs.length > 0) {
        warnText.textContent = warnMsgs.join(" ");
        warnBox.hidden = false;
      } else {
        warnBox.hidden = true;
      }

      if (window.CardiscopeCharts && result.length > 0) {
        const formatted = window.CardiscopeCharts.formatPromMatrixToUPlot(result);
        destroyMetricChart();
        const handle = window.CardiscopeCharts.renderTimeSeries(container, formatted, {
          height: 240,
          resetButton: resetBtn,
          onZoom: () => {
            C.state.metricDetail.zoomed = true;
            if (resetBtn) {
              resetBtn.disabled = false;
            }
          }
        });
        C.state.metricDetail.chartHandle = handle;
        renderStatsTable("metric-chart-stats-tbody", "metric-chart-stats-wrap", formatted, handle);
      } else {
        destroyMetricChart();
        container.replaceChildren(
          C.el("div", "chart-empty-note", "No time-series points available in this window.")
        );
        C.byId("metric-chart-stats-wrap").hidden = true;
      }
    } catch (err) {
      if (C.isAbortError(err) || !isCurrent()) {
        return;
      }
      warnText.textContent = `Chart query failed: ${err.message}`;
      warnBox.hidden = false;
      container.replaceChildren(C.el("div", "chart-empty-note", "Unable to render chart."));
      C.byId("metric-chart-stats-wrap").hidden = true;
    } finally {
      req.finish();
    }
  }

  function parseMatchersInput(raw) {
    const s = String(raw || "").trim();
    if (!s) {
      return [];
    }
    const out = [];
    let cur = "";
    let inQuote = false;
    let escaped = false;
    for (let i = 0; i < s.length; i++) {
      const ch = s[i];
      if (escaped) {
        cur += ch;
        escaped = false;
        continue;
      }
      if (ch === "\\" && inQuote) {
        cur += ch;
        escaped = true;
        continue;
      }
      if (ch === '"') {
        inQuote = !inQuote;
        cur += ch;
        continue;
      }
      if (ch === "," && !inQuote) {
        if (cur.trim()) {
          out.push(cur.trim());
        }
        cur = "";
        continue;
      }
      cur += ch;
    }
    if (cur.trim()) {
      out.push(cur.trim());
    }
    return out;
  }

  async function traceMetricSeries(labels) {
    const seq = ++traceSeq;
    const epoch = C.state.workspaceEpoch;
    const current = () =>
      seq === traceSeq && C.isCurrentWorkspace(epoch) && C.state.activeTab === "metric";
    const panel = C.byId("metric-rule-trace");
    const status = C.byId("metric-rule-trace-status");
    const steps = C.byId("metric-rule-trace-steps");
    panel.hidden = false;
    panel.open = true;
    C.byId("metric-rule-trace-heading").focus();
    status.textContent = "Tracing saved rules…";
    steps.replaceChildren();
    try {
      const trace = await C.apiFetch("/api/v1/rules/trace", { method: "POST", json: { labels } });
      if (!current()) {
        return;
      }
      const labelText = (values) => JSON.stringify(values);
      trace.steps.forEach((step) => {
        const item = C.el("li");
        item.value = step.order;
        item.append(
          C.el(
            "strong",
            "",
            `${step.kind.replaceAll("_", " ")}: ${step.matched ? "matched" : "did not match"}`
          ),
          C.el("div", "mono", `Before: ${labelText(step.before)}`),
          C.el("div", "mono", `After: ${step.dropped ? "Series dropped" : labelText(step.after)}`)
        );
        steps.append(item);
      });
      const reason = trace.cleared_metric_name
        ? " · Metric name removed"
        : trace.outcome === "dropped"
          ? ""
          : ` · ${labelText(trace.labels)} · Before any series collapse`;
      const noMatches = trace.steps.length ? "" : " No rules applied.";
      status.textContent = `Revision ${trace.rules_revision} · ${trace.outcome}${reason}.${noMatches}`;
    } catch (err) {
      if (current()) {
        status.textContent = `Trace unavailable: ${err.message}`;
      }
    }
  }

  async function loadMetricDetailSeries() {
    const detail = C.state.metricDetail.data;
    if (!detail) {
      return;
    }
    const req = seriesRequest.next(C.state.workspaceEpoch);
    const reqMetricId = C.state.metricDetail.metricId;
    const isCurrent = () =>
      req.isCurrent() &&
      C.state.metricDetail.metricId === reqMetricId &&
      C.state.activeTab === "metric";
    traceSeq++;
    const tbody = C.byId("metric-series-tbody");
    const infoEl = C.byId("metric-series-info");
    const histSection = C.byId("metric-histogram-section");
    const exSection = C.byId("metric-exemplar-section");
    C.byId("metric-rule-trace").hidden = true;
    C.byId("metric-rule-trace-status").textContent = "";
    C.byId("metric-rule-trace-steps").replaceChildren();

    const body = {
      metric: detail.metric.name,
      rule_mode: C.state.metricDetail.ruleMode,
      page: C.state.metricDetail.seriesPage,
      limit: C.state.metricDetail.seriesLimit
    };
    const matchers = parseMatchersInput(C.state.metricDetail.seriesMatcher);
    if (matchers.length > 0) {
      body.matchers = matchers;
    }

    try {
      const resp = await C.apiFetch("/api/v1/history/series", {
        method: "POST",
        json: body,
        signal: req.signal
      });
      if (!isCurrent()) {
        return;
      }
      const items = resp?.items || [];
      renderSeriesOverflowNote(resp);
      C.state.metricDetail.seriesTotal = Number(resp.total || 0);
      C.state.metricDetail.seriesItems = items;

      const startIdx = items.length === 0 ? 0 : (resp.page - 1) * resp.limit + 1;
      const endIdx = (resp.page - 1) * resp.limit + items.length;
      infoEl.textContent = `${startIdx}\u2013${endIdx} of ${C.formatInt(resp.total)}`;
      const totalPages = Math.max(1, Math.ceil(resp.total / resp.limit));
      C.byId("metric-series-prev").disabled = resp.page <= 1;
      C.byId("metric-series-next").disabled = resp.page >= totalPages;

      tbody.replaceChildren();
      if (items.length === 0) {
        const trEmpty = C.el("tr");
        const tdEmpty = C.el("td", "meta", "No retained series match the filter.");
        tdEmpty.setAttribute("colspan", "5");
        trEmpty.append(tdEmpty);
        tbody.append(trEmpty);
      } else {
        items.forEach((it, index) => {
          const tr = C.el("tr");
          const seriesLabels = C.formatLabelMap(it.labels, true);
          let latestText = "-";
          if (it.latest_histogram) {
            latestText = `count=${formatBucketBound(it.latest_histogram.count)} sum=${formatBucketBound(it.latest_histogram.sum)}`;
          } else if (it.latest_value !== null && it.latest_value !== undefined) {
            latestText = String(it.latest_value);
          }
          const ruleTd = C.el("td");
          ruleTd.append(C.outcomeBadge(it.rule_outcome || "kept"));
          if (body.rule_mode === "before" && it.active_in_catalogue) {
            const trace = C.el("button", "btn btn-sm", "Trace rules");
            trace.type = "button";
            const context =
              seriesLabels.length > 120 ? `${seriesLabels.slice(0, 120)}\u2026` : seriesLabels;
            trace.setAttribute(
              "aria-label",
              `Trace rules for series ${startIdx + index}: ${context}`
            );
            trace.setAttribute("aria-controls", "metric-rule-trace");
            trace.addEventListener("click", () => traceMetricSeries(it.labels));
            ruleTd.append(" ", trace);
          }

          tr.append(
            C.el("td", "mono-cell", seriesLabels),
            C.el("td", "", it.active_in_catalogue ? "Active" : "History only"),
            ruleTd,
            C.el("td", "col-num", latestText),
            C.el("td", "col-num", it.last_timestamp_ms ? C.formatAgeMs(it.last_timestamp_ms) : "-")
          );
          tbody.append(tr);
        });
      }

      // Native histogram bucket distribution view
      const histItems = items.filter((it) => Boolean(it.latest_histogram));
      C.state.metricDetail.histogramItems = histItems;
      if (detail.metric.has_native_histogram || histItems.length > 0) {
        histSection.hidden = false;
        const sel = C.byId("metric-histogram-series");
        sel.replaceChildren();
        histItems.forEach((it, idx) => {
          const opt = C.el("option", "", C.formatLabelMap(it.labels, true));
          opt.value = String(idx);
          sel.append(opt);
        });
        C.state.metricDetail.selectedHistIdx = 0;
        if (histItems.length > 0) {
          const firstHist = histItems[0];
          C.byId("md-stat-fourth-label").textContent = "Bucket schema";
          C.byId("md-stat-fourth-val").textContent = String(firstHist.latest_histogram.schema);
          C.byId("md-stat-fourth-sub").textContent = "Latest native histogram sample";
          renderHistogramBucketsTable(
            "metric-histogram-meta",
            "metric-histogram-tbody",
            firstHist.latest_histogram,
            Boolean(firstHist.buckets_truncated),
            C.formatLabelMap(firstHist.labels, true)
          );
        } else {
          renderHistogramBucketsTable(
            "metric-histogram-meta",
            "metric-histogram-tbody",
            null,
            false,
            ""
          );
        }
      } else {
        histSection.hidden = true;
      }

      // Latest exemplar
      let exItem = null;
      for (let i = 0; i < items.length; i++) {
        if (items[i].latest_exemplar) {
          exItem = items[i].latest_exemplar;
          break;
        }
      }
      if (exItem) {
        const exParts = [`value ${exItem.value}`];
        if (exItem.timestamp_ms) {
          exParts.push(C.formatAgeMs(exItem.timestamp_ms));
        }
        const exLabels = exItem.labels || {};
        Object.keys(exLabels)
          .sort()
          .forEach((k) => {
            exParts.push(`${k} ${exLabels[k]}`);
          });
        C.byId("metric-exemplar-body").textContent = exParts.join(" \u00b7 ");
        exSection.hidden = false;
      } else {
        exSection.hidden = true;
      }
    } catch (err) {
      if (C.isAbortError(err) || !isCurrent()) {
        return;
      }
      infoEl.textContent = "Unavailable";
      renderSeriesOverflowNote(null);
      tbody.replaceChildren();
      const trErr = C.el("tr");
      const tdErr = C.el("td", "meta", err.message || "History series unavailable.");
      tdErr.setAttribute("colspan", "5");
      trErr.append(tdErr);
      tbody.append(trErr);
      histSection.hidden = true;
      exSection.hidden = true;
    } finally {
      req.finish();
    }
  }

  function renderMetricDetailLabels(detail, focusLabel) {
    const m = detail.metric;
    const container = C.byId("metric-detail-labels");
    container.replaceChildren();
    if (!detail.labels || detail.labels.length === 0) {
      container.append(
        C.el("p", "meta", "No labels other than __name__ observed on active series.")
      );
      return;
    }

    const wrap = C.el("div", "table-wrap");
    wrap.setAttribute("tabindex", "0");
    const table = C.el("table", "data-table");
    const thead = C.el("thead");
    const htr = C.el("tr");
    htr.append(
      C.el("th", "col-check", "Keep"),
      C.el("th", "", "Label"),
      C.el("th", "col-num", "Distinct"),
      C.el("th", "col-num", "Series if dropped"),
      C.el("th", "", "Most common values"),
      C.el("th", "col-num", "Action")
    );
    thead.append(htr);

    let focusButton;
    function valuesToggle(name, expanded, text) {
      const btn = C.el("button", "btn btn-sm btn-ghost", text);
      btn.type = "button";
      btn.setAttribute("aria-label", `${text} for ${name}`);
      btn.setAttribute("data-expand-label", name);
      btn.setAttribute("aria-expanded", expanded ? "true" : "false");
      btn.addEventListener("click", () => {
        if (expanded) {
          delete C.state.metricDetail.expandedLabels[name];
        } else {
          C.state.metricDetail.expandedLabels[name] = true;
        }
        renderMetricDetailLabels(detail, name);
      });
      if (name === focusLabel) {
        focusButton = btn;
      }
      return btn;
    }

    const tbody = C.el("tbody");
    detail.labels.forEach((ls) => {
      const tr = C.el("tr");

      const checkTd = C.el("td", "col-check");
      const cb = C.el("input");
      cb.type = "checkbox";
      cb.checked = !C.state.metricDetail.uncheckedLabels.has(ls.name);
      cb.setAttribute("data-keep-label", ls.name);
      cb.setAttribute("aria-label", `Keep ${ls.name}`);
      cb.addEventListener("change", () => {
        if (cb.checked) {
          C.state.metricDetail.uncheckedLabels.delete(ls.name);
        } else {
          C.state.metricDetail.uncheckedLabels.add(ls.name);
        }
      });
      checkTd.append(cb);

      const nameTd = C.el("td", "mono-cell");
      const labelLink = C.el("a", "metric-link", ls.name);
      labelLink.setAttribute("href", `#labels/${ls.label_id}`);
      nameTd.append(labelLink);
      const distTd = C.el("td", "col-num", C.formatInt(ls.distinct_values));
      const seriesTd = C.el("td", "col-num", C.formatInt(ls.series_after_drop));

      const valsTd = C.el("td");
      const topVals = ls.top_values || [];
      const expanded = Boolean(C.state.metricDetail.expandedLabels[ls.name]);
      const isOneToOne =
        m.active_series >= 20 && ls.distinct_values >= m.active_series && !expanded;

      if (isOneToOne) {
        const warnSummary = C.el("div", "label-values-summary");
        const warnLeft = C.el("span", "");
        warnLeft.append(
          C.statusBadge("warn", "\u25C6", "WARN"),
          " One series per value. Samples hidden"
        );
        warnSummary.append(warnLeft, valuesToggle(ls.name, false, "Show 20"));
        valsTd.append(warnSummary);
      } else if (topVals.length === 0) {
        valsTd.append(C.el("span", "meta", "-"));
      } else {
        const previewParts = topVals
          .slice(0, 3)
          .map((tv) => (tv.value === "" ? '"" (empty)' : tv.value));
        const extraCount = Math.max(
          0,
          Number(ls.distinct_values || topVals.length) - previewParts.length
        );
        const summaryStr = `${previewParts.join(" \u00b7 ")}${extraCount > 0 ? ` \u00b7 +${C.formatInt(extraCount)}` : ""}`;

        const summaryRow = C.el("div", "label-values-summary");
        summaryRow.append(C.el("span", "label-values-summary-text", summaryStr));
        summaryRow.append(
          valuesToggle(ls.name, expanded, expanded ? "Hide values" : "Show values")
        );
        valsTd.append(summaryRow);

        if (expanded) {
          const topList = C.el("div", "top-values-list");
          topVals.forEach((tv) => {
            const vRow = C.el("div", "top-value-row");
            const vLeft = C.el(
              "span",
              "",
              `${tv.value === "" ? '"" (empty)' : tv.value} (${C.formatInt(tv.series_count)})`
            );
            const labelValue = `${ls.name}=${JSON.stringify(tv.value)}`;
            const scopedDrop = C.el("button", "btn btn-sm", "Drop series on this metric");
            scopedDrop.type = "button";
            scopedDrop.setAttribute(
              "aria-label",
              `Drop series on this metric: ${labelValue} on ${m.name}`
            );
            scopedDrop.addEventListener("click", () => {
              C.actionDropScopedSeriesValue(m.name, ls.name, tv.value);
            });
            const globalDrop = C.el("button", "btn btn-sm", "Drop series on all metrics");
            globalDrop.type = "button";
            globalDrop.setAttribute("aria-label", `Drop series on all metrics: ${labelValue}`);
            globalDrop.addEventListener("click", () => {
              C.actionDropSeriesValue(ls.name, tv.value);
            });
            const actions = C.el("div", "toolbar-group");
            actions.append(scopedDrop, globalDrop);
            vRow.append(vLeft, actions);
            topList.append(vRow);
          });
          valsTd.append(topList);
        }
      }

      const actTd = C.el("td", "actions-cell");
      const dropLblBtn = C.el("button", "btn btn-sm btn-danger", "Drop label on this metric");
      dropLblBtn.type = "button";
      dropLblBtn.setAttribute("aria-label", `Drop label on this metric: ${ls.name} from ${m.name}`);
      dropLblBtn.addEventListener("click", () => {
        C.actionDropMetricLabel(m.name, ls.name);
      });
      actTd.append(dropLblBtn);

      tr.append(checkTd, nameTd, distTd, seriesTd, valsTd, actTd);
      tbody.append(tr);
    });

    table.append(thead, tbody);
    wrap.append(table);
    container.append(wrap);
    focusButton?.focus();
  }

  function setMetricDetailActionsEnabled(enabled) {
    [
      "btn-metric-explore",
      "btn-metric-toggle-drop",
      "btn-metric-drop-top-label",
      "btn-keep-selected-labels",
      "btn-metric-labels-dryrun"
    ].forEach((id) => {
      const btn = C.byId(id);
      if (btn) {
        btn.disabled = !enabled;
      }
    });
    document.querySelectorAll(".metric-mode-btn").forEach((btn) => {
      btn.disabled = !enabled;
    });
    if (!enabled) {
      document.querySelectorAll(".metric-range-btn").forEach((btn) => {
        btn.disabled = true;
      });
      ["btn-metric-reset-zoom", "metric-series-prev", "metric-series-next"].forEach((id) => {
        const btn = C.byId(id);
        if (btn) {
          btn.disabled = true;
        }
      });
    }
    const filterForm = C.byId("metric-series-filter-form");
    if (filterForm) {
      const filterBtn = filterForm.querySelector("button");
      if (filterBtn) {
        filterBtn.disabled = !enabled;
      }
    }
  }

  function resetMetricDetailView(titleText, crumbText, messageText) {
    C.state.metricDetail.data = null;
    C.state.metricDetail.zoomed = false;
    C.state.metricDetail.seriesTotal = 0;
    C.state.metricDetail.seriesItems = [];
    C.state.metricDetail.histogramItems = [];
    abortMetricDetailRequests();
    destroyMetricChart();

    const titleEl = C.byId("metric-detail-title");
    if (titleEl) {
      titleEl.textContent = titleText || "";
    }
    const crumbEl = C.byId("metric-detail-crumb");
    if (crumbEl) {
      crumbEl.textContent = crumbText || "";
    }
    ["md-stat-active", "md-stat-after", "md-stat-dpm", "md-stat-fourth-val"].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.textContent = "-";
      }
    });
    [
      "md-stat-active-sub",
      "md-stat-after-sub",
      "md-stat-dpm-sub",
      "md-stat-fourth-sub",
      "metric-chart-query",
      "metric-chart-caption",
      "metric-labels-dryrun-out",
      "metric-series-info",
      "metric-exemplar-body",
      "metric-histogram-meta"
    ].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.textContent = "";
      }
    });
    [
      "metric-chart-warning",
      "metric-chart-stats-wrap",
      "metric-histogram-section",
      "metric-exemplar-section",
      "btn-metric-drop-top-label",
      "md-stat-active-overflow",
      "metric-series-overflow-note"
    ].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.hidden = true;
      }
    });
    ["metric-series-tbody", "metric-histogram-tbody", "metric-chart-stats-tbody"].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.replaceChildren();
      }
    });
    const chartBox = C.byId("metric-chart-container");
    if (chartBox) {
      chartBox.replaceChildren(C.el("div", "chart-empty-note", messageText || ""));
    }
    const labelsBox = C.byId("metric-detail-labels");
    if (labelsBox) {
      labelsBox.replaceChildren(C.el("p", "meta", messageText || ""));
    }
    setMetricDetailActionsEnabled(false);
  }

  // renderMetricOverflowLine adds the overflow warning and the flag to raise
  // to Metric Detail's Active series card.
  function renderMetricOverflowLine(m) {
    const line = C.byId("md-stat-active-overflow");
    if (!line) {
      return;
    }
    if (!m?.overflowing) {
      line.hidden = true;
      line.replaceChildren();
      return;
    }
    const what = C.hasEstimate(m.overflow_estimated_series)
      ? `${m.overflow_estimate_partial ? "at least " : "about "}${C.formatInt(m.overflow_estimated_series)} more not captured`
      : "more series not captured (count not estimated)";
    const ov = C.state.summary?.ingest?.overflow;
    const lim = ov?.limits ? ov.limits[m.overflow_reason] : null;
    let fix = "";
    if (lim?.flag && lim.raisable) {
      fix = ` Raise ${lim.flag} (${lim.env}) above ${C.formatInt(lim.value)} and restart.`;
    } else if (lim?.flag) {
      fix = ` ${lim.flag} is at its maximum and cannot be raised.`;
    } else if (lim) {
      fix = " This limit is fixed and cannot be raised.";
    }
    line.replaceChildren(
      C.statusBadge("warn", "\u25C6", "WARN"),
      ` ${what} (${m.overflow_reason || "overflow"}).${fix}`
    );
    line.hidden = false;
  }

  function renderSeriesOverflowNote(resp) {
    const note = C.byId("metric-series-overflow-note");
    if (!note) {
      return;
    }
    if (C.currentSnapshot()) {
      note.className = "banner banner-neutral banner-compact";
      note.replaceChildren(
        C.statusBadge("neutral", "\u25A1", "SNAPSHOT"),
        C.el(
          "span",
          "banner-text",
          "This workspace holds an imported snapshot, which has no sample history, so series have no latest value."
        )
      );
      note.hidden = false;
      return;
    }
    note.className = "banner banner-warn banner-compact";
    const n = Number(resp?.metrics_overflowing || 0);
    let text = "";
    if (n > 0) {
      text = ` History is incomplete: ${n}${n === 1 ? " metric is" : " metrics are"} over a series limit, so ${n === 1 ? "its" : "their"} refused series are not stored in history.`;
    } else if (resp?.cap_reached) {
      text = " A workspace limit was reached earlier; series it refused are not stored in history.";
    }
    if (!text) {
      note.hidden = true;
      note.replaceChildren();
      return;
    }
    note.replaceChildren(
      C.statusBadge("warn", "\u25C6", "WARN"),
      C.el("span", "banner-text", text.trim())
    );
    note.hidden = false;
  }

  function renderMetricDetail(detail) {
    const m = detail.metric;
    document.title = `${m.name} - cardiscope`;
    C.byId("metric-detail-title").textContent = m.name;
    const typeDisp = m.has_native_histogram ? "native histogram" : m.type;
    C.byId("metric-detail-crumb").textContent =
      `${typeDisp}${m.help ? ` \u00b7 ${m.help}` : ""}${m.unit ? ` (${m.unit})` : ""}`;

    C.byId("md-stat-active").textContent = C.formatInt(m.active_series);
    C.byId("md-stat-active-sub").textContent =
      `${Number(m.percent_of_total || 0).toFixed(1)}% of all series`;
    renderMetricOverflowLine(m);

    C.byId("md-stat-after").textContent = C.formatInt(m.after_series);
    const affText = C.formatAffectingRulesText(m.affecting_rules);
    C.byId("md-stat-after-sub").textContent = affText
      ? `${m.rule_outcome || "kept"} ${affText}`
      : "No rule touches this metric";

    if (m.estimated_dpm === null || m.estimated_dpm === undefined) {
      C.byId("md-stat-dpm").textContent = "N/A";
      C.byId("md-stat-dpm-sub").textContent = "Single scrape or idle";
    } else {
      C.byId("md-stat-dpm").textContent = C.formatFloat(m.estimated_dpm);
      const perSeries = m.active_series > 0 ? m.estimated_dpm / m.active_series : 0;
      C.byId("md-stat-dpm-sub").textContent = `${C.formatFloat(perSeries)} per series`;
    }

    C.byId("md-stat-fourth-label").textContent = "Labels";
    C.byId("md-stat-fourth-val").textContent = C.formatInt((detail.labels || []).length);
    const oneToOneCount = (detail.labels || []).filter(
      (l) => m.active_series > 0 && l.distinct_values >= m.active_series
    ).length;
    C.byId("md-stat-fourth-sub").textContent =
      oneToOneCount > 0 ? `${oneToOneCount} with a value per series` : "Observed on active series";

    // Header action buttons
    const toggleDropBtn = C.byId("btn-metric-toggle-drop");
    const isDropped = m.rule_outcome === "dropped";
    toggleDropBtn.textContent = isDropped ? "Keep metric" : "Drop metric";

    const topLabelBtn = C.byId("btn-metric-drop-top-label");
    if (detail.labels && detail.labels.length > 0) {
      const topLbl = detail.labels[0];
      topLabelBtn.textContent = `Drop ${topLbl.name} label`;
      topLabelBtn.setAttribute("data-top-label", topLbl.name);
      topLabelBtn.hidden = false;
    } else {
      topLabelBtn.hidden = true;
    }

    setMetricDetailActionsEnabled(true);
    updateMetricModeButtons();
    updateMetricRangeButtons();
    renderMetricDetailLabels(detail);
  }

  async function openMetricDetail(metricId, updateHash) {
    const reqEpoch = C.state.workspaceEpoch;
    const isCurrent = () =>
      C.isCurrentWorkspace(reqEpoch) &&
      C.state.metricDetail.metricId === metricId &&
      C.state.activeTab === "metric";
    const isSameMetric = Boolean(C.state.metricDetail.data?.metric?.metric_id === metricId);
    C.state.metricDetail.metricId = metricId;
    if (!isSameMetric) {
      C.state.metricDetail.seriesPage = 1;
      C.state.metricDetail.seriesMatcher = "";
      const matcherInput = C.byId("metric-series-matcher");
      if (matcherInput) {
        matcherInput.value = "";
      }
      C.state.metricDetail.expandedLabels = Object.create(null);
      C.state.metricDetail.uncheckedLabels = new Set();
      resetMetricDetailView("Loading metric...", "", "Loading metric details...");
    }
    C.switchTab("metric", false);
    if (updateHash) {
      window.location.hash = `#metric/${metricId}`;
    }

    try {
      const detail = await C.apiFetch(`/api/v1/metrics/${metricId}?top_k=20`);
      if (!isCurrent()) {
        return;
      }
      C.state.metricDetail.data = detail;
      renderMetricDetail(detail);
      await Promise.all([loadMetricDetailChart(), loadMetricDetailSeries()]);
    } catch (err) {
      if (!isCurrent()) {
        return;
      }
      const errMsg = err?.message ? err.message : "Failed to load metric detail";
      C.showToast(`Failed to load metric detail: ${errMsg}`);
      if (!C.state.metricDetail.data) {
        resetMetricDetailView(
          "Metric unavailable",
          errMsg,
          `Failed to load metric detail: ${errMsg}`
        );
      }
    }
  }

  Object.assign(C, {
    isClassicHistogramBucket: isClassicHistogramBucket,
    pickDefaultGroupLabel: pickDefaultGroupLabel,
    buildDefaultMetricQuery: buildDefaultMetricQuery,
    updateMetricRangeButtons: updateMetricRangeButtons,
    updateMetricModeButtons: updateMetricModeButtons,
    computeAutoStep: computeAutoStep,
    destroyMetricChart: destroyMetricChart,
    abortMetricDetailRequests: abortMetricDetailRequests,
    renderStatsTable: renderStatsTable,
    formatBucketBound: formatBucketBound,
    renderHistogramBucketsTable: renderHistogramBucketsTable,
    loadMetricDetailChart: loadMetricDetailChart,
    parseMatchersInput: parseMatchersInput,
    loadMetricDetailSeries: loadMetricDetailSeries,
    renderMetricDetailLabels: renderMetricDetailLabels,
    setMetricDetailActionsEnabled: setMetricDetailActionsEnabled,
    resetMetricDetailView: resetMetricDetailView,
    renderMetricOverflowLine: renderMetricOverflowLine,
    renderSeriesOverflowNote: renderSeriesOverflowNote,
    renderMetricDetail: renderMetricDetail,
    openMetricDetail: openMetricDetail
  });
})();
