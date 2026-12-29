/* SPDX-License-Identifier: Apache-2.0 */
/* Split-pane Labels Explorer view: paginated label list and label detail pane. */
(() => {
  "use strict";

  const C = window.Cardiscope;
  const labelsRequest = C.createLatestRequest();
  const labelDetailRequest = C.createLatestRequest();

  function abortLabelsRequest() {
    labelsRequest.abort();
    labelDetailRequest.abort();
  }

  function renderLabelsTable(resp) {
    C.state.labels.total = resp.total;
    C.state.labels.items = resp.items || [];

    const navLbl = C.byId("nav-count-labels");
    if (navLbl) {
      navLbl.textContent = String(resp.total || 0);
    }
    const countLbl = C.byId("labels-count-label");
    if (countLbl) {
      const mCount = C.state.summary ? C.state.summary.ingest.metric_count : 0;
      countLbl.textContent = `${C.formatInt(resp.total)}${resp.total === 1 ? " label across " : " labels across "}${C.formatInt(mCount)}${mCount === 1 ? " metric" : " metrics"}`;
    }

    const tbody = C.byId("labels-tbody");
    const items = C.state.labels.items;
    const totalSeries = C.state.summary?.ingest.captured_series || 0;
    const warn = items.map((lr) => totalSeries >= 20 && lr.distinct_values >= totalSeries);
    const restore = C.beginTableUpdate(tbody, [items, warn]);
    if (restore) {
      renderLabelRows(tbody, items, warn);
      restore();
    }
    if (C.state.selectedLabelId === null && items.length > 0) {
      openLabelDetail(items[0].label_id);
    }

    const totalPages = Math.max(1, Math.ceil(resp.total / C.state.labels.limit));
    C.byId("labels-page-info").textContent = `Page ${C.state.labels.page} of ${totalPages}`;
    C.byId("labels-prev").disabled = C.state.labels.page <= 1;
    C.byId("labels-next").disabled = C.state.labels.page >= totalPages;
  }

  function renderLabelRows(tbody, items, warn) {
    if (items.length === 0) {
      const tr = C.el("tr");
      const td = C.el("td", "meta", "No labels observed yet.");
      td.setAttribute("colspan", "4");
      tr.append(td);
      tbody.append(tr);
    } else {
      let maxDist = 1;
      items.forEach((lr) => {
        if (lr.distinct_values > maxDist) {
          maxDist = lr.distinct_values;
        }
      });
      items.forEach((lr, idx) => {
        const row = C.el("tr", "row-clickable");
        row.setAttribute("data-label-id", String(lr.label_id));
        if (C.state.selectedLabelId === lr.label_id) {
          row.classList.add("row-selected");
        }
        row.addEventListener("click", (ev) => {
          const t = ev?.target;
          if (t && (t.tagName === "BUTTON" || t.tagName === "A")) {
            return;
          }
          selectLabel(lr.label_id);
        });

        const nameTd = C.el("td", "mono-cell");
        const link = C.el("a", "metric-link", lr.name);
        link.setAttribute("href", `#labels/${lr.label_id}`);
        link.setAttribute("data-table-focus", `open:${lr.label_id}`);
        link.addEventListener("click", (ev) => {
          if (ev.altKey || ev.ctrlKey || ev.metaKey || ev.shiftKey) {
            return;
          }
          ev.preventDefault();
          C.stopEv(ev);
          selectLabel(lr.label_id);
        });
        nameTd.append(link);

        const distTd = C.el("td", "col-num");
        const pct = Math.max(2, Math.min(100, (lr.distinct_values / maxDist) * 100));
        const track = C.el("span", "mini-bar-track");
        const fill = C.el("span", "mini-bar-fill");
        C.setStyleProp(fill, "width", `${pct.toFixed(0)}%`);
        track.append(fill);
        distTd.append(track, C.formatInt(lr.distinct_values));

        const metricsTd = C.el("td", "col-num", C.formatInt(lr.metric_count));

        const noteTd = C.el("td");
        if (warn[idx]) {
          noteTd.append(C.statusBadge("warn", "\u25C6", "WARN"), " one series per value");
        }

        row.append(nameTd, distTd, metricsTd, noteTd);
        tbody.append(row);
      });
    }
  }

  function selectLabel(labelId) {
    openLabelDetail(labelId);
    window.location.hash = `#labels/${labelId}`;
  }

  async function openLabelDetail(labelId) {
    const req = labelDetailRequest.next(C.state.workspaceEpoch);
    const titleEl = C.byId("label-detail-title");
    if (C.state.selectedLabelId !== labelId) {
      C.state.openLabelDetail = null;
      titleEl.textContent = "Loading label...";
      C.byId("label-detail-meta").textContent = "";
      C.byId("btn-label-drop-everywhere").hidden = true;
      C.byId("label-detail-body").replaceChildren();
    }
    C.state.selectedLabelId = labelId;
    const tbody = C.byId("labels-tbody");
    if (tbody) {
      tbody.querySelectorAll("tr").forEach((tr) => {
        if (tr.getAttribute("data-label-id") === String(labelId)) {
          tr.classList.add("row-selected");
        } else {
          tr.classList.remove("row-selected");
        }
      });
    }
    try {
      const fetchOpts = req.signal ? { signal: req.signal } : undefined;
      const detail = await C.apiFetch(`/api/v1/labels/${labelId}?top_k=20`, fetchOpts);
      if (!req.isCurrent()) {
        return;
      }
      C.state.openLabelDetail = detail;
      renderLabelDetailPane(detail);
    } catch (err) {
      if (req.isCurrent()) {
        if (!C.state.openLabelDetail) {
          titleEl.textContent = "Label unavailable";
        }
        C.showToast(`Failed to load label detail: ${err.message}`);
      }
    } finally {
      req.finish();
    }
  }

  function renderLabelDetailPane(detail) {
    const titleEl = C.byId("label-detail-title");
    const metaEl = C.byId("label-detail-meta");
    const dropBtn = C.byId("btn-label-drop-everywhere");
    const body = C.byId("label-detail-body");
    if (!titleEl || !metaEl || !body) {
      return;
    }

    titleEl.textContent = detail.label.name;
    const valWord = detail.label.distinct_values === 1 ? " value across " : " values across ";
    const metricTail =
      detail.label.metric_count === 1
        ? " metric. Dropping it everywhere affects the metric below."
        : " metrics. Dropping it everywhere affects every metric below.";
    metaEl.textContent = `${C.formatInt(detail.label.distinct_values)}${valWord}${C.formatInt(detail.label.metric_count)}${metricTail}`;
    if (dropBtn) {
      dropBtn.hidden = false;
    }

    body.replaceChildren();

    // Top values table
    const valWrap = C.el("div", "table-wrap");
    valWrap.setAttribute("tabindex", "0");
    const valTable = C.el("table", "data-table");
    const valHead = C.el("thead");
    const vHtr = C.el("tr");
    vHtr.append(
      C.el("th", "", "Value"),
      C.el("th", "col-num", "Series"),
      C.el("th", "col-num", "Action")
    );
    valHead.append(vHtr);
    const valTbody = C.el("tbody");
    (detail.top_values || []).forEach((tv) => {
      const tr = C.el("tr");
      tr.append(
        C.el("td", "mono-cell", tv.value === "" ? '"" (empty)' : tv.value),
        C.el("td", "col-num", C.formatInt(tv.series_count))
      );
      const actTd = C.el("td", "actions-cell");
      const dropValBtn = C.el("button", "btn btn-sm", "Drop series matching value");
      dropValBtn.type = "button";
      dropValBtn.setAttribute(
        "aria-label",
        `Drop series matching value ${detail.label.name}=${JSON.stringify(tv.value)}`
      );
      dropValBtn.addEventListener("click", () => {
        C.actionDropSeriesValue(detail.label.name, tv.value);
      });
      actTd.append(dropValBtn);
      tr.append(actTd);
      valTbody.append(tr);
    });
    valTable.append(valHead, valTbody);
    valWrap.append(valTable);
    body.append(
      valWrap,
      C.el(
        "p",
        "helper-note",
        `Top ${(detail.top_values || []).length} of ${C.formatInt(detail.label.distinct_values)} shown by series count.`
      )
    );

    // Affected metrics table with per-metric Drop on this metric
    const metWrap = C.el("div", "table-wrap");
    metWrap.setAttribute("tabindex", "0");
    const metTable = C.el("table", "data-table");
    const metHead = C.el("thead");
    const mHtr = C.el("tr");
    mHtr.append(C.el("th", "", "Affected metric (up to 100)"), C.el("th", "col-num", "Action"));
    metHead.append(mHtr);
    const metTbody = C.el("tbody");
    (detail.metrics || []).forEach((metricName, index) => {
      const tr = C.el("tr");
      const nameTd = C.el("td", "mono-cell");
      const metricId = detail.metric_ids?.[index];
      if (metricId) {
        const link = C.el("a", "metric-link", metricName);
        link.setAttribute("href", `#metric/${metricId}`);
        nameTd.append(link);
      } else {
        nameTd.textContent = metricName;
      }
      tr.append(nameTd);
      const actTd = C.el("td", "actions-cell");
      const dropOnBtn = C.el("button", "btn btn-sm btn-ghost", "Drop on this metric");
      dropOnBtn.type = "button";
      dropOnBtn.setAttribute(
        "aria-label",
        `Drop on this metric: ${detail.label.name} from ${metricName}`
      );
      dropOnBtn.addEventListener("click", () => {
        C.actionDropMetricLabel(metricName, detail.label.name);
      });
      actTd.append(dropOnBtn);
      tr.append(actTd);
      metTbody.append(tr);
    });
    metTable.append(metHead, metTbody);
    metWrap.append(metTable);
    body.append(metWrap);
  }

  async function loadLabels() {
    C.cancelLabelsSearchDebounce?.();
    const req = labelsRequest.next(C.state.workspaceEpoch);
    const p = new URLSearchParams();
    if (C.state.labels.q) {
      p.set("q", C.state.labels.q);
    }
    p.set("sort", C.state.labels.sort);
    p.set("page", String(C.state.labels.page));
    p.set("limit", String(C.state.labels.limit));
    try {
      const fetchOpts = req.signal ? { signal: req.signal } : undefined;
      const resp = await C.apiFetch(`/api/v1/labels?${p.toString()}`, fetchOpts);
      if (!req.isCurrent()) {
        return;
      }
      renderLabelsTable(resp);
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
    renderLabelsTable: renderLabelsTable,
    openLabelDetail: openLabelDetail,
    renderLabelDetailPane: renderLabelDetailPane,
    loadLabels: loadLabels,
    abortLabelsRequest: abortLabelsRequest
  });
})();
