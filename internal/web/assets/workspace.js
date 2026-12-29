/* SPDX-License-Identifier: Apache-2.0 */
/* Workspace lifecycle, history/forwarding status, imported snapshots, and reset modal. */
(() => {
  "use strict";

  const C = window.Cardiscope;

  let snapshotBannerKey = null;
  let snapshotImportBusy = false;

  function describeHistoryDiskError(errCode, enabled, diskSummary) {
    const usage = diskSummary ? ` (${diskSummary})` : "";
    if (errCode === "dir_unwritable") {
      if (!enabled) {
        return "Sample history disabled (dir_unwritable): scratch directory is not writable or lacks required free space. Live catalogue and rule preview continue unaffected.";
      }
      return `Sample history degraded (dir_unwritable): scratch directory is not writable${usage}. Live catalogue and rule preview continue unaffected.`;
    }
    if (errCode === "disk_full") {
      return `Sample history degraded (disk_full): scratch filesystem is full${usage}. New samples are skipped while live catalogue and rule preview continue unaffected.`;
    }
    if (errCode === "io_error") {
      return `Sample history degraded (io_error): scratch disk I/O error${usage}. New samples are skipped while live catalogue and rule preview continue unaffected.`;
    }
    return `Sample history degraded (${errCode}): scratch disk storage unavailable${usage}. Live catalogue and rule preview continue unaffected.`;
  }

  function renderForwardingStatus(forwarding, ingest) {
    const box = C.byId("sidebar-forwarding");
    const badge = C.byId("sidebar-forwarding-badge");
    const sub = C.byId("stat-forwarding-sub");
    const toggle = C.byId("btn-forwarding-toggle");
    const rejBanner = C.byId("banner-downstream-rejected");
    const rejText = C.byId("banner-downstream-rejected-text");

    const f = forwarding || null;
    const configured = Boolean(f?.configured);
    const active = Boolean(configured && f.active);
    const proto = f?.protocol ? String(f.protocol) : "";
    C.state.forwardingActive = active;
    C.state.forwardingConfigured = configured;

    if (box) {
      box.hidden = !configured;
    }
    if (configured && badge) {
      badge.className = active ? "status-badge status-warn" : "status-badge status-ok";
      const icon = C.el("span", "", active ? "\u25C6" : "\u25A0");
      icon.setAttribute("aria-hidden", "true");
      badge.replaceChildren(icon, active ? " ENFORCE" : " PREVIEW");
    }
    if (configured && sub) {
      if (active) {
        sub.textContent = proto ? `Forwarding (${proto})` : "Forwarding active";
      } else {
        sub.textContent = "Preview only";
      }
    }
    if (toggle) {
      const canToggle = configured && !workspaceReadOnly();
      toggle.hidden = !canToggle;
      toggle.textContent = active ? "Disable forwarding" : "Enable forwarding";
      toggle.setAttribute("aria-pressed", active ? "true" : "false");
    }

    if (rejBanner && rejText) {
      const rejected = Number(ingest?.downstream_rejected_batches || 0);
      if (rejected > 0) {
        rejText.textContent = `${C.formatInt(rejected)}${rejected === 1 ? " batch" : " batches"} rejected by downstream target`;
        rejBanner.hidden = false;
      } else {
        rejBanner.hidden = true;
        rejText.textContent = "";
      }
    }
  }

  function setSidebarHistoryBadge(level, sym, word) {
    const sb = C.byId("sidebar-history-badge");
    if (!sb) {
      return;
    }
    sb.className = "status-badge";
    if (level === "ok") {
      sb.classList.add("status-ok");
    } else if (level === "warn") {
      sb.classList.add("status-warn");
    } else {
      sb.classList.add("status-fail");
    }
    const icon = C.el("span", "", sym);
    icon.setAttribute("aria-hidden", "true");
    sb.replaceChildren(icon, ` ${word}`);
  }

  function renderHistoryStatus(history) {
    const banner = C.byId("history-status-banner");
    const statVal = C.byId("stat-history");
    const statSub = C.byId("stat-history-sub");
    if (!banner || !statVal || !statSub) {
      return;
    }

    const h = history || null;
    const errCode = h?.degraded_disk_error ? String(h.degraded_disk_error) : "";
    if (!h || (!h.enabled && errCode === "")) {
      statVal.textContent = "Off";
      statSub.textContent = "Disabled";
      setSidebarHistoryBadge("warn", "\u25C6", "OFF");
      banner.hidden = true;
      banner.className = "banner banner-compact";
      banner.setAttribute("role", "status");
      banner.replaceChildren();
      return;
    }

    const cfgDur = C.formatDurationSeconds(h.configured_retention_seconds);
    const hasRetention =
      h.effective_retention_start_ms !== null && h.effective_retention_start_ms !== undefined;
    const effDur = hasRetention ? C.formatDurationSeconds(h.effective_retention_seconds) : "0s";
    const diskUsed = C.formatBytes(h.disk_used_bytes);
    const diskCap = Number(h.disk_cap_bytes) > 0 ? C.formatBytes(h.disk_cap_bytes) : "";
    const diskSummary = diskCap ? `${diskUsed} / ${diskCap}` : diskUsed;

    if (!h.enabled) {
      statVal.textContent = "Degraded";
      statSub.textContent = `Disabled (${errCode})`;
    } else {
      statVal.textContent = `${effDur} / ${cfgDur}`;
      statSub.textContent = diskSummary;
    }

    if (errCode !== "") {
      setSidebarHistoryBadge("fail", "\u25CF", "FAIL");
      banner.className = "banner banner-compact";
      banner.classList.add("banner-fail");
      banner.setAttribute("role", "alert");

      const failBadge = C.el("span", "status-badge");
      failBadge.classList.add("status-fail");
      const failIcon = C.el("span", "", "\u25CF");
      failIcon.setAttribute("aria-hidden", "true");
      failBadge.append(failIcon, " DEGRADED");

      const failText = C.el(
        "span",
        "banner-text",
        describeHistoryDiskError(errCode, Boolean(h.enabled), diskSummary)
      );
      banner.replaceChildren(failBadge, failText);
      banner.hidden = false;
      return;
    }

    if (h.truncated_by_disk_cap) {
      setSidebarHistoryBadge("warn", "\u25C6", "WARN");
      banner.className = "banner banner-compact";
      banner.classList.add("banner-warn");
      banner.setAttribute("role", "status");

      const warnBadge = C.el("span", "status-badge");
      warnBadge.classList.add("status-warn");
      const warnIcon = C.el("span", "", "\u25B2");
      warnIcon.setAttribute("aria-hidden", "true");
      warnBadge.append(warnIcon, " TRUNCATED");

      const warnText = C.el(
        "span",
        "banner-text",
        `Sample history truncated by disk cap: retaining ${effDur} of ${cfgDur} configured (${diskSummary} used).`
      );
      banner.replaceChildren(warnBadge, warnText);
      banner.hidden = false;
      return;
    }

    setSidebarHistoryBadge("ok", "\u25A0", "OK");
    banner.hidden = true;
    banner.className = "banner banner-compact";
    banner.setAttribute("role", "status");
    banner.replaceChildren();
  }

  // currentSnapshot returns the imported snapshot's details while the
  // workspace holds one, else null.
  function currentSnapshot() {
    const ws = C.state.summary?.workspace;
    return ws?.snapshot ? ws.snapshot : null;
  }

  // workspaceReadOnly is true while an import runs or a snapshot is loaded:
  // the server refuses ingest, paste, scrapes and forwarding then.
  function workspaceReadOnly() {
    const ws = C.state.summary?.workspace;
    return Boolean(ws && (ws.snapshot || ws.importing));
  }

  function renderSnapshotState(ws) {
    const info = ws?.snapshot ? ws.snapshot : null;
    const importing = Boolean(ws?.importing);
    const readOnly = Boolean(info) || importing;

    ["btn-open-exposition-modal", "btn-empty-paste"].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.hidden = readOnly;
      }
    });
    const scrapeBtn = C.byId("btn-open-scrape-modal");
    if (scrapeBtn) {
      scrapeBtn.hidden = !C.state.scrapeEnabled || readOnly;
    }
    const exportBtn = C.byId("btn-open-snapshot-export");
    if (exportBtn) {
      exportBtn.hidden = importing;
    }

    const key = info
      ? `snapshot|${info.captured_at}|${info.source_version}`
      : importing
        ? "importing"
        : "";
    if (key === snapshotBannerKey) {
      return;
    }
    snapshotBannerKey = key;

    const banner = C.byId("banner-snapshot");
    const line = C.byId("sidebar-snapshot-line");
    if (!key) {
      if (banner) {
        banner.hidden = true;
        banner.replaceChildren();
      }
      if (line) {
        line.hidden = true;
        line.replaceChildren();
      }
      return;
    }
    const word = info ? "SNAPSHOT" : "IMPORTING";
    if (line) {
      line.replaceChildren(
        C.statusBadge("neutral", "\u25A1", word),
        C.el("span", "meta", "Read-only")
      );
      line.hidden = false;
    }
    if (!banner) {
      return;
    }
    const body = C.el("div", "banner-body");
    if (info) {
      body.append(
        C.el(
          "p",
          "banner-line",
          `Imported snapshot captured ${C.formatTimestamp(info.captured_at)} by cardiscope ${String(info.source_version || "unknown")}. Read-only: no ingest and no sample history. Samples per minute are frozen at capture. Reset the workspace to receive live data again.`
        ),
        C.el(
          "p",
          "banner-note",
          "Totals match the source. Per-metric results can differ from the source when rules rename or merge metrics."
        )
      );
      const resetBtn = C.el("button", "btn btn-sm", "Reset workspace");
      resetBtn.type = "button";
      resetBtn.addEventListener("click", openResetModal);
      banner.replaceChildren(C.statusBadge("neutral", "\u25A1", word), body, resetBtn);
    } else {
      body.append(
        C.el(
          "p",
          "banner-line",
          "A snapshot import is in progress. Ingest, paste and scrapes are refused until it finishes."
        )
      );
      banner.replaceChildren(C.statusBadge("neutral", "\u25A1", word), body);
    }
    banner.hidden = false;
  }

  function renderSnapshotHistoryStatus() {
    const banner = C.byId("history-status-banner");
    const statVal = C.byId("stat-history");
    const statSub = C.byId("stat-history-sub");
    if (statVal) {
      statVal.textContent = "Off";
    }
    if (statSub) {
      statSub.textContent = "Imported snapshot";
    }
    setSidebarHistoryBadge("warn", "\u25C6", "OFF");
    if (banner) {
      banner.hidden = true;
      banner.replaceChildren();
    }
  }

  function openSnapshotExportModal(ev) {
    C.openModal("snapshot-export", ev, "btn-cancel-snapshot-export");
  }

  function closeSnapshotExportModal() {
    C.closeModal("snapshot-export");
  }

  // setSnapshotImportErrors shows message in the dialog's FAIL banner and
  // each line in the error list; empty values clear them.
  function setSnapshotImportErrors(lines, message) {
    const box = C.byId("snapshot-import-feedback");
    if (box) {
      if (message) {
        box.replaceChildren(
          C.statusBadge("fail", "\u25CF", "FAIL"),
          C.el("span", "banner-text", message)
        );
        box.hidden = false;
      } else {
        box.hidden = true;
        box.replaceChildren();
      }
    }
    const list = C.byId("snapshot-import-errors");
    if (list) {
      list.replaceChildren();
      (lines || []).forEach((line) => {
        list.append(C.el("li", "", line));
      });
      list.hidden = !lines || lines.length === 0;
    }
  }

  function setSnapshotImportBusy(busy) {
    snapshotImportBusy = busy;
    const progress = C.byId("snapshot-import-progress");
    if (progress) {
      progress.hidden = !busy;
    }
    [
      "btn-submit-snapshot-import",
      "btn-cancel-snapshot-import",
      "btn-close-snapshot-import",
      "snapshot-import-file",
      "snapshot-import-rules-replace",
      "snapshot-import-rules-keep",
      "snapshot-import-dpm"
    ].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.disabled = busy;
      }
    });
    if (busy) {
      C.byId("snapshot-import-modal")?.focus?.();
    }
  }

  function selectSnapshotImportRules() {
    const hasRules = Boolean(C.state.ruleset?.rules && C.state.ruleset.rules.length > 0);
    C.byId("snapshot-import-rules-replace").checked = !hasRules;
    C.byId("snapshot-import-rules-keep").checked = hasRules;
  }

  async function openSnapshotImportModal(ev) {
    if (snapshotImportBusy) {
      return;
    }
    setSnapshotImportErrors([], "");
    setSnapshotImportBusy(false);
    C.byId("snapshot-import-file").value = "";
    C.byId("snapshot-import-dpm").value = "";
    selectSnapshotImportRules();
    C.openModal("snapshot-import", ev, "snapshot-import-file");
    if (!C.state.rulesLoaded) {
      try {
        await C.loadRules();
        selectSnapshotImportRules();
      } catch (_err) {
        // Keep the choice made from what is known; the user can change it.
      }
    }
  }

  function closeSnapshotImportModal() {
    if (snapshotImportBusy) {
      return;
    }
    C.closeModal("snapshot-import");
  }

  // submitSnapshotImport uploads the chosen file. The server replaces the
  // workspace's data; on failure the summary is reloaded, because a file
  // rejected after the preflight leaves the workspace reset and empty.
  async function submitSnapshotImport(ev) {
    if (ev && typeof ev.preventDefault === "function") {
      ev.preventDefault();
    }
    if (snapshotImportBusy) {
      return;
    }
    setSnapshotImportErrors([], "");
    const fileInput = C.byId("snapshot-import-file");
    const file = fileInput?.files && fileInput.files.length > 0 ? fileInput.files[0] : null;
    if (!file) {
      setSnapshotImportErrors(["Choose a snapshot file (.gz) first."], "");
      return;
    }
    let query = `rules=${C.byId("snapshot-import-rules-keep").checked ? "keep" : "replace"}`;
    const dpmRaw = String(C.byId("snapshot-import-dpm").value || "").trim();
    if (dpmRaw !== "") {
      const dpm = Number(dpmRaw);
      if (!Number.isFinite(dpm) || dpm < 0.01 || dpm > 1000) {
        setSnapshotImportErrors(
          [
            "Included DPM: enter a number from 0.01 to 1000, or leave it blank to use the snapshot's."
          ],
          ""
        );
        return;
      }
      query += `&included_dpm=${String(dpm)}`;
    }

    const ws = C.state.summary?.workspace;
    const resetBefore = ws ? String(ws.last_reset_at || "") : "";
    setSnapshotImportBusy(true);
    try {
      const resp = await C.apiFetch(`/api/v1/workspace/import?${query}`, {
        method: "POST",
        headers: { "Content-Type": "application/gzip" },
        body: file
      });
      setSnapshotImportBusy(false);
      closeSnapshotImportModal();
      resetWorkspaceContext();
      const metrics = Number(resp.metrics || 0);
      C.showToast(
        `Snapshot imported: ${C.formatInt(resp.series)} series in ${C.formatInt(metrics)}${metrics === 1 ? " metric" : " metrics"}. Read-only until you reset the workspace.`
      );
      await C.refreshAll();
    } catch (err) {
      setSnapshotImportBusy(false);
      const fieldErrors = Array.isArray(err?.payload?.field_errors) ? err.payload.field_errors : [];
      setSnapshotImportErrors(
        fieldErrors.map((fe) => `${fe.field}: ${fe.message}`),
        `Import failed: ${err.message}`
      );
      try {
        const data = await C.apiFetch("/api/v1/summary");
        const resetAfter = data?.workspace ? String(data.workspace.last_reset_at || "") : "";
        if (resetAfter !== resetBefore) {
          resetWorkspaceContext();
        }
      } catch (_err) {
        // refreshAll below reports a failed refresh.
      }
      await C.refreshAll();
    }
  }

  function openResetModal(ev) {
    C.openModal("reset", ev, "btn-cancel-reset");
  }

  function closeResetModal() {
    C.closeModal("reset");
  }

  async function confirmResetWorkspace() {
    const btn = C.byId("btn-confirm-reset");
    if (btn) {
      btn.disabled = true;
    }
    try {
      await C.apiFetch("/api/v1/workspace/reset", { method: "POST" });
      closeResetModal();
      resetWorkspaceContext();
      C.showToast("Workspace reset (rules and settings kept, forwarding off)");
      await C.refreshAll();
    } catch (err) {
      C.showToast(`Reset failed: ${err.message}`);
    } finally {
      if (btn) {
        btn.disabled = false;
      }
    }
  }

  function closeAllModals() {
    C.closeScrapeModal();
    C.closeExpositionModal();
    closeResetModal();
    closeSnapshotExportModal();
    closeSnapshotImportModal();
  }

  function clearWorkspaceViews() {
    C.destroyMetricChart();
    C.destroyExploreChart();
    [
      "metrics-tbody",
      "labels-tbody",
      "rules-list",
      "otel-expressibility-tbody",
      "am-expressibility-tbody",
      "tf-expressibility-tbody",
      "metric-detail-labels",
      "metric-series-tbody",
      "metric-rule-trace-steps",
      "metric-histogram-tbody",
      "label-detail-body",
      "series-share-bar",
      "series-share-legend"
    ].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.replaceChildren();
      }
    });
    [
      "alloy-output",
      "relabel-yaml-output",
      "otel-output",
      "am-output",
      "tf-output",
      "summary-output",
      "rule-dryrun-summary",
      "import-dryrun-summary",
      "metric-labels-dryrun-out",
      "metric-detail-title",
      "metric-detail-crumb",
      "metric-rule-trace-status",
      "metric-chart-query",
      "metric-chart-caption",
      "metric-exemplar-body"
    ].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.textContent = "";
      }
    });
    [
      "metric-histogram-section",
      "metric-rule-trace",
      "metric-exemplar-section",
      "metric-chart-stats-wrap",
      "otel-warn-banner",
      "am-choice-banner",
      "tf-choice-banner"
    ].forEach((id) => {
      const node = C.byId(id);
      if (node) {
        node.hidden = true;
      }
    });
    const metricsCount = C.byId("metrics-count-label");
    if (metricsCount) {
      metricsCount.textContent = "0 metrics";
    }
    const labelsCount = C.byId("labels-count-label");
    if (labelsCount) {
      labelsCount.textContent = "0 labels";
    }
    C.byId("label-detail-title").textContent = "Select a label";
    C.byId("label-detail-meta").textContent = "";
    C.byId("btn-label-drop-everywhere").hidden = true;
    C.renderCollisions([]);
    C.renderValidationErrors([], "rule-form-errors");
    C.renderValidationErrors([], "rule-import-errors");
    C.setExpositionWarning?.("");
    renderHistoryStatus(null);
    C.updateSelectionBar();
  }

  function resetOverviewFilters() {
    C.state.metrics.q = "";
    C.state.metrics.type = "";
    C.state.metrics.outcome = "all";
    C.state.metrics.overflow = "all";
    const search = C.byId("metrics-search");
    if (search) {
      search.value = "";
    }
    const typeSel = C.byId("metrics-type");
    if (typeSel) {
      typeSel.value = "";
    }
    document.querySelectorAll(".seg-btn[data-outcome]").forEach((btn) => {
      btn.setAttribute(
        "aria-pressed",
        btn.getAttribute("data-outcome") === "all" ? "true" : "false"
      );
    });
    C.renderOverflowToggle?.(0);
  }

  function resetWorkspaceContext() {
    C.state.workspaceEpoch++;
    C.state.rulesMutationSeq++;
    C.state.metricDetail.chartSeq++;
    C.state.metricDetail.seriesSeq++;
    C.state.explore.querySeq++;
    C.state.outputSeqs.alloy++;
    C.state.outputSeqs.otel++;
    C.state.outputSeqs.am++;
    C.state.outputSeqs.tf++;
    C.state.outputSeqs.summary++;
    C.cancelMetricsSearchDebounce?.();
    C.cancelLabelsSearchDebounce?.();
    C.abortMetricsRequest?.();
    C.abortLabelsRequest?.();
    C.destroyMetricChart();
    C.destroyExploreChart();
    C.stopExploreAutoRefresh();
    C.state.ruleset = { schema_version: 1, rules: [] };
    C.state.rulesRevision = 0;
    C.state.rulesETag = "";
    C.state.rulesLoaded = false;
    C.state.editingRuleId = null;
    C.state.summary = null;
    C.state.selectedMetrics = Object.create(null);
    C.state.selectedLabelId = null;
    C.state.openLabelDetail = null;
    C.state.metricDetail.metricId = null;
    C.state.metricDetail.data = null;
    C.state.metricDetail.zoomed = false;
    C.state.metricDetail.seriesPage = 1;
    C.state.metricDetail.seriesItems = [];
    C.state.metricDetail.histogramItems = [];
    C.state.metricDetail.expandedLabels = Object.create(null);
    C.state.metricDetail.uncheckedLabels = new Set();
    C.state.explore.zoomed = false;
    C.state.explore.zoomBounds = null;
    C.state.explore.lastFormatted = null;
    C.clearExploreHistory();
    C.state.amDraftAggs = Object.create(null);
    C.state.lastExpressibilityKeys = Object.create(null);
    resetOverviewFilters();
    C.state.metrics.page = 1;
    C.state.metrics.total = 0;
    C.state.metrics.items = [];
    C.state.labels.page = 1;
    C.state.labels.total = 0;
    C.state.labels.items = [];
    C.state.scrapeTargets = [];
    C.renderScrapeTargetsTable();
    C.state.needsPostEditRefresh = false;
    const selectAll = C.byId("metrics-select-all");
    if (selectAll) {
      selectAll.checked = false;
    }
    const mReset = C.byId("btn-metric-reset-zoom");
    if (mReset) {
      mReset.disabled = true;
    }
    const eReset = C.byId("btn-explore-reset-zoom");
    if (eReset) {
      eReset.disabled = true;
    }
    if (C.state.activeTab === "metric") {
      C.activateTabView("overview", true);
    } else if (C.state.activeTab === "labels" && window.location.hash?.startsWith("#labels/")) {
      C.activateTabView("labels", true);
    }
    clearWorkspaceViews();
    C.updateExportLinks();
    C.renderRulesList();
  }

  Object.assign(C, {
    describeHistoryDiskError: describeHistoryDiskError,
    renderForwardingStatus: renderForwardingStatus,
    setSidebarHistoryBadge: setSidebarHistoryBadge,
    renderHistoryStatus: renderHistoryStatus,
    currentSnapshot: currentSnapshot,
    workspaceReadOnly: workspaceReadOnly,
    renderSnapshotState: renderSnapshotState,
    renderSnapshotHistoryStatus: renderSnapshotHistoryStatus,
    openSnapshotExportModal: openSnapshotExportModal,
    closeSnapshotExportModal: closeSnapshotExportModal,
    setSnapshotImportErrors: setSnapshotImportErrors,
    setSnapshotImportBusy: setSnapshotImportBusy,
    selectSnapshotImportRules: selectSnapshotImportRules,
    openSnapshotImportModal: openSnapshotImportModal,
    closeSnapshotImportModal: closeSnapshotImportModal,
    submitSnapshotImport: submitSnapshotImport,
    openResetModal: openResetModal,
    closeResetModal: closeResetModal,
    confirmResetWorkspace: confirmResetWorkspace,
    closeAllModals: closeAllModals,
    clearWorkspaceViews: clearWorkspaceViews,
    resetWorkspaceContext: resetWorkspaceContext
  });
})();
