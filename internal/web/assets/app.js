/* SPDX-License-Identifier: Apache-2.0 */
/* Application routing, polling loop, event wiring, and bootstrap entrypoint. */
(() => {
  "use strict";

  const C = window.Cardiscope;

  function validTab(name) {
    return (
      name === "overview" ||
      name === "metric" ||
      name === "explore" ||
      name === "labels" ||
      name === "rules" ||
      name === "output"
    );
  }

  // Explore and Output can change history entries without changing the active tab.
  let appliedViewHash = null;
  let editingExploreHash = false;

  function writeViewHash(hash, replace = false) {
    appliedViewHash = hash;
    if (window.location.hash !== hash) {
      if (replace) {
        window.history.replaceState(window.history.state, "", hash);
      } else {
        window.location.hash = hash;
      }
    }
  }

  function updateExploreHash(editing = false) {
    const hash = C.buildExploreHash();
    const replace = editing && editingExploreHash;
    // Keep the prior entry but replace successive edits to the same draft.
    editingExploreHash = editing && (replace || window.location.hash !== hash);
    writeViewHash(hash, replace);
  }

  function runExploreFromControls() {
    updateExploreHash();
    return C.runExploreQuery();
  }

  function updateOutputHash() {
    const subtab = C.state.outputSubTab;
    writeViewHash(subtab === "alloy" ? "#output" : `#output/${subtab}`);
  }

  function activateTabView(name, updateHash) {
    C.state.activeTab = name;
    const title =
      name === "metric"
        ? C.state.metricDetail.data?.metric?.name || "Metric detail"
        : name[0].toUpperCase() + name.slice(1);
    document.title = `${title} - cardiscope`;
    const navHighlight = name === "metric" ? "overview" : name;
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      const selected = btn.getAttribute("data-tab") === navHighlight;
      btn.setAttribute("aria-selected", selected ? "true" : "false");
      btn.tabIndex = selected ? 0 : -1;
    });
    ["overview", "metric", "explore", "labels", "rules", "output"].forEach((t) => {
      const sec = C.byId(`view-${t}`);
      if (sec) {
        sec.hidden = t !== name;
      }
    });
    editingExploreHash = false;
    if (updateHash && name === "explore") {
      updateExploreHash();
    } else if (updateHash && name === "output") {
      updateOutputHash();
    } else if (updateHash && name !== "metric") {
      window.location.hash = `#${name}`;
    }
  }

  function switchTab(name, updateHash, options) {
    let target = name;
    if (!validTab(target)) {
      target = "overview";
    }
    if (C.state.activeTab === "metric" && target !== "metric") {
      C.abortMetricDetailRequests();
      C.destroyMetricChart();
    }
    if (C.state.activeTab === "explore" && target !== "explore") {
      C.abortExploreRequest();
      C.destroyExploreChart();
      C.stopExploreAutoRefresh();
    }
    activateTabView(target, updateHash);
    if (target === "explore") {
      C.populateExploreExamples();
      if (C.state.explore.lastFormatted && !C.state.explore.chartHandle) {
        C.mountExploreChart(C.state.explore.lastFormatted);
      }
      C.syncExploreAutoRefresh();
    }
    if (target !== "metric" && !options?.skipRefresh) {
      refreshActiveTab();
    }
  }

  function navigateFromHash(options) {
    const raw = (window.location.hash || "").replace(/^#/, "");
    const metricMatch = raw.match(/^metric\/(\d+)$/);
    if (metricMatch) {
      C.openMetricDetail(Number(metricMatch[1]), false);
      return;
    }
    const labelMatch = raw.match(/^labels\/(\d+)$/);
    if (labelMatch) {
      if (C.state.activeTab !== "labels") {
        switchTab("labels", false, options);
      }
      C.openLabelDetail(Number(labelMatch[1]));
      return;
    }
    if (raw === "explore" || raw.startsWith("explore?")) {
      C.restoreExploreHash(raw.slice("explore?".length));
      appliedViewHash = window.location.hash;
      switchTab("explore", false, options);
      return;
    }
    if (raw === "output" || raw.startsWith("output/")) {
      C.activateOutputSubTab(raw.slice("output/".length));
      appliedViewHash = window.location.hash;
      switchTab("output", false, options);
      return;
    }
    const target = validTab(raw) && raw !== "metric" ? raw : "overview";
    switchTab(target, false, options);
  }

  async function refreshActiveTab(rulesAlreadyLoaded = false) {
    const reqEpoch = C.state.workspaceEpoch;
    try {
      if (C.state.activeTab === "overview") {
        await C.loadMetrics();
      } else if (C.state.activeTab === "labels") {
        await C.loadLabels();
      } else if (C.state.activeTab === "rules") {
        if (!rulesAlreadyLoaded) {
          await C.loadRules();
        }
      } else if (C.state.activeTab === "output") {
        await C.refreshOutputSubTab();
      } else if (C.state.activeTab === "explore") {
        C.populateExploreExamples();
      }
    } catch (err) {
      if (C.isAbortError?.(err)) {
        return;
      }
      if (C.isCurrentWorkspace(reqEpoch)) {
        C.setErrorBanner(`Refresh failed: ${err.message}`);
        C.setPollStatus("error");
      }
    }
  }

  let refreshInFlight = null;
  let refreshPending = false;

  function isRefreshInFlight() {
    return Boolean(refreshInFlight);
  }

  async function runRefreshAll() {
    do {
      refreshPending = false;
      try {
        const reqEpoch = C.state.workspaceEpoch;
        await Promise.all([C.loadSummary(), C.loadRules()]);
        if (!C.isCurrentWorkspace(reqEpoch)) {
          continue;
        }
        // The rules request may have rendered before the new prediction arrived.
        C.renderRulesList();
        await refreshActiveTab(true);
        if (!C.isCurrentWorkspace(reqEpoch)) {
          continue;
        }
        if (C.state.scrapeEnabled && C.isScrapeModalOpen()) {
          await C.loadScrapeTargets();
        }
        C.state.lastRefreshAt = new Date();
        C.setErrorBanner("");
        C.setPollStatus(C.state.paused ? "paused" : "live");
      } catch (err) {
        if (C.isAbortError?.(err)) {
          continue;
        }
        const at = C.state.lastRefreshAt
          ? ` Showing data from ${C.state.lastRefreshAt.toTimeString().slice(0, 8)}.`
          : "";
        C.setErrorBanner(`Could not refresh: ${err.message}.${at}`);
        C.setPollStatus("error");
      }
    } while (refreshPending);
  }

  function refreshAll() {
    if (refreshInFlight) {
      refreshPending = true;
      return refreshInFlight;
    }
    const run = runRefreshAll().finally(() => {
      if (refreshInFlight === run) {
        refreshInFlight = null;
      }
    });
    refreshInFlight = run;
    return run;
  }

  const tableKeys = new WeakMap();

  function beginTableUpdate(tbody, data, force = false) {
    const key = JSON.stringify([C.state.workspaceEpoch, data]);
    if (!force && tableKeys.get(tbody) === key) {
      return null;
    }
    const active = document.activeElement;
    const focusKey = active?.getAttribute?.("data-table-focus");
    const restore = focusKey && tbody.contains(active);
    tbody.replaceChildren();
    tableKeys.set(tbody, key);
    return (fallback) => {
      if (!restore) {
        return;
      }
      const controls = Array.from(tbody.querySelectorAll("[data-table-focus]"));
      const isFocusable = (el) =>
        Boolean(
          el &&
            el.isConnected !== false &&
            !el.disabled &&
            !el.hidden &&
            (typeof el.closest !== "function" || !el.closest("[hidden], [inert]"))
        );
      let control = controls.find(
        (el) => !el.disabled && el.getAttribute("data-table-focus") === focusKey
      );
      if (!control && fallback) {
        const candidate = typeof fallback === "function" ? fallback(focusKey, controls) : fallback;
        if (isFocusable(candidate)) {
          control = candidate;
        }
      }
      control?.focus({ preventScroll: true });
    };
  }

  function startPolling() {
    if (C.state.pollTimer) {
      window.clearInterval(C.state.pollTimer);
    }
    C.state.pollTimer = window.setInterval(() => {
      if (document.hidden || C.state.paused || refreshInFlight) {
        return;
      }
      refreshAll();
    }, C.POLL_INTERVAL_MS);

    document.addEventListener("visibilitychange", () => {
      if (!document.hidden && !C.state.paused) {
        refreshAll();
      }
    });
  }

  function createSearchDebouncer(loadFn) {
    let timer = null;
    return {
      schedule() {
        if (timer !== null) {
          window.clearTimeout(timer);
        }
        timer = window.setTimeout(() => {
          timer = null;
          loadFn();
        }, C.SEARCH_DEBOUNCE_MS);
      },
      cancel() {
        if (timer !== null) {
          window.clearTimeout(timer);
          timer = null;
        }
      }
    };
  }

  function safeLoadMetrics() {
    C.loadMetrics().catch((err) => {
      if (C.isAbortError?.(err)) {
        return;
      }
      C.setErrorBanner(`Failed to load metrics: ${err.message}`);
    });
  }

  function safeLoadLabels() {
    C.loadLabels().catch((err) => {
      if (C.isAbortError?.(err)) {
        return;
      }
      C.setErrorBanner(`Failed to load labels: ${err.message}`);
    });
  }

  const metricsSearchDebouncer = createSearchDebouncer(safeLoadMetrics);
  const labelsSearchDebouncer = createSearchDebouncer(safeLoadLabels);

  let activeModal = null;

  function openModal(name, event, initialFocusId) {
    const backdrop = C.byId(`${name}-modal-backdrop`);
    if (!backdrop || activeModal) {
      return;
    }
    activeModal = { name, backdrop, opener: event?.currentTarget || document.activeElement };
    backdrop.hidden = false;
    const shell = C.byId("app-shell");
    if (shell) {
      shell.inert = true;
    }
    C.byId(initialFocusId)?.focus?.();
  }

  function availableForFocus(el) {
    return (
      !el.matches(":disabled") && !el.closest("[hidden], [inert]") && el.getClientRects().length > 0
    );
  }

  function closeModal(name) {
    if (activeModal?.name !== name) {
      return;
    }
    const { backdrop, opener } = activeModal;
    activeModal = null;
    backdrop.hidden = true;
    const shell = C.byId("app-shell");
    if (shell) {
      shell.inert = false;
    }
    if (opener?.isConnected && availableForFocus(opener)) {
      opener.focus({ preventScroll: true });
    } else {
      const tab = C.state.activeTab === "metric" ? "overview" : C.state.activeTab;
      C.byId(`tab-${tab}`)?.focus?.({ preventScroll: true });
    }
  }

  function trapModalTab(ev) {
    const { backdrop } = activeModal;
    const focusables = Array.from(
      backdrop.querySelectorAll("button, input, select, textarea, a[href], [tabindex]")
    ).filter((el) => el.tabIndex >= 0 && availableForFocus(el));
    const first = focusables[0];
    const last = focusables[focusables.length - 1];
    const focused = document.activeElement;
    if (!focusables.includes(focused) || focused === (ev.shiftKey ? first : last)) {
      ev.preventDefault();
      (ev.shiftKey ? last : first)?.focus();
    }
  }

  function bindTabKeys(selector, previousKey, nextKey, activate) {
    const tabs = Array.from(document.querySelectorAll(selector));
    tabs.forEach((tab, index) => {
      tab.addEventListener("click", () => activate(tab));
      tab.addEventListener("keydown", (ev) => {
        if (ev.altKey || ev.ctrlKey || ev.metaKey || ev.shiftKey) {
          return;
        }
        let next;
        if (ev.key === previousKey) {
          next = (index + tabs.length - 1) % tabs.length;
        } else if (ev.key === nextKey) {
          next = (index + 1) % tabs.length;
        } else if (ev.key === "Home") {
          next = 0;
        } else if (ev.key === "End") {
          next = tabs.length - 1;
        } else {
          return;
        }
        ev.preventDefault();
        if (tabs[next].getAttribute("aria-selected") !== "true") {
          activate(tabs[next]);
        }
        tabs[next].focus();
      });
    });
  }

  function bindEvents() {
    C.byId("skip-to-main")?.addEventListener("click", (ev) => {
      // Keep the active view's hash; only move focus.
      ev.preventDefault();
      C.byId("main-content")?.focus?.();
    });
    bindTabKeys(".tab-btn", "ArrowUp", "ArrowDown", (btn) => {
      switchTab(btn.getAttribute("data-tab"), true);
    });

    window.addEventListener("hashchange", () => {
      // App-owned writes update the view before hashchange.
      const active = C.state.activeTab;
      const hash = window.location.hash;
      const extendedView = active === "explore" || active === "output";
      if (
        (extendedView && hash === appliedViewHash) ||
        (!extendedView && active !== "metric" && hash === `#${active}`) ||
        (active === "labels" &&
          C.state.selectedLabelId !== null &&
          hash === `#labels/${C.state.selectedLabelId}`)
      ) {
        return;
      }
      navigateFromHash();
    });

    C.byId("btn-poll-toggle").addEventListener("click", () => {
      C.state.paused = !C.state.paused;
      const pollBtn = C.byId("btn-poll-toggle");
      pollBtn.textContent = C.state.paused ? "Resume" : "Pause";
      pollBtn.setAttribute(
        "aria-label",
        C.state.paused ? "Resume auto-refresh" : "Pause auto-refresh"
      );
      C.setPollStatus(C.state.paused ? "paused" : "live");
      if (!C.state.paused) {
        refreshAll();
      }
    });

    C.byId("btn-refresh").addEventListener("click", () => {
      refreshAll();
    });
    C.byId("btn-retry-refresh").addEventListener("click", () => {
      refreshAll();
    });

    C.byId("btn-reset-workspace").addEventListener("click", C.openResetModal);

    /* Snapshot dialogues (#18) */
    C.byId("btn-open-snapshot-export").addEventListener("click", C.openSnapshotExportModal);
    C.byId("btn-cancel-snapshot-export").addEventListener("click", C.closeSnapshotExportModal);
    // The link downloads the file; the dialog has done its job.
    C.byId("btn-snapshot-download").addEventListener("click", C.closeSnapshotExportModal);
    C.byId("snapshot-export-modal-backdrop").addEventListener("click", (ev) => {
      if (ev.target === C.byId("snapshot-export-modal-backdrop")) {
        C.closeSnapshotExportModal();
      }
    });
    C.byId("btn-open-snapshot-import").addEventListener("click", C.openSnapshotImportModal);
    C.byId("btn-close-snapshot-import").addEventListener("click", C.closeSnapshotImportModal);
    C.byId("btn-cancel-snapshot-import").addEventListener("click", C.closeSnapshotImportModal);
    C.byId("snapshot-import-modal-backdrop").addEventListener("click", (ev) => {
      if (ev.target === C.byId("snapshot-import-modal-backdrop")) {
        C.closeSnapshotImportModal();
      }
    });
    C.byId("snapshot-import-form").addEventListener("submit", C.submitSnapshotImport);
    C.byId("btn-cancel-reset").addEventListener("click", C.closeResetModal);
    C.byId("btn-confirm-reset").addEventListener("click", C.confirmResetWorkspace);
    C.byId("reset-modal-backdrop").addEventListener("click", (ev) => {
      if (ev.target === C.byId("reset-modal-backdrop")) {
        C.closeResetModal();
      }
    });

    C.byId("btn-logout").addEventListener("click", async () => {
      try {
        await C.apiFetch("/api/v1/auth/logout", { method: "POST" });
      } catch (_err) {
        // Reload regardless
      }
      window.location.reload();
    });

    const fwdToggle = C.byId("btn-forwarding-toggle");
    if (fwdToggle) {
      fwdToggle.addEventListener("click", async () => {
        if (!C.state.forwardingConfigured) {
          return;
        }
        const reqEpoch = C.state.workspaceEpoch;
        const nextActive = !C.state.forwardingActive;
        fwdToggle.disabled = true;
        try {
          await C.apiFetch("/api/v1/workspace", {
            method: "PATCH",
            json: { enforce_forwarding: nextActive }
          });
          if (!C.isCurrentWorkspace(reqEpoch)) {
            return;
          }
          C.showToast(nextActive ? "Forwarding enabled" : "Forwarding disabled");
          await C.loadSummary();
        } catch (err) {
          if (C.isCurrentWorkspace(reqEpoch)) {
            C.setErrorBanner(`Failed to update forwarding: ${err.message}`);
          }
        } finally {
          fwdToggle.disabled = false;
        }
      });
    }

    C.byId("included-dpm-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const reqEpoch = C.state.workspaceEpoch;
      const val = Number(C.byId("included-dpm-input").value);
      try {
        await C.apiFetch("/api/v1/workspace", {
          method: "PATCH",
          json: { included_dpm: val }
        });
        if (!C.isCurrentWorkspace(reqEpoch)) {
          return;
        }
        C.showToast(`Updated included DPM to ${val}`);
        await refreshAll();
      } catch (err) {
        if (C.isCurrentWorkspace(reqEpoch)) {
          C.showToast(`Update failed: ${err.message}`);
        }
      }
    });

    /* Overview controls */
    C.byId("btn-overview-copy-alloy").addEventListener("click", C.quickCopyAlloyRules);
    C.byId("btn-labels-copy-alloy").addEventListener("click", C.quickCopyAlloyRules);
    C.byId("btn-rules-copy-alloy").addEventListener("click", C.quickCopyAlloyRules);
    C.byId("btn-copy-empty-alloy").addEventListener("click", () => {
      C.copyElementText("empty-alloy-snippet", "Alloy snippet");
    });
    C.byId("btn-empty-paste").addEventListener("click", C.openExpositionModal);

    document.querySelectorAll(".seg-btn[data-outcome]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const nextOut = btn.getAttribute("data-outcome") || "all";
        C.state.metrics.outcome = nextOut;
        C.state.metrics.page = 1;
        document.querySelectorAll(".seg-btn[data-outcome]").forEach((b) => {
          b.setAttribute(
            "aria-pressed",
            b.getAttribute("data-outcome") === nextOut ? "true" : "false"
          );
        });
        safeLoadMetrics();
      });
    });

    C.byId("metrics-search").addEventListener("input", (ev) => {
      C.state.metrics.q = ev.target.value;
      C.state.metrics.page = 1;
      metricsSearchDebouncer.schedule();
    });
    C.byId("metrics-type").addEventListener("change", (ev) => {
      C.state.metrics.type = ev.target.value;
      C.state.metrics.page = 1;
      safeLoadMetrics();
    });
    C.byId("metrics-sort").addEventListener("change", (ev) => {
      C.state.metrics.sort = ev.target.value;
      C.state.metrics.page = 1;
      safeLoadMetrics();
    });
    C.byId("btn-metrics-overflow-only").addEventListener("click", () => {
      C.setOverflowFilter(C.state.metrics.overflow !== "only");
      safeLoadMetrics();
    });
    C.byId("metrics-prev").addEventListener("click", () => {
      if (C.state.metrics.page > 1) {
        C.state.metrics.page--;
        safeLoadMetrics();
      }
    });
    C.byId("metrics-next").addEventListener("click", () => {
      C.state.metrics.page++;
      safeLoadMetrics();
    });

    C.byId("metrics-select-all").addEventListener("change", (ev) => {
      const checked = Boolean(ev.target.checked);
      C.state.metrics.items.forEach((m) => {
        if (checked) {
          C.state.selectedMetrics[m.name] = true;
        } else {
          delete C.state.selectedMetrics[m.name];
        }
      });
      C.renderMetricsTable({ total: C.state.metrics.total, items: C.state.metrics.items }, true);
    });

    C.byId("btn-bulk-drop").addEventListener("click", () => {
      const names = Object.keys(C.state.selectedMetrics).filter((k) =>
        Boolean(C.state.selectedMetrics[k])
      );
      C.actionBulkDropMetrics(names);
    });
    C.byId("btn-bulk-keep-only").addEventListener("click", () => {
      const names = Object.keys(C.state.selectedMetrics).filter((k) =>
        Boolean(C.state.selectedMetrics[k])
      );
      C.actionBulkKeepOnlyMetrics(names);
    });
    C.byId("btn-bulk-clear").addEventListener("click", () => {
      C.state.selectedMetrics = Object.create(null);
      C.byId("metrics-select-all").checked = false;
      C.renderMetricsTable({
        total: C.state.metrics.total,
        page: C.state.metrics.page,
        limit: C.state.metrics.limit,
        items: C.state.metrics.items
      });
    });

    /* Metric Detail controls */
    C.byId("btn-metric-back").addEventListener("click", (ev) => {
      ev.preventDefault();
      switchTab("overview", true);
    });
    C.byId("btn-metric-explore").addEventListener("click", () => {
      if (!C.state.metricDetail.data) {
        return;
      }
      const q =
        C.byId("metric-chart-query").textContent ||
        C.formatMetricSelector(C.state.metricDetail.data.metric.name);
      C.byId("explore-query-input").value = q;
      C.state.explore.ruleMode = C.state.metricDetail.ruleMode;
      C.updateExploreModeButtons();
      switchTab("explore", true);
      C.runExploreQuery();
    });
    C.byId("btn-metric-toggle-drop").addEventListener("click", () => {
      if (!C.state.metricDetail.data) {
        return;
      }
      const m = C.state.metricDetail.data.metric;
      if (m.rule_outcome === "dropped") {
        C.actionKeepMetric(m.name);
      } else {
        C.actionDropMetric(m.name);
      }
    });
    C.byId("btn-metric-drop-top-label").addEventListener("click", () => {
      if (!C.state.metricDetail.data) {
        return;
      }
      const lbl = C.byId("btn-metric-drop-top-label").getAttribute("data-top-label");
      if (lbl) {
        C.actionDropMetricLabel(C.state.metricDetail.data.metric.name, lbl);
      }
    });
    document.querySelectorAll(".metric-mode-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        if (!C.state.metricDetail.data) {
          return;
        }
        const nextMode = btn.getAttribute("data-rule-mode") || "before";
        if (nextMode === C.state.metricDetail.ruleMode) {
          return;
        }
        C.state.metricDetail.ruleMode = nextMode;
        C.state.metricDetail.seriesPage = 1;
        C.updateMetricModeButtons();
        C.loadMetricDetailChart();
        C.loadMetricDetailSeries();
      });
    });
    document.querySelectorAll(".metric-range-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        if (!C.state.metricDetail.data) {
          return;
        }
        C.state.metricDetail.rangeSec = Number(btn.getAttribute("data-range") || 3600);
        C.updateMetricRangeButtons();
        C.loadMetricDetailChart();
      });
    });
    C.byId("btn-metric-reset-zoom").addEventListener("click", () => {
      if (C.state.metricDetail.chartHandle) {
        C.state.metricDetail.chartHandle.resetZoom();
      }
      C.state.metricDetail.zoomed = false;
      C.byId("btn-metric-reset-zoom").disabled = true;
    });
    C.byId("metric-histogram-series").addEventListener("change", (ev) => {
      const idx = Number(ev.target.value || 0);
      const it = C.state.metricDetail.histogramItems[idx];
      if (it?.latest_histogram) {
        C.renderHistogramBucketsTable(
          "metric-histogram-meta",
          "metric-histogram-tbody",
          it.latest_histogram,
          Boolean(it.buckets_truncated),
          C.formatLabelMap(it.labels, true)
        );
      }
    });
    C.byId("btn-keep-selected-labels").addEventListener("click", C.actionKeepOnlySelectedLabels);
    C.byId("btn-metric-labels-dryrun").addEventListener("click", C.actionDryRunMetricLabels);
    C.byId("metric-series-filter-form").addEventListener("submit", (ev) => {
      ev.preventDefault();
      if (!C.state.metricDetail.data) {
        return;
      }
      C.state.metricDetail.seriesMatcher = C.byId("metric-series-matcher").value || "";
      C.state.metricDetail.seriesPage = 1;
      C.loadMetricDetailSeries();
    });
    C.byId("metric-series-prev").addEventListener("click", () => {
      if (!C.state.metricDetail.data) {
        return;
      }
      if (C.state.metricDetail.seriesPage > 1) {
        C.state.metricDetail.seriesPage--;
        C.loadMetricDetailSeries();
      }
    });
    C.byId("metric-series-next").addEventListener("click", () => {
      if (!C.state.metricDetail.data) {
        return;
      }
      C.state.metricDetail.seriesPage++;
      C.loadMetricDetailSeries();
    });

    /* Explore controls */
    C.byId("btn-explore-run").addEventListener("click", runExploreFromControls);
    const runIfQuery = () => {
      updateExploreHash();
      if (C.byId("explore-query-input").value.trim()) {
        C.runExploreQuery();
      }
    };
    for (const id of ["explore-range", "explore-step"]) {
      C.byId(id).addEventListener("change", runIfQuery);
    }
    C.byId("btn-explore-clear-history").addEventListener("click", C.clearExploreHistory);
    C.byId("explore-history").addEventListener("change", (ev) => {
      if (ev.target.value) {
        C.byId("explore-query-input").value = ev.target.value;
        updateExploreHash();
      }
    });
    C.byId("explore-query-input").addEventListener("input", () => {
      // Allow the same query to be recalled again after editing.
      C.byId("explore-history").value = "";
      updateExploreHash(true);
    });
    C.byId("explore-query-input").addEventListener("keydown", (ev) => {
      if ((ev.ctrlKey || ev.metaKey) && ev.key === "Enter") {
        ev.preventDefault();
        runExploreFromControls();
      }
    });
    C.byId("explore-examples").addEventListener("change", (ev) => {
      if (ev.target.value) {
        C.byId("explore-query-input").value = ev.target.value;
        runExploreFromControls();
      }
    });
    document.querySelectorAll(".explore-mode-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        C.state.explore.ruleMode = btn.getAttribute("data-rule-mode") || "before";
        C.updateExploreModeButtons();
        runIfQuery();
      });
    });
    C.byId("explore-autorefresh").addEventListener("change", (ev) => {
      C.state.explore.autoRefresh = Boolean(ev.target.checked);
      C.syncExploreAutoRefresh();
    });
    C.byId("btn-explore-reset-zoom").addEventListener("click", () => {
      if (C.state.explore.chartHandle) {
        C.state.explore.chartHandle.resetZoom();
      }
      C.state.explore.zoomed = false;
      C.state.explore.zoomBounds = null;
      C.byId("btn-explore-reset-zoom").disabled = true;
      C.byId("explore-result-meta").textContent = "Reset to full range · drag to zoom";
    });

    /* Labels filters & split-pane actions */
    C.byId("labels-search").addEventListener("input", (ev) => {
      C.state.labels.q = ev.target.value;
      C.state.labels.page = 1;
      labelsSearchDebouncer.schedule();
    });
    C.byId("labels-sort").addEventListener("change", (ev) => {
      C.state.labels.sort = ev.target.value;
      C.state.labels.page = 1;
      safeLoadLabels();
    });
    C.byId("labels-prev").addEventListener("click", () => {
      if (C.state.labels.page > 1) {
        C.state.labels.page--;
        safeLoadLabels();
      }
    });
    C.byId("labels-next").addEventListener("click", () => {
      C.state.labels.page++;
      safeLoadLabels();
    });
    C.byId("btn-label-drop-everywhere").addEventListener("click", () => {
      if (C.state.openLabelDetail?.label) {
        C.actionDropLabelGlobally(C.state.openLabelDetail.label.name);
      }
    });

    /* Scrape URL modal */
    C.byId("btn-open-scrape-modal").addEventListener("click", C.openScrapeModal);
    C.byId("btn-close-scrape-modal").addEventListener("click", C.closeScrapeModal);
    C.byId("scrape-modal-backdrop").addEventListener("click", (ev) => {
      if (ev.target === C.byId("scrape-modal-backdrop")) {
        C.closeScrapeModal();
      }
    });
    C.byId("scrape-once-form").addEventListener("submit", C.submitScrapeOnce);
    C.byId("scrape-target-form").addEventListener("submit", C.submitAddScrapeTarget);

    /* Paste Metrics modal */
    C.byId("btn-open-exposition-modal").addEventListener("click", C.openExpositionModal);
    C.byId("btn-close-exposition-modal").addEventListener("click", C.closeExpositionModal);
    C.byId("btn-cancel-exposition").addEventListener("click", C.closeExpositionModal);
    C.byId("btn-dismiss-paste-warning")?.addEventListener("click", () => {
      C.setExpositionWarning("");
    });
    C.byId("exposition-modal-backdrop").addEventListener("click", (ev) => {
      if (ev.target === C.byId("exposition-modal-backdrop")) {
        C.closeExpositionModal();
      }
    });
    C.byId("exposition-form").addEventListener("submit", C.submitExpositionPayload);

    /* Rules workbench */
    C.byId("rules-search").addEventListener("input", C.renderRulesList);
    C.bindRuleNameSuggestions();
    C.byId("rule-kind").addEventListener("change", C.updateRuleFormFields);
    C.updateRuleFormFields();

    C.byId("btn-toggle-add-rule").addEventListener("click", () => {
      C.cancelEditRule();
      C.byId("import-rules-panel").hidden = true;
      C.byId("rule-kind").focus();
    });
    C.byId("btn-cancel-add-rule").addEventListener("click", C.cancelEditRule);

    C.byId("btn-validate-rule").addEventListener("click", () => {
      if (!C.state.rulesLoaded) {
        C.showToast("Rules are still loading");
        return;
      }
      const candidate = C.cloneRules();
      const draft = C.buildRuleFromForm();
      if (C.state.editingRuleId) {
        const idx = C.findRuleIndex(candidate.rules, C.state.editingRuleId, -1);
        if (idx >= 0) {
          candidate.rules[idx] = C.mergeEditedRule(candidate.rules[idx], draft);
        }
      } else {
        candidate.rules.push(draft);
      }
      C.dryRunValidate(candidate, "rule-dryrun-summary", "rule-form-errors");
    });

    C.byId("add-rule-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      C.byId("rule-dryrun-summary").textContent = "";
      const newRule = C.buildRuleFromForm();
      const errorsId = "rule-form-errors";
      const editId = C.state.editingRuleId;
      const ok = await C.enqueueRuleEdit((next) => {
        if (editId) {
          const idx = C.findRuleIndex(next.rules, editId, -1);
          if (idx >= 0) {
            next.rules[idx] = C.mergeEditedRule(next.rules[idx], newRule);
            return { ruleset: next, toast: "Rule updated", errorsId };
          }
        }
        next.rules.push(newRule);
        return { ruleset: next, toast: "Rule added", errorsId };
      });
      if (ok) {
        C.cancelEditRule();
      }
    });

    C.byId("btn-toggle-import-rules").addEventListener("click", () => {
      const panel = C.byId("import-rules-panel");
      panel.hidden = !panel.hidden;
    });
    C.byId("btn-cancel-import").addEventListener("click", () => {
      C.byId("import-rules-panel").hidden = true;
      C.byId("import-dryrun-summary").textContent = "";
      C.renderValidationErrors([], "rule-import-errors");
    });

    C.byId("import-rules-file").addEventListener("change", (ev) => {
      const file = ev.target.files?.[0];
      if (!file) {
        return;
      }
      const reader = new window.FileReader();
      reader.onload = () => {
        C.byId("import-rules-text").value = String(reader.result || "");
      };
      reader.readAsText(file);
    });

    const importErrorsId = "rule-import-errors";
    function parseRuleImport() {
      C.byId("import-dryrun-summary").textContent = "";
      try {
        const parsed = JSON.parse(C.byId("import-rules-text").value);
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          return parsed;
        }
        C.renderValidationErrors([{ message: "Expected a ruleset JSON object" }], importErrorsId);
      } catch (_err) {
        C.renderValidationErrors([{ message: "Invalid JSON syntax" }], importErrorsId);
      }
      return null;
    }

    C.byId("btn-validate-import").addEventListener("click", () => {
      const parsed = parseRuleImport();
      if (parsed) {
        C.dryRunValidate(parsed, "import-dryrun-summary", importErrorsId);
      }
    });

    C.byId("btn-apply-import").addEventListener("click", async () => {
      const parsed = parseRuleImport();
      if (!parsed) {
        return;
      }
      const ok = await C.enqueueRuleEdit(() => ({
        ruleset: parsed,
        toast: "Imported rules applied",
        errorsId: importErrorsId
      }));
      if (ok) {
        C.byId("import-rules-panel").hidden = true;
      }
    });

    const clearRules = C.byId("btn-clear-rules");
    const clearBackdrop = C.byId("clear-rules-modal-backdrop");
    let clearRevision;
    let clearEpoch;
    clearRules.addEventListener("click", (ev) => {
      if (!clearRules.disabled && !activeModal) {
        clearRevision = C.state.rulesRevision;
        clearEpoch = C.state.workspaceEpoch;
        openModal("clear-rules", ev, "btn-cancel-clear-rules");
      }
    });
    C.byId("btn-cancel-clear-rules").addEventListener("click", () => closeModal("clear-rules"));
    clearBackdrop.addEventListener("click", (ev) => {
      if (ev.target === clearBackdrop) {
        closeModal("clear-rules");
      }
    });
    C.byId("btn-confirm-clear-rules").addEventListener("click", () => {
      if (activeModal?.name !== "clear-rules") {
        return;
      }
      const revision = clearRevision;
      const epoch = clearEpoch;
      closeModal("clear-rules");
      C.enqueueRuleEdit((next) => {
        if (!C.isCurrentWorkspace(epoch) || C.state.rulesRevision !== revision) {
          C.showToast("Rules changed; review them before clearing");
          return null;
        }
        next.rules = [];
        return { ruleset: next, toast: "All rules cleared" };
      });
    });
    C.byId("btn-undo-delete-rule").addEventListener("click", C.undoDeleteRule);

    /* Output sub-tabs */
    bindTabKeys(".subtab-btn", "ArrowLeft", "ArrowRight", (btn) => {
      C.activateOutputSubTab(btn.getAttribute("data-output-tab"));
      updateOutputHash();
      C.refreshOutputSubTab();
    });
    C.byId("alloy-options-form").addEventListener("submit", (ev) => {
      ev.preventDefault();
      C.loadAlloyOutput();
    });
    C.byId("alloy-fleet-pipeline").addEventListener("change", C.loadAlloyOutput);
    C.byId("btn-copy-alloy").addEventListener("click", () => {
      C.copyElementText("alloy-output", "Alloy configuration");
    });
    C.byId("otel-options-form").addEventListener("submit", (ev) => {
      ev.preventDefault();
      C.state.otelOptions.processorName = (C.byId("otel-processor-name").value || "").trim();
      C.loadOTelOutput();
    });
    C.byId("btn-copy-otel").addEventListener("click", () => {
      C.copyElementText("otel-output", "OpenTelemetry Collector YAML");
    });
    C.byId("btn-refresh-am").addEventListener("click", C.loadAdaptiveMetricsOutput);
    C.byId("btn-copy-am").addEventListener("click", () => {
      C.copyElementText("am-output", "Adaptive Metrics JSON");
    });
    C.byId("tf-options-form").addEventListener("submit", (ev) => {
      ev.preventDefault();
      C.state.tfOptions.segment = (C.byId("tf-segment").value || "").trim();
      C.state.tfOptions.includeProvider = Boolean(C.byId("tf-include-provider").checked);
      C.loadTerraformOutput();
    });
    C.byId("tf-include-provider").addEventListener("change", () => {
      C.state.tfOptions.includeProvider = Boolean(C.byId("tf-include-provider").checked);
      C.loadTerraformOutput();
    });
    C.byId("btn-copy-tf").addEventListener("click", () => {
      C.copyElementText("tf-output", "Terraform HCL");
    });
    C.byId("btn-refresh-summary").addEventListener("click", C.loadSummaryOutput);
    C.byId("btn-copy-summary").addEventListener("click", () => {
      C.copyElementText("summary-output", "Markdown summary");
    });

    /* Global keyboard shortcuts: Esc closes dialogs, / focuses search, Tab traps inside modal */
    document.addEventListener("keydown", (ev) => {
      if (ev.key === "Escape") {
        closeModal("clear-rules");
        C.closeAllModals();
        return;
      }
      if (activeModal) {
        if (ev.key === "Tab") {
          trapModalTab(ev);
        }
        return;
      }
      if (ev.key === "/" && !ev.ctrlKey && !ev.metaKey && !ev.altKey) {
        const active = document.activeElement;
        const tag = active ? String(active.tagName || "").toUpperCase() : "";
        if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") {
          return;
        }
        if (C.state.activeTab === "overview") {
          ev.preventDefault();
          C.byId("metrics-search").focus();
        } else if (C.state.activeTab === "labels") {
          ev.preventDefault();
          C.byId("labels-search").focus();
        } else if (C.state.activeTab === "rules") {
          ev.preventDefault();
          C.byId("rules-search").focus();
        }
      }
    });
  }

  function updateEmptyAlloySnippetOrigin() {
    const el = C.byId("empty-alloy-snippet");
    if (!el) {
      return;
    }
    const origin = window.location?.origin;
    if (!origin || !/^https?:\/\//i.test(origin)) {
      return;
    }
    el.textContent =
      'prometheus.remote_write "cardiscope" {\n' +
      "  endpoint {\n" +
      `    url              = "${origin}/api/v1/write"\n` +
      '    protobuf_message = "io.prometheus.write.v2.Request"\n' +
      (C.state.authEnabled ? '    bearer_token     = "<auth token>"\n' : "") +
      "  }\n" +
      "}";
  }

  async function bootstrap() {
    C.initTheme();
    if (document.body && document.body.getAttribute("data-page") === "login") {
      C.initLoginPage();
      return;
    }

    bindEvents();
    try {
      const me = await C.apiFetch("/api/v1/auth/me");
      C.state.authEnabled = Boolean(me.auth_enabled);
      C.state.scrapeEnabled = Boolean(me.scrape_enabled);

      C.byId("btn-logout").hidden = !C.state.authEnabled;
      C.byId("btn-open-scrape-modal").hidden = !C.state.scrapeEnabled;
    } catch (err) {
      if (err.status === 401) {
        window.location.reload();
        return;
      }
      C.setErrorBanner(`Failed to initialise: ${err.message}`);
      C.setPollStatus("error");
    }

    updateEmptyAlloySnippetOrigin();
    C.updateExportLinks();
    navigateFromHash({ skipRefresh: true });
    await refreshAll();
    startPolling();
  }

  Object.assign(C, {
    validTab: validTab,
    activateTabView: activateTabView,
    switchTab: switchTab,
    navigateFromHash: navigateFromHash,
    refreshActiveTab: refreshActiveTab,
    refreshAll: refreshAll,
    isRefreshInFlight: isRefreshInFlight,
    cancelMetricsSearchDebounce: () => metricsSearchDebouncer.cancel(),
    cancelLabelsSearchDebounce: () => labelsSearchDebouncer.cancel(),
    beginTableUpdate: beginTableUpdate,
    openModal: openModal,
    closeModal: closeModal,
    startPolling: startPolling,
    bindEvents: bindEvents,
    updateEmptyAlloySnippetOrigin: updateEmptyAlloySnippetOrigin,
    bootstrap: bootstrap
  });

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", bootstrap);
  } else {
    bootstrap();
  }
})();
