/* SPDX-License-Identifier: Apache-2.0 */
/* Paste metrics exposition modal and active /metrics URL scraper modal. */
(() => {
  "use strict";

  const C = window.Cardiscope;

  /* Paste Metrics Modal */
  let expositionOpenID = 0;

  function setExpositionFeedback(msg, isError) {
    const box = C.byId("exposition-feedback");
    if (!box) {
      return;
    }
    if (!msg) {
      box.hidden = true;
      box.textContent = "";
      box.className = "banner banner-info";
      return;
    }
    box.className = isError ? "banner banner-fail" : "banner banner-info";
    box.textContent = msg;
    box.hidden = false;
  }

  function setExpositionWarning(msg) {
    const banner = C.byId("banner-paste-warning");
    const text = C.byId("banner-paste-warning-text");
    if (!banner || !text) {
      return;
    }
    if (!msg) {
      banner.hidden = true;
      text.textContent = "";
      return;
    }
    text.textContent = msg;
    banner.hidden = false;
  }

  function openExpositionModal(ev) {
    expositionOpenID++;
    setExpositionFeedback("", false);
    C.openModal("exposition", ev, "exposition-text");
  }

  function closeExpositionModal() {
    C.closeModal("exposition");
  }

  async function submitExpositionPayload(ev) {
    ev.preventDefault();
    const reqEpoch = C.state.workspaceEpoch;
    const openID = expositionOpenID;
    const isCurrentDialog = () => C.isCurrentWorkspace(reqEpoch) && openID === expositionOpenID;
    const ct = C.byId("exposition-content-type").value || "text/plain";
    const text = C.byId("exposition-text");
    const body = text.value;
    if (!body?.trim()) {
      setExpositionFeedback("Paste Prometheus or OpenMetrics exposition lines first.", true);
      return;
    }
    const submitBtn = C.byId("btn-submit-exposition");
    setExpositionFeedback("", false);
    submitBtn.disabled = true;
    try {
      const resp = await C.apiFetch("/api/v1/ingest/exposition", {
        method: "POST",
        headers: { "Content-Type": ct },
        body: body
      });
      if (!C.isCurrentWorkspace(reqEpoch)) {
        return;
      }
      const droppedCount = Number(resp.history_samples_dropped_out_of_window || 0);
      const dropped = droppedCount > 0;
      const warningMsg = dropped
        ? `Ingested ${C.formatInt(resp.series_ingested)} series across ${C.formatInt(resp.metrics_updated)} metric(s). ${C.formatInt(droppedCount)} out-of-window sample(s) dropped from history.`
        : "";
      setExpositionWarning(warningMsg);
      if (isCurrentDialog() && text.value === body) {
        text.value = "";
      }
      C.showToast(`Metrics ingested (${C.formatInt(resp.series_ingested)} series)`);
      await C.refreshAll();
      if (isCurrentDialog() && !text.value) {
        // Refresh first so modal focus return can avoid a now-hidden empty-state opener.
        closeExpositionModal();
      }
    } catch (err) {
      if (isCurrentDialog()) {
        setExpositionFeedback(`Ingest failed: ${err.message}`, true);
      }
    } finally {
      submitBtn.disabled = false;
    }
  }

  /* Active /metrics URL scraper modal */
  function setScrapeFeedback(elementId, msg, isError) {
    const box = C.byId(elementId);
    if (!box) {
      return;
    }
    if (!msg) {
      box.hidden = true;
      box.textContent = "";
      return;
    }
    box.className = isError ? "banner banner-fail" : "banner banner-info";
    box.textContent = msg;
    box.hidden = false;
  }

  function isScrapeModalOpen() {
    const bd = C.byId("scrape-modal-backdrop");
    return Boolean(bd && !bd.hidden);
  }

  function openScrapeModal(ev) {
    if (!C.state.scrapeEnabled) {
      return;
    }
    setScrapeFeedback("scrape-once-feedback", "", false);
    setScrapeFeedback("scrape-target-feedback", "", false);
    C.openModal("scrape", ev, "scrape-once-url");
    loadScrapeTargets();
  }

  function closeScrapeModal() {
    C.closeModal("scrape");
  }

  function buildScrapeStatusCell(target) {
    const td = C.el("td");
    const st = String(target.last_status || "pending");
    const badge = C.el("span", "status-badge");
    const sym = C.el("span");
    sym.setAttribute("aria-hidden", "true");
    if (st === "ok") {
      badge.className = "status-badge status-ok";
      sym.textContent = "\u25A0";
      badge.append(sym, " OK");
    } else if (st === "error") {
      badge.className = "status-badge status-fail";
      sym.textContent = "\u25CF";
      badge.append(sym, " FAIL");
    } else {
      badge.className = "status-badge status-warn";
      sym.textContent = "\u25C6";
      badge.append(sym, " PENDING");
    }
    td.append(badge);
    if (st === "error" && target.last_error_code) {
      td.append(C.el("span", "scrape-err-code", target.last_error_code));
    }
    return td;
  }

  function renderScrapeTargetsTable() {
    const tbody = C.byId("scrape-targets-tbody");
    if (!tbody) {
      return;
    }
    const targets = Array.isArray(C.state.scrapeTargets) ? C.state.scrapeTargets : [];
    const restore = C.beginTableUpdate(tbody, targets);
    if (!restore) {
      return;
    }
    if (targets.length === 0) {
      const emptyTr = C.el("tr");
      const emptyTd = C.el("td", "meta", "No active interval scrape targets.");
      emptyTd.setAttribute("colspan", "5");
      emptyTr.append(emptyTd);
      tbody.append(emptyTr);
      return;
    }
    const rows = targets.map((t) => {
      const tr = C.el("tr");
      tr.append(C.el("td", "mono scrape-url-cell", t.url || ""));
      tr.append(C.el("td", "col-num mono", `${String(t.interval_seconds || 15)}s`));
      tr.append(buildScrapeStatusCell(t));
      tr.append(C.el("td", "col-num mono", C.formatInt(t.last_series_ingested || 0)));

      const actTd = C.el("td", "col-num");
      const stopBtn = C.el("button", "btn btn-sm btn-danger", "Stop");
      stopBtn.type = "button";
      stopBtn.setAttribute("aria-label", `Stop scraping ${t.url}`);
      stopBtn.setAttribute("data-table-focus", `stop:${t.id}`);
      stopBtn.addEventListener("click", () => {
        deleteScrapeTarget(t.id, stopBtn);
      });
      actTd.append(stopBtn);
      tr.append(actTd);
      return tr;
    });
    tbody.append(...rows);
    restore();
  }

  async function loadScrapeTargets() {
    if (!C.state.scrapeEnabled) {
      C.state.scrapeTargets = [];
      renderScrapeTargetsTable();
      return;
    }
    const reqEpoch = C.state.workspaceEpoch;
    try {
      const resp = await C.apiFetch("/api/v1/scrape/targets");
      if (!C.isCurrentWorkspace(reqEpoch)) {
        return;
      }
      C.state.scrapeTargets = Array.isArray(resp.targets) ? resp.targets : [];
      renderScrapeTargetsTable();
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch)) {
        setScrapeFeedback("scrape-target-feedback", `Failed to load targets: ${err.message}`, true);
      }
    }
  }

  async function submitScrapeOnce(ev) {
    ev.preventDefault();
    if (!C.state.scrapeEnabled) {
      setScrapeFeedback("scrape-once-feedback", "Active scraping is unavailable.", true);
      return;
    }
    const reqEpoch = C.state.workspaceEpoch;
    const urlInput = C.byId("scrape-once-url");
    const rawUrl = urlInput ? String(urlInput.value || "").trim() : "";
    if (!rawUrl) {
      setScrapeFeedback("scrape-once-feedback", "Enter a target /metrics URL first.", true);
      return;
    }
    const submitBtn = C.byId("btn-submit-scrape-once");
    if (submitBtn) {
      submitBtn.disabled = true;
    }
    try {
      const resp = await C.apiFetch("/api/v1/scrape", {
        method: "POST",
        json: { url: rawUrl }
      });
      if (!C.isCurrentWorkspace(reqEpoch)) {
        return;
      }
      const msg = `Scraped ${C.formatInt(resp.series_ingested)} series across ${C.formatInt(resp.metrics_updated)} metric(s) in ${C.formatInt(resp.duration_ms)} ms.`;
      setScrapeFeedback("scrape-once-feedback", msg, false);
      C.showToast(`Scraped ${C.formatInt(resp.series_ingested)} series`);
      await C.refreshAll();
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch)) {
        setScrapeFeedback("scrape-once-feedback", `Scrape failed: ${err.message}`, true);
      }
    } finally {
      if (submitBtn) {
        submitBtn.disabled = false;
      }
    }
  }

  async function submitAddScrapeTarget(ev) {
    ev.preventDefault();
    if (!C.state.scrapeEnabled) {
      setScrapeFeedback("scrape-target-feedback", "Active scraping is unavailable.", true);
      return;
    }
    const reqEpoch = C.state.workspaceEpoch;
    const urlInput = C.byId("scrape-target-url");
    const intInput = C.byId("scrape-target-interval");
    const rawUrl = urlInput ? String(urlInput.value || "").trim() : "";
    if (!rawUrl) {
      setScrapeFeedback("scrape-target-feedback", "Enter a target /metrics URL first.", true);
      return;
    }
    let intervalSec = intInput ? parseInt(intInput.value, 10) : 15;
    if (Number.isNaN(intervalSec)) {
      intervalSec = 15;
    }
    const addBtn = C.byId("btn-add-scrape-target");
    if (addBtn) {
      addBtn.disabled = true;
    }
    try {
      await C.apiFetch("/api/v1/scrape/targets", {
        method: "POST",
        json: { url: rawUrl, interval_seconds: intervalSec }
      });
      if (!C.isCurrentWorkspace(reqEpoch)) {
        return;
      }
      if (urlInput) {
        urlInput.value = "";
      }
      setScrapeFeedback("scrape-target-feedback", "Interval scrape target started.", false);
      C.showToast("Scrape target added");
      await loadScrapeTargets();
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch)) {
        setScrapeFeedback("scrape-target-feedback", `Could not add target: ${err.message}`, true);
      }
    } finally {
      if (addBtn) {
        addBtn.disabled = false;
      }
    }
  }

  async function deleteScrapeTarget(targetId, btn) {
    if (!C.state.scrapeEnabled || !targetId) {
      return;
    }
    const reqEpoch = C.state.workspaceEpoch;
    if (btn) {
      btn.disabled = true;
    }
    try {
      await C.apiFetch(`/api/v1/scrape/targets/${encodeURIComponent(targetId)}`, {
        method: "DELETE"
      });
      if (!C.isCurrentWorkspace(reqEpoch)) {
        return;
      }
      setScrapeFeedback("scrape-target-feedback", "Interval scrape target stopped.", false);
      C.showToast("Scrape target stopped");
      await loadScrapeTargets();
    } catch (err) {
      if (C.isCurrentWorkspace(reqEpoch)) {
        setScrapeFeedback("scrape-target-feedback", `Could not stop target: ${err.message}`, true);
      }
    } finally {
      if (btn) {
        btn.disabled = false;
      }
    }
  }

  Object.assign(C, {
    setExpositionFeedback: setExpositionFeedback,
    setExpositionWarning: setExpositionWarning,
    openExpositionModal: openExpositionModal,
    closeExpositionModal: closeExpositionModal,
    submitExpositionPayload: submitExpositionPayload,
    setScrapeFeedback: setScrapeFeedback,
    isScrapeModalOpen: isScrapeModalOpen,
    openScrapeModal: openScrapeModal,
    closeScrapeModal: closeScrapeModal,
    buildScrapeStatusCell: buildScrapeStatusCell,
    renderScrapeTargetsTable: renderScrapeTargetsTable,
    loadScrapeTargets: loadScrapeTargets,
    submitScrapeOnce: submitScrapeOnce,
    submitAddScrapeTarget: submitAddScrapeTarget,
    deleteScrapeTarget: deleteScrapeTarget
  });
})();
