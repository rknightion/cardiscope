/* SPDX-License-Identifier: Apache-2.0 */
(function () {
  "use strict";

  var POLL_INTERVAL_MS = 5000;
  var EXPLORE_REFRESH_MS = 15000;
  var LEGACY_LABEL_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
  var AM_AGGREGATION_CHOICES = ["sum:counter", "sum", "min", "max", "count"];

  var state = {
    workspaceEpoch: 0,
    workspaceStartedAt: "",
    authEnabled: false,
    scrapeEnabled: false,
    scrapeTargets: [],
    activeTab: "overview",
    outputSubTab: "alloy",
    paused: false,
    pollTimer: null,
    lastRefreshAt: null,
    summary: null,
    ruleset: { schema_version: 1, rules: [] },
    rulesRevision: 0,
    rulesETag: "",
    rulesLoaded: false,
    editingRuleId: null,
    metrics: {
      q: "",
      type: "",
      outcome: "all",
      overflow: "all",
      sort: "series_desc",
      page: 1,
      limit: 50,
      total: 0,
      items: []
    },
    selectedMetrics: Object.create(null),
    labels: {
      q: "",
      sort: "values_desc",
      page: 1,
      limit: 50,
      total: 0,
      items: []
    },
    selectedLabelId: null,
    openLabelDetail: null,
    metricDetail: {
      metricId: null,
      data: null,
      ruleMode: "before",
      rangeSec: 3600,
      chartHandle: null,
      seriesSeq: 0,
      zoomed: false,
      seriesPage: 1,
      seriesLimit: 50,
      seriesTotal: 0,
      seriesMatcher: "",
      seriesItems: [],
      histogramItems: [],
      selectedHistIdx: 0,
      expandedLabels: Object.create(null),
      uncheckedLabels: new Set()
    },
    explore: {
      query: "",
      rangeSec: 3600,
      step: "auto",
      ruleMode: "before",
      autoRefresh: false,
      refreshTimer: null,
      zoomed: false,
      zoomBounds: null,
      chartHandle: null,
      lastFormatted: null
    },
    amDraftAggs: Object.create(null),
    lastExpressibilityKeys: Object.create(null),
    otelOptions: { processorName: "cardiscope" },
    tfOptions: { segment: "", includeProvider: false },
    toastTimer: null
  };

  var metricChartSeq = 0;
  var exploreQuerySeq = 0;
  var alloyOutputSeq = 0;
  var otelOutputSeq = 0;
  var amOutputSeq = 0;
  var tfOutputSeq = 0;
  var summaryOutputSeq = 0;

  function byId(id) {
    return document.getElementById(id);
  }

  function el(tag, className, text) {
    var node = document.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  function setStyleProp(node, prop, val) {
    if (node && node.style) {
      node.style[prop] = val;
    }
  }

  function stopEv(ev) {
    if (ev && typeof ev.stopPropagation === "function") {
      ev.stopPropagation();
    }
  }

  function escapeRE2(str) {
    return String(str).replace(/[\\.+*?()|[\]{}^$]/g, "\\$&");
  }

  function exactValueRegex(str) {
    var s = str === null || str === undefined ? "" : String(str);
    return s === "" ? "^$" : escapeRE2(s);
  }

  function formatInt(n) {
    return Number(n || 0).toLocaleString();
  }

  function formatFloat(n) {
    if (n === null || n === undefined || Number.isNaN(Number(n))) {
      return "N/A";
    }
    return Number(n).toFixed(1);
  }

  function formatStatValue(v) {
    if (v === null || v === undefined || !isFinite(v)) {
      return "-";
    }
    if (window.CardiscopeCharts && typeof window.CardiscopeCharts.formatChartValue === "function") {
      return window.CardiscopeCharts.formatChartValue(v, "");
    }
    return Number(v).toFixed(2);
  }

  function formatDurationSeconds(sec) {
    var n = Number(sec);
    if (!Number.isFinite(n) || n <= 0) {
      return "0s";
    }
    var total = Math.floor(n);
    if (total < 60) {
      return total + "s";
    }
    if (total < 3600) {
      var mins = Math.floor(total / 60);
      var remSecs = total % 60;
      return remSecs === 0 ? mins + "m" : mins + "m " + remSecs + "s";
    }
    var hrs = Math.floor(total / 3600);
    var remMins = Math.floor((total % 3600) / 60);
    var secs = total % 60;
    if (remMins === 0 && secs === 0) {
      return hrs + "h";
    }
    if (secs === 0) {
      return hrs + "h " + remMins + "m";
    }
    return hrs + "h " + remMins + "m " + secs + "s";
  }

  function formatBytes(bytes) {
    var n = Number(bytes);
    if (!Number.isFinite(n) || n <= 0) {
      return "0 B";
    }
    if (n < 1024) {
      return Math.round(n) + " B";
    }
    if (n < 1024 * 1024) {
      return (n / 1024).toFixed(1) + " KiB";
    }
    if (n < 1024 * 1024 * 1024) {
      return (n / (1024 * 1024)).toFixed(1) + " MiB";
    }
    return (n / (1024 * 1024 * 1024)).toFixed(2) + " GiB";
  }

  function formatAgeMs(tsMs) {
    var n = Number(tsMs);
    if (!isFinite(n) || n <= 0) {
      return "";
    }
    var diffSec = Math.max(0, Math.floor((Date.now() - n) / 1000));
    if (diffSec < 60) {
      return diffSec + "s ago";
    }
    if (diffSec < 3600) {
      return Math.floor(diffSec / 60) + "m ago";
    }
    return Math.floor(diffSec / 3600) + "h ago";
  }

  function formatTimestamp(iso) {
    if (!iso) {
      return "Never";
    }
    var d = new Date(iso);
    if (Number.isNaN(d.getTime())) {
      return String(iso);
    }
    return d.toISOString().replace("T", " ").replace(/\.\d+Z$/, "Z");
  }

  function formatMetricSelector(name) {
    if (LEGACY_LABEL_RE.test(name)) {
      return name;
    }
    return '{"' + String(name).replace(/\\/g, "\\\\").replace(/"/g, '\\"') + '"}';
  }

  function formatLabelMap(labelsObj, omitName) {
    if (!labelsObj || typeof labelsObj !== "object") {
      return "{}";
    }
    var keys = Object.keys(labelsObj)
      .filter(function (k) {
        return !omitName || k !== "__name__";
      })
      .sort();
    if (keys.length === 0) {
      return omitName ? "{}" : labelsObj.__name__ || "{}";
    }
    return (
      "{" +
      keys
        .map(function (k) {
          return k + '="' + String(labelsObj[k]) + '"';
        })
        .join(", ") +
      "}"
    );
  }

  function statusBadge(level, symbol, word) {
    var badge = el("span", "status-badge");
    if (level === "ok") {
      badge.classList.add("status-ok");
    } else if (level === "warn") {
      badge.classList.add("status-warn");
    } else if (level === "neutral") {
      badge.classList.add("status-neutral");
    } else {
      badge.classList.add("status-fail");
    }
    var sym = el("span", "", symbol);
    sym.setAttribute("aria-hidden", "true");
    badge.append(sym, " " + word);
    return badge;
  }

  function outcomeBadge(outcome) {
    if (outcome === "dropped") {
      return statusBadge("fail", "\u25CF", "DROPPED");
    }
    if (outcome === "collapsed") {
      return statusBadge("warn", "\u25C6", "COLLAPSED");
    }
    if (outcome === "mutated") {
      return statusBadge("warn", "\u25C6", "MUTATED");
    }
    return statusBadge("ok", "\u25A0", "KEPT");
  }

  function describeHistoryDiskError(errCode, enabled, diskSummary) {
    var usage = diskSummary ? " (" + diskSummary + ")" : "";
    if (errCode === "dir_unwritable") {
      if (!enabled) {
        return "Sample history disabled (dir_unwritable): scratch directory is not writable or lacks required free space. Live catalogue and rule preview continue unaffected.";
      }
      return "Sample history degraded (dir_unwritable): scratch directory is not writable" + usage + ". Live catalogue and rule preview continue unaffected.";
    }
    if (errCode === "disk_full") {
      return "Sample history degraded (disk_full): scratch filesystem is full" + usage + ". New samples are skipped while live catalogue and rule preview continue unaffected.";
    }
    if (errCode === "io_error") {
      return "Sample history degraded (io_error): scratch disk I/O error" + usage + ". New samples are skipped while live catalogue and rule preview continue unaffected.";
    }
    return "Sample history degraded (" + errCode + "): scratch disk storage unavailable" + usage + ". Live catalogue and rule preview continue unaffected.";
  }

  function renderForwardingStatus(forwarding, ingest) {
    var box = byId("sidebar-forwarding");
    var badge = byId("sidebar-forwarding-badge");
    var sub = byId("stat-forwarding-sub");
    var toggle = byId("btn-forwarding-toggle");
    var rejBanner = byId("banner-downstream-rejected");
    var rejText = byId("banner-downstream-rejected-text");

    var f = forwarding || null;
    var configured = Boolean(f && f.configured);
    var active = Boolean(configured && f.active);
    var proto = f && f.protocol ? String(f.protocol) : "";
    state.forwardingActive = active;
    state.forwardingConfigured = configured;

    if (box) {
      box.hidden = !configured;
    }
    if (configured && badge) {
      badge.className = active ? "status-badge status-warn" : "status-badge status-ok";
      var icon = el("span", "", active ? "\u25C6" : "\u25A0");
      icon.setAttribute("aria-hidden", "true");
      badge.replaceChildren(icon, active ? " ENFORCE" : " PREVIEW");
    }
    if (configured && sub) {
      if (active) {
        sub.textContent = proto ? "Forwarding (" + proto + ")" : "Forwarding active";
      } else {
        sub.textContent = "Preview only";
      }
    }
    if (toggle) {
      var canToggle = configured && !workspaceReadOnly();
      toggle.hidden = !canToggle;
      toggle.textContent = active ? "Disable forwarding" : "Enable forwarding";
      toggle.setAttribute("aria-pressed", active ? "true" : "false");
    }

    if (rejBanner && rejText) {
      var rejected = Number((ingest && ingest.downstream_rejected_batches) || 0);
      if (rejected > 0) {
        rejText.textContent =
          formatInt(rejected) +
          (rejected === 1 ? " batch" : " batches") +
          " rejected by downstream target";
        rejBanner.hidden = false;
      } else {
        rejBanner.hidden = true;
        rejText.textContent = "";
      }
    }
  }

  function setSidebarHistoryBadge(level, sym, word) {
    var sb = byId("sidebar-history-badge");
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
    var icon = el("span", "", sym);
    icon.setAttribute("aria-hidden", "true");
    sb.replaceChildren(icon, " " + word);
  }

  function renderHistoryStatus(history) {
    var banner = byId("history-status-banner");
    var statVal = byId("stat-history");
    var statSub = byId("stat-history-sub");
    if (!banner || !statVal || !statSub) {
      return;
    }

    var h = history || null;
    var errCode = h && h.degraded_disk_error ? String(h.degraded_disk_error) : "";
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

    var cfgDur = formatDurationSeconds(h.configured_retention_seconds);
    var hasRetention = h.effective_retention_start_ms !== null && h.effective_retention_start_ms !== undefined;
    var effDur = hasRetention ? formatDurationSeconds(h.effective_retention_seconds) : "0s";
    var diskUsed = formatBytes(h.disk_used_bytes);
    var diskCap = Number(h.disk_cap_bytes) > 0 ? formatBytes(h.disk_cap_bytes) : "";
    var diskSummary = diskCap ? diskUsed + " / " + diskCap : diskUsed;

    if (!h.enabled) {
      statVal.textContent = "Degraded";
      statSub.textContent = "Disabled (" + errCode + ")";
    } else {
      statVal.textContent = effDur + " / " + cfgDur;
      statSub.textContent = diskSummary;
    }

    if (errCode !== "") {
      setSidebarHistoryBadge("fail", "\u25CF", "FAIL");
      banner.className = "banner banner-compact";
      banner.classList.add("banner-fail");
      banner.setAttribute("role", "alert");

      var failBadge = el("span", "status-badge");
      failBadge.classList.add("status-fail");
      var failIcon = el("span", "", "\u25CF");
      failIcon.setAttribute("aria-hidden", "true");
      failBadge.append(failIcon, " DEGRADED");

      var failText = el("span", "banner-text", describeHistoryDiskError(errCode, Boolean(h.enabled), diskSummary));
      banner.replaceChildren(failBadge, failText);
      banner.hidden = false;
      return;
    }

    if (h.truncated_by_disk_cap) {
      setSidebarHistoryBadge("warn", "\u25C6", "WARN");
      banner.className = "banner banner-compact";
      banner.classList.add("banner-warn");
      banner.setAttribute("role", "status");

      var warnBadge = el("span", "status-badge");
      warnBadge.classList.add("status-warn");
      var warnIcon = el("span", "", "\u25B2");
      warnIcon.setAttribute("aria-hidden", "true");
      warnBadge.append(warnIcon, " TRUNCATED");

      var warnText = el(
        "span",
        "banner-text",
        "Sample history truncated by disk cap: retaining " +
          effDur +
          " of " +
          cfgDur +
          " configured (" +
          diskSummary +
          " used)."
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

  function showToast(msg) {
    var toast = byId("toast");
    if (!toast) {
      return;
    }
    toast.textContent = msg;
    toast.hidden = false;
    if (state.toastTimer) {
      window.clearTimeout(state.toastTimer);
    }
    state.toastTimer = window.setTimeout(function () {
      toast.hidden = true;
    }, 3500);
  }

  function setErrorBanner(msg) {
    var banner = byId("banner-error");
    var text = byId("banner-error-text");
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

  function setPollStatus(mode) {
    var badge = byId("poll-status");
    if (!badge) {
      return;
    }
    badge.replaceChildren();
    badge.className = "status-badge";
    var sym = el("span");
    sym.setAttribute("aria-hidden", "true");
    if (mode === "paused") {
      badge.classList.add("status-warn");
      sym.textContent = "\u25C6";
      badge.append(sym, " WARN Paused");
    } else if (mode === "error") {
      badge.classList.add("status-fail");
      sym.textContent = "\u25CF";
      badge.append(sym, " FAIL Error");
    } else {
      badge.classList.add("status-ok");
      sym.textContent = "\u25A0";
      badge.append(sym, " OK Live");
    }
  }

  async function apiFetch(path, options) {
    var opts = Object.assign({}, options || {});
    var onResponse = typeof opts.onResponse === "function" ? opts.onResponse : null;
    delete opts.onResponse;
    var method = (opts.method || "GET").toUpperCase();
    var headers = Object.assign({}, opts.headers || {});
    if (method === "POST" || method === "PUT" || method === "PATCH" || method === "DELETE") {
      headers["X-Cardiscope-CSRF"] = "1";
    }
    if (opts.json !== undefined) {
      headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(opts.json);
      delete opts.json;
    }
    opts.method = method;
    opts.headers = headers;

    var resp = await window.fetch(path, opts);
    if (onResponse) {
      onResponse(resp);
    }
    var ct = resp.headers.get("Content-Type") || "";
    var payload = null;
    if (resp.status !== 204) {
      if (ct.indexOf("application/json") !== -1) {
        payload = await resp.json();
      } else {
        payload = await resp.text();
      }
    }
    if (!resp.ok) {
      if (resp.status === 401 && state.authEnabled && path !== "/api/v1/auth/login") {
        window.location.reload();
      }
      var errMsg =
        payload && payload.error && typeof payload.error === "string"
          ? payload.error
          : payload && payload.error && payload.error.message
            ? payload.error.message
            : "HTTP " + resp.status;
      var err = new Error(errMsg);
      err.status = resp.status;
      err.payload = payload;
      throw err;
    }
    return payload;
  }

  async function promPost(endpoint, paramsObj) {
    var form = new URLSearchParams();
    Object.keys(paramsObj || {}).forEach(function (k) {
      var v = paramsObj[k];
      if (v === undefined || v === null || v === "") {
        return;
      }
      if (Array.isArray(v)) {
        v.forEach(function (item) {
          form.append(k, String(item));
        });
      } else {
        form.set(k, String(v));
      }
    });
    return apiFetch("/api/v1/prom/api/v1/" + endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: form.toString()
    });
  }

  /* Theme management */
  function initTheme() {
    var root = document.documentElement;
    var saved = window.localStorage.getItem("cardiscope-theme");
    if (saved === "light" || saved === "dark") {
      root.setAttribute("data-theme", saved);
    }
    var toggle = byId("theme-toggle");
    if (toggle) {
      toggle.addEventListener("click", function () {
        var prefersDark = window.matchMedia("(prefers-color-scheme: dark)").matches;
        var current = root.getAttribute("data-theme") || (prefersDark ? "dark" : "light");
        var next = current === "dark" ? "light" : "dark";
        root.setAttribute("data-theme", next);
        window.localStorage.setItem("cardiscope-theme", next);
        if (window.CardiscopeCharts && typeof window.CardiscopeCharts.applyTheme === "function") {
          window.CardiscopeCharts.applyTheme();
        }
      });
    }
  }

  /* Login view */
  function initLoginPage() {
    var form = byId("login-form");
    var tokenInput = byId("login-token");
    var submitBtn = byId("btn-login-submit");
    var errBanner = byId("login-error");
    var errText = byId("login-error-text");

    if (!form) {
      return;
    }
    if (tokenInput) {
      tokenInput.focus();
    }

    form.addEventListener("submit", async function (ev) {
      ev.preventDefault();
      errBanner.hidden = true;
      errText.textContent = "";
      var token = (tokenInput.value || "").trim();
      if (!token) {
        errText.textContent = "Enter the access token.";
        errBanner.hidden = false;
        return;
      }
      submitBtn.disabled = true;
      try {
        await apiFetch("/api/v1/auth/login", {
          method: "POST",
          json: { token: token }
        });
        window.location.assign("/");
      } catch (err) {
        errText.textContent = err.message || "Sign in failed";
        errBanner.hidden = false;
        submitBtn.disabled = false;
      }
    });
  }

  /* Routing & navigation */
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

  function destroyMetricChart() {
    if (state.metricDetail.chartHandle && window.CardiscopeCharts) {
      window.CardiscopeCharts.destroy(state.metricDetail.chartHandle);
    }
    state.metricDetail.chartHandle = null;
  }

  function destroyExploreChart() {
    if (state.explore.chartHandle && window.CardiscopeCharts) {
      window.CardiscopeCharts.destroy(state.explore.chartHandle);
    }
    state.explore.chartHandle = null;
  }

  function activateTabView(name, updateHash) {
    state.activeTab = name;
    var navHighlight = name === "metric" ? "overview" : name;
    document.querySelectorAll(".tab-btn").forEach(function (btn) {
      var selected = btn.getAttribute("data-tab") === navHighlight;
      btn.setAttribute("aria-selected", selected ? "true" : "false");
    });
    ["overview", "metric", "explore", "labels", "rules", "output"].forEach(function (t) {
      var sec = byId("view-" + t);
      if (sec) {
        sec.hidden = t !== name;
      }
    });
    if (updateHash && name !== "metric") {
      window.location.hash = "#" + name;
    }
  }

  function switchTab(name, updateHash) {
    if (!validTab(name)) {
      name = "overview";
    }
    if (state.activeTab === "metric" && name !== "metric") {
      metricChartSeq++;
      state.metricDetail.seriesSeq++;
      destroyMetricChart();
    }
    if (state.activeTab === "explore" && name !== "explore") {
      exploreQuerySeq++;
      destroyExploreChart();
      stopExploreAutoRefresh();
    }
    activateTabView(name, updateHash);
    if (name === "explore") {
      populateExploreExamples();
      if (state.explore.lastFormatted && !state.explore.chartHandle) {
        mountExploreChart(state.explore.lastFormatted);
      }
      syncExploreAutoRefresh();
    }
    if (name !== "metric") {
      refreshActiveTab();
    }
  }

  function navigateFromHash() {
    var raw = (window.location.hash || "").replace(/^#/, "");
    var metricMatch = raw.match(/^metric\/(\d+)$/);
    if (metricMatch) {
      openMetricDetail(Number(metricMatch[1]), false);
      return;
    }
    var target = validTab(raw) && raw !== "metric" ? raw : "overview";
    switchTab(target, false);
  }

  function updateExportLinks() {
    var expRules = byId("btn-export-rules");
    if (expRules) {
      expRules.setAttribute("href", "/api/v1/rules?download=true");
    }
    var dlAlloy = byId("btn-download-alloy");
    if (dlAlloy) {
      dlAlloy.setAttribute("href", buildAlloyURL(true));
    }
    var dlOTel = byId("btn-download-otel");
    if (dlOTel) {
      dlOTel.setAttribute("href", buildOTelURL(true));
    }
    var dlAM = byId("btn-download-am");
    if (dlAM) {
      dlAM.setAttribute("href", "/api/v1/emit/adaptive-metrics?download=true");
    }
    var dlTF = byId("btn-download-tf");
    if (dlTF) {
      dlTF.setAttribute("href", buildTerraformURL(true));
    }
    var dlSum = byId("btn-download-summary");
    if (dlSum) {
      dlSum.setAttribute("href", "/api/v1/emit/summary?download=true");
    }
  }

  /* Imported snapshot (#18): read-only state, badge, banner, dialogues */
  var SNAPSHOT_HISTORY_OFF =
    "This workspace holds an imported snapshot, which has no sample history, so charts and queries have no data. Reset the workspace to receive live data again.";
  var snapshotBannerKey = null;
  var snapshotImportBusy = false;

  // currentSnapshot returns the imported snapshot's details while the
  // workspace holds one, else null.
  function currentSnapshot() {
    var ws = state.summary && state.summary.workspace;
    return ws && ws.snapshot ? ws.snapshot : null;
  }

  // workspaceReadOnly is true while an import runs or a snapshot is loaded:
  // the server refuses ingest, paste, scrapes and forwarding then.
  function workspaceReadOnly() {
    var ws = state.summary && state.summary.workspace;
    return Boolean(ws && (ws.snapshot || ws.importing));
  }

  function renderSnapshotState(ws) {
    var info = ws && ws.snapshot ? ws.snapshot : null;
    var importing = Boolean(ws && ws.importing);
    var readOnly = Boolean(info) || importing;

    ["btn-open-exposition-modal", "btn-empty-paste"].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.hidden = readOnly;
      }
    });
    var scrapeBtn = byId("btn-open-scrape-modal");
    if (scrapeBtn) {
      scrapeBtn.hidden = !state.scrapeEnabled || readOnly;
    }
    var exportBtn = byId("btn-open-snapshot-export");
    if (exportBtn) {
      exportBtn.hidden = importing;
    }

    var key = info
      ? "snapshot|" + info.captured_at + "|" + info.source_version
      : importing
        ? "importing"
        : "";
    if (key === snapshotBannerKey) {
      return;
    }
    snapshotBannerKey = key;

    var banner = byId("banner-snapshot");
    var line = byId("sidebar-snapshot-line");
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
    var word = info ? "SNAPSHOT" : "IMPORTING";
    if (line) {
      line.replaceChildren(statusBadge("neutral", "\u25A1", word), el("span", "meta", "Read-only"));
      line.hidden = false;
    }
    if (!banner) {
      return;
    }
    var body = el("div", "banner-body");
    if (info) {
      body.append(
        el(
          "p",
          "banner-line",
          "Imported snapshot captured " +
            formatTimestamp(info.captured_at) +
            " by cardiscope " +
            String(info.source_version || "unknown") +
            ". Read-only: no ingest and no sample history. Samples per minute are frozen at capture. Reset the workspace to receive live data again."
        ),
        el(
          "p",
          "banner-note",
          "Totals match the source. Per-metric results can differ from the source when rules rename or merge metrics."
        )
      );
      var resetBtn = el("button", "btn btn-sm", "Reset workspace");
      resetBtn.type = "button";
      resetBtn.addEventListener("click", openResetModal);
      banner.replaceChildren(statusBadge("neutral", "\u25A1", word), body, resetBtn);
    } else {
      body.append(
        el("p", "banner-line", "A snapshot import is in progress. Ingest, paste and scrapes are refused until it finishes.")
      );
      banner.replaceChildren(statusBadge("neutral", "\u25A1", word), body);
    }
    banner.hidden = false;
  }

  function renderSnapshotHistoryStatus() {
    var banner = byId("history-status-banner");
    var statVal = byId("stat-history");
    var statSub = byId("stat-history-sub");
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

  function openSnapshotExportModal() {
    byId("snapshot-export-modal-backdrop").hidden = false;
    var cancelBtn = byId("btn-cancel-snapshot-export");
    if (cancelBtn && typeof cancelBtn.focus === "function") {
      cancelBtn.focus();
    }
  }

  function closeSnapshotExportModal() {
    var bd = byId("snapshot-export-modal-backdrop");
    if (bd) {
      bd.hidden = true;
    }
  }

  // setSnapshotImportErrors shows message in the dialog's FAIL banner and
  // each line in the error list; empty values clear them.
  function setSnapshotImportErrors(lines, message) {
    var box = byId("snapshot-import-feedback");
    if (box) {
      if (message) {
        box.replaceChildren(statusBadge("fail", "\u25CF", "FAIL"), el("span", "banner-text", message));
        box.hidden = false;
      } else {
        box.hidden = true;
        box.replaceChildren();
      }
    }
    var list = byId("snapshot-import-errors");
    if (list) {
      list.replaceChildren();
      (lines || []).forEach(function (line) {
        list.append(el("li", "", line));
      });
      list.hidden = !lines || lines.length === 0;
    }
  }

  function setSnapshotImportBusy(busy) {
    snapshotImportBusy = busy;
    var progress = byId("snapshot-import-progress");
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
    ].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.disabled = busy;
      }
    });
  }

  function selectSnapshotImportRules() {
    var hasRules = Boolean(state.ruleset && state.ruleset.rules && state.ruleset.rules.length > 0);
    byId("snapshot-import-rules-replace").checked = !hasRules;
    byId("snapshot-import-rules-keep").checked = hasRules;
  }

  async function openSnapshotImportModal() {
    if (snapshotImportBusy) {
      byId("snapshot-import-modal-backdrop").hidden = false;
      return;
    }
    setSnapshotImportErrors([], "");
    setSnapshotImportBusy(false);
    byId("snapshot-import-file").value = "";
    byId("snapshot-import-dpm").value = "";
    selectSnapshotImportRules();
    byId("snapshot-import-modal-backdrop").hidden = false;
    var fileInput = byId("snapshot-import-file");
    if (fileInput && typeof fileInput.focus === "function") {
      fileInput.focus();
    }
    if (!state.rulesLoaded) {
      try {
        await loadRules();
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
    var bd = byId("snapshot-import-modal-backdrop");
    if (bd) {
      bd.hidden = true;
    }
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
    var fileInput = byId("snapshot-import-file");
    var file = fileInput && fileInput.files && fileInput.files.length > 0 ? fileInput.files[0] : null;
    if (!file) {
      setSnapshotImportErrors(["Choose a snapshot file (.gz) first."], "");
      return;
    }
    var query = "rules=" + (byId("snapshot-import-rules-keep").checked ? "keep" : "replace");
    var dpmRaw = String(byId("snapshot-import-dpm").value || "").trim();
    if (dpmRaw !== "") {
      var dpm = Number(dpmRaw);
      if (!isFinite(dpm) || dpm < 0.01 || dpm > 1000) {
        setSnapshotImportErrors(["Included DPM: enter a number from 0.01 to 1000, or leave it blank to use the snapshot's."], "");
        return;
      }
      query += "&included_dpm=" + String(dpm);
    }

    var ws = state.summary && state.summary.workspace;
    var resetBefore = ws ? String(ws.last_reset_at || "") : "";
    setSnapshotImportBusy(true);
    try {
      var resp = await apiFetch("/api/v1/workspace/import?" + query, {
        method: "POST",
        headers: { "Content-Type": "application/gzip" },
        body: file
      });
      setSnapshotImportBusy(false);
      closeSnapshotImportModal();
      resetWorkspaceContext();
      var metrics = Number(resp.metrics || 0);
      showToast(
        "Snapshot imported: " +
          formatInt(resp.series) +
          " series in " +
          formatInt(metrics) +
          (metrics === 1 ? " metric" : " metrics") +
          ". Read-only until you reset the workspace."
      );
      await refreshAll();
    } catch (err) {
      setSnapshotImportBusy(false);
      var fieldErrors = err && err.payload && Array.isArray(err.payload.field_errors) ? err.payload.field_errors : [];
      setSnapshotImportErrors(
        fieldErrors.map(function (fe) {
          return fe.field + ": " + fe.message;
        }),
        "Import failed: " + err.message
      );
      try {
        var data = await apiFetch("/api/v1/summary");
        var resetAfter = data && data.workspace ? String(data.workspace.last_reset_at || "") : "";
        if (resetAfter !== resetBefore) {
          resetWorkspaceContext();
        }
      } catch (_err) {
        // refreshAll below reports a failed refresh.
      }
      await refreshAll();
    }
  }

  /* Modals & focus management */
  function openResetModal() {
    byId("reset-modal-backdrop").hidden = false;
    var cancelBtn = byId("btn-cancel-reset");
    if (cancelBtn && typeof cancelBtn.focus === "function") {
      cancelBtn.focus();
    }
  }

  function closeResetModal() {
    var bd = byId("reset-modal-backdrop");
    if (bd) {
      bd.hidden = true;
    }
  }

  async function confirmResetWorkspace() {
    var btn = byId("btn-confirm-reset");
    if (btn) {
      btn.disabled = true;
    }
    try {
      await apiFetch("/api/v1/workspace/reset", { method: "POST" });
      closeResetModal();
      resetWorkspaceContext();
      showToast("Workspace reset (rules and settings kept, forwarding off)");
      await refreshAll();
    } catch (err) {
      showToast("Reset failed: " + err.message);
    } finally {
      if (btn) {
        btn.disabled = false;
      }
    }
  }

  function closeAllModals() {
    closeScrapeModal();
    closeExpositionModal();
    closeResetModal();
    closeSnapshotExportModal();
    closeSnapshotImportModal();
  }

  function isCurrentWorkspace(reqEpoch) {
    return state.workspaceEpoch === reqEpoch;
  }

  function clearWorkspaceViews() {
    destroyMetricChart();
    destroyExploreChart();
    [
      "metrics-tbody",
      "labels-tbody",
      "rules-list",
      "otel-expressibility-tbody",
      "am-expressibility-tbody",
      "tf-expressibility-tbody",
      "metric-detail-labels",
      "metric-series-tbody",
      "metric-histogram-tbody",
      "label-detail-body",
      "series-share-bar",
      "series-share-legend"
    ].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.replaceChildren();
      }
    });
    [
      "alloy-output",
      "otel-output",
      "am-output",
      "tf-output",
      "summary-output",
      "rule-dryrun-summary",
      "import-dryrun-summary",
      "metric-labels-dryrun-out",
      "metric-detail-title",
      "metric-detail-crumb",
      "metric-chart-query",
      "metric-chart-caption",
      "metric-exemplar-body"
    ].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.textContent = "";
      }
    });
    [
      "metric-histogram-section",
      "metric-exemplar-section",
      "metric-chart-stats-wrap",
      "otel-warn-banner",
      "am-choice-banner",
      "tf-choice-banner"
    ].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.hidden = true;
      }
    });
    var metricsCount = byId("metrics-count-label");
    if (metricsCount) {
      metricsCount.textContent = "0 metrics";
    }
    var labelsCount = byId("labels-count-label");
    if (labelsCount) {
      labelsCount.textContent = "0 labels";
    }
    renderCollisions([]);
    renderValidationErrors([]);
    renderHistoryStatus(null);
    updateSelectionBar();
  }

  function resetWorkspaceContext() {
    state.workspaceEpoch++;
    rulesMutationSeq++;
    metricChartSeq++;
    state.metricDetail.seriesSeq++;
    exploreQuerySeq++;
    alloyOutputSeq++;
    otelOutputSeq++;
    amOutputSeq++;
    tfOutputSeq++;
    summaryOutputSeq++;
    destroyMetricChart();
    destroyExploreChart();
    stopExploreAutoRefresh();
    state.ruleset = { schema_version: 1, rules: [] };
    state.rulesRevision = 0;
    state.rulesETag = "";
    state.rulesLoaded = false;
    state.editingRuleId = null;
    state.summary = null;
    state.selectedMetrics = Object.create(null);
    state.selectedLabelId = null;
    state.openLabelDetail = null;
    state.metricDetail.metricId = null;
    state.metricDetail.data = null;
    state.metricDetail.zoomed = false;
    state.metricDetail.seriesPage = 1;
    state.metricDetail.seriesItems = [];
    state.metricDetail.histogramItems = [];
    state.metricDetail.expandedLabels = Object.create(null);
    state.metricDetail.uncheckedLabels = new Set();
    state.explore.zoomed = false;
    state.explore.zoomBounds = null;
    state.explore.lastFormatted = null;
    state.amDraftAggs = Object.create(null);
    state.lastExpressibilityKeys = Object.create(null);
    state.metrics.page = 1;
    state.metrics.total = 0;
    state.metrics.items = [];
    state.labels.page = 1;
    state.labels.total = 0;
    state.labels.items = [];
    state.scrapeTargets = [];
    renderScrapeTargetsTable();
    needsPostEditRefresh = false;
    var selectAll = byId("metrics-select-all");
    if (selectAll) {
      selectAll.checked = false;
    }
    var mReset = byId("btn-metric-reset-zoom");
    if (mReset) {
      mReset.disabled = true;
    }
    var eReset = byId("btn-explore-reset-zoom");
    if (eReset) {
      eReset.disabled = true;
    }
    if (state.activeTab === "metric") {
      activateTabView("overview", true);
    }
    clearWorkspaceViews();
    updateExportLinks();
    renderRulesList();
  }

  /* Overflow (#19): banner, sidebar line, Overview toggle */
  var OVERFLOW_LIMIT_LABELS = {
    series_limit: "Series cap",
    metric_series_limit: "Per-metric cap",
    label_pair_limit: "Label-pair limit",
    label_name_limit: "Label-name limit",
    string_memory: "String memory limit",
    metric_limit: "Metric limit"
  };
  var OVERFLOW_LIMIT_NEEDS = {
    label_pair_limit: "new label pairs",
    label_name_limit: "new label names",
    string_memory: "new label strings",
    metric_limit: "a new metric"
  };

  function overflowLimitLabel(reason) {
    return OVERFLOW_LIMIT_LABELS[reason] || String(reason || "Limit");
  }

  // formatLiveWindow returns 3 * (active window / 4): how long after the last
  // refusal a live overflow state clears by itself.
  function formatLiveWindow(activeWindowSeconds) {
    var sec = Math.floor((3 * (Number(activeWindowSeconds) || 0)) / 4);
    if (sec > 0 && sec % 60 === 0) {
      var mins = sec / 60;
      return mins + (mins === 1 ? " minute" : " minutes");
    }
    return formatDurationSeconds(sec);
  }

  function formatCompactCount(n) {
    var v = Math.max(0, Number(n) || 0);
    if (v < 1000) {
      return String(Math.round(v));
    }
    if (v < 10000) {
      return (v / 1000).toFixed(1).replace(/\.0$/, "") + "k";
    }
    if (v < 999500) {
      return Math.round(v / 1000) + "k";
    }
    return (v / 1000000).toFixed(1).replace(/\.0$/, "") + "M";
  }

  function hasEstimate(est) {
    return est !== null && est !== undefined;
  }

  // overflowFixText names the flag that raises the limit behind reason, or
  // says plainly that it cannot be raised.
  function overflowFixText(reason, limits) {
    var lim = limits && limits[reason];
    if (!lim) {
      return "";
    }
    if (lim.flag && lim.raisable) {
      return (
        "Restart with " +
        lim.flag +
        " (" +
        lim.env +
        ") above " +
        formatInt(lim.value) +
        "; a restart clears captured data and rules, so export rules first."
      );
    }
    var why = lim.flag
      ? lim.flag + " is already at its maximum (" + formatInt(lim.max) + "), so this limit cannot be raised."
      : reason + " is a fixed limit and cannot be raised.";
    return (
      why +
      " Split the stream across two cardiscope instances, or drop series in Alloy before they reach cardiscope."
    );
  }

  function overflowState(ingest) {
    var ov = (ingest && ingest.overflow) || {};
    if (ov.cap_overflowing) {
      return "fail";
    }
    if (Number(ov.metrics_overflowing || 0) > 0) {
      return "warn";
    }
    if (ingest && ingest.cap_reached) {
      return "earlier";
    }
    return "";
  }

  function renderOverflow(ingest) {
    var ov = (ingest && ingest.overflow) || {};
    var kind = overflowState(ingest);
    var count = Number(ov.metrics_overflowing || 0);
    var live = formatLiveWindow(ingest && ingest.active_window_seconds);
    var limits = ov.limits || {};

    var banner = byId("banner-overflow");
    if (banner) {
      if (!kind) {
        banner.hidden = true;
        banner.className = "banner banner-warn";
        banner.setAttribute("role", "status");
        banner.replaceChildren();
      } else {
        var badge;
        var body = el("div", "banner-body");
        if (kind === "fail") {
          banner.className = "banner banner-fail";
          banner.setAttribute("role", "alert");
          badge = statusBadge("fail", "\u25CF", "FAIL");
          var reason = ov.cap_overflow_reason || "series_limit";
          var headline =
            reason === "series_limit"
              ? "Series cap reached: new series of every metric are being refused."
              : overflowLimitLabel(reason) +
                " reached (" +
                reason +
                "): only new series that need " +
                (OVERFLOW_LIMIT_NEEDS[reason] || "more of it") +
                " are being refused; other new series are still captured.";
          body.append(el("p", "banner-line", headline + " This clears by itself " + live + " after the last refusal."));
        } else if (kind === "warn") {
          banner.className = "banner banner-warn";
          banner.setAttribute("role", "status");
          badge = statusBadge("warn", "\u25C6", "WARN");
          body.append(
            el(
              "p",
              "banner-line",
              count +
                (count === 1 ? " metric" : " metrics") +
                " over the per-metric cap: new series of " +
                (count === 1 ? "this metric are" : "these metrics are") +
                " being refused while other metrics are still captured. This clears by itself " +
                live +
                " after the last refusal."
            )
          );
        } else if (currentSnapshot()) {
          // A frozen snapshot reports the source's cap: say what the file lacks.
          banner.className = "banner banner-warn";
          banner.setAttribute("role", "status");
          badge = statusBadge("warn", "\u25C6", "WARN");
          var missing = Number(ingest.overflow_estimated_series || 0);
          body.append(
            el(
              "p",
              "banner-line",
              "The source hit " +
                (ingest.cap_reason || "a limit") +
                "; " +
                (missing > 0 ? "about " + formatInt(missing) + " series were" : "some series were") +
                " not captured and are not in this snapshot. Predictions cover captured series only."
            )
          );
        } else {
          banner.className = "banner banner-warn";
          banner.setAttribute("role", "status");
          badge = statusBadge("warn", "\u25C6", "WARN");
          body.append(
            el(
              "p",
              "banner-line",
              "A workspace limit (" +
                (ingest.cap_reason || "limit") +
                ") was reached earlier; data captured around then may be incomplete. No series has been refused for " +
                live +
                ". No reset is needed for capture to continue; Reset workspace clears this notice together with all captured data."
            )
          );
        }

        if (kind !== "earlier") {
          var top = Array.isArray(ov.top) ? ov.top : [];
          if (top.length > 0) {
            var list = el("ul", "banner-list");
            top.forEach(function (m) {
              var li = el("li");
              var detail = hasEstimate(m.estimated_series)
                ? (m.estimate_partial ? "at least " : "about ") +
                  formatInt(m.estimated_series) +
                  " series not captured (" +
                  formatInt(m.captured_series) +
                  " captured)"
                : "count not estimated (" + formatInt(m.captured_series) + " captured)";
              li.append(el("code", "mono", m.name), ": " + detail);
              list.append(li);
            });
            if (count > top.length) {
              var more = count - top.length;
              list.append(el("li", "", "and " + more + (more === 1 ? " more overflowing metric" : " more overflowing metrics")));
            }
            body.append(list);
          }
          body.append(
            el(
              "p",
              "banner-note",
              "Label statistics, predictions, exports and history cover captured series only; a capped metric keeps the series that arrived first."
            )
          );
          var fix = overflowFixText(kind === "fail" ? ov.cap_overflow_reason || "series_limit" : "metric_series_limit", limits);
          if (fix) {
            body.append(el("p", "banner-line", fix));
          }
        }
        banner.replaceChildren(badge, body);
        if (kind !== "earlier" && count > 0) {
          var showBtn = el("button", "btn btn-sm", "Show overflowing metrics");
          showBtn.type = "button";
          showBtn.addEventListener("click", showOverflowingMetrics);
          banner.append(showBtn);
        }
        banner.hidden = false;
      }
    }

    var line = byId("sidebar-overflow-line");
    if (line) {
      if (!kind) {
        line.hidden = true;
        line.replaceChildren();
      } else {
        var link = el("a", "sidebar-overflow-link");
        link.setAttribute("href", "#overview");
        if (kind === "fail") {
          link.append(statusBadge("fail", "\u25CF", "FAIL"), " " + overflowLimitLabel(ov.cap_overflow_reason || "series_limit"));
        } else if (kind === "warn") {
          link.append(
            statusBadge("warn", "\u25C6", "WARN"),
            " Overflow: " + count + (count === 1 ? " metric" : " metrics")
          );
        } else if (currentSnapshot()) {
          link.append(statusBadge("warn", "\u25C6", "WARN"), " Source hit a limit");
        } else {
          link.append(statusBadge("warn", "\u25C6", "WARN"), " Limit reached earlier");
        }
        link.addEventListener("click", function (ev) {
          if (ev && typeof ev.preventDefault === "function") {
            ev.preventDefault();
          }
          if (count > 0) {
            showOverflowingMetrics();
          } else {
            switchTab("overview", true);
          }
        });
        line.replaceChildren(link);
        line.hidden = false;
      }
    }

    renderOverflowToggle(count);
  }

  function renderOverflowToggle(count) {
    var toggle = byId("btn-metrics-overflow-only");
    if (!toggle) {
      return;
    }
    var only = state.metrics.overflow === "only";
    toggle.textContent = "Overflowing only (" + formatInt(count) + ")";
    toggle.setAttribute("aria-pressed", only ? "true" : "false");
    toggle.hidden = count === 0 && !only;
  }

  function currentOverflowCount() {
    var ov = state.summary && state.summary.ingest && state.summary.ingest.overflow;
    return Number((ov && ov.metrics_overflowing) || 0);
  }

  function setOverflowFilter(only) {
    state.metrics.overflow = only ? "only" : "all";
    state.metrics.page = 1;
    renderOverflowToggle(currentOverflowCount());
  }

  // showOverflowingMetrics opens Overview filtered to overflowing metrics,
  // largest overflow first.
  function showOverflowingMetrics() {
    setOverflowFilter(true);
    state.metrics.sort = "overflow_desc";
    var sortSel = byId("metrics-sort");
    if (sortSel) {
      sortSel.value = "overflow_desc";
    }
    if (state.activeTab === "overview") {
      loadMetrics().catch(function (err) {
        setErrorBanner("Failed to load metrics: " + err.message);
      });
    } else {
      switchTab("overview", true);
    }
  }

  /* Summary rendering */
  function renderSummary(data) {
    state.summary = data;
    var ingest = data.ingest;
    var pred = data.prediction;

    var dpmInput = byId("included-dpm-input");
    if (dpmInput && document.activeElement !== dpmInput) {
      dpmInput.value = String(data.workspace.included_dpm);
    }
    var navOv = byId("nav-count-overview");
    if (navOv) {
      navOv.textContent = String(ingest.metric_count || 0);
    }

    var statBefore = byId("stat-series-before");
    if (statBefore) {
      statBefore.textContent = formatInt(pred.before_series);
    }
    var statSeriesSub = byId("stat-series-sub");
    if (statSeriesSub) {
      statSeriesSub.textContent =
        formatInt(ingest.metric_count) +
        (ingest.metric_count === 1 ? " metric before rules" : " metrics before rules");
    }
    var statAfter = byId("stat-series-after");
    if (statAfter) {
      statAfter.textContent = formatInt(pred.after_series);
    }
    var statRedSub = byId("stat-reduction-sub");
    if (statRedSub) {
      statRedSub.textContent =
        Number(pred.reduction_percent || 0).toFixed(1) +
        "% fewer · " +
        formatInt(pred.dropped_series) +
        " dropped, " +
        formatInt(pred.collapsed_series) +
        " collapsed";
    }

    var statBill = byId("stat-billable");
    var statDpmSub = byId("stat-dpm-sub");
    if (statBill && statDpmSub) {
      if (ingest.estimated_dpm === null || ingest.estimated_dpm === undefined) {
        statBill.textContent =
          formatFloat(pred.before_billable_series_equiv) +
          " -> " +
          formatFloat(pred.alloy_billable_series_equiv);
        statDpmSub.textContent = "Estimated DPM: N/A (single scrape or idle)";
      } else {
        statBill.textContent =
          formatFloat(pred.before_billable_series_equiv) +
          " -> " +
          formatFloat(pred.alloy_billable_series_equiv);
        statDpmSub.textContent =
          "Est. DPM: " +
          formatFloat(ingest.estimated_dpm) +
          " -> " +
          formatFloat(pred.alloy_projected_dpm) +
          " (div " +
          formatFloat(data.workspace.included_dpm) +
          ")";
      }
    }

    var statAM = byId("stat-am");
    var statAMSub = byId("stat-am-sub");
    if (statAM && statAMSub) {
      if (pred.am_billable_series_equiv === null || pred.am_billable_series_equiv === undefined) {
        statAM.textContent = "N/A";
        statAMSub.textContent = "Adaptive Metrics estimate unavailable";
      } else {
        statAM.textContent = formatFloat(pred.am_billable_series_equiv);
        statAMSub.textContent =
          formatInt(pred.am_projected_series) +
          " projected series" +
          (pred.am_projected_dpm !== null && pred.am_projected_dpm !== undefined
            ? " · " + formatFloat(pred.am_projected_dpm) + " DPM"
            : "");
      }
    }

    // Rules view impact strip
    var rBefore = byId("rules-stat-before");
    if (rBefore) {
      rBefore.textContent = formatInt(pred.before_series);
    }
    var rDropped = byId("rules-stat-dropped");
    if (rDropped) {
      rDropped.textContent = formatInt(pred.dropped_series);
    }
    var rDroppedSub = byId("rules-stat-dropped-sub");
    if (rDroppedSub) {
      var dropRuleCount = Object.keys(pred.dropped_by_rule || {}).filter(function (k) {
        return pred.dropped_by_rule[k] > 0;
      }).length;
      rDroppedSub.textContent = "By " + dropRuleCount + " rule" + (dropRuleCount === 1 ? "" : "s");
    }
    var rColl = byId("rules-stat-collapsed");
    if (rColl) {
      rColl.textContent = formatInt(pred.collapsed_series);
    }
    var rCollSub = byId("rules-stat-collapsed-sub");
    if (rCollSub) {
      var collRuleCount = Object.keys(pred.collapsed_by_rule || {}).filter(function (k) {
        return pred.collapsed_by_rule[k] > 0;
      }).length;
      rCollSub.textContent = "By " + collRuleCount + " rule" + (collRuleCount === 1 ? "" : "s");
    }
    var rAfter = byId("rules-stat-after");
    if (rAfter) {
      rAfter.textContent = formatInt(pred.after_series);
    }
    var rAfterSub = byId("rules-stat-after-sub");
    if (rAfterSub) {
      rAfterSub.textContent = Number(pred.reduction_percent || 0).toFixed(1) + "% fewer";
    }

    renderOverflow(ingest);

    if (workspaceReadOnly()) {
      renderSnapshotHistoryStatus();
    } else {
      renderHistoryStatus(data.history);
    }
    renderForwardingStatus(data.forwarding, ingest);
    renderSnapshotState(data.workspace);
    renderRulesSummaryBadges();
    renderCollisions(pred.collision_warnings || []);
  }

  function renderRulesSummaryBadges() {
    var rules = (state.ruleset && state.ruleset.rules) || [];
    var enabledCount = 0;
    var hasAllowlist = false;
    for (var i = 0; i < rules.length; i++) {
      if (rules[i].enabled) {
        enabledCount++;
        if (rules[i].kind === "keep_metrics") {
          hasAllowlist = true;
        }
      }
    }
    var tabCount = byId("rules-tab-count");
    if (tabCount) {
      tabCount.textContent = String(enabledCount);
    }
    var revLabel = byId("rules-rev-label");
    if (revLabel) {
      revLabel.textContent = "Revision " + state.rulesRevision;
    }
    var outSub = byId("output-rev-sub");
    if (outSub) {
      outSub.textContent = "Generated from rules revision " + state.rulesRevision;
    }
    var allowBanner = byId("banner-allowlist");
    if (allowBanner) {
      allowBanner.hidden = !hasAllowlist;
    }
  }

  function renderCollisions(warnings) {
    var box = byId("rules-collisions");
    var list = byId("rules-collisions-list");
    if (!box || !list) {
      return;
    }
    list.replaceChildren();
    if (!warnings || warnings.length === 0) {
      box.hidden = true;
      return;
    }
    warnings.forEach(function (cw) {
      list.append(
        el(
          "div",
          "",
          cw.metric +
            ": " +
            formatInt(cw.series_count) +
            " collapsed series after dropping [" +
            (cw.dropped_labels || []).join(", ") +
            "]"
        )
      );
    });
    box.hidden = false;
  }

  /* Overview metrics table & series-share bar */
  function formatAffectingRulesText(affecting) {
    if (!Array.isArray(affecting) || affecting.length === 0) {
      return "";
    }
    var orders = affecting.map(function (r) {
      return String(r.order);
    });
    if (orders.length === 1) {
      return "by rule " + orders[0];
    }
    return "by rules " + orders.join(", ");
  }

  function renderSeriesShareBar(items, totalMetrics) {
    var sec = byId("series-share-section");
    var bar = byId("series-share-bar");
    var legend = byId("series-share-legend");
    if (!sec || !bar || !legend) {
      return;
    }
    if (!items || items.length === 0 || state.metrics.q || state.metrics.type || state.metrics.outcome !== "all") {
      sec.hidden = true;
      return;
    }
    var sorted = items.slice().sort(function (a, b) {
      return (b.percent_of_total || 0) - (a.percent_of_total || 0);
    });
    var top = sorted.slice(0, 3);
    var sumPct = 0;
    bar.replaceChildren();
    legend.replaceChildren();

    top.forEach(function (m, idx) {
      var pct = Math.max(0, Number(m.percent_of_total || 0));
      sumPct += pct;
      var seg = el("div", "share-bar-seg share-seg-" + idx);
      setStyleProp(seg, "width", Math.min(100, pct).toFixed(1) + "%");
      bar.append(seg);

      var leg = el("span");
      var dot = el("span", "share-dot-" + idx, "\u25A0 ");
      dot.setAttribute("aria-hidden", "true");
      leg.append(dot, m.name + " " + pct.toFixed(1) + "%");
      legend.append(leg);
    });

    var remPct = Math.max(0, 100 - sumPct);
    var otherCount = Math.max(0, (totalMetrics || items.length) - top.length);
    if (otherCount > 0 && remPct > 0.05) {
      var otherSeg = el("div", "share-bar-seg share-seg-other");
      setStyleProp(otherSeg, "width", remPct.toFixed(1) + "%");
      bar.append(otherSeg);

      var oLeg = el("span");
      var oDot = el("span", "share-dot-other", "\u25A0 ");
      oDot.setAttribute("aria-hidden", "true");
      oLeg.append(oDot, formatInt(otherCount) + " others " + remPct.toFixed(1) + "%");
      legend.append(oLeg);
    }
    sec.hidden = false;
  }

  function updateSelectionBar() {
    var bar = byId("metrics-selection-bar");
    var countEl = byId("metrics-selection-count");
    if (!bar || !countEl) {
      return;
    }
    var selected = Object.keys(state.selectedMetrics).filter(function (k) {
      return Boolean(state.selectedMetrics[k]);
    });
    if (selected.length === 0) {
      bar.hidden = true;
      var selectAll = byId("metrics-select-all");
      if (selectAll) {
        selectAll.checked = false;
      }
      return;
    }
    countEl.textContent =
      selected.length + (selected.length === 1 ? " metric selected" : " metrics selected");
    bar.hidden = false;
  }

  function renderMetricsTable(resp) {
    state.metrics.total = resp.total;
    state.metrics.items = resp.items || [];

    var empty = byId("metrics-empty");
    var wrap = byId("metrics-table-wrap");
    var hasFilters = Boolean(
      state.metrics.q || state.metrics.type || state.metrics.outcome !== "all" || state.metrics.overflow === "only"
    );
    var totalCaptured = state.summary ? state.summary.ingest.metric_count : resp.total;
    if (totalCaptured === 0 && !hasFilters) {
      if (empty) {
        empty.hidden = false;
      }
      if (wrap) {
        wrap.hidden = true;
      }
    } else {
      if (empty) {
        empty.hidden = true;
      }
      if (wrap) {
        wrap.hidden = false;
      }
    }

    var countLbl = byId("metrics-count-label");
    if (countLbl) {
      countLbl.textContent = formatInt(resp.total) + (resp.total === 1 ? " metric" : " metrics");
    }
    renderSeriesShareBar(state.metrics.items, totalCaptured);

    var tbody = byId("metrics-tbody");
    tbody.replaceChildren();
    if (state.metrics.items.length === 0) {
      var emptyRow = el("tr");
      var td = el("td", "meta", "No metrics match the current filter.");
      td.setAttribute("colspan", "8");
      emptyRow.append(td);
      tbody.append(emptyRow);
    } else {
      state.metrics.items.forEach(function (m) {
        var tr = el("tr", "row-clickable");
        if (state.selectedMetrics[m.name]) {
          tr.classList.add("row-selected");
        }
        tr.addEventListener("click", function (ev) {
          var target = ev && ev.target;
          if (
            target &&
            (target.tagName === "INPUT" || target.tagName === "BUTTON" || target.tagName === "A")
          ) {
            return;
          }
          openMetricDetail(m.metric_id, true);
        });

        var checkTd = el("td", "col-check");
        var cb = el("input");
        cb.type = "checkbox";
        cb.checked = Boolean(state.selectedMetrics[m.name]);
        cb.setAttribute("data-select-metric", m.name);
        cb.setAttribute("aria-label", "Select " + m.name);
        cb.addEventListener("change", function () {
          if (cb.checked) {
            state.selectedMetrics[m.name] = true;
            tr.classList.add("row-selected");
          } else {
            delete state.selectedMetrics[m.name];
            tr.classList.remove("row-selected");
          }
          updateSelectionBar();
        });
        checkTd.append(cb);

        var nameTd = el("td", "mono-cell");
        var link = el("a", "metric-link", m.name);
        link.setAttribute("href", "#metric/" + m.metric_id);
        link.addEventListener("click", function (ev) {
          ev.preventDefault();
          openMetricDetail(m.metric_id, true);
        });
        nameTd.append(link);
        if (m.help) {
          nameTd.append(el("span", "metric-help-inline", m.help));
        }

        var anomalies = el("span", "badge-group");
        var hasAnom = false;
        if (m.out_of_order_samples > 0) {
          anomalies.append(el("span", "mini-badge mini-badge-warn", "OOO:" + m.out_of_order_samples));
          hasAnom = true;
        }
        if (m.duplicate_timestamp_samples > 0) {
          anomalies.append(
            el("span", "mini-badge mini-badge-warn", "DUP:" + m.duplicate_timestamp_samples)
          );
          hasAnom = true;
        }
        if (m.overflowing) {
          var ovfText = hasEstimate(m.overflow_estimated_series)
            ? (m.overflow_estimate_partial ? "\u2265" : "~") + formatCompactCount(m.overflow_estimated_series)
            : "not estimated";
          var ovfBadge = el("span", "mini-badge mini-badge-warn", "\u25C6 OVERFLOW " + ovfText);
          ovfBadge.title = hasEstimate(m.overflow_estimated_series)
            ? (m.overflow_estimate_partial ? "At least " : "About ") +
              formatInt(m.overflow_estimated_series) +
              " series not captured (" +
              (m.overflow_reason || "overflow") +
              ")"
            : "Series not captured; count not estimated (" + (m.overflow_reason || "overflow") + ")";
          anomalies.append(ovfBadge);
          hasAnom = true;
        } else if (m.overflow_samples > 0) {
          anomalies.append(el("span", "mini-badge mini-badge-warn", "OVF:" + m.overflow_samples));
          hasAnom = true;
        }
        if (hasAnom) {
          nameTd.append(anomalies);
        }

        var typeText = m.has_native_histogram ? m.type + " \u00b7 native" : m.type;
        var typeTd = el("td", "type-text", typeText);

        var seriesTd = el("td", "col-num", formatInt(m.active_series));

        var shareTd = el("td", "col-num");
        var pctVal = Math.max(0, Math.min(100, Number(m.percent_of_total || 0)));
        var track = el("span", "mini-bar-track");
        var fill = el("span", "mini-bar-fill");
        setStyleProp(fill, "width", pctVal.toFixed(1) + "%");
        track.append(fill);
        shareTd.append(track, pctVal.toFixed(1) + "%");

        var dpmTd = el(
          "td",
          "col-num",
          m.estimated_dpm === null || m.estimated_dpm === undefined ? "N/A" : formatFloat(m.estimated_dpm)
        );
        var afterTd = el("td", "col-num", formatInt(m.after_series));

        var rulesTd = el("td", "col-nowrap");
        var outcome = m.rule_outcome || (m.after_series === 0 && m.active_series > 0 ? "dropped" : m.after_series < m.active_series ? "collapsed" : "kept");
        rulesTd.append(outcomeBadge(outcome));
        var affText = formatAffectingRulesText(m.affecting_rules);
        if (affText) {
          rulesTd.append(el("span", "rule-ref-text", affText));
        }
        var hasDropRule =
          outcome === "dropped" ||
          (Array.isArray(m.affecting_rules) &&
            m.affecting_rules.some(function (ar) {
              return ar && ar.kind === "drop_metric";
            })) ||
          ((state.ruleset && state.ruleset.rules) || []).some(function (r) {
            return (
              r &&
              r.enabled &&
              r.kind === "drop_metric" &&
              r.match_type === "exact" &&
              r.metric === m.name
            );
          });
        if (hasDropRule) {
          var keepBtn = el("button", "btn btn-sm rule-keep-inline", "Keep");
          keepBtn.type = "button";
          keepBtn.addEventListener("click", function (ev) {
            stopEv(ev);
            actionKeepMetric(m.name);
          });
          rulesTd.append(keepBtn);
        }

        tr.append(checkTd, nameTd, typeTd, seriesTd, shareTd, dpmTd, afterTd, rulesTd);
        tbody.append(tr);
      });
    }

    var totalPages = Math.max(1, Math.ceil(resp.total / state.metrics.limit));
    byId("metrics-page-info").textContent = "Page " + state.metrics.page + " of " + totalPages;
    byId("metrics-prev").disabled = state.metrics.page <= 1;
    byId("metrics-next").disabled = state.metrics.page >= totalPages;
    updateSelectionBar();
  }

  /* Full-Page Metric Detail */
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
    var active = Number((metric && metric.active_series) || 0);
    var best = null;
    for (var i = 0; i < labels.length; i++) {
      var l = labels[i];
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
    for (var j = labels.length - 1; j >= 0; j--) {
      var cand = labels[j];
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
    var sel = formatMetricSelector(metric.name);
    if (metric.has_native_histogram) {
      var nativeGroup = pickDefaultGroupLabel(metric, labels, false);
      var nativeBy = nativeGroup && LEGACY_LABEL_RE.test(nativeGroup) ? " by (" + nativeGroup + ")" : "";
      if (useRawFallback) {
        return "histogram_quantile(0.95, sum" + nativeBy + " (" + sel + "))";
      }
      return "histogram_quantile(0.95, sum" + nativeBy + " (rate(" + sel + "[5m])))";
    }
    if (isClassicHistogramBucket(metric)) {
      var bucketGroup = pickDefaultGroupLabel(metric, labels, true);
      var bucketBy =
        bucketGroup && LEGACY_LABEL_RE.test(bucketGroup)
          ? " by (le, " + bucketGroup + ")"
          : " by (le)";
      if (useRawFallback) {
        return "histogram_quantile(0.95, sum" + bucketBy + " (" + sel + "))";
      }
      return "histogram_quantile(0.95, sum" + bucketBy + " (rate(" + sel + "[5m])))";
    }
    if (metric.type === "counter" || metric.type === "histogram") {
      var groupLabel = pickDefaultGroupLabel(metric, labels, false);
      var byClause = groupLabel && LEGACY_LABEL_RE.test(groupLabel) ? " by (" + groupLabel + ")" : "";
      if (useRawFallback) {
        return byClause ? "sum" + byClause + " (" + sel + ")" : sel;
      }
      return byClause ? "sum" + byClause + " (rate(" + sel + "[5m]))" : "rate(" + sel + "[5m])";
    }
    return sel;
  }

  function updateMetricRangeButtons() {
    var cfgSec =
      state.summary && state.summary.history && state.summary.history.configured_retention_seconds
        ? state.summary.history.configured_retention_seconds
        : 3600;
    document.querySelectorAll(".metric-range-btn").forEach(function (btn) {
      var val = Number(btn.getAttribute("data-range") || 3600);
      var exceeds = cfgSec > 0 && val > cfgSec && val > 900;
      btn.disabled = exceeds;
      btn.setAttribute("aria-pressed", val === state.metricDetail.rangeSec ? "true" : "false");
    });
  }

  function updateMetricModeButtons() {
    document.querySelectorAll(".metric-mode-btn").forEach(function (btn) {
      var mode = btn.getAttribute("data-rule-mode");
      btn.setAttribute("aria-pressed", mode === state.metricDetail.ruleMode ? "true" : "false");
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

  function renderStatsTable(tbodyId, wrapId, formatted, chartHandle) {
    var tbody = byId(tbodyId);
    var wrap = byId(wrapId);
    if (!tbody || !wrap) {
      return;
    }
    tbody.replaceChildren();
    if (!formatted || !formatted.series || formatted.series.length === 0) {
      wrap.hidden = true;
      return;
    }
    var rows = [];
    function applyIsolationVisuals(isolatedIdx) {
      rows.forEach(function (row, idx) {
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

    formatted.series.forEach(function (s, idx) {
      var tr = el("tr", "row-clickable");
      tr.setAttribute("tabindex", "0");
      function toggleIsolate() {
        if (chartHandle && typeof chartHandle.isolateSeries === "function") {
          var nextIso = chartHandle.isolateSeries(idx);
          applyIsolationVisuals(nextIso);
        }
      }
      tr.addEventListener("click", toggleIsolate);
      tr.addEventListener("keydown", function (ev) {
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          toggleIsolate();
        }
      });

      var nameTd = el("td", "mono-cell");
      var sw = el("span", "series-swatch " + (s.swatchClass || "series-swatch-0"), s.dashGlyph || "\u2501");
      sw.setAttribute("aria-hidden", "true");
      nameTd.append(sw, s.label);

      var st = s.stats || {};
      tr.append(
        nameTd,
        el("td", "col-num", formatStatValue(st.min)),
        el("td", "col-num", formatStatValue(st.avg)),
        el("td", "col-num", formatStatValue(st.max)),
        el("td", "col-num", formatStatValue(st.latest))
      );
      rows.push(tr);
      tbody.append(tr);
    });
    wrap.hidden = false;
  }

  function formatBucketBound(raw) {
    var s = String(raw);
    var n = parseFloat(s);
    if (!isFinite(n)) {
      return s;
    }
    if (n === 0) {
      return "0";
    }
    var abs = Math.abs(n);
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
    var metaEl = byId(metaId);
    var tbody = byId(tbodyId);
    if (!metaEl || !tbody) {
      return;
    }
    tbody.replaceChildren();
    if (!hist) {
      metaEl.textContent = "No native histogram sample retained in the active window.";
      return;
    }
    var parts = [];
    if (seriesLabel) {
      parts.push(seriesLabel);
    }
    parts.push("count " + formatBucketBound(hist.count));
    parts.push("sum " + formatBucketBound(hist.sum));
    parts.push("schema " + hist.schema);
    if (hist.timestamp_ms) {
      parts.push(formatAgeMs(hist.timestamp_ms));
    }
    if (truncated) {
      parts.push("buckets truncated to page cap");
    }
    metaEl.textContent = parts.join(" \u00b7 ");

    var buckets = hist.buckets || [];
    if (buckets.length === 0) {
      var trEmpty = el("tr");
      var tdEmpty = el(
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

    var maxCount = 0;
    buckets.forEach(function (b) {
      var c = parseFloat(b[3]);
      if (isFinite(c) && c > maxCount) {
        maxCount = c;
      }
    });

    buckets.forEach(function (b) {
      var tr = el("tr");
      var left = formatBucketBound(b[1]);
      var right = formatBucketBound(b[2]);
      var cntNum = parseFloat(b[3]);
      var pct = maxCount > 0 && isFinite(cntNum) ? Math.max(1, (cntNum / maxCount) * 100) : 0;

      var rangeTd = el("td", "mono-cell col-nowrap", left + " \u2013 " + right);
      var barTd = el("td");
      var track = el("span", "bucket-bar-track");
      var fill = el("span", "bucket-bar-fill");
      setStyleProp(fill, "width", pct.toFixed(1) + "%");
      track.append(fill);
      barTd.append(track);
      var cntTd = el("td", "col-num", isFinite(cntNum) ? formatInt(cntNum) : String(b[3]));

      tr.append(rangeTd, barTd, cntTd);
      tbody.append(tr);
    });
  }

  async function loadMetricDetailChart() {
    var detail = state.metricDetail.data;
    if (!detail) {
      return;
    }
    var seq = ++metricChartSeq;
    var reqEpoch = state.workspaceEpoch;
    var reqMetricId = state.metricDetail.metricId;
    var m = detail.metric;
    var container = byId("metric-chart-container");
    var warnBox = byId("metric-chart-warning");
    var warnText = byId("metric-chart-warning-text");
    var resetBtn = byId("btn-metric-reset-zoom");

    destroyMetricChart();
    state.metricDetail.zoomed = false;
    if (resetBtn) {
      resetBtn.disabled = true;
    }

    var queryStr = buildDefaultMetricQuery(m, detail.labels, false);
    byId("metric-chart-query").textContent = queryStr;
    byId("metric-chart-title").textContent =
      m.has_native_histogram || isClassicHistogramBucket(m)
        ? "p95 latency over time"
        : m.type === "counter" || m.type === "histogram"
          ? "Rate over time"
          : "Value over time";
    byId("metric-chart-caption").textContent =
      "Default query for " + m.type + ". Click Open in Explore to customise.";

    if (currentSnapshot()) {
      warnText.textContent = SNAPSHOT_HISTORY_OFF;
      warnBox.hidden = false;
      container.replaceChildren(el("div", "chart-empty-note", "An imported snapshot has no sample history."));
      byId("metric-chart-stats-wrap").hidden = true;
      return;
    }
    var histEnabled = !(state.summary && state.summary.history && !state.summary.history.enabled);
    if (!histEnabled) {
      warnText.textContent =
        "History is off (-history-retention=0s), so charts have no time-series data. Restart with retention > 0s.";
      warnBox.hidden = false;
      container.replaceChildren(el("div", "chart-empty-note", "Sample history is disabled."));
      byId("metric-chart-stats-wrap").hidden = true;
      return;
    }

    var nowSec = Math.floor(Date.now() / 1000);
    var startSec = nowSec - state.metricDetail.rangeSec;
    var step = computeAutoStep(state.metricDetail.rangeSec);

    try {
      var resp = await promPost("query_range", {
        query: queryStr,
        start: startSec,
        end: nowSec,
        step: step,
        rule_mode: state.metricDetail.ruleMode
      });
      if (
        !isCurrentWorkspace(reqEpoch) ||
        state.metricDetail.metricId !== reqMetricId ||
        seq !== metricChartSeq ||
        state.activeTab !== "metric"
      ) {
        return;
      }
      var result = (resp && resp.data && resp.data.result) || [];
      if (result.length === 0 && (m.type === "counter" || m.has_native_histogram || m.type === "histogram")) {
        var fallbackQuery = buildDefaultMetricQuery(m, detail.labels, true);
        var fbResp = await promPost("query_range", {
          query: fallbackQuery,
          start: startSec,
          end: nowSec,
          step: step,
          rule_mode: state.metricDetail.ruleMode
        });
        if (
          !isCurrentWorkspace(reqEpoch) ||
          state.metricDetail.metricId !== reqMetricId ||
          seq !== metricChartSeq ||
          state.activeTab !== "metric"
        ) {
          return;
        }
        var fbRes = (fbResp && fbResp.data && fbResp.data.result) || [];
        if (fbRes.length > 0) {
          resp = fbResp;
          result = fbRes;
          byId("metric-chart-query").textContent = fallbackQuery;
          byId("metric-chart-caption").textContent =
            "Showing raw values because fewer than two rate samples exist in this window.";
        }
      }

      var warnings = (resp && resp.warnings) || [];
      var warnMsgs = warnings.slice();
      if (state.metricDetail.ruleMode === "after" && m.after_series < m.active_series) {
        warnMsgs.unshift(
          formatInt(m.active_series) +
            " series become " +
            formatInt(m.after_series) +
            " after rules. Collapsed series are not summed: one sample wins per timestamp, previewing relabelling rather than Adaptive Metrics aggregation."
        );
      }
      if (warnMsgs.length > 0) {
        warnText.textContent = warnMsgs.join(" ");
        warnBox.hidden = false;
      } else {
        warnBox.hidden = true;
      }

      if (window.CardiscopeCharts && result.length > 0) {
        var formatted = window.CardiscopeCharts.formatPromMatrixToUPlot(result);
        destroyMetricChart();
        var handle = window.CardiscopeCharts.renderTimeSeries(container, formatted, {
          height: 240,
          onZoom: function () {
            state.metricDetail.zoomed = true;
            if (resetBtn) {
              resetBtn.disabled = false;
            }
          }
        });
        state.metricDetail.chartHandle = handle;
        renderStatsTable("metric-chart-stats-tbody", "metric-chart-stats-wrap", formatted, handle);
      } else {
        destroyMetricChart();
        container.replaceChildren(
          el("div", "chart-empty-note", "No time-series points available in this window.")
        );
        byId("metric-chart-stats-wrap").hidden = true;
      }
    } catch (err) {
      if (
        !isCurrentWorkspace(reqEpoch) ||
        state.metricDetail.metricId !== reqMetricId ||
        seq !== metricChartSeq ||
        state.activeTab !== "metric"
      ) {
        return;
      }
      warnText.textContent = "Chart query failed: " + err.message;
      warnBox.hidden = false;
      container.replaceChildren(el("div", "chart-empty-note", "Unable to render chart."));
      byId("metric-chart-stats-wrap").hidden = true;
    }
  }

  function parseMatchersInput(raw) {
    var s = String(raw || "").trim();
    if (!s) {
      return [];
    }
    var out = [];
    var cur = "";
    var inQuote = false;
    var escaped = false;
    for (var i = 0; i < s.length; i++) {
      var ch = s[i];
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

  async function loadMetricDetailSeries() {
    var detail = state.metricDetail.data;
    if (!detail) {
      return;
    }
    var seq = ++state.metricDetail.seriesSeq;
    var reqEpoch = state.workspaceEpoch;
    var reqMetricId = state.metricDetail.metricId;
    var tbody = byId("metric-series-tbody");
    var infoEl = byId("metric-series-info");
    var histSection = byId("metric-histogram-section");
    var exSection = byId("metric-exemplar-section");

    var body = {
      metric: detail.metric.name,
      rule_mode: state.metricDetail.ruleMode,
      page: state.metricDetail.seriesPage,
      limit: state.metricDetail.seriesLimit
    };
    var matchers = parseMatchersInput(state.metricDetail.seriesMatcher);
    if (matchers.length > 0) {
      body.matchers = matchers;
    }

    try {
      var resp = await apiFetch("/api/v1/history/series", {
        method: "POST",
        json: body
      });
      if (
        !isCurrentWorkspace(reqEpoch) ||
        state.metricDetail.metricId !== reqMetricId ||
        seq !== state.metricDetail.seriesSeq ||
        state.activeTab !== "metric"
      ) {
        return;
      }
      var items = (resp && resp.items) || [];
      renderSeriesOverflowNote(resp);
      state.metricDetail.seriesTotal = Number(resp.total || 0);
      state.metricDetail.seriesItems = items;

      var startIdx = items.length === 0 ? 0 : (resp.page - 1) * resp.limit + 1;
      var endIdx = (resp.page - 1) * resp.limit + items.length;
      infoEl.textContent =
        startIdx + "\u2013" + endIdx + " of " + formatInt(resp.total);
      var totalPages = Math.max(1, Math.ceil(resp.total / resp.limit));
      byId("metric-series-prev").disabled = resp.page <= 1;
      byId("metric-series-next").disabled = resp.page >= totalPages;

      tbody.replaceChildren();
      if (items.length === 0) {
        var trEmpty = el("tr");
        var tdEmpty = el("td", "meta", "No retained series match the filter.");
        tdEmpty.setAttribute("colspan", "5");
        trEmpty.append(tdEmpty);
        tbody.append(trEmpty);
      } else {
        items.forEach(function (it) {
          var tr = el("tr");
          var latestText = "-";
          if (it.latest_histogram) {
            latestText =
              "count=" +
              formatBucketBound(it.latest_histogram.count) +
              " sum=" +
              formatBucketBound(it.latest_histogram.sum);
          } else if (it.latest_value !== null && it.latest_value !== undefined) {
            latestText = String(it.latest_value);
          }
          var ruleTd = el("td");
          ruleTd.append(outcomeBadge(it.rule_outcome || "kept"));

          tr.append(
            el("td", "mono-cell", formatLabelMap(it.labels, true)),
            el("td", "", it.active_in_catalogue ? "Active" : "History only"),
            ruleTd,
            el("td", "col-num", latestText),
            el("td", "col-num", it.last_timestamp_ms ? formatAgeMs(it.last_timestamp_ms) : "-")
          );
          tbody.append(tr);
        });
      }

      // Native histogram bucket distribution view
      var histItems = items.filter(function (it) {
        return Boolean(it.latest_histogram);
      });
      state.metricDetail.histogramItems = histItems;
      if (detail.metric.has_native_histogram || histItems.length > 0) {
        histSection.hidden = false;
        var sel = byId("metric-histogram-series");
        sel.replaceChildren();
        histItems.forEach(function (it, idx) {
          var opt = el("option", "", formatLabelMap(it.labels, true));
          opt.value = String(idx);
          sel.append(opt);
        });
        state.metricDetail.selectedHistIdx = 0;
        if (histItems.length > 0) {
          var firstHist = histItems[0];
          byId("md-stat-fourth-label").textContent = "Bucket schema";
          byId("md-stat-fourth-val").textContent = String(firstHist.latest_histogram.schema);
          byId("md-stat-fourth-sub").textContent = "Latest native histogram sample";
          renderHistogramBucketsTable(
            "metric-histogram-meta",
            "metric-histogram-tbody",
            firstHist.latest_histogram,
            Boolean(firstHist.buckets_truncated),
            formatLabelMap(firstHist.labels, true)
          );
        } else {
          renderHistogramBucketsTable("metric-histogram-meta", "metric-histogram-tbody", null, false, "");
        }
      } else {
        histSection.hidden = true;
      }

      // Latest exemplar
      var exItem = null;
      for (var i = 0; i < items.length; i++) {
        if (items[i].latest_exemplar) {
          exItem = items[i].latest_exemplar;
          break;
        }
      }
      if (exItem) {
        var exParts = ["value " + exItem.value];
        if (exItem.timestamp_ms) {
          exParts.push(formatAgeMs(exItem.timestamp_ms));
        }
        var exLabels = exItem.labels || {};
        Object.keys(exLabels)
          .sort()
          .forEach(function (k) {
            exParts.push(k + " " + exLabels[k]);
          });
        byId("metric-exemplar-body").textContent = exParts.join(" \u00b7 ");
        exSection.hidden = false;
      } else {
        exSection.hidden = true;
      }
    } catch (err) {
      if (
        !isCurrentWorkspace(reqEpoch) ||
        state.metricDetail.metricId !== reqMetricId ||
        seq !== state.metricDetail.seriesSeq ||
        state.activeTab !== "metric"
      ) {
        return;
      }
      infoEl.textContent = "Unavailable";
      renderSeriesOverflowNote(null);
      tbody.replaceChildren();
      var trErr = el("tr");
      var tdErr = el("td", "meta", err.message || "History series unavailable.");
      tdErr.setAttribute("colspan", "5");
      trErr.append(tdErr);
      tbody.append(trErr);
      histSection.hidden = true;
      exSection.hidden = true;
    }
  }

  function renderMetricDetailLabels(detail) {
    var m = detail.metric;
    var container = byId("metric-detail-labels");
    container.replaceChildren();
    if (!detail.labels || detail.labels.length === 0) {
      container.append(el("p", "meta", "No labels other than __name__ observed on active series."));
      return;
    }

    var wrap = el("div", "table-wrap");
    var table = el("table", "data-table");
    var thead = el("thead");
    var htr = el("tr");
    htr.append(
      el("th", "col-check", "Keep"),
      el("th", "", "Label"),
      el("th", "col-num", "Distinct"),
      el("th", "", "Most common values"),
      el("th", "col-num", "Action")
    );
    thead.append(htr);

    var tbody = el("tbody");
    detail.labels.forEach(function (ls) {
      var tr = el("tr");

      var checkTd = el("td", "col-check");
      var cb = el("input");
      cb.type = "checkbox";
      cb.checked = !state.metricDetail.uncheckedLabels.has(ls.name);
      cb.setAttribute("data-keep-label", ls.name);
      cb.setAttribute("aria-label", "Keep " + ls.name);
      cb.addEventListener("change", function () {
        if (cb.checked) {
          state.metricDetail.uncheckedLabels.delete(ls.name);
        } else {
          state.metricDetail.uncheckedLabels.add(ls.name);
        }
      });
      checkTd.append(cb);

      var nameTd = el("td", "mono-cell", ls.name);
      var distTd = el("td", "col-num", formatInt(ls.distinct_values));

      var valsTd = el("td");
      var topVals = ls.top_values || [];
      var expanded = Boolean(state.metricDetail.expandedLabels[ls.name]);
      var isOneToOne =
        m.active_series >= 20 &&
        ls.distinct_values >= m.active_series &&
        !expanded;

      if (isOneToOne) {
        var warnSummary = el("div", "label-values-summary");
        var warnLeft = el("span", "");
        warnLeft.append(statusBadge("warn", "\u25C6", "WARN"), " One series per value. Samples hidden");
        var showOneBtn = el("button", "btn btn-sm btn-ghost", "Show 20");
        showOneBtn.type = "button";
        showOneBtn.setAttribute("data-expand-label", ls.name);
        showOneBtn.setAttribute("aria-expanded", "false");
        showOneBtn.addEventListener("click", function () {
          state.metricDetail.expandedLabels[ls.name] = true;
          renderMetricDetailLabels(detail);
        });
        warnSummary.append(warnLeft, showOneBtn);
        valsTd.append(warnSummary);
      } else if (topVals.length === 0) {
        valsTd.append(el("span", "meta", "-"));
      } else {
        var previewParts = topVals.slice(0, 3).map(function (tv) {
          return tv.value === "" ? '"" (empty)' : tv.value;
        });
        var extraCount = Math.max(0, Number(ls.distinct_values || topVals.length) - previewParts.length);
        var summaryStr =
          previewParts.join(" \u00b7 ") +
          (extraCount > 0 ? " \u00b7 +" + formatInt(extraCount) : "");

        var summaryRow = el("div", "label-values-summary");
        summaryRow.append(el("span", "label-values-summary-text", summaryStr));
        var toggleBtn = el("button", "btn btn-sm btn-ghost", expanded ? "Hide values" : "Show values");
        toggleBtn.type = "button";
        toggleBtn.setAttribute("data-expand-label", ls.name);
        toggleBtn.setAttribute("aria-expanded", expanded ? "true" : "false");
        toggleBtn.addEventListener("click", function () {
          if (state.metricDetail.expandedLabels[ls.name]) {
            delete state.metricDetail.expandedLabels[ls.name];
          } else {
            state.metricDetail.expandedLabels[ls.name] = true;
          }
          renderMetricDetailLabels(detail);
        });
        summaryRow.append(toggleBtn);
        valsTd.append(summaryRow);

        if (expanded) {
          var topList = el("div", "top-values-list");
          topVals.forEach(function (tv) {
            var vRow = el("div", "top-value-row");
            var vLeft = el(
              "span",
              "",
              (tv.value === "" ? '"" (empty)' : tv.value) + " (" + formatInt(tv.series_count) + ")"
            );
            var dropValBtn = el("button", "btn btn-sm", "Drop series matching value");
            dropValBtn.type = "button";
            dropValBtn.addEventListener("click", function () {
              actionDropSeriesValue(ls.name, tv.value);
            });
            vRow.append(vLeft, dropValBtn);
            topList.append(vRow);
          });
          valsTd.append(topList);
        }
      }

      var actTd = el("td", "actions-cell");
      var dropLblBtn = el("button", "btn btn-sm btn-danger", "Drop label on this metric");
      dropLblBtn.type = "button";
      dropLblBtn.addEventListener("click", function () {
        actionDropMetricLabel(m.name, ls.name);
      });
      actTd.append(dropLblBtn);

      tr.append(checkTd, nameTd, distTd, valsTd, actTd);
      tbody.append(tr);
    });

    table.append(thead, tbody);
    wrap.append(table);
    container.append(wrap);
  }

  function setMetricDetailActionsEnabled(enabled) {
    [
      "btn-metric-explore",
      "btn-metric-toggle-drop",
      "btn-metric-drop-top-label",
      "btn-keep-selected-labels",
      "btn-metric-labels-dryrun"
    ].forEach(function (id) {
      var btn = byId(id);
      if (btn) {
        btn.disabled = !enabled;
      }
    });
    document.querySelectorAll(".metric-mode-btn").forEach(function (btn) {
      btn.disabled = !enabled;
    });
    if (!enabled) {
      document.querySelectorAll(".metric-range-btn").forEach(function (btn) {
        btn.disabled = true;
      });
      ["btn-metric-reset-zoom", "metric-series-prev", "metric-series-next"].forEach(function (id) {
        var btn = byId(id);
        if (btn) {
          btn.disabled = true;
        }
      });
    }
    var filterForm = byId("metric-series-filter-form");
    if (filterForm) {
      var filterBtn = filterForm.querySelector("button");
      if (filterBtn) {
        filterBtn.disabled = !enabled;
      }
    }
  }

  function resetMetricDetailView(titleText, crumbText, messageText) {
    state.metricDetail.data = null;
    state.metricDetail.zoomed = false;
    state.metricDetail.seriesTotal = 0;
    state.metricDetail.seriesItems = [];
    state.metricDetail.histogramItems = [];
    metricChartSeq++;
    state.metricDetail.seriesSeq++;
    destroyMetricChart();

    var titleEl = byId("metric-detail-title");
    if (titleEl) {
      titleEl.textContent = titleText || "";
    }
    var crumbEl = byId("metric-detail-crumb");
    if (crumbEl) {
      crumbEl.textContent = crumbText || "";
    }
    ["md-stat-active", "md-stat-after", "md-stat-dpm", "md-stat-fourth-val"].forEach(function (id) {
      var node = byId(id);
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
    ].forEach(function (id) {
      var node = byId(id);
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
    ].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.hidden = true;
      }
    });
    ["metric-series-tbody", "metric-histogram-tbody", "metric-chart-stats-tbody"].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.replaceChildren();
      }
    });
    var chartBox = byId("metric-chart-container");
    if (chartBox) {
      chartBox.replaceChildren(el("div", "chart-empty-note", messageText || ""));
    }
    var labelsBox = byId("metric-detail-labels");
    if (labelsBox) {
      labelsBox.replaceChildren(el("p", "meta", messageText || ""));
    }
    setMetricDetailActionsEnabled(false);
  }

  // renderMetricOverflowLine adds the overflow warning and the flag to raise
  // to Metric Detail's Active series card.
  function renderMetricOverflowLine(m) {
    var line = byId("md-stat-active-overflow");
    if (!line) {
      return;
    }
    if (!m || !m.overflowing) {
      line.hidden = true;
      line.replaceChildren();
      return;
    }
    var what = hasEstimate(m.overflow_estimated_series)
      ? (m.overflow_estimate_partial ? "at least " : "about ") + formatInt(m.overflow_estimated_series) + " more not captured"
      : "more series not captured (count not estimated)";
    var ov = state.summary && state.summary.ingest && state.summary.ingest.overflow;
    var lim = ov && ov.limits ? ov.limits[m.overflow_reason] : null;
    var fix = "";
    if (lim && lim.flag && lim.raisable) {
      fix = " Raise " + lim.flag + " (" + lim.env + ") above " + formatInt(lim.value) + " and restart.";
    } else if (lim && lim.flag) {
      fix = " " + lim.flag + " is at its maximum and cannot be raised.";
    } else if (lim) {
      fix = " This limit is fixed and cannot be raised.";
    }
    line.replaceChildren(statusBadge("warn", "\u25C6", "WARN"), " " + what + " (" + (m.overflow_reason || "overflow") + ")." + fix);
    line.hidden = false;
  }

  function renderSeriesOverflowNote(resp) {
    var note = byId("metric-series-overflow-note");
    if (!note) {
      return;
    }
    if (currentSnapshot()) {
      note.className = "banner banner-neutral banner-compact";
      note.replaceChildren(
        statusBadge("neutral", "\u25A1", "SNAPSHOT"),
        el("span", "banner-text", "This workspace holds an imported snapshot, which has no sample history, so series have no latest value.")
      );
      note.hidden = false;
      return;
    }
    note.className = "banner banner-warn banner-compact";
    var n = Number((resp && resp.metrics_overflowing) || 0);
    var text = "";
    if (n > 0) {
      text =
        " History is incomplete: " +
        n +
        (n === 1 ? " metric is" : " metrics are") +
        " over a series limit, so " +
        (n === 1 ? "its" : "their") +
        " refused series are not stored in history.";
    } else if (resp && resp.cap_reached) {
      text = " A workspace limit was reached earlier; series it refused are not stored in history.";
    }
    if (!text) {
      note.hidden = true;
      note.replaceChildren();
      return;
    }
    note.replaceChildren(statusBadge("warn", "\u25C6", "WARN"), el("span", "banner-text", text.trim()));
    note.hidden = false;
  }

  function renderMetricDetail(detail) {
    var m = detail.metric;
    byId("metric-detail-title").textContent = m.name;
    var typeDisp = m.has_native_histogram ? "native histogram" : m.type;
    byId("metric-detail-crumb").textContent =
      typeDisp + (m.help ? " \u00b7 " + m.help : "") + (m.unit ? " (" + m.unit + ")" : "");

    byId("md-stat-active").textContent = formatInt(m.active_series);
    byId("md-stat-active-sub").textContent =
      Number(m.percent_of_total || 0).toFixed(1) + "% of all series";
    renderMetricOverflowLine(m);

    byId("md-stat-after").textContent = formatInt(m.after_series);
    var affText = formatAffectingRulesText(m.affecting_rules);
    byId("md-stat-after-sub").textContent = affText
      ? (m.rule_outcome || "kept") + " " + affText
      : "No rule touches this metric";

    if (m.estimated_dpm === null || m.estimated_dpm === undefined) {
      byId("md-stat-dpm").textContent = "N/A";
      byId("md-stat-dpm-sub").textContent = "Single scrape or idle";
    } else {
      byId("md-stat-dpm").textContent = formatFloat(m.estimated_dpm);
      var perSeries = m.active_series > 0 ? m.estimated_dpm / m.active_series : 0;
      byId("md-stat-dpm-sub").textContent = formatFloat(perSeries) + " per series";
    }

    byId("md-stat-fourth-label").textContent = "Labels";
    byId("md-stat-fourth-val").textContent = formatInt((detail.labels || []).length);
    var oneToOneCount = (detail.labels || []).filter(function (l) {
      return m.active_series > 0 && l.distinct_values >= m.active_series;
    }).length;
    byId("md-stat-fourth-sub").textContent =
      oneToOneCount > 0
        ? oneToOneCount + " with a value per series"
        : "Observed on active series";

    // Header action buttons
    var toggleDropBtn = byId("btn-metric-toggle-drop");
    var isDropped = m.rule_outcome === "dropped";
    toggleDropBtn.textContent = isDropped ? "Keep metric" : "Drop metric";

    var topLabelBtn = byId("btn-metric-drop-top-label");
    if (detail.labels && detail.labels.length > 0) {
      var topLbl = detail.labels[0];
      topLabelBtn.textContent = "Drop " + topLbl.name + " label";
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
    var reqEpoch = state.workspaceEpoch;
    var isSameMetric = Boolean(
      state.metricDetail.data &&
      state.metricDetail.data.metric &&
      state.metricDetail.data.metric.metric_id === metricId
    );
    state.metricDetail.metricId = metricId;
    if (!isSameMetric) {
      state.metricDetail.seriesPage = 1;
      state.metricDetail.seriesMatcher = "";
      var matcherInput = byId("metric-series-matcher");
      if (matcherInput) {
        matcherInput.value = "";
      }
      state.metricDetail.expandedLabels = Object.create(null);
      state.metricDetail.uncheckedLabels = new Set();
      resetMetricDetailView("Loading metric...", "", "Loading metric details...");
    }
    switchTab("metric", false);
    if (updateHash) {
      window.location.hash = "#metric/" + metricId;
    }

    try {
      var detail = await apiFetch("/api/v1/metrics/" + metricId + "?top_k=20");
      if (
        !isCurrentWorkspace(reqEpoch) ||
        state.metricDetail.metricId !== metricId ||
        state.activeTab !== "metric"
      ) {
        return;
      }
      state.metricDetail.data = detail;
      renderMetricDetail(detail);
      await Promise.all([loadMetricDetailChart(), loadMetricDetailSeries()]);
    } catch (err) {
      if (!isCurrentWorkspace(reqEpoch) || state.metricDetail.metricId !== metricId) {
        return;
      }
      var errMsg = err && err.message ? err.message : "Failed to load metric detail";
      showToast("Failed to load metric detail: " + errMsg);
      if (!state.metricDetail.data) {
        resetMetricDetailView("Metric unavailable", errMsg, "Failed to load metric detail: " + errMsg);
      }
    }
  }

  /* Explore PromQL workbench */
  function populateExploreExamples() {
    var sel = byId("explore-examples");
    if (!sel) {
      return;
    }
    var prevVal = sel.value;
    sel.replaceChildren(el("option", "", "Choose an example query..."));
    var items = state.metrics.items || [];
    var added = 0;
    for (var i = 0; i < items.length && added < 6; i++) {
      var m = items[i];
      var q;
      var label;
      if (m.has_native_histogram) {
        q = "histogram_quantile(0.95, rate(" + formatMetricSelector(m.name) + "[5m]))";
        label = "p95 " + m.name;
      } else if (isClassicHistogramBucket(m)) {
        q = "histogram_quantile(0.95, sum by (le) (rate(" + formatMetricSelector(m.name) + "[5m])))";
        label = "p95 " + m.name;
      } else if (m.type === "counter" || m.type === "histogram") {
        q = "rate(" + formatMetricSelector(m.name) + "[5m])";
        label = "rate " + m.name;
      } else {
        q = formatMetricSelector(m.name);
        label = m.name;
      }
      var opt = el("option", "", label);
      opt.value = q;
      sel.append(opt);
      added++;
    }
    var countOpt = el("option", "", "Series count per metric");
    countOpt.value = "count by (__name__) ({__name__=~\".+\"})";
    sel.append(countOpt);
    if (prevVal) {
      sel.value = prevVal;
    }
  }

  function updateExploreModeButtons() {
    document.querySelectorAll(".explore-mode-btn").forEach(function (btn) {
      var mode = btn.getAttribute("data-rule-mode");
      btn.setAttribute("aria-pressed", mode === state.explore.ruleMode ? "true" : "false");
    });
  }

  function stopExploreAutoRefresh() {
    if (state.explore.refreshTimer) {
      window.clearInterval(state.explore.refreshTimer);
      state.explore.refreshTimer = null;
    }
  }

  function syncExploreAutoRefresh() {
    stopExploreAutoRefresh();
    if (!state.explore.autoRefresh) {
      return;
    }
    state.explore.refreshTimer = window.setInterval(function () {
      if (document.hidden || state.activeTab !== "explore" || state.explore.zoomed) {
        return;
      }
      if ((byId("explore-query-input").value || "").trim()) {
        runExploreQuery();
      }
    }, EXPLORE_REFRESH_MS);
  }

  function mountExploreChart(formatted) {
    var container = byId("explore-chart-container");
    var resetBtn = byId("btn-explore-reset-zoom");
    var metaEl = byId("explore-result-meta");
    if (!container || !formatted || !window.CardiscopeCharts) {
      return;
    }
    destroyExploreChart();
    var handle = window.CardiscopeCharts.renderTimeSeries(container, formatted, {
      height: 300,
      initialBounds: state.explore.zoomBounds || null,
      onZoom: function (z) {
        state.explore.zoomed = true;
        state.explore.zoomBounds = z ? { min: z.startSec, max: z.endSec } : null;
        if (resetBtn) {
          resetBtn.disabled = false;
        }
        if (metaEl) {
          metaEl.textContent = "Zoomed (auto-refresh paused) \u00b7 click Reset zoom";
        }
      }
    });
    state.explore.chartHandle = handle;
    if (resetBtn) {
      resetBtn.disabled = !state.explore.zoomed;
    }
    renderStatsTable("explore-stats-tbody", "explore-stats-wrap", formatted, handle);
  }

  async function runExploreQuery() {
    var seq = ++exploreQuerySeq;
    var reqEpoch = state.workspaceEpoch;
    var queryStr = (byId("explore-query-input").value || "").trim();
    var warnBox = byId("explore-warnings");
    var warnText = byId("explore-warnings-text");
    var errBox = byId("explore-error");
    var errText = byId("explore-error-text");
    var metaEl = byId("explore-result-meta");
    var container = byId("explore-chart-container");
    var instantWrap = byId("explore-instant-wrap");
    var instantBody = byId("explore-instant-tbody");
    var histSec = byId("explore-histogram-section");
    var resetBtn = byId("btn-explore-reset-zoom");

    warnBox.hidden = true;
    errBox.hidden = true;
    instantWrap.hidden = true;
    histSec.hidden = true;

    if (!queryStr) {
      errText.textContent = "Enter a PromQL query expression first.";
      errBox.hidden = false;
      return;
    }
    if (currentSnapshot()) {
      destroyExploreChart();
      warnText.textContent = SNAPSHOT_HISTORY_OFF;
      warnBox.hidden = false;
      metaEl.textContent = "No sample history in an imported snapshot";
      return;
    }

    var rangeSec = Number(byId("explore-range").value || 3600);
    var stepChoice = byId("explore-step").value || "auto";
    var step = stepChoice === "auto" ? computeAutoStep(rangeSec) : stepChoice;
    var nowSec = Math.floor(Date.now() / 1000);
    var startSec = nowSec - rangeSec;

    destroyExploreChart();
    state.explore.zoomed = false;
    state.explore.zoomBounds = null;
    state.explore.lastFormatted = null;
    resetBtn.disabled = true;

    var t0 = Date.now();
    try {
      var resp = await promPost("query_range", {
        query: queryStr,
        start: startSec,
        end: nowSec,
        step: step,
        rule_mode: state.explore.ruleMode
      });
      if (!isCurrentWorkspace(reqEpoch) || seq !== exploreQuerySeq || state.activeTab !== "explore") {
        return;
      }
      var durMs = Date.now() - t0;
      var warnings = (resp && resp.warnings) || [];
      if (warnings.length > 0) {
        warnText.textContent = warnings.join(" ");
        warnBox.hidden = false;
      }

      var data = resp && resp.data;
      var result = (data && data.result) || [];
      var floatSeries = result.filter(function (r) {
        return Array.isArray(r.values) && r.values.length > 0;
      });
      var histSeries = result.filter(function (r) {
        return Array.isArray(r.histograms) && r.histograms.length > 0;
      });

      if (floatSeries.length > 0 && window.CardiscopeCharts) {
        var formatted = window.CardiscopeCharts.formatPromMatrixToUPlot(floatSeries);
        state.explore.lastFormatted = formatted;
        var stepsCount = formatted.data[0] ? formatted.data[0].length : 0;
        metaEl.textContent =
          stepsCount + " steps \u00b7 " + durMs + " ms \u00b7 drag to zoom";
        mountExploreChart(formatted);
      } else if (histSeries.length > 0) {
        destroyExploreChart();
        container.replaceChildren(
          el("div", "chart-empty-note", "Raw native histogram matrix returned; latest buckets shown below.")
        );
        byId("explore-stats-wrap").hidden = true;
        var lastEntry = histSeries[0];
        var lastTuple = lastEntry.histograms[lastEntry.histograms.length - 1];
        var hObj = lastTuple && lastTuple[1];
        if (hObj) {
          histSec.hidden = false;
          renderHistogramBucketsTable(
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
            formatLabelMap(lastEntry.metric, false)
          );
        }
        metaEl.textContent = histSeries.length + " histogram series \u00b7 " + durMs + " ms";
      } else {
        // Fallback to instant query (e.g. scalar expression like 1+1 or instant vector)
        var inst = await promPost("query", {
          query: queryStr,
          time: nowSec,
          rule_mode: state.explore.ruleMode
        });
        if (!isCurrentWorkspace(reqEpoch) || seq !== exploreQuerySeq || state.activeTab !== "explore") {
          return;
        }
        destroyExploreChart();
        var instData = inst && inst.data;
        instantBody.replaceChildren();
        if (instData && instData.resultType === "scalar" && Array.isArray(instData.result)) {
          var sTr = el("tr");
          sTr.append(el("td", "mono-cell", "scalar"), el("td", "col-num", String(instData.result[1])));
          instantBody.append(sTr);
          instantWrap.hidden = false;
          container.replaceChildren(el("div", "chart-empty-note", "Scalar result shown in table below."));
        } else if (instData && instData.resultType === "vector" && Array.isArray(instData.result) && instData.result.length > 0) {
          instData.result.forEach(function (v) {
            var vTr = el("tr");
            var valStr = v.value ? String(v.value[1]) : v.histogram ? "histogram" : "-";
            vTr.append(el("td", "mono-cell", formatLabelMap(v.metric, false)), el("td", "col-num", valStr));
            instantBody.append(vTr);
          });
          instantWrap.hidden = false;
          container.replaceChildren(el("div", "chart-empty-note", "Instant vector shown in table below."));
        } else {
          container.replaceChildren(el("div", "chart-empty-note", "Query returned no samples in this range."));
        }
        byId("explore-stats-wrap").hidden = true;
        metaEl.textContent = durMs + " ms";
      }

      // Load matching exemplars cleanly (best effort, never fails main chart)
      loadExploreExemplars(queryStr, startSec, nowSec, reqEpoch, seq);
    } catch (err) {
      if (!isCurrentWorkspace(reqEpoch) || seq !== exploreQuerySeq || state.activeTab !== "explore") {
        return;
      }
      errText.textContent = err.message || "Query execution failed";
      errBox.hidden = false;
      container.replaceChildren(el("div", "chart-empty-note", "Query failed."));
      byId("explore-stats-wrap").hidden = true;
    }
  }

  async function loadExploreExemplars(queryStr, startSec, endSec, reqEpoch, seq) {
    var tbody = byId("explore-exemplars-tbody");
    if (!tbody) {
      return;
    }
    try {
      var resp = await promPost("query_exemplars", {
        query: queryStr,
        start: startSec,
        end: endSec,
        rule_mode: state.explore.ruleMode
      });
      if (!isCurrentWorkspace(reqEpoch) || seq !== exploreQuerySeq || state.activeTab !== "explore") {
        return;
      }
      var list = (resp && resp.data) || [];
      tbody.replaceChildren();
      var rowsAdded = 0;
      list.forEach(function (entry) {
        var sLbl = formatLabelMap(entry.seriesLabels, false);
        (entry.exemplars || []).forEach(function (ex) {
          var tr = el("tr");
          var exLbls = formatLabelMap(ex.labels, false);
          var ageText = ex.timestamp ? formatAgeMs(Number(ex.timestamp) * 1000) : "-";
          tr.append(
            el("td", "mono-cell", sLbl),
            el("td", "col-num", String(ex.value)),
            el("td", "mono-cell", exLbls),
            el("td", "col-num", ageText)
          );
          tbody.append(tr);
          rowsAdded++;
        });
      });
      if (rowsAdded === 0) {
        var emptyTr = el("tr");
        var emptyTd = el("td", "meta", "No exemplars recorded for this query in the selected range.");
        emptyTd.setAttribute("colspan", "4");
        emptyTr.append(emptyTd);
        tbody.append(emptyTr);
      }
    } catch (_err) {
      if (!isCurrentWorkspace(reqEpoch) || seq !== exploreQuerySeq || state.activeTab !== "explore") {
        return;
      }
      tbody.replaceChildren();
      var tr = el("tr");
      var td = el("td", "meta", "Exemplars unavailable for this expression.");
      td.setAttribute("colspan", "4");
      tr.append(td);
      tbody.append(tr);
    }
  }

  /* Split-Pane Labels View */
  function renderLabelsTable(resp) {
    state.labels.total = resp.total;
    state.labels.items = resp.items || [];

    var navLbl = byId("nav-count-labels");
    if (navLbl) {
      navLbl.textContent = String(resp.total || 0);
    }
    var countLbl = byId("labels-count-label");
    if (countLbl) {
      var mCount = state.summary ? state.summary.ingest.metric_count : 0;
      countLbl.textContent =
        formatInt(resp.total) +
        (resp.total === 1 ? " label across " : " labels across ") +
        formatInt(mCount) +
        (mCount === 1 ? " metric" : " metrics");
    }

    var tbody = byId("labels-tbody");
    tbody.replaceChildren();
    if (state.labels.items.length === 0) {
      var tr = el("tr");
      var td = el("td", "meta", "No labels observed yet.");
      td.setAttribute("colspan", "4");
      tr.append(td);
      tbody.append(tr);
    } else {
      var maxDist = 1;
      state.labels.items.forEach(function (lr) {
        if (lr.distinct_values > maxDist) {
          maxDist = lr.distinct_values;
        }
      });
      var totalSeries = state.summary ? state.summary.ingest.captured_series : 0;

      state.labels.items.forEach(function (lr) {
        var row = el("tr", "row-clickable");
        row.setAttribute("data-label-id", String(lr.label_id));
        if (state.selectedLabelId === lr.label_id) {
          row.classList.add("row-selected");
        }
        row.addEventListener("click", function (ev) {
          var t = ev && ev.target;
          if (t && (t.tagName === "BUTTON" || t.tagName === "A")) {
            return;
          }
          openLabelDetail(lr.label_id);
        });

        var nameTd = el("td", "mono-cell");
        var link = el("a", "metric-link", lr.name);
        link.setAttribute("href", "#labels");
        link.addEventListener("click", function (ev) {
          ev.preventDefault();
          stopEv(ev);
          openLabelDetail(lr.label_id);
        });
        nameTd.append(link);

        var distTd = el("td", "col-num");
        var pct = Math.max(2, Math.min(100, (lr.distinct_values / maxDist) * 100));
        var track = el("span", "mini-bar-track");
        var fill = el("span", "mini-bar-fill");
        setStyleProp(fill, "width", pct.toFixed(0) + "%");
        track.append(fill);
        distTd.append(track, formatInt(lr.distinct_values));

        var metricsTd = el("td", "col-num", formatInt(lr.metric_count));

        var noteTd = el("td");
        if (totalSeries >= 20 && lr.distinct_values >= totalSeries) {
          noteTd.append(statusBadge("warn", "\u25C6", "WARN"), " one series per value");
        }

        row.append(nameTd, distTd, metricsTd, noteTd);
        tbody.append(row);
      });

      if (state.selectedLabelId === null && state.labels.items.length > 0) {
        openLabelDetail(state.labels.items[0].label_id);
      }
    }

    var totalPages = Math.max(1, Math.ceil(resp.total / state.labels.limit));
    byId("labels-page-info").textContent = "Page " + state.labels.page + " of " + totalPages;
    byId("labels-prev").disabled = state.labels.page <= 1;
    byId("labels-next").disabled = state.labels.page >= totalPages;
  }

  async function openLabelDetail(labelId) {
    var reqEpoch = state.workspaceEpoch;
    state.selectedLabelId = labelId;
    var tbody = byId("labels-tbody");
    if (tbody) {
      tbody.querySelectorAll("tr").forEach(function (tr) {
        if (tr.getAttribute("data-label-id") === String(labelId)) {
          tr.classList.add("row-selected");
        } else {
          tr.classList.remove("row-selected");
        }
      });
    }
    try {
      var detail = await apiFetch("/api/v1/labels/" + labelId + "?top_k=20");
      if (!isCurrentWorkspace(reqEpoch)) {
        return;
      }
      state.openLabelDetail = detail;
      renderLabelDetailPane(detail);
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch)) {
        showToast("Failed to load label detail: " + err.message);
      }
    }
  }

  function renderLabelDetailPane(detail) {
    var titleEl = byId("label-detail-title");
    var metaEl = byId("label-detail-meta");
    var dropBtn = byId("btn-label-drop-everywhere");
    var body = byId("label-detail-body");
    if (!titleEl || !metaEl || !body) {
      return;
    }

    titleEl.textContent = detail.label.name;
    var valWord = detail.label.distinct_values === 1 ? " value across " : " values across ";
    var metricTail =
      detail.label.metric_count === 1
        ? " metric. Dropping it everywhere affects the metric below."
        : " metrics. Dropping it everywhere affects every metric below.";
    metaEl.textContent =
      formatInt(detail.label.distinct_values) +
      valWord +
      formatInt(detail.label.metric_count) +
      metricTail;
    if (dropBtn) {
      dropBtn.hidden = false;
    }

    body.replaceChildren();

    // Top values table
    var valWrap = el("div", "table-wrap");
    var valTable = el("table", "data-table");
    var valHead = el("thead");
    var vHtr = el("tr");
    vHtr.append(el("th", "", "Value"), el("th", "col-num", "Series"), el("th", "col-num", "Action"));
    valHead.append(vHtr);
    var valTbody = el("tbody");
    (detail.top_values || []).forEach(function (tv) {
      var tr = el("tr");
      tr.append(
        el("td", "mono-cell", tv.value === "" ? '"" (empty)' : tv.value),
        el("td", "col-num", formatInt(tv.series_count))
      );
      var actTd = el("td", "actions-cell");
      var dropValBtn = el("button", "btn btn-sm", "Drop series matching value");
      dropValBtn.type = "button";
      dropValBtn.addEventListener("click", function () {
        actionDropSeriesValue(detail.label.name, tv.value);
      });
      actTd.append(dropValBtn);
      tr.append(actTd);
      valTbody.append(tr);
    });
    valTable.append(valHead, valTbody);
    valWrap.append(valTable);
    body.append(
      valWrap,
      el(
        "p",
        "helper-note",
        "Top " +
          (detail.top_values || []).length +
          " of " +
          formatInt(detail.label.distinct_values) +
          " shown by series count."
      )
    );

    // Affected metrics table with per-metric Drop on this metric
    var metWrap = el("div", "table-wrap");
    var metTable = el("table", "data-table");
    var metHead = el("thead");
    var mHtr = el("tr");
    mHtr.append(el("th", "", "Affected metric (up to 100)"), el("th", "col-num", ""));
    metHead.append(mHtr);
    var metTbody = el("tbody");
    (detail.metrics || []).forEach(function (metricName) {
      var tr = el("tr");
      tr.append(el("td", "mono-cell", metricName));
      var actTd = el("td", "actions-cell");
      var dropOnBtn = el("button", "btn btn-sm btn-ghost", "Drop on this metric");
      dropOnBtn.type = "button";
      dropOnBtn.addEventListener("click", function () {
        actionDropMetricLabel(metricName, detail.label.name);
      });
      actTd.append(dropOnBtn);
      tr.append(actTd);
      metTbody.append(tr);
    });
    metTable.append(metHead, metTbody);
    metWrap.append(metTable);
    body.append(metWrap);
  }

  /* Rules Workbench */
  function ruleUsesNonLegacyName(r) {
    var names = [];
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
    if (r.target_label && r.target_label.indexOf("$") === -1) {
      names.push(r.target_label);
    }
    for (var i = 0; i < names.length; i++) {
      if (names[i] && !LEGACY_LABEL_RE.test(names[i])) {
        return true;
      }
    }
    return false;
  }

  function describeRule(r) {
    switch (r.kind) {
      case "drop_metric":
        return r.match_type + ": " + r.metric;
      case "keep_metrics":
        return "metrics (" + (r.metrics || []).length + "): " + (r.metrics || []).join(", ");
      case "drop_metric_label":
        return r.match_type + ": " + r.metric + " -> drop label " + r.label;
      case "drop_label":
      case "keep_labels":
        return "regex: " + r.regex;
      case "drop_series":
      case "keep_series":
        return r.label + " =~ /" + r.regex + "/";
      case "replace":
        return (
          "[" +
          (r.source_labels || []).join(", ") +
          "] =~ /" +
          r.regex +
          "/ -> " +
          r.target_label +
          " = " +
          (r.replacement === undefined || r.replacement === null
            ? "$1"
            : JSON.stringify(r.replacement))
        );
      default:
        return r.kind;
    }
  }

  function renderValidationErrors(fieldErrors) {
    var list = byId("rules-errors");
    if (!list) {
      return;
    }
    list.replaceChildren();
    if (!fieldErrors || fieldErrors.length === 0) {
      list.hidden = true;
      return;
    }
    fieldErrors.forEach(function (fe) {
      var prefix = fe.rule_id ? "[" + fe.rule_id + "] " : "";
      list.append(el("li", "", prefix + fe.field + ": " + fe.message));
    });
    list.hidden = false;
  }

  function startEditRule(rule) {
    state.editingRuleId = rule.id;
    byId("add-rule-heading").textContent = "Edit rule";
    byId("btn-submit-rule").textContent = "Save changes";
    byId("btn-cancel-add-rule").hidden = false;
    byId("rule-kind").value = rule.kind;
    updateRuleFormFields();
    byId("rule-metric").value = rule.metric || "";
    byId("rule-match-type").value = rule.match_type || "exact";
    byId("rule-metrics").value = Array.isArray(rule.metrics) ? rule.metrics.join("\n") : "";
    byId("rule-label").value = rule.label || "";
    byId("rule-regex").value = rule.regex || "";
    byId("rule-source-labels").value = Array.isArray(rule.source_labels)
      ? rule.source_labels.join(",")
      : "";
    byId("rule-separator").value = typeof rule.separator === "string" ? rule.separator : "";
    byId("rule-target-label").value = rule.target_label || "";
    byId("rule-replacement").value = typeof rule.replacement === "string" ? rule.replacement : "";
    byId("rule-comment").value = rule.comment || "";
    byId("rule-dryrun-summary").textContent = "";
    byId("rule-kind").focus();
  }

  function cancelEditRule() {
    state.editingRuleId = null;
    byId("add-rule-heading").textContent = "Add rule";
    byId("btn-submit-rule").textContent = "Add rule";
    byId("btn-cancel-add-rule").hidden = true;
    byId("rule-dryrun-summary").textContent = "";
    renderValidationErrors([]);
  }

  function renderRulesList() {
    renderRulesSummaryBadges();
    var container = byId("rules-list");
    if (!container) {
      return;
    }
    container.replaceChildren();
    if (!state.rulesLoaded) {
      return;
    }
    var rules = (state.ruleset && state.ruleset.rules) || [];
    var pred = state.summary ? state.summary.prediction : null;

    if (rules.length === 0) {
      var trEmpty = el("tr");
      var tdEmpty = el(
        "td",
        "meta",
        "No rules configured yet. Use Overview actions, Metric Detail, or Add rule below."
      );
      tdEmpty.setAttribute("colspan", "7");
      trEmpty.append(tdEmpty);
      container.append(trEmpty);
      return;
    }

    rules.forEach(function (r, idx) {
      var ruleId = r.id;
      var tr = el("tr", r.enabled ? "" : "row-disabled");

      // Order + up/down
      var ordTd = el("td", "mono-cell col-nowrap");
      ordTd.append(el("span", "", String(idx + 1) + " "));
      var upBtn = el("button", "btn btn-icon", "\u2191");
      upBtn.type = "button";
      upBtn.setAttribute("aria-label", "Move rule " + (idx + 1) + " up");
      upBtn.disabled = idx === 0;
      upBtn.addEventListener("click", function () {
        enqueueRuleEdit(function (next) {
          var targetIdx = findRuleIndex(next.rules, ruleId, idx);
          if (targetIdx <= 0) {
            return null;
          }
          var tmp = next.rules[targetIdx - 1];
          next.rules[targetIdx - 1] = next.rules[targetIdx];
          next.rules[targetIdx] = tmp;
          return { ruleset: next, toast: "Rule moved up" };
        });
      });
      var downBtn = el("button", "btn btn-icon", "\u2193");
      downBtn.type = "button";
      downBtn.setAttribute("aria-label", "Move rule " + (idx + 1) + " down");
      downBtn.disabled = idx === rules.length - 1;
      downBtn.addEventListener("click", function () {
        enqueueRuleEdit(function (next) {
          var targetIdx = findRuleIndex(next.rules, ruleId, idx);
          if (targetIdx < 0 || targetIdx >= next.rules.length - 1) {
            return null;
          }
          var tmp = next.rules[targetIdx + 1];
          next.rules[targetIdx + 1] = next.rules[targetIdx];
          next.rules[targetIdx] = tmp;
          return { ruleset: next, toast: "Rule moved down" };
        });
      });
      ordTd.append(upBtn, " ", downBtn);

      var kindTd = el("td", "mono-cell col-nowrap", r.kind);
      if (ruleUsesNonLegacyName(r)) {
        kindTd.append(" ", el("span", "mini-badge mini-badge-accent", "UTF-8"));
      }
      var matchTd = el("td", "mono-cell", describeRule(r));
      var commentTd = el("td", "type-text", r.comment || "");

      var effTd = el("td", "col-nowrap");
      var droppedN = pred && pred.dropped_by_rule ? pred.dropped_by_rule[r.id] || 0 : 0;
      var collN = pred && pred.collapsed_by_rule ? pred.collapsed_by_rule[r.id] || 0 : 0;
      if (droppedN > 0) {
        effTd.append(statusBadge("fail", "\u25CF", "DROPPED"), " ", el("span", "mono", formatInt(droppedN) + " dropped"));
      } else if (collN > 0) {
        effTd.append(statusBadge("warn", "\u25C6", "COLLAPSED"), " ", el("span", "mono", formatInt(collN) + " collapsed"));
      } else {
        effTd.append(el("span", "meta", r.enabled ? "0 affected" : "Disabled"));
      }

      var onTd = el("td");
      var toggle = el("input");
      toggle.type = "checkbox";
      toggle.checked = Boolean(r.enabled);
      toggle.setAttribute("aria-label", "Toggle rule " + (idx + 1));
      toggle.addEventListener("change", function () {
        var desired = toggle.checked;
        enqueueRuleEdit(function (next) {
          var targetIdx = findRuleIndex(next.rules, ruleId, idx);
          if (targetIdx < 0) {
            return null;
          }
          next.rules[targetIdx].enabled = desired;
          return { ruleset: next, toast: desired ? "Rule enabled" : "Rule disabled" };
        });
      });
      onTd.append(toggle);

      var actTd = el("td", "actions-cell");
      var editBtn = el("button", "btn btn-sm btn-ghost", "Edit");
      editBtn.type = "button";
      editBtn.addEventListener("click", function () {
        startEditRule(r);
      });
      var delBtn = el("button", "btn btn-sm btn-ghost", "Delete");
      delBtn.type = "button";
      delBtn.addEventListener("click", function () {
        enqueueRuleEdit(function (next) {
          var targetIdx = findRuleIndex(next.rules, ruleId, idx);
          if (targetIdx < 0) {
            return null;
          }
          next.rules.splice(targetIdx, 1);
          return { ruleset: next, toast: "Rule deleted" };
        });
      });
      actTd.append(editBtn, delBtn);

      tr.append(ordTd, kindTd, matchTd, commentTd, effTd, onTd, actTd);
      container.append(tr);
    });
  }

  function findRuleIndex(list, ruleId, fallbackIdx) {
    if (ruleId) {
      for (var i = 0; i < list.length; i++) {
        if (list[i].id === ruleId) {
          return i;
        }
      }
      return -1;
    }
    return fallbackIdx >= 0 && fallbackIdx < list.length ? fallbackIdx : -1;
  }

  function cloneRules() {
    var copy = JSON.parse(JSON.stringify(state.ruleset || { schema_version: 1, rules: [] }));
    copy.schema_version = 1;
    if (!Array.isArray(copy.rules)) {
      copy.rules = [];
    }
    return copy;
  }

  var ruleEditQueue = Promise.resolve();
  var pendingRuleEditsByEpoch = Object.create(null);
  var rulesMutationSeq = 0;
  var needsPostEditRefresh = false;

  function epochPendingEdits(epoch) {
    return pendingRuleEditsByEpoch[epoch] || 0;
  }

  function enqueueRuleEdit(mutatorFn) {
    var editEpoch = state.workspaceEpoch;
    if (!state.rulesLoaded) {
      showToast("Rules are still loading");
      return Promise.resolve(false);
    }
    pendingRuleEditsByEpoch[editEpoch] = epochPendingEdits(editEpoch) + 1;
    rulesMutationSeq++;
    var run = ruleEditQueue.then(async function () {
      try {
        if (!state.rulesLoaded || !isCurrentWorkspace(editEpoch)) {
          return false;
        }
        var current = cloneRules();
        var plan = mutatorFn(current);
        if (!plan || !plan.ruleset) {
          return false;
        }
        if (!state.rulesLoaded || !isCurrentWorkspace(editEpoch)) {
          return false;
        }
        var ok = await saveRules(plan.ruleset, plan.toast, editEpoch);
        if (ok && isCurrentWorkspace(editEpoch)) {
          if (typeof plan.onSuccess === "function") {
            plan.onSuccess();
          }
          needsPostEditRefresh = true;
        }
        return ok;
      } catch (err) {
        if (isCurrentWorkspace(editEpoch)) {
          showToast("Failed to save rules: " + (err && err.message ? err.message : String(err)));
        }
        return false;
      } finally {
        var remaining = Math.max(0, epochPendingEdits(editEpoch) - 1);
        if (remaining === 0) {
          delete pendingRuleEditsByEpoch[editEpoch];
        } else {
          pendingRuleEditsByEpoch[editEpoch] = remaining;
        }
        if (remaining === 0 && needsPostEditRefresh && isCurrentWorkspace(editEpoch)) {
          needsPostEditRefresh = false;
          await refreshAll();
          if (
            state.activeTab === "metric" &&
            state.metricDetail.metricId !== null &&
            isCurrentWorkspace(editEpoch)
          ) {
            await openMetricDetail(state.metricDetail.metricId, false);
          }
        }
      }
    });
    ruleEditQueue = run.then(
      function () {},
      function () {}
    );
    return run;
  }

  async function saveRules(ruleset, toastMsg, editEpoch) {
    var targetEpoch = editEpoch === undefined ? state.workspaceEpoch : editEpoch;
    if (!isCurrentWorkspace(targetEpoch)) {
      return false;
    }
    renderValidationErrors([]);
    var respETag = "";
    var ifMatch = state.rulesETag || ('"' + String(state.rulesRevision) + '"');
    try {
      var resp = await apiFetch("/api/v1/rules", {
        method: "PUT",
        headers: { "If-Match": ifMatch },
        json: ruleset,
        onResponse: function (r) {
          if (r && r.headers && typeof r.headers.get === "function") {
            respETag = r.headers.get("ETag") || r.headers.get("etag") || "";
          }
        }
      });
      if (!isCurrentWorkspace(targetEpoch)) {
        return false;
      }
      state.ruleset = resp.ruleset;
      state.rulesRevision = Number(resp.revision || 0);
      state.rulesETag = respETag || ('"' + String(state.rulesRevision) + '"');
      rulesMutationSeq++;
      if (state.summary) {
        state.summary.prediction = resp.prediction;
        renderSummary(state.summary);
      }
      renderRulesList();
      if (toastMsg) {
        showToast(toastMsg);
      }
      return true;
    } catch (err) {
      if (!isCurrentWorkspace(targetEpoch)) {
        return false;
      }
      if (err.status === 412) {
        needsPostEditRefresh = true;
        try {
          await loadRules(true);
          showToast("Rules changed elsewhere; reloaded latest rules");
        } catch (reloadErr) {
          showToast("Rules changed elsewhere; failed to reload: " + reloadErr.message);
        }
        return false;
      }
      if (err.status === 422 && err.payload && err.payload.field_errors) {
        renderValidationErrors(err.payload.field_errors);
        showToast("Rule validation failed");
      } else {
        showToast("Failed to save rules: " + err.message);
      }
      return false;
    }
  }

  /* Rule actions */
  function actionDropMetric(metricName) {
    return enqueueRuleEdit(function (next) {
      var already = next.rules.some(function (r) {
        return (
          r.enabled && r.kind === "drop_metric" && r.match_type === "exact" && r.metric === metricName
        );
      });
      if (already) {
        showToast("Drop rule already exists for " + metricName);
        return null;
      }
      next.rules.push({
        kind: "drop_metric",
        enabled: true,
        metric: metricName,
        match_type: "exact",
        comment: "Drop metric " + metricName
      });
      return { ruleset: next, toast: "Added drop rule for " + metricName };
    });
  }

  function actionBulkDropMetrics(names) {
    if (!names || names.length === 0) {
      return Promise.resolve(false);
    }
    return enqueueRuleEdit(function (next) {
      var added = 0;
      names.forEach(function (metricName) {
        var already = next.rules.some(function (r) {
          return (
            r.enabled &&
            r.kind === "drop_metric" &&
            r.match_type === "exact" &&
            r.metric === metricName
          );
        });
        if (!already) {
          next.rules.push({
            kind: "drop_metric",
            enabled: true,
            metric: metricName,
            match_type: "exact",
            comment: "Drop metric " + metricName
          });
          added++;
        }
      });
      if (added === 0) {
        showToast("Selected metrics already have drop rules");
        return null;
      }
      return {
        ruleset: next,
        toast: "Added " + added + " drop_metric rule(s)",
        onSuccess: function () {
          state.selectedMetrics = Object.create(null);
          var selectAll = byId("metrics-select-all");
          if (selectAll) {
            selectAll.checked = false;
          }
          updateSelectionBar();
        }
      };
    });
  }

  function actionBulkKeepOnlyMetrics(names) {
    if (!names || names.length === 0) {
      return Promise.resolve(false);
    }
    var seen = Object.create(null);
    var uniqueNames = [];
    names.forEach(function (n) {
      var name = String(n || "").trim();
      if (name && !seen[name]) {
        seen[name] = true;
        uniqueNames.push(name);
      }
    });
    uniqueNames.sort();
    if (uniqueNames.length === 0) {
      return Promise.resolve(false);
    }
    return enqueueRuleEdit(function (next) {
      var existing = null;
      for (var i = 0; i < next.rules.length; i++) {
        if (next.rules[i] && next.rules[i].enabled && next.rules[i].kind === "keep_metrics") {
          existing = next.rules[i];
          break;
        }
      }
      var toastMsg;
      if (existing) {
        existing.metrics = uniqueNames.slice();
        toastMsg = "Updated keep_metrics allowlist with " + uniqueNames.length + " metric(s)";
      } else {
        next.rules.push({
          kind: "keep_metrics",
          enabled: true,
          metrics: uniqueNames.slice(),
          comment: "Keep only selected metrics"
        });
        toastMsg = "Added keep_metrics allowlist for " + uniqueNames.length + " metric(s)";
      }
      return {
        ruleset: next,
        toast: toastMsg,
        onSuccess: function () {
          state.selectedMetrics = Object.create(null);
          var selectAll = byId("metrics-select-all");
          if (selectAll) {
            selectAll.checked = false;
          }
          updateSelectionBar();
        }
      };
    });
  }

  function actionKeepMetric(metricName) {
    return enqueueRuleEdit(function (next) {
      var removedDrop = false;
      next.rules = next.rules.filter(function (r) {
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
        return { ruleset: next, toast: "Removed drop rule for " + metricName };
      }

      var keepRule = null;
      for (var i = 0; i < next.rules.length; i++) {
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
          showToast(metricName + " is already in keep_metrics allowlist");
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
      return { ruleset: next, toast: "Added " + metricName + " to keep_metrics allowlist" };
    });
  }

  function actionDropMetricLabel(metricName, labelName) {
    return enqueueRuleEdit(function (next) {
      var exists = next.rules.some(function (r) {
        return (
          r.enabled &&
          r.kind === "drop_metric_label" &&
          r.match_type === "exact" &&
          r.metric === metricName &&
          r.label === labelName
        );
      });
      if (exists) {
        showToast("Label " + labelName + " is already dropped on " + metricName);
        return null;
      }
      next.rules.push({
        kind: "drop_metric_label",
        enabled: true,
        metric: metricName,
        match_type: "exact",
        label: labelName,
        comment: "Drop label " + labelName + " on " + metricName
      });
      return { ruleset: next, toast: "Added drop_metric_label for " + labelName };
    });
  }

  function collectUnselectedMetricLabels() {
    var container = byId("metric-detail-labels");
    if (!container) {
      return [];
    }
    var checks = container.querySelectorAll("input[data-keep-label]");
    var unselected = [];
    checks.forEach(function (cb) {
      if (!cb.checked) {
        var name = cb.getAttribute("data-keep-label");
        if (name && name !== "__name__") {
          unselected.push(name);
        }
      }
    });
    return unselected;
  }

  function actionKeepOnlySelectedLabels() {
    if (!state.metricDetail.data) {
      return;
    }
    var metricName = state.metricDetail.data.metric.name;
    var unselected = collectUnselectedMetricLabels();
    if (unselected.length === 0) {
      showToast("Untick at least one label to drop unselected labels");
      return;
    }
    return enqueueRuleEdit(function (next) {
      var added = 0;
      unselected.forEach(function (labelName) {
        var exists = next.rules.some(function (r) {
          return (
            r.enabled &&
            r.kind === "drop_metric_label" &&
            r.match_type === "exact" &&
            r.metric === metricName &&
            r.label === labelName
          );
        });
        if (!exists) {
          next.rules.push({
            kind: "drop_metric_label",
            enabled: true,
            metric: metricName,
            match_type: "exact",
            label: labelName,
            comment: "Keep only ticked labels on " + metricName
          });
          added++;
        }
      });
      if (added === 0) {
        showToast("All unticked labels already have drop rules");
        return null;
      }
      return {
        ruleset: next,
        toast: "Added " + added + " drop_metric_label rule(s). Future labels are not dropped automatically."
      };
    });
  }

  function actionDryRunMetricLabels() {
    if (!state.metricDetail.data || !state.rulesLoaded) {
      return;
    }
    var metricName = state.metricDetail.data.metric.name;
    var unselected = collectUnselectedMetricLabels();
    if (unselected.length === 0) {
      byId("metric-labels-dryrun-out").textContent = "Untick a label first to preview.";
      return;
    }
    var candidate = cloneRules();
    unselected.forEach(function (labelName) {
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
    return enqueueRuleEdit(function (next) {
      next.rules.push({
        kind: "drop_series",
        enabled: true,
        label: labelName,
        regex: exactValueRegex(value),
        comment: "Drop series matching " + labelName + " value"
      });
      return { ruleset: next, toast: "Added drop_series rule for " + labelName };
    });
  }

  function actionDropLabelGlobally(labelName) {
    if (labelName === "__name__") {
      showToast("Cannot drop __name__");
      return;
    }
    return enqueueRuleEdit(function (next) {
      next.rules.push({
        kind: "drop_label",
        enabled: true,
        regex: escapeRE2(labelName),
        comment: "Drop label " + labelName + " globally"
      });
      return { ruleset: next, toast: "Added global drop_label rule for " + labelName };
    });
  }

  /* Add / Edit rule form */
  function updateRuleFormFields() {
    var kind = byId("rule-kind").value;
    byId("field-metric").hidden = !(kind === "drop_metric" || kind === "drop_metric_label");
    byId("field-match-type").hidden = !(kind === "drop_metric" || kind === "drop_metric_label");
    byId("field-metrics").hidden = kind !== "keep_metrics";
    byId("field-label").hidden = !(
      kind === "drop_metric_label" ||
      kind === "drop_series" ||
      kind === "keep_series"
    );
    byId("field-regex").hidden = !(
      kind === "drop_label" ||
      kind === "keep_labels" ||
      kind === "drop_series" ||
      kind === "keep_series" ||
      kind === "replace"
    );
    byId("field-source-labels").hidden = kind !== "replace";
    byId("field-separator").hidden = kind !== "replace";
    byId("field-target-label").hidden = kind !== "replace";
    byId("field-replacement").hidden = kind !== "replace";

    var matchSelect = byId("rule-match-type");
    var regexOpt = matchSelect.querySelector('option[value="regex"]');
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
    if (existing.kind === "replace" && draft.kind === "replace") {
      if (
        !Object.prototype.hasOwnProperty.call(draft, "separator") &&
        Object.prototype.hasOwnProperty.call(existing, "separator") &&
        existing.separator === ""
      ) {
        draft.separator = "";
      }
      if (
        !Object.prototype.hasOwnProperty.call(draft, "replacement") &&
        Object.prototype.hasOwnProperty.call(existing, "replacement") &&
        existing.replacement === ""
      ) {
        draft.replacement = "";
      }
    }
    return draft;
  }

  function buildRuleFromForm() {
    var kind = byId("rule-kind").value;
    var r = { kind: kind, enabled: true };
    if (state.editingRuleId) {
      r.id = state.editingRuleId;
    }
    var comment = byId("rule-comment").value.trim();
    if (comment) {
      r.comment = comment;
    }
    if (kind === "drop_metric" || kind === "drop_metric_label") {
      r.metric = byId("rule-metric").value.trim();
      r.match_type = byId("rule-match-type").value;
    }
    if (kind === "keep_metrics") {
      r.metrics = byId("rule-metrics")
        .value.split(/\r?\n/)
        .map(function (s) {
          return s.trim();
        })
        .filter(Boolean);
    }
    if (kind === "drop_metric_label" || kind === "drop_series" || kind === "keep_series") {
      r.label = byId("rule-label").value.trim();
    }
    if (
      kind === "drop_label" ||
      kind === "keep_labels" ||
      kind === "drop_series" ||
      kind === "keep_series" ||
      kind === "replace"
    ) {
      r.regex = byId("rule-regex").value;
    }
    if (kind === "replace") {
      r.source_labels = byId("rule-source-labels")
        .value.split(",")
        .map(function (s) {
          return s.trim();
        })
        .filter(Boolean);
      var sep = byId("rule-separator").value;
      if (sep !== "") {
        r.separator = sep;
      }
      r.target_label = byId("rule-target-label").value.trim();
      var rep = byId("rule-replacement").value;
      if (rep !== "") {
        r.replacement = rep;
      }
    }
    return r;
  }

  async function dryRunValidate(ruleset, targetSummaryId) {
    renderValidationErrors([]);
    var target = byId(targetSummaryId);
    try {
      var res = await apiFetch("/api/v1/rules/validate", {
        method: "POST",
        json: ruleset
      });
      if (!res.valid) {
        renderValidationErrors(res.field_errors);
        target.textContent = "Invalid (" + res.field_errors.length + " error(s))";
        return false;
      }
      target.textContent =
        "Dry run: " +
        formatInt(res.prediction.before_series) +
        " -> " +
        formatInt(res.prediction.after_series) +
        " series (" +
        Number(res.prediction.reduction_percent || 0).toFixed(1) +
        "% reduction)";
      return true;
    } catch (err) {
      target.textContent = "Error: " + err.message;
      return false;
    }
  }

  /* Output Views */
  function buildAlloyURL(download) {
    var params = new URLSearchParams();
    var comp = (byId("alloy-component-label").value || "").trim();
    var fwd = (byId("alloy-forward-to").value || "").trim();
    var fleet = Boolean(byId("alloy-fleet-pipeline").checked);
    var pipeName = (byId("alloy-pipeline-name").value || "").trim();
    var matchers = (byId("alloy-matchers").value || "")
      .split(/\r?\n/)
      .map(function (s) {
        return s.trim();
      })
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
      matchers.forEach(function (m) {
        params.append("matcher", m);
      });
    }
    if (download) {
      params.set("download", "true");
    }
    var qs = params.toString();
    return "/api/v1/emit/alloy" + (qs ? "?" + qs : "");
  }

  async function loadAlloyOutput() {
    var seq = ++alloyOutputSeq;
    var reqEpoch = state.workspaceEpoch;
    updateExportLinks();
    var out = byId("alloy-output");
    try {
      var resp = await apiFetch(buildAlloyURL(false));
      if (!isCurrentWorkspace(reqEpoch) || seq !== alloyOutputSeq) {
        return;
      }
      out.textContent = resp.content || "";
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch) && seq === alloyOutputSeq) {
        out.textContent = "// Error generating Alloy configuration: " + err.message;
      }
    }
  }

  async function quickCopyAlloyRules() {
    try {
      var resp = await apiFetch(buildAlloyURL(false));
      var text = (resp && resp.content) || "";
      if (navigator.clipboard && navigator.clipboard.writeText) {
        await navigator.clipboard.writeText(text);
        showToast("Copied Alloy relabel rules to clipboard");
      } else {
        switchTab("output", true);
        showToast("Opened Output view (clipboard unavailable)");
      }
    } catch (err) {
      showToast("Copy Alloy failed: " + err.message);
    }
  }

  function expressibilityBadge(status) {
    if (status === "exact") {
      return statusBadge("ok", "\u25A0", "exact");
    }
    if (status === "warning" || status === "needs_aggregation_choice") {
      return statusBadge("warn", "\u25C6", status);
    }
    return statusBadge("fail", "\u25CF", status);
  }

  function findRuleByID(ruleID) {
    var rulesList = (state.ruleset && state.ruleset.rules) || [];
    for (var i = 0; i < rulesList.length; i++) {
      if (rulesList[i].id === ruleID) {
        return { rule: rulesList[i], index: i };
      }
    }
    return null;
  }

  async function applyRuleAggregations(ruleID, selected) {
    if (!selected || selected.length === 0) {
      showToast("Select at least one aggregation function");
      return false;
    }
    return enqueueRuleEdit(function (next) {
      var updated = false;
      for (var i = 0; i < next.rules.length; i++) {
        if (next.rules[i].id === ruleID) {
          next.rules[i].aggregations = selected.slice();
          updated = true;
          break;
        }
      }
      if (!updated) {
        showToast("Rule not found in current ruleset");
        return null;
      }
      return {
        ruleset: next,
        toast: "Updated Adaptive Metrics aggregations",
        onSuccess: function () {
          delete state.amDraftAggs[ruleID];
          state.lastExpressibilityKeys = Object.create(null);
        }
      };
    });
  }

  function pruneAMDrafts(items) {
    var keep = Object.create(null);
    items.forEach(function (item) {
      if (item.status === "needs_aggregation_choice") {
        var found = findRuleByID(item.rule_id);
        if (found && found.rule.kind === "drop_metric_label") {
          keep[item.rule_id] = true;
        }
      }
    });
    Object.keys(state.amDraftAggs).forEach(function (id) {
      if (!keep[id]) {
        delete state.amDraftAggs[id];
      }
    });
  }

  function renderChoiceBanner(bannerId, textId, items, outputLabel) {
    var needChoiceCount = items.filter(function (i) {
      return i.status === "needs_aggregation_choice";
    }).length;
    var choiceBanner = byId(bannerId);
    var choiceText = byId(textId);
    if (choiceBanner && choiceText) {
      if (needChoiceCount > 0) {
        choiceText.textContent =
          needChoiceCount +
          " rule" +
          (needChoiceCount === 1 ? " needs" : "s need") +
          " an aggregation choice. Until chosen, it is omitted from the " +
          outputLabel +
          " and estimate.";
        choiceBanner.hidden = false;
      } else {
        choiceBanner.hidden = true;
      }
    }
  }

  function renderExpressibilityTable(tbodyId, items, showAggPicker) {
    var tbody = byId(tbodyId);
    if (!tbody) {
      return;
    }

    var expKey = JSON.stringify({ rev: state.rulesRevision, items: items });
    if (showAggPicker) {
      var hasDrafts = Object.keys(state.amDraftAggs).length > 0;
      var activeInside =
        typeof tbody.contains === "function" &&
        document.activeElement &&
        tbody.contains(document.activeElement);
      if (expKey === state.lastExpressibilityKeys[tbodyId] && (hasDrafts || activeInside)) {
        return;
      }
      pruneAMDrafts(items);
    } else if (expKey === state.lastExpressibilityKeys[tbodyId]) {
      return;
    }
    state.lastExpressibilityKeys[tbodyId] = expKey;

    tbody.replaceChildren();
    if (items.length === 0) {
      var emptyTr = el("tr");
      var emptyTd = el("td", "meta", "No enabled rules to translate.");
      emptyTd.setAttribute("colspan", showAggPicker ? "4" : "3");
      emptyTr.append(emptyTd);
      tbody.append(emptyTr);
      return;
    }

    items.forEach(function (item) {
      var tr = el("tr");
      var found = findRuleByID(item.rule_id);
      var ruleText = found
        ? String(found.index + 1) + " \u00b7 " + describeRule(found.rule)
        : item.rule_id;

      tr.append(el("td", "mono-cell", ruleText));

      var statusTd = el("td");
      statusTd.append(expressibilityBadge(item.status));
      tr.append(statusTd);

      var detailText = item.reason || "";
      if (item.guidance) {
        detailText = detailText ? detailText + " - " + item.guidance : item.guidance;
      }
      tr.append(el("td", "helper-note", detailText));

      if (showAggPicker) {
        var actionTd = el("td");
        if (
          item.status === "needs_aggregation_choice" &&
          found &&
          found.rule.kind === "drop_metric_label"
        ) {
          var picker = el("div", "agg-picker");
          var draft = state.amDraftAggs[item.rule_id];
          var existing = Array.isArray(draft)
            ? draft
            : Array.isArray(found.rule.aggregations)
              ? found.rule.aggregations
              : [];
          var checks = [];
          AM_AGGREGATION_CHOICES.forEach(function (fn) {
            var lbl = el("label", "agg-option");
            var cb = el("input");
            cb.type = "checkbox";
            cb.value = fn;
            cb.checked = existing.indexOf(fn) !== -1;
            cb.addEventListener("change", function () {
              var current = checks
                .filter(function (c) {
                  return c.checked;
                })
                .map(function (c) {
                  return c.value;
                });
              if (current.length > 0) {
                state.amDraftAggs[item.rule_id] = current;
              } else {
                delete state.amDraftAggs[item.rule_id];
              }
            });
            checks.push(cb);
            lbl.append(cb, fn);
            picker.append(lbl);
          });
          var applyBtn = el("button", "btn btn-sm btn-primary", "Apply");
          applyBtn.type = "button";
          applyBtn.addEventListener("click", function () {
            var chosen = checks
              .filter(function (c) {
                return c.checked;
              })
              .map(function (c) {
                return c.value;
              });
            applyRuleAggregations(item.rule_id, chosen);
          });
          picker.append(applyBtn);
          actionTd.append(picker);
        } else {
          actionTd.append(el("span", "meta", "-"));
        }
        tr.append(actionTd);
      }

      tbody.append(tr);
    });
  }

  function buildOTelURL(download) {
    var params = new URLSearchParams();
    var proc = (state.otelOptions && state.otelOptions.processorName) || "";
    if (proc) {
      params.set("processor_name", proc);
    }
    if (download) {
      params.set("download", "true");
    }
    var qs = params.toString();
    return "/api/v1/emit/otel" + (qs ? "?" + qs : "");
  }

  function renderOTelOutput(resp) {
    var out = byId("otel-output");
    if (out) {
      out.textContent = (resp && resp.content) || "";
    }
    var items = (resp && resp.expressibility && resp.expressibility.items) || [];
    var warnCount = items.filter(function (i) {
      return i.status === "warning" || i.status === "unsupported";
    }).length;
    var warnBanner = byId("otel-warn-banner");
    var warnText = byId("otel-warn-banner-text");
    if (warnBanner && warnText) {
      if (warnCount > 0) {
        warnText.textContent =
          warnCount +
          " rule" +
          (warnCount === 1 ? " has" : "s have") +
          " warnings or cannot be translated to OpenTelemetry Collector OTTL. Review details below.";
        warnBanner.hidden = false;
      } else {
        warnBanner.hidden = true;
      }
    }
    renderExpressibilityTable("otel-expressibility-tbody", items, false);
  }

  async function loadOTelOutput() {
    var seq = ++otelOutputSeq;
    var reqEpoch = state.workspaceEpoch;
    updateExportLinks();
    var out = byId("otel-output");
    try {
      var resp = await apiFetch(buildOTelURL(false));
      if (!isCurrentWorkspace(reqEpoch) || seq !== otelOutputSeq) {
        return;
      }
      renderOTelOutput(resp);
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch) && seq === otelOutputSeq && out) {
        out.textContent = "# Error generating OpenTelemetry Collector YAML: " + err.message;
      }
    }
  }

  function buildTerraformURL(download) {
    var params = new URLSearchParams();
    var seg = (state.tfOptions && state.tfOptions.segment) || "";
    var incProv = Boolean(state.tfOptions && state.tfOptions.includeProvider);
    if (seg) {
      params.set("segment", seg);
    }
    if (incProv) {
      params.set("include_provider", "true");
    }
    if (download) {
      params.set("download", "true");
    }
    var qs = params.toString();
    return "/api/v1/emit/terraform" + (qs ? "?" + qs : "");
  }

  function renderTerraformOutput(resp) {
    var out = byId("tf-output");
    if (out) {
      out.textContent = (resp && resp.content) || "";
    }
    var items = (resp && resp.expressibility && resp.expressibility.items) || [];
    renderChoiceBanner("tf-choice-banner", "tf-choice-banner-text", items, "HCL");
    renderExpressibilityTable("tf-expressibility-tbody", items, true);
  }

  async function loadTerraformOutput() {
    var seq = ++tfOutputSeq;
    var reqEpoch = state.workspaceEpoch;
    updateExportLinks();
    var out = byId("tf-output");
    try {
      var resp = await apiFetch(buildTerraformURL(false));
      if (!isCurrentWorkspace(reqEpoch) || seq !== tfOutputSeq) {
        return;
      }
      renderTerraformOutput(resp);
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch) && seq === tfOutputSeq && out) {
        out.textContent = "# Error generating Terraform HCL: " + err.message;
      }
    }
  }

  function renderAdaptiveMetricsOutput(resp) {
    var out = byId("am-output");
    var rulesArr = (resp && resp.rules) || [];
    out.textContent = JSON.stringify(rulesArr, null, 2);

    var items = (resp && resp.expressibility && resp.expressibility.items) || [];
    renderChoiceBanner("am-choice-banner", "am-choice-banner-text", items, "JSON");
    renderExpressibilityTable("am-expressibility-tbody", items, true);
  }

  async function loadAdaptiveMetricsOutput() {
    var seq = ++amOutputSeq;
    var reqEpoch = state.workspaceEpoch;
    updateExportLinks();
    var out = byId("am-output");
    try {
      var resp = await apiFetch("/api/v1/emit/adaptive-metrics");
      if (!isCurrentWorkspace(reqEpoch) || seq !== amOutputSeq) {
        return;
      }
      renderAdaptiveMetricsOutput(resp);
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch) && seq === amOutputSeq) {
        out.textContent = "// Error generating Adaptive Metrics JSON: " + err.message;
      }
    }
  }

  async function loadSummaryOutput() {
    var seq = ++summaryOutputSeq;
    var reqEpoch = state.workspaceEpoch;
    updateExportLinks();
    var out = byId("summary-output");
    try {
      var resp = await apiFetch("/api/v1/emit/summary");
      if (!isCurrentWorkspace(reqEpoch) || seq !== summaryOutputSeq) {
        return;
      }
      out.textContent = (resp && resp.markdown) || "";
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch) && seq === summaryOutputSeq) {
        out.textContent = "# Error generating summary\n\n" + err.message;
      }
    }
  }

  function switchOutputSubTab(subtab) {
    if (
      subtab !== "alloy" &&
      subtab !== "otel" &&
      subtab !== "adaptive" &&
      subtab !== "terraform" &&
      subtab !== "summary"
    ) {
      subtab = "alloy";
    }
    state.outputSubTab = subtab;
    document.querySelectorAll(".subtab-btn").forEach(function (btn) {
      var selected = btn.getAttribute("data-output-tab") === subtab;
      btn.setAttribute("aria-selected", selected ? "true" : "false");
    });
    ["alloy", "otel", "adaptive", "terraform", "summary"].forEach(function (name) {
      var panel = byId("output-panel-" + name);
      if (panel) {
        panel.hidden = name !== subtab;
      }
    });
    refreshOutputSubTab();
  }

  async function refreshOutputSubTab() {
    if (state.outputSubTab === "otel") {
      await loadOTelOutput();
    } else if (state.outputSubTab === "adaptive") {
      await loadAdaptiveMetricsOutput();
    } else if (state.outputSubTab === "terraform") {
      await loadTerraformOutput();
    } else if (state.outputSubTab === "summary") {
      await loadSummaryOutput();
    } else {
      await loadAlloyOutput();
    }
  }

  /* Paste Metrics Modal */
  function setExpositionFeedback(msg, isError) {
    var box = byId("exposition-feedback");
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

  function openExpositionModal() {
    setExpositionFeedback("", false);
    byId("exposition-modal-backdrop").hidden = false;
    var ta = byId("exposition-text");
    if (ta && typeof ta.focus === "function") {
      ta.focus();
    }
  }

  function closeExpositionModal() {
    var bd = byId("exposition-modal-backdrop");
    if (bd) {
      bd.hidden = true;
    }
  }

  /* Active /metrics URL scraper modal */
  function setScrapeFeedback(elementId, msg, isError) {
    var box = byId(elementId);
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
    var bd = byId("scrape-modal-backdrop");
    return Boolean(bd && !bd.hidden);
  }

  function openScrapeModal() {
    if (!state.scrapeEnabled) {
      return;
    }
    setScrapeFeedback("scrape-once-feedback", "", false);
    setScrapeFeedback("scrape-target-feedback", "", false);
    var bd = byId("scrape-modal-backdrop");
    if (bd) {
      bd.hidden = false;
    }
    var inp = byId("scrape-once-url");
    if (inp && typeof inp.focus === "function") {
      inp.focus();
    }
    loadScrapeTargets();
  }

  function closeScrapeModal() {
    var bd = byId("scrape-modal-backdrop");
    if (bd) {
      bd.hidden = true;
    }
  }

  function buildScrapeStatusCell(target) {
    var td = el("td");
    var st = String(target.last_status || "pending");
    var badge = el("span", "status-badge");
    var sym = el("span");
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
      td.append(el("span", "scrape-err-code", target.last_error_code));
    }
    return td;
  }

  function renderScrapeTargetsTable() {
    var tbody = byId("scrape-targets-tbody");
    if (!tbody) {
      return;
    }
    var targets = Array.isArray(state.scrapeTargets) ? state.scrapeTargets : [];
    if (targets.length === 0) {
      var emptyTr = el("tr");
      var emptyTd = el("td", "meta", "No active interval scrape targets.");
      emptyTd.setAttribute("colspan", "5");
      emptyTr.append(emptyTd);
      tbody.replaceChildren(emptyTr);
      return;
    }
    var rows = targets.map(function (t) {
      var tr = el("tr");
      tr.append(el("td", "mono scrape-url-cell", t.url || ""));
      tr.append(el("td", "col-num mono", String(t.interval_seconds || 15) + "s"));
      tr.append(buildScrapeStatusCell(t));
      tr.append(el("td", "col-num mono", formatInt(t.last_series_ingested || 0)));

      var actTd = el("td", "col-num");
      var stopBtn = el("button", "btn btn-sm btn-danger", "Stop");
      stopBtn.type = "button";
      stopBtn.addEventListener("click", function () {
        deleteScrapeTarget(t.id, stopBtn);
      });
      actTd.append(stopBtn);
      tr.append(actTd);
      return tr;
    });
    tbody.replaceChildren.apply(tbody, rows);
  }

  async function loadScrapeTargets() {
    if (!state.scrapeEnabled) {
      state.scrapeTargets = [];
      renderScrapeTargetsTable();
      return;
    }
    var reqEpoch = state.workspaceEpoch;
    try {
      var resp = await apiFetch("/api/v1/scrape/targets");
      if (!isCurrentWorkspace(reqEpoch)) {
        return;
      }
      state.scrapeTargets = Array.isArray(resp.targets) ? resp.targets : [];
      renderScrapeTargetsTable();
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch)) {
        setScrapeFeedback("scrape-target-feedback", "Failed to load targets: " + err.message, true);
      }
    }
  }

  async function submitScrapeOnce(ev) {
    ev.preventDefault();
    if (!state.scrapeEnabled) {
      setScrapeFeedback("scrape-once-feedback", "Active scraping is unavailable.", true);
      return;
    }
    var reqEpoch = state.workspaceEpoch;
    var urlInput = byId("scrape-once-url");
    var rawUrl = urlInput ? String(urlInput.value || "").trim() : "";
    if (!rawUrl) {
      setScrapeFeedback("scrape-once-feedback", "Enter a target /metrics URL first.", true);
      return;
    }
    var submitBtn = byId("btn-submit-scrape-once");
    if (submitBtn) {
      submitBtn.disabled = true;
    }
    try {
      var resp = await apiFetch("/api/v1/scrape", {
        method: "POST",
        json: { url: rawUrl }
      });
      if (!isCurrentWorkspace(reqEpoch)) {
        return;
      }
      var msg =
        "Scraped " +
        formatInt(resp.series_ingested) +
        " series across " +
        formatInt(resp.metrics_updated) +
        " metric(s) in " +
        formatInt(resp.duration_ms) +
        " ms.";
      setScrapeFeedback("scrape-once-feedback", msg, false);
      showToast("Scraped " + formatInt(resp.series_ingested) + " series");
      await refreshAll();
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch)) {
        setScrapeFeedback("scrape-once-feedback", "Scrape failed: " + err.message, true);
      }
    } finally {
      if (submitBtn) {
        submitBtn.disabled = false;
      }
    }
  }

  async function submitAddScrapeTarget(ev) {
    ev.preventDefault();
    if (!state.scrapeEnabled) {
      setScrapeFeedback("scrape-target-feedback", "Active scraping is unavailable.", true);
      return;
    }
    var reqEpoch = state.workspaceEpoch;
    var urlInput = byId("scrape-target-url");
    var intInput = byId("scrape-target-interval");
    var rawUrl = urlInput ? String(urlInput.value || "").trim() : "";
    if (!rawUrl) {
      setScrapeFeedback("scrape-target-feedback", "Enter a target /metrics URL first.", true);
      return;
    }
    var intervalSec = intInput ? parseInt(intInput.value, 10) : 15;
    if (Number.isNaN(intervalSec)) {
      intervalSec = 15;
    }
    var addBtn = byId("btn-add-scrape-target");
    if (addBtn) {
      addBtn.disabled = true;
    }
    try {
      await apiFetch("/api/v1/scrape/targets", {
        method: "POST",
        json: { url: rawUrl, interval_seconds: intervalSec }
      });
      if (!isCurrentWorkspace(reqEpoch)) {
        return;
      }
      if (urlInput) {
        urlInput.value = "";
      }
      setScrapeFeedback("scrape-target-feedback", "Interval scrape target started.", false);
      showToast("Scrape target added");
      await loadScrapeTargets();
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch)) {
        setScrapeFeedback("scrape-target-feedback", "Could not add target: " + err.message, true);
      }
    } finally {
      if (addBtn) {
        addBtn.disabled = false;
      }
    }
  }

  async function deleteScrapeTarget(targetId, btn) {
    if (!state.scrapeEnabled || !targetId) {
      return;
    }
    var reqEpoch = state.workspaceEpoch;
    if (btn) {
      btn.disabled = true;
    }
    try {
      await apiFetch("/api/v1/scrape/targets/" + encodeURIComponent(targetId), {
        method: "DELETE"
      });
      if (!isCurrentWorkspace(reqEpoch)) {
        return;
      }
      setScrapeFeedback("scrape-target-feedback", "Interval scrape target stopped.", false);
      showToast("Scrape target stopped");
      await loadScrapeTargets();
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch)) {
        setScrapeFeedback("scrape-target-feedback", "Could not stop target: " + err.message, true);
      }
    } finally {
      if (btn) {
        btn.disabled = false;
      }
    }
  }

  async function submitExpositionPayload(ev) {
    ev.preventDefault();
    var reqEpoch = state.workspaceEpoch;
    var ct = byId("exposition-content-type").value || "text/plain";
    var body = byId("exposition-text").value;
    if (!body || !body.trim()) {
      setExpositionFeedback("Paste Prometheus or OpenMetrics exposition lines first.", true);
      return;
    }
    var submitBtn = byId("btn-submit-exposition");
    submitBtn.disabled = true;
    try {
      var resp = await apiFetch("/api/v1/ingest/exposition", {
        method: "POST",
        headers: { "Content-Type": ct },
        body: body
      });
      if (!isCurrentWorkspace(reqEpoch)) {
        return;
      }
      var msg =
        "Ingested " +
        formatInt(resp.series_ingested) +
        " series across " +
        formatInt(resp.metrics_updated) +
        " metric(s).";
      if (resp.history_samples_dropped_out_of_window > 0) {
        msg +=
          " " +
          formatInt(resp.history_samples_dropped_out_of_window) +
          " out-of-window sample(s) dropped from history.";
      }
      setExpositionFeedback(msg, false);
      showToast("Metrics ingested (" + formatInt(resp.series_ingested) + " series)");
      await refreshAll();
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch)) {
        setExpositionFeedback("Ingest failed: " + err.message, true);
      }
    } finally {
      submitBtn.disabled = false;
    }
  }

  async function copyElementText(elementId, label) {
    var node = byId(elementId);
    var text = node ? node.textContent || "" : "";
    try {
      if (navigator.clipboard && navigator.clipboard.writeText) {
        await navigator.clipboard.writeText(text);
        showToast("Copied " + label + " to clipboard");
      } else {
        showToast("Clipboard unavailable; use Download");
      }
    } catch (err) {
      showToast("Clipboard copy failed: " + err.message);
    }
  }

  /* Data fetching & polling */
  async function loadSummary() {
    var reqEpoch = state.workspaceEpoch;
    var data = await apiFetch("/api/v1/summary");
    if (!isCurrentWorkspace(reqEpoch)) {
      return;
    }
    // A different started_at means the server restarted: its rules revision
    // counts from 0 again, so drop everything held for the old workspace.
    var startedAt = data && data.workspace ? String(data.workspace.started_at || "") : "";
    if (startedAt && state.workspaceStartedAt && startedAt !== state.workspaceStartedAt) {
      state.workspaceStartedAt = startedAt;
      resetWorkspaceContext();
      await refreshAll();
      return;
    }
    if (startedAt) {
      state.workspaceStartedAt = startedAt;
    }
    renderSummary(data);
  }

  async function loadRules(force) {
    var reqEpoch = state.workspaceEpoch;
    var reqSeq = rulesMutationSeq;
    var respETag = "";
    var data = await apiFetch("/api/v1/rules", {
      onResponse: function (r) {
        if (r && r.headers && typeof r.headers.get === "function") {
          respETag = r.headers.get("ETag") || r.headers.get("etag") || "";
        }
      }
    });
    var incomingRev = Number(data.revision || 0);
    if (
      !isCurrentWorkspace(reqEpoch) ||
      (!force && (epochPendingEdits(reqEpoch) > 0 || reqSeq !== rulesMutationSeq || incomingRev < state.rulesRevision))
    ) {
      return;
    }
    state.ruleset = data.ruleset || { schema_version: 1, rules: [] };
    state.rulesRevision = incomingRev;
    state.rulesETag = respETag || ('"' + String(incomingRev) + '"');
    state.rulesLoaded = true;
    if (force) {
      rulesMutationSeq++;
    }
    renderRulesList();
  }

  async function loadMetrics() {
    var reqEpoch = state.workspaceEpoch;
    var p = new URLSearchParams();
    if (state.metrics.q) {
      p.set("q", state.metrics.q);
    }
    if (state.metrics.type) {
      p.set("type", state.metrics.type);
    }
    if (state.metrics.outcome && state.metrics.outcome !== "all") {
      p.set("outcome", state.metrics.outcome);
    }
    if (state.metrics.overflow === "only") {
      p.set("overflow", "only");
    }
    p.set("sort", state.metrics.sort);
    p.set("page", String(state.metrics.page));
    p.set("limit", String(state.metrics.limit));
    var resp = await apiFetch("/api/v1/metrics?" + p.toString());
    if (!isCurrentWorkspace(reqEpoch)) {
      return;
    }
    renderMetricsTable(resp);
  }

  async function loadLabels() {
    var reqEpoch = state.workspaceEpoch;
    var p = new URLSearchParams();
    if (state.labels.q) {
      p.set("q", state.labels.q);
    }
    p.set("sort", state.labels.sort);
    p.set("page", String(state.labels.page));
    p.set("limit", String(state.labels.limit));
    var resp = await apiFetch("/api/v1/labels?" + p.toString());
    if (!isCurrentWorkspace(reqEpoch)) {
      return;
    }
    renderLabelsTable(resp);
  }

  async function refreshActiveTab() {
    var reqEpoch = state.workspaceEpoch;
    try {
      if (state.activeTab === "overview") {
        await loadMetrics();
      } else if (state.activeTab === "labels") {
        await loadLabels();
      } else if (state.activeTab === "rules") {
        await loadRules();
      } else if (state.activeTab === "output") {
        await refreshOutputSubTab();
      } else if (state.activeTab === "explore") {
        populateExploreExamples();
      }
    } catch (err) {
      if (isCurrentWorkspace(reqEpoch)) {
        setErrorBanner("Refresh failed: " + err.message);
        setPollStatus("error");
      }
    }
  }

  async function refreshAll() {
    try {
      var reqEpoch = state.workspaceEpoch;
      await Promise.all([loadSummary(), loadRules()]);
      if (!isCurrentWorkspace(reqEpoch)) {
        return;
      }
      await refreshActiveTab();
      if (!isCurrentWorkspace(reqEpoch)) {
        return;
      }
      if (state.scrapeEnabled && isScrapeModalOpen()) {
        await loadScrapeTargets();
      }
      state.lastRefreshAt = new Date();
      setErrorBanner("");
      setPollStatus(state.paused ? "paused" : "live");
    } catch (err) {
      var at = state.lastRefreshAt ? " Showing data from " + state.lastRefreshAt.toTimeString().slice(0, 8) + "." : "";
      setErrorBanner("Could not refresh: " + err.message + "." + at);
      setPollStatus("error");
    }
  }

  function startPolling() {
    if (state.pollTimer) {
      window.clearInterval(state.pollTimer);
    }
    state.pollTimer = window.setInterval(function () {
      if (document.hidden || state.paused) {
        return;
      }
      refreshAll();
    }, POLL_INTERVAL_MS);

    document.addEventListener("visibilitychange", function () {
      if (!document.hidden && !state.paused) {
        refreshAll();
      }
    });
  }

  /* Bind DOM events */
  function bindEvents() {
    document.querySelectorAll(".tab-btn").forEach(function (btn) {
      btn.addEventListener("click", function () {
        switchTab(btn.getAttribute("data-tab"), true);
      });
    });

    window.addEventListener("hashchange", navigateFromHash);

    byId("btn-poll-toggle").addEventListener("click", function () {
      state.paused = !state.paused;
      byId("btn-poll-toggle").textContent = state.paused ? "Resume" : "Pause";
      setPollStatus(state.paused ? "paused" : "live");
      if (!state.paused) {
        refreshAll();
      }
    });

    byId("btn-refresh").addEventListener("click", function () {
      refreshAll();
    });
    byId("btn-retry-refresh").addEventListener("click", function () {
      refreshAll();
    });

    byId("btn-reset-workspace").addEventListener("click", openResetModal);

    /* Snapshot dialogues (#18) */
    byId("btn-open-snapshot-export").addEventListener("click", openSnapshotExportModal);
    byId("btn-cancel-snapshot-export").addEventListener("click", closeSnapshotExportModal);
    // The link downloads the file; the dialog has done its job.
    byId("btn-snapshot-download").addEventListener("click", closeSnapshotExportModal);
    byId("snapshot-export-modal-backdrop").addEventListener("click", function (ev) {
      if (ev.target === byId("snapshot-export-modal-backdrop")) {
        closeSnapshotExportModal();
      }
    });
    byId("btn-open-snapshot-import").addEventListener("click", openSnapshotImportModal);
    byId("btn-close-snapshot-import").addEventListener("click", closeSnapshotImportModal);
    byId("btn-cancel-snapshot-import").addEventListener("click", closeSnapshotImportModal);
    byId("snapshot-import-modal-backdrop").addEventListener("click", function (ev) {
      if (ev.target === byId("snapshot-import-modal-backdrop")) {
        closeSnapshotImportModal();
      }
    });
    byId("snapshot-import-form").addEventListener("submit", submitSnapshotImport);
    byId("btn-cancel-reset").addEventListener("click", closeResetModal);
    byId("btn-confirm-reset").addEventListener("click", confirmResetWorkspace);
    byId("reset-modal-backdrop").addEventListener("click", function (ev) {
      if (ev.target === byId("reset-modal-backdrop")) {
        closeResetModal();
      }
    });

    byId("btn-logout").addEventListener("click", async function () {
      try {
        await apiFetch("/api/v1/auth/logout", { method: "POST" });
      } catch (_err) {
        // Reload regardless
      }
      window.location.reload();
    });

    var fwdToggle = byId("btn-forwarding-toggle");
    if (fwdToggle) {
      fwdToggle.addEventListener("click", async function () {
        if (!state.forwardingConfigured) {
          return;
        }
        var reqEpoch = state.workspaceEpoch;
        var nextActive = !state.forwardingActive;
        fwdToggle.disabled = true;
        try {
          await apiFetch("/api/v1/workspace", {
            method: "PATCH",
            json: { enforce_forwarding: nextActive }
          });
          if (!isCurrentWorkspace(reqEpoch)) {
            return;
          }
          showToast(nextActive ? "Forwarding enabled" : "Forwarding disabled");
          await loadSummary();
        } catch (err) {
          if (isCurrentWorkspace(reqEpoch)) {
            setErrorBanner("Failed to update forwarding: " + err.message);
          }
        } finally {
          fwdToggle.disabled = false;
        }
      });
    }

    byId("included-dpm-form").addEventListener("submit", async function (ev) {
      ev.preventDefault();
      var reqEpoch = state.workspaceEpoch;
      var val = Number(byId("included-dpm-input").value);
      try {
        await apiFetch("/api/v1/workspace", {
          method: "PATCH",
          json: { included_dpm: val }
        });
        if (!isCurrentWorkspace(reqEpoch)) {
          return;
        }
        showToast("Updated included DPM to " + val);
        await refreshAll();
      } catch (err) {
        if (isCurrentWorkspace(reqEpoch)) {
          showToast("Update failed: " + err.message);
        }
      }
    });

    /* Overview controls */
    function safeLoadMetrics() {
      loadMetrics().catch(function (err) {
        setErrorBanner("Failed to load metrics: " + err.message);
      });
    }

    byId("btn-overview-copy-alloy").addEventListener("click", quickCopyAlloyRules);
    byId("btn-labels-copy-alloy").addEventListener("click", quickCopyAlloyRules);
    byId("btn-rules-copy-alloy").addEventListener("click", quickCopyAlloyRules);
    byId("btn-copy-empty-alloy").addEventListener("click", function () {
      copyElementText("empty-alloy-snippet", "Alloy snippet");
    });
    byId("btn-empty-paste").addEventListener("click", openExpositionModal);

    document.querySelectorAll(".seg-btn[data-outcome]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var nextOut = btn.getAttribute("data-outcome") || "all";
        state.metrics.outcome = nextOut;
        state.metrics.page = 1;
        document.querySelectorAll(".seg-btn[data-outcome]").forEach(function (b) {
          b.setAttribute("aria-pressed", b.getAttribute("data-outcome") === nextOut ? "true" : "false");
        });
        safeLoadMetrics();
      });
    });

    byId("metrics-search").addEventListener("input", function (ev) {
      state.metrics.q = ev.target.value;
      state.metrics.page = 1;
      safeLoadMetrics();
    });
    byId("metrics-type").addEventListener("change", function (ev) {
      state.metrics.type = ev.target.value;
      state.metrics.page = 1;
      safeLoadMetrics();
    });
    byId("metrics-sort").addEventListener("change", function (ev) {
      state.metrics.sort = ev.target.value;
      state.metrics.page = 1;
      safeLoadMetrics();
    });
    byId("btn-metrics-overflow-only").addEventListener("click", function () {
      setOverflowFilter(state.metrics.overflow !== "only");
      safeLoadMetrics();
    });
    byId("metrics-prev").addEventListener("click", function () {
      if (state.metrics.page > 1) {
        state.metrics.page--;
        safeLoadMetrics();
      }
    });
    byId("metrics-next").addEventListener("click", function () {
      state.metrics.page++;
      safeLoadMetrics();
    });

    byId("metrics-select-all").addEventListener("change", function (ev) {
      var checked = Boolean(ev.target.checked);
      state.metrics.items.forEach(function (m) {
        if (checked) {
          state.selectedMetrics[m.name] = true;
        } else {
          delete state.selectedMetrics[m.name];
        }
      });
      renderMetricsTable({
        total: state.metrics.total,
        page: state.metrics.page,
        limit: state.metrics.limit,
        items: state.metrics.items
      });
    });

    byId("btn-bulk-drop").addEventListener("click", function () {
      var names = Object.keys(state.selectedMetrics).filter(function (k) {
        return Boolean(state.selectedMetrics[k]);
      });
      actionBulkDropMetrics(names);
    });
    byId("btn-bulk-keep-only").addEventListener("click", function () {
      var names = Object.keys(state.selectedMetrics).filter(function (k) {
        return Boolean(state.selectedMetrics[k]);
      });
      actionBulkKeepOnlyMetrics(names);
    });
    byId("btn-bulk-clear").addEventListener("click", function () {
      state.selectedMetrics = Object.create(null);
      byId("metrics-select-all").checked = false;
      renderMetricsTable({
        total: state.metrics.total,
        page: state.metrics.page,
        limit: state.metrics.limit,
        items: state.metrics.items
      });
    });

    /* Metric Detail controls */
    byId("btn-metric-back").addEventListener("click", function (ev) {
      ev.preventDefault();
      switchTab("overview", true);
    });
    byId("btn-metric-explore").addEventListener("click", function () {
      if (!state.metricDetail.data) {
        return;
      }
      var q = byId("metric-chart-query").textContent || formatMetricSelector(state.metricDetail.data.metric.name);
      byId("explore-query-input").value = q;
      state.explore.ruleMode = state.metricDetail.ruleMode;
      updateExploreModeButtons();
      switchTab("explore", true);
      runExploreQuery();
    });
    byId("btn-metric-toggle-drop").addEventListener("click", function () {
      if (!state.metricDetail.data) {
        return;
      }
      var m = state.metricDetail.data.metric;
      if (m.rule_outcome === "dropped") {
        actionKeepMetric(m.name);
      } else {
        actionDropMetric(m.name);
      }
    });
    byId("btn-metric-drop-top-label").addEventListener("click", function () {
      if (!state.metricDetail.data) {
        return;
      }
      var lbl = byId("btn-metric-drop-top-label").getAttribute("data-top-label");
      if (lbl) {
        actionDropMetricLabel(state.metricDetail.data.metric.name, lbl);
      }
    });
    document.querySelectorAll(".metric-mode-btn").forEach(function (btn) {
      btn.addEventListener("click", function () {
        if (!state.metricDetail.data) {
          return;
        }
        var nextMode = btn.getAttribute("data-rule-mode") || "before";
        if (nextMode === state.metricDetail.ruleMode) {
          return;
        }
        state.metricDetail.ruleMode = nextMode;
        state.metricDetail.seriesPage = 1;
        updateMetricModeButtons();
        loadMetricDetailChart();
        loadMetricDetailSeries();
      });
    });
    document.querySelectorAll(".metric-range-btn").forEach(function (btn) {
      btn.addEventListener("click", function () {
        if (!state.metricDetail.data) {
          return;
        }
        state.metricDetail.rangeSec = Number(btn.getAttribute("data-range") || 3600);
        updateMetricRangeButtons();
        loadMetricDetailChart();
      });
    });
    byId("btn-metric-reset-zoom").addEventListener("click", function () {
      if (state.metricDetail.chartHandle) {
        state.metricDetail.chartHandle.resetZoom();
      }
      state.metricDetail.zoomed = false;
      byId("btn-metric-reset-zoom").disabled = true;
    });
    byId("metric-histogram-series").addEventListener("change", function (ev) {
      var idx = Number(ev.target.value || 0);
      var it = state.metricDetail.histogramItems[idx];
      if (it && it.latest_histogram) {
        renderHistogramBucketsTable(
          "metric-histogram-meta",
          "metric-histogram-tbody",
          it.latest_histogram,
          Boolean(it.buckets_truncated),
          formatLabelMap(it.labels, true)
        );
      }
    });
    byId("btn-keep-selected-labels").addEventListener("click", actionKeepOnlySelectedLabels);
    byId("btn-metric-labels-dryrun").addEventListener("click", actionDryRunMetricLabels);
    byId("metric-series-filter-form").addEventListener("submit", function (ev) {
      ev.preventDefault();
      if (!state.metricDetail.data) {
        return;
      }
      state.metricDetail.seriesMatcher = byId("metric-series-matcher").value || "";
      state.metricDetail.seriesPage = 1;
      loadMetricDetailSeries();
    });
    byId("metric-series-prev").addEventListener("click", function () {
      if (!state.metricDetail.data) {
        return;
      }
      if (state.metricDetail.seriesPage > 1) {
        state.metricDetail.seriesPage--;
        loadMetricDetailSeries();
      }
    });
    byId("metric-series-next").addEventListener("click", function () {
      if (!state.metricDetail.data) {
        return;
      }
      state.metricDetail.seriesPage++;
      loadMetricDetailSeries();
    });

    /* Explore controls */
    byId("btn-explore-run").addEventListener("click", runExploreQuery);
    byId("explore-query-input").addEventListener("keydown", function (ev) {
      if ((ev.ctrlKey || ev.metaKey) && ev.key === "Enter") {
        ev.preventDefault();
        runExploreQuery();
      }
    });
    byId("explore-examples").addEventListener("change", function (ev) {
      if (ev.target.value) {
        byId("explore-query-input").value = ev.target.value;
        runExploreQuery();
      }
    });
    document.querySelectorAll(".explore-mode-btn").forEach(function (btn) {
      btn.addEventListener("click", function () {
        state.explore.ruleMode = btn.getAttribute("data-rule-mode") || "before";
        updateExploreModeButtons();
        if ((byId("explore-query-input").value || "").trim()) {
          runExploreQuery();
        }
      });
    });
    byId("explore-autorefresh").addEventListener("change", function (ev) {
      state.explore.autoRefresh = Boolean(ev.target.checked);
      syncExploreAutoRefresh();
    });
    byId("btn-explore-reset-zoom").addEventListener("click", function () {
      if (state.explore.chartHandle) {
        state.explore.chartHandle.resetZoom();
      }
      state.explore.zoomed = false;
      state.explore.zoomBounds = null;
      byId("btn-explore-reset-zoom").disabled = true;
      byId("explore-result-meta").textContent = "Reset to full range · drag to zoom";
    });

    /* Labels filters & split-pane actions */
    function safeLoadLabels() {
      loadLabels().catch(function (err) {
        setErrorBanner("Failed to load labels: " + err.message);
      });
    }
    byId("labels-search").addEventListener("input", function (ev) {
      state.labels.q = ev.target.value;
      state.labels.page = 1;
      safeLoadLabels();
    });
    byId("labels-sort").addEventListener("change", function (ev) {
      state.labels.sort = ev.target.value;
      state.labels.page = 1;
      safeLoadLabels();
    });
    byId("labels-prev").addEventListener("click", function () {
      if (state.labels.page > 1) {
        state.labels.page--;
        safeLoadLabels();
      }
    });
    byId("labels-next").addEventListener("click", function () {
      state.labels.page++;
      safeLoadLabels();
    });
    byId("btn-label-drop-everywhere").addEventListener("click", function () {
      if (state.openLabelDetail && state.openLabelDetail.label) {
        actionDropLabelGlobally(state.openLabelDetail.label.name);
      }
    });

    /* Scrape URL modal */
    byId("btn-open-scrape-modal").addEventListener("click", openScrapeModal);
    byId("btn-close-scrape-modal").addEventListener("click", closeScrapeModal);
    byId("scrape-modal-backdrop").addEventListener("click", function (ev) {
      if (ev.target === byId("scrape-modal-backdrop")) {
        closeScrapeModal();
      }
    });
    byId("scrape-once-form").addEventListener("submit", submitScrapeOnce);
    byId("scrape-target-form").addEventListener("submit", submitAddScrapeTarget);

    /* Paste Metrics modal */
    byId("btn-open-exposition-modal").addEventListener("click", openExpositionModal);
    byId("btn-close-exposition-modal").addEventListener("click", closeExpositionModal);
    byId("btn-cancel-exposition").addEventListener("click", closeExpositionModal);
    byId("exposition-modal-backdrop").addEventListener("click", function (ev) {
      if (ev.target === byId("exposition-modal-backdrop")) {
        closeExpositionModal();
      }
    });
    byId("exposition-form").addEventListener("submit", submitExpositionPayload);

    /* Rules workbench forms */
    byId("rule-kind").addEventListener("change", updateRuleFormFields);
    updateRuleFormFields();

    byId("btn-toggle-add-rule").addEventListener("click", function () {
      cancelEditRule();
      byId("import-rules-panel").hidden = true;
      byId("rule-kind").focus();
    });
    byId("btn-cancel-add-rule").addEventListener("click", cancelEditRule);

    byId("btn-validate-rule").addEventListener("click", function () {
      if (!state.rulesLoaded) {
        showToast("Rules are still loading");
        return;
      }
      var candidate = cloneRules();
      var draft = buildRuleFromForm();
      if (state.editingRuleId) {
        var idx = findRuleIndex(candidate.rules, state.editingRuleId, -1);
        if (idx >= 0) {
          candidate.rules[idx] = mergeEditedRule(candidate.rules[idx], draft);
        }
      } else {
        candidate.rules.push(draft);
      }
      dryRunValidate(candidate, "rule-dryrun-summary");
    });

    byId("add-rule-form").addEventListener("submit", async function (ev) {
      ev.preventDefault();
      var newRule = buildRuleFromForm();
      var editId = state.editingRuleId;
      var ok = await enqueueRuleEdit(function (next) {
        if (editId) {
          var idx = findRuleIndex(next.rules, editId, -1);
          if (idx >= 0) {
            next.rules[idx] = mergeEditedRule(next.rules[idx], newRule);
            return { ruleset: next, toast: "Rule updated" };
          }
        }
        next.rules.push(newRule);
        return { ruleset: next, toast: "Rule added" };
      });
      if (ok) {
        cancelEditRule();
      }
    });

    byId("btn-toggle-import-rules").addEventListener("click", function () {
      var panel = byId("import-rules-panel");
      panel.hidden = !panel.hidden;
    });
    byId("btn-cancel-import").addEventListener("click", function () {
      byId("import-rules-panel").hidden = true;
      renderValidationErrors([]);
    });

    byId("import-rules-file").addEventListener("change", function (ev) {
      var file = ev.target.files && ev.target.files[0];
      if (!file) {
        return;
      }
      var reader = new window.FileReader();
      reader.onload = function () {
        byId("import-rules-text").value = String(reader.result || "");
      };
      reader.readAsText(file);
    });

    byId("btn-validate-import").addEventListener("click", function () {
      try {
        var parsed = JSON.parse(byId("import-rules-text").value);
        dryRunValidate(parsed, "import-dryrun-summary");
      } catch (_err) {
        byId("import-dryrun-summary").textContent = "Invalid JSON syntax";
      }
    });

    byId("btn-apply-import").addEventListener("click", async function () {
      try {
        var parsed = JSON.parse(byId("import-rules-text").value);
        var ok = await enqueueRuleEdit(function () {
          return { ruleset: parsed, toast: "Imported rules applied" };
        });
        if (ok) {
          byId("import-rules-panel").hidden = true;
          byId("import-dryrun-summary").textContent = "";
        }
      } catch (_err) {
        byId("import-dryrun-summary").textContent = "Invalid JSON syntax";
      }
    });

    byId("btn-clear-rules").addEventListener("click", function () {
      enqueueRuleEdit(function () {
        return { ruleset: { schema_version: 1, rules: [] }, toast: "All rules cleared" };
      });
    });

    /* Output sub-tabs */
    document.querySelectorAll(".subtab-btn").forEach(function (btn) {
      btn.addEventListener("click", function () {
        switchOutputSubTab(btn.getAttribute("data-output-tab"));
      });
    });
    byId("alloy-options-form").addEventListener("submit", function (ev) {
      ev.preventDefault();
      loadAlloyOutput();
    });
    byId("alloy-fleet-pipeline").addEventListener("change", loadAlloyOutput);
    byId("btn-copy-alloy").addEventListener("click", function () {
      copyElementText("alloy-output", "Alloy configuration");
    });
    byId("otel-options-form").addEventListener("submit", function (ev) {
      ev.preventDefault();
      state.otelOptions.processorName = (byId("otel-processor-name").value || "").trim();
      loadOTelOutput();
    });
    byId("btn-copy-otel").addEventListener("click", function () {
      copyElementText("otel-output", "OpenTelemetry Collector YAML");
    });
    byId("btn-refresh-am").addEventListener("click", loadAdaptiveMetricsOutput);
    byId("btn-copy-am").addEventListener("click", function () {
      copyElementText("am-output", "Adaptive Metrics JSON");
    });
    byId("tf-options-form").addEventListener("submit", function (ev) {
      ev.preventDefault();
      state.tfOptions.segment = (byId("tf-segment").value || "").trim();
      state.tfOptions.includeProvider = Boolean(byId("tf-include-provider").checked);
      loadTerraformOutput();
    });
    byId("tf-include-provider").addEventListener("change", function () {
      state.tfOptions.includeProvider = Boolean(byId("tf-include-provider").checked);
      loadTerraformOutput();
    });
    byId("btn-copy-tf").addEventListener("click", function () {
      copyElementText("tf-output", "Terraform HCL");
    });
    byId("btn-refresh-summary").addEventListener("click", loadSummaryOutput);
    byId("btn-copy-summary").addEventListener("click", function () {
      copyElementText("summary-output", "Markdown summary");
    });


    /* Global keyboard shortcuts: Esc closes dialogs, / focuses search, Tab traps inside modal */
    document.addEventListener("keydown", function (ev) {
      if (ev.key === "Escape") {
        closeAllModals();
        return;
      }
      if (ev.key === "Tab") {
        var openModal = null;
        [
          "scrape-modal-backdrop",
          "exposition-modal-backdrop",
          "reset-modal-backdrop",
          "snapshot-export-modal-backdrop",
          "snapshot-import-modal-backdrop"
        ].forEach(function (id) {
          var bd = byId(id);
          if (bd && !bd.hidden) {
            openModal = bd;
          }
        });
        if (openModal && typeof openModal.querySelectorAll === "function") {
          var focusables = Array.from(
            openModal.querySelectorAll("button, input, select, textarea, a[href]")
          ).filter(function (elNode) {
            return !elNode.disabled && !elNode.hidden;
          });
          if (focusables.length > 0) {
            var first = focusables[0];
            var last = focusables[focusables.length - 1];
            if (ev.shiftKey && document.activeElement === first) {
              ev.preventDefault();
              last.focus();
            } else if (!ev.shiftKey && document.activeElement === last) {
              ev.preventDefault();
              first.focus();
            }
          }
        }
        return;
      }
      if (ev.key === "/" && !ev.ctrlKey && !ev.metaKey && !ev.altKey) {
        var active = document.activeElement;
        var tag = active ? String(active.tagName || "").toUpperCase() : "";
        if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") {
          return;
        }
        if (state.activeTab === "overview") {
          ev.preventDefault();
          byId("metrics-search").focus();
        } else if (state.activeTab === "labels") {
          ev.preventDefault();
          byId("labels-search").focus();
        }
      }
    });
  }

  function updateEmptyAlloySnippetOrigin() {
    var el = byId("empty-alloy-snippet");
    if (!el) {
      return;
    }
    var origin = window.location && window.location.origin;
    if (!origin || !/^https?:\/\//i.test(origin)) {
      return;
    }
    el.textContent =
      'prometheus.remote_write "cardiscope" {\n' +
      "  endpoint {\n" +
      '    url              = "' +
      origin +
      '/api/v1/write"\n' +
      '    protobuf_message = "io.prometheus.write.v2.Request"\n' +
      (state.authEnabled ? '    bearer_token     = "<auth token>"\n' : "") +
      "  }\n" +
      "}";
  }

  /* Bootstrap */
  async function bootstrap() {
    initTheme();
    if (document.body && document.body.getAttribute("data-page") === "login") {
      initLoginPage();
      return;
    }

    bindEvents();
    try {
      var me = await apiFetch("/api/v1/auth/me");
      state.authEnabled = Boolean(me.auth_enabled);
      state.scrapeEnabled = Boolean(me.scrape_enabled);

      byId("btn-logout").hidden = !state.authEnabled;
      byId("btn-open-scrape-modal").hidden = !state.scrapeEnabled;
    } catch (err) {
      if (err.status === 401) {
        window.location.reload();
        return;
      }
      setErrorBanner("Failed to initialise: " + err.message);
      setPollStatus("error");
    }

    updateEmptyAlloySnippetOrigin();
    updateExportLinks();
    navigateFromHash();
    await refreshAll();
    startPolling();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", bootstrap);
  } else {
    bootstrap();
  }
})();
