(function () {
  "use strict";

  var POLL_INTERVAL_MS = 5000;
  var LEGACY_LABEL_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
  var AM_AGGREGATION_CHOICES = ["sum:counter", "sum", "min", "max", "count"];

  var state = {
    sessionId: "default",
    sessionEpoch: 0,
    sessionIncarnation: "",
    scope: "loopback",
    authEnabled: false,
    sessions: [],
    activeTab: "overview",
    outputSubTab: "alloy",
    paused: false,
    pollTimer: null,
    summary: null,
    ruleset: { schema_version: 1, rules: [] },
    rulesRevision: 0,
    rulesLoaded: false,
    metrics: { q: "", type: "", sort: "series_desc", page: 1, limit: 50, total: 0, items: [] },
    labels: { q: "", sort: "values_desc", page: 1, limit: 50, total: 0, items: [] },
    openMetricDetail: null,
    openLabelDetail: null,
    amDraftAggs: Object.create(null),
    lastAMExpressibilityKey: "",
    toastTimer: null
  };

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

    banner.hidden = true;
    banner.className = "banner banner-compact";
    banner.setAttribute("role", "status");
    banner.replaceChildren();
  }

  function showToast(msg) {
    var toast = byId("toast");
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
    badge.replaceChildren();
    badge.className = "status-badge";
    var sym = el("span");
    sym.setAttribute("aria-hidden", "true");
    if (mode === "paused") {
      badge.classList.add("status-warn");
      sym.textContent = "\u25B2";
      badge.append(sym, " Paused");
    } else if (mode === "error") {
      badge.classList.add("status-fail");
      sym.textContent = "\u25CF";
      badge.append(sym, " Error");
    } else {
      badge.classList.add("status-ok");
      sym.textContent = "\u25A0";
      badge.append(sym, " Live (5s)");
    }
  }

  function sessionBase() {
    return "/api/v1/sessions/" + encodeURIComponent(state.sessionId);
  }

  async function apiFetch(path, options) {
    var opts = Object.assign({}, options || {});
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
      var err = new Error(
        payload && payload.error && payload.error.message
          ? payload.error.message
          : "HTTP " + resp.status
      );
      err.status = resp.status;
      err.payload = payload;
      throw err;
    }
    return payload;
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
      });
    }
  }

  /* Login view (unauthenticated auth mode) */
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
        errText.textContent = "Enter a valid Admin or Session Access token.";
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

  /* Tab navigation via URL hash */
  function validTab(name) {
    if (name === "sessions" && state.scope === "session") {
      return false;
    }
    return name === "overview" || name === "labels" || name === "rules" || name === "output" || name === "sessions";
  }

  function switchTab(name, updateHash) {
    if (!validTab(name)) {
      name = "overview";
    }
    state.activeTab = name;
    var tabs = document.querySelectorAll(".tab-btn");
    tabs.forEach(function (btn) {
      var selected = btn.getAttribute("data-tab") === name;
      btn.setAttribute("aria-selected", selected ? "true" : "false");
    });
    ["overview", "labels", "rules", "output", "sessions"].forEach(function (t) {
      var sec = byId("view-" + t);
      if (sec) {
        sec.hidden = t !== name;
      }
    });
    if (updateHash) {
      window.location.hash = "#" + name;
    }
    refreshActiveTab();
  }

  function updateExportLinks() {
    if (!state.sessionId) {
      return;
    }
    byId("btn-export-rules").setAttribute("href", sessionBase() + "/rules?download=true");
    byId("btn-download-alloy").setAttribute("href", buildAlloyURL(true));
    byId("btn-download-am").setAttribute("href", sessionBase() + "/emit/adaptive-metrics?download=true");
    byId("btn-download-summary").setAttribute("href", sessionBase() + "/emit/summary?download=true");
  }

  function formatTimestamp(iso) {
    if (!iso) {
      return "Never (loopback)";
    }
    var d = new Date(iso);
    if (Number.isNaN(d.getTime())) {
      return String(iso);
    }
    return d.toISOString().replace("T", " ").replace(/\.\d+Z$/, "Z");
  }

  function canManageSessions() {
    return state.scope === "admin" || state.scope === "loopback";
  }

  function renderSessionSelector() {
    var sel = byId("session-selector");
    var badge = byId("session-badge");
    if (!canManageSessions()) {
      sel.hidden = true;
      badge.textContent = "session: " + (state.sessionId || "-");
      return;
    }
    sel.replaceChildren();
    state.sessions.forEach(function (s) {
      var opt = el("option", "", s.id);
      opt.value = s.id;
      if (s.id === state.sessionId) {
        opt.selected = true;
      }
      sel.append(opt);
    });
    sel.hidden = state.sessions.length === 0;
    badge.textContent = state.sessionId ? "session: " + state.sessionId : "no active session";
  }

  function renderSessionErrors(fieldErrors) {
    var list = byId("sessions-errors");
    list.replaceChildren();
    if (!fieldErrors || fieldErrors.length === 0) {
      list.hidden = true;
      return;
    }
    fieldErrors.forEach(function (fe) {
      list.append(el("li", "", fe.field + ": " + fe.message));
    });
    list.hidden = false;
  }

  function openSessionTokensModal(created) {
    byId("created-session-id").textContent = "Session ID: " + created.session.id;
    byId("created-ingest-token").textContent = created.ingest_token || "";

    var sessRow = byId("created-session-token-row");
    var sessTok = byId("created-session-token");
    if (created.session_token) {
      sessTok.textContent = created.session_token;
      sessRow.hidden = false;
    } else {
      sessTok.textContent = "";
      sessRow.hidden = true;
    }

    var origin = window.location.origin || ("http://" + (document.body.getAttribute("data-listen-addr") || "127.0.0.1:8080"));
    var snippet =
      'prometheus.remote_write "cardiscope" {\n' +
      '\tendpoint {\n' +
      '\t\turl              = "' + origin + '/api/v1/write"\n' +
      '\t\tprotobuf_message = "io.prometheus.write.v2.Request"\n' +
      '\t\tbasic_auth {\n' +
      '\t\t\tusername = "' + created.session.id + '"\n' +
      '\t\t\tpassword = "' + (created.ingest_token || "") + '"\n' +
      '\t\t}\n' +
      '\t}\n' +
      '}';
    byId("created-alloy-snippet").textContent = snippet;
    byId("session-tokens-modal-backdrop").hidden = false;
  }

  function closeSessionTokensModal() {
    byId("session-tokens-modal-backdrop").hidden = true;
    byId("created-ingest-token").textContent = "";
    byId("created-session-token").textContent = "";
    byId("created-alloy-snippet").textContent = "";
  }

  function renderSessionsTable() {
    renderSessionSelector();
    byId("sessions-count-label").textContent = formatInt(state.sessions.length) + " session(s)";
    var tbody = byId("sessions-tbody");
    tbody.replaceChildren();
    if (state.sessions.length === 0) {
      var emptyTr = el("tr");
      var emptyTd = el("td", "meta", "No active sessions. Create a session above to mint scoped ingest and workbench tokens.");
      emptyTd.setAttribute("colspan", "7");
      emptyTr.append(emptyTd);
      tbody.append(emptyTr);
      return;
    }
    state.sessions.forEach(function (s) {
      var tr = el("tr");
      var idCell = el("td", "mono-cell", s.id);
      if (s.id === state.sessionId) {
        idCell.append(" ", el("span", "mini-badge mini-badge-accent", "ACTIVE"));
      }
      tr.append(
        idCell,
        el("td", "col-num", formatInt(s.captured_series)),
        el("td", "col-num", formatInt(s.metric_count)),
        el("td", "col-num", formatFloat(s.included_dpm)),
        el("td", "meta", formatTimestamp(s.created_at)),
        el("td", "meta", formatTimestamp(s.expires_at))
      );

      var actTd = el("td", "actions-cell");
      var openBtn = el("button", "btn btn-sm btn-primary", "Open");
      openBtn.type = "button";
      openBtn.addEventListener("click", function () {
        selectSession(s.id, true);
      });
      var purgeBtn = el("button", "btn btn-sm", "Purge");
      purgeBtn.type = "button";
      purgeBtn.addEventListener("click", async function () {
        try {
          await apiFetch("/api/v1/sessions/" + encodeURIComponent(s.id) + "/purge", { method: "POST" });
          showToast("Purged session " + s.id);
          var changed = await loadSessions();
          if (changed || state.sessionId === s.id) {
            await refreshAll();
          }
        } catch (err) {
          showToast("Purge failed: " + err.message);
        }
      });
      var delBtn = el("button", "btn btn-sm btn-danger", "Delete");
      delBtn.type = "button";
      delBtn.disabled = !state.authEnabled && s.id === "default";
      delBtn.addEventListener("click", async function () {
        try {
          await apiFetch("/api/v1/sessions/" + encodeURIComponent(s.id), { method: "DELETE" });
          showToast("Deleted session " + s.id);
          if (state.sessionId === s.id) {
            resetSessionContext("");
          }
          await loadSessions();
          await refreshAll();
        } catch (err) {
          showToast("Delete failed: " + err.message);
        }
      });
      actTd.append(openBtn, purgeBtn, delBtn);
      tr.append(actTd);
      tbody.append(tr);
    });
  }

  function isCurrentSession(reqEpoch, reqSession) {
    return state.sessionEpoch === reqEpoch && state.sessionId === reqSession;
  }

  function sessionIncarnationKey(s) {
    if (!s) {
      return "";
    }
    var uid = s.uid ? String(s.uid) : "";
    var created = s.created_at ? String(s.created_at) : "";
    var expires = s.expires_at ? String(s.expires_at) : "";
    if (!uid && !created && !expires) {
      return "";
    }
    return uid + "|" + created + "|" + expires;
  }

  function reconcileSessionIncarnation(sessionMeta) {
    if (!sessionMeta || !state.sessionId || sessionMeta.id !== state.sessionId) {
      return false;
    }
    var nextInc = sessionIncarnationKey(sessionMeta);
    if (!nextInc) {
      return false;
    }
    if (!state.sessionIncarnation) {
      state.sessionIncarnation = nextInc;
      return false;
    }
    if (state.sessionIncarnation !== nextInc) {
      resetSessionContext(state.sessionId, nextInc);
      return true;
    }
    return false;
  }

  function clearSessionViews() {
    [
      "metrics-tbody",
      "labels-tbody",
      "rules-list",
      "am-expressibility-tbody",
      "metric-drawer-labels",
      "label-drawer-body"
    ].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.replaceChildren();
      }
    });
    [
      "alloy-output",
      "am-output",
      "summary-output",
      "rule-dryrun-summary",
      "import-dryrun-summary"
    ].forEach(function (id) {
      var node = byId(id);
      if (node) {
        node.textContent = "";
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
  }

  function resetSessionContext(nextSessionId, nextIncarnation) {
    state.sessionEpoch++;
    rulesMutationSeq++;
    state.sessionId = nextSessionId || "";
    state.sessionIncarnation = nextIncarnation || "";
    state.ruleset = { schema_version: 1, rules: [] };
    state.rulesRevision = 0;
    state.rulesLoaded = false;
    state.summary = null;
    state.openMetricDetail = null;
    state.openLabelDetail = null;
    state.amDraftAggs = Object.create(null);
    state.lastAMExpressibilityKey = "";
    state.metrics.page = 1;
    state.metrics.total = 0;
    state.metrics.items = [];
    state.labels.page = 1;
    state.labels.total = 0;
    state.labels.items = [];
    needsPostEditRefresh = false;
    closeMetricDrawer();
    closeLabelDrawer();
    clearSessionViews();
    updateExportLinks();
    renderSessionSelector();
    renderRulesList();
  }

  async function selectSession(id, goOverview) {
    var matched = null;
    for (var i = 0; i < state.sessions.length; i++) {
      if (state.sessions[i].id === id) {
        matched = state.sessions[i];
        break;
      }
    }
    resetSessionContext(id, sessionIncarnationKey(matched));
    if (goOverview) {
      switchTab("overview", true);
    }
    await refreshAll();
  }

  async function loadSessions() {
    if (!canManageSessions()) {
      return false;
    }
    var reqEpoch = state.sessionEpoch;
    var resp = await apiFetch("/api/v1/sessions");
    state.sessions = (resp && resp.sessions) || [];
    if (state.sessionEpoch !== reqEpoch) {
      renderSessionsTable();
      return false;
    }
    var matched = null;
    for (var i = 0; i < state.sessions.length; i++) {
      if (state.sessions[i].id === state.sessionId) {
        matched = state.sessions[i];
        break;
      }
    }
    var changed = false;
    if (!matched) {
      var nextSess = state.sessions.length > 0 ? state.sessions[0] : null;
      var nextId = nextSess ? nextSess.id : "";
      if (nextId !== state.sessionId || state.sessionIncarnation !== "") {
        resetSessionContext(nextId, sessionIncarnationKey(nextSess));
        changed = true;
      }
    } else if (reconcileSessionIncarnation(matched)) {
      changed = true;
    }
    renderSessionsTable();
    return changed;
  }

  /* Render summary stat strip */
  function renderSummary(data) {
    state.summary = data;
    var ingest = data.ingest;
    var pred = data.prediction;

    byId("session-badge").textContent = "session: " + data.session.id;
    var dpmInput = byId("included-dpm-input");
    if (document.activeElement !== dpmInput) {
      dpmInput.value = String(data.session.included_dpm);
    }

    byId("stat-series").textContent = formatInt(pred.before_series) + " -> " + formatInt(pred.after_series);
    byId("stat-series-sub").textContent = formatInt(ingest.metric_count) + " metrics captured";

    byId("stat-reduction").textContent = Number(pred.reduction_percent || 0).toFixed(1) + "%";
    byId("stat-reduction-sub").textContent =
      formatInt(pred.dropped_series) + " dropped, " + formatInt(pred.collapsed_series) + " collapsed";

    if (ingest.estimated_dpm === null || ingest.estimated_dpm === undefined) {
      byId("stat-dpm").textContent = "N/A";
      byId("stat-dpm-sub").textContent = "Single scrape or idle";
    } else {
      byId("stat-dpm").textContent = formatFloat(ingest.estimated_dpm);
      byId("stat-dpm-sub").textContent = "Alloy projected: " + formatFloat(pred.alloy_projected_dpm);
    }

    byId("stat-billable").textContent =
      formatFloat(pred.before_billable_series_equiv) + " -> " + formatFloat(pred.alloy_billable_series_equiv);
    if (pred.am_billable_series_equiv === null || pred.am_billable_series_equiv === undefined) {
      byId("stat-am-sub").textContent = "Adaptive Metrics: N/A";
    } else {
      byId("stat-am-sub").textContent =
        "Adaptive Metrics: " +
        formatFloat(pred.am_billable_series_equiv) +
        " (" +
        formatInt(pred.am_projected_series) +
        " series)";
    }

    var overflowBanner = byId("banner-overflow");
    if (ingest.cap_reached) {
      byId("banner-overflow-text").textContent =
        "Cardinality cap reached (" +
        (ingest.cap_reason || "limit") +
        "): +" +
        formatInt(ingest.overflow_estimated_series) +
        " estimated overflow series. Predictions cover captured series only.";
      overflowBanner.hidden = false;
    } else {
      overflowBanner.hidden = true;
    }

    renderHistoryStatus(data.history);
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
    byId("stat-rules").textContent = enabledCount + " / " + rules.length;
    byId("stat-rules-sub").textContent = "revision " + state.rulesRevision;
    byId("rules-tab-count").textContent = String(enabledCount);
    byId("rules-rev-label").textContent = "Revision " + state.rulesRevision;
    byId("banner-allowlist").hidden = !hasAllowlist;
  }

  function renderCollisions(warnings) {
    var box = byId("rules-collisions");
    var list = byId("rules-collisions-list");
    list.replaceChildren();
    if (!warnings || warnings.length === 0) {
      box.hidden = true;
      return;
    }
    warnings.forEach(function (cw) {
      var line = el(
        "div",
        "helper-note",
        cw.metric +
          ": " +
          formatInt(cw.series_count) +
          " collapsed series after dropping [" +
          (cw.dropped_labels || []).join(", ") +
          "]"
      );
      list.append(line);
    });
    box.hidden = false;
  }

  /* Overview metrics table */
  function metricRuleStatus(metricName) {
    var rules = (state.ruleset && state.ruleset.rules) || [];
    var dropped = false;
    var kept = false;
    for (var i = 0; i < rules.length; i++) {
      var r = rules[i];
      if (!r.enabled) {
        continue;
      }
      if (r.kind === "drop_metric" && r.match_type === "exact" && r.metric === metricName) {
        dropped = true;
      }
      if (r.kind === "keep_metrics" && Array.isArray(r.metrics) && r.metrics.indexOf(metricName) !== -1) {
        kept = true;
      }
    }
    return { dropped: dropped, kept: kept };
  }

  function renderMetricsTable(resp) {
    state.metrics.total = resp.total;
    state.metrics.items = resp.items || [];

    var empty = byId("metrics-empty");
    var wrap = byId("metrics-table-wrap");
    var hasFilters = Boolean(state.metrics.q || state.metrics.type);
    var totalCaptured = state.summary ? state.summary.ingest.metric_count : resp.total;
    if (totalCaptured === 0 && !hasFilters) {
      empty.hidden = false;
      wrap.hidden = true;
    } else {
      empty.hidden = true;
      wrap.hidden = false;
    }

    byId("metrics-count-label").textContent = formatInt(resp.total) + " metrics";

    var tbody = byId("metrics-tbody");
    tbody.replaceChildren();
    if (state.metrics.items.length === 0) {
      var emptyRow = el("tr");
      var td = el("td", "meta", "No metrics match the current filter.");
      td.setAttribute("colspan", "9");
      emptyRow.append(td);
      tbody.append(emptyRow);
    } else {
      state.metrics.items.forEach(function (m) {
        var tr = el("tr");
        var status = metricRuleStatus(m.name);

        var nameTd = el("td", "mono-cell", m.name);
        var typeTd = el("td");
        typeTd.append(el("span", "type-badge", m.type));

        var helpTd = el("td", "help-cell", m.help || "-");
        if (m.help) {
          helpTd.title = m.help;
        }

        var seriesTd = el("td", "col-num", formatInt(m.active_series));
        var pctTd = el("td", "col-num", Number(m.percent_of_total || 0).toFixed(1) + "%");
        var dpmTd = el("td", "col-num", m.estimated_dpm === null ? "N/A" : formatFloat(m.estimated_dpm));
        var afterTd = el("td", "col-num", formatInt(m.after_series));

        var sigTd = el("td");
        var badges = el("div", "badge-group");
        if (m.has_native_histogram) {
          badges.append(el("span", "mini-badge mini-badge-accent", "NH"));
        }
        if (m.out_of_order_samples > 0) {
          badges.append(el("span", "mini-badge mini-badge-warn", "OOO:" + m.out_of_order_samples));
        }
        if (m.duplicate_timestamp_samples > 0) {
          badges.append(el("span", "mini-badge mini-badge-warn", "DUP:" + m.duplicate_timestamp_samples));
        }
        if (m.overflow_samples > 0) {
          badges.append(el("span", "mini-badge mini-badge-warn", "OVF:" + m.overflow_samples));
        }
        if (status.dropped) {
          badges.append(el("span", "mini-badge mini-badge-warn", "DROPPED"));
        }
        if (status.kept) {
          badges.append(el("span", "mini-badge mini-badge-ok", "KEPT"));
        }
        sigTd.append(badges);

        var actTd = el("td", "actions-cell");
        var dropBtn = el("button", "btn btn-sm", "Drop");
        dropBtn.type = "button";
        dropBtn.addEventListener("click", function () {
          actionDropMetric(m.name);
        });
        var keepBtn = el("button", "btn btn-sm", "Keep");
        keepBtn.type = "button";
        keepBtn.addEventListener("click", function () {
          actionKeepMetric(m.name);
        });
        var inspectBtn = el("button", "btn btn-sm btn-primary", "Inspect");
        inspectBtn.type = "button";
        inspectBtn.addEventListener("click", function () {
          openMetricDetail(m.metric_id);
        });
        actTd.append(dropBtn, keepBtn, inspectBtn);

        tr.append(nameTd, typeTd, helpTd, seriesTd, pctTd, dpmTd, afterTd, sigTd, actTd);
        tbody.append(tr);
      });
    }

    var totalPages = Math.max(1, Math.ceil(resp.total / state.metrics.limit));
    byId("metrics-page-info").textContent = "Page " + state.metrics.page + " of " + totalPages;
    byId("metrics-prev").disabled = state.metrics.page <= 1;
    byId("metrics-next").disabled = state.metrics.page >= totalPages;
  }

  /* Metric Detail Drawer */
  async function openMetricDetail(metricId) {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    if (!reqSession) {
      return;
    }
    try {
      var detail = await apiFetch(sessionBase() + "/metrics/" + metricId + "?top_k=20");
      if (!isCurrentSession(reqEpoch, reqSession)) {
        return;
      }
      state.openMetricDetail = detail;
      renderMetricDrawer(detail);
      byId("metric-drawer-backdrop").hidden = false;
    } catch (err) {
      if (isCurrentSession(reqEpoch, reqSession)) {
        showToast("Failed to load metric detail: " + err.message);
      }
    }
  }

  function closeMetricDrawer() {
    byId("metric-drawer-backdrop").hidden = true;
    state.openMetricDetail = null;
  }

  function renderMetricDrawer(detail) {
    var m = detail.metric;
    byId("metric-drawer-title").textContent = m.name;

    var meta = byId("metric-drawer-meta");
    meta.replaceChildren(
      el("span", "type-badge", m.type),
      el("span", "meta", "Series: " + formatInt(m.active_series) + " -> " + formatInt(m.after_series)),
      el("span", "meta", "DPM: " + (m.estimated_dpm === null ? "N/A" : formatFloat(m.estimated_dpm)))
    );
    if (m.unit) {
      meta.append(el("span", "meta", "Unit: " + m.unit));
    }

    byId("metric-drawer-help").textContent = m.help || "No help text reported.";

    var container = byId("metric-drawer-labels");
    container.replaceChildren();
    if (!detail.labels || detail.labels.length === 0) {
      container.append(el("p", "meta", "No labels other than __name__ observed on active series."));
      return;
    }

    detail.labels.forEach(function (ls) {
      var card = el("div", "label-card");
      var head = el("div", "label-card-head");

      var checkWrap = el("label", "label-check");
      var cb = el("input");
      cb.type = "checkbox";
      cb.checked = true;
      cb.setAttribute("data-keep-label", ls.name);
      checkWrap.append(cb, ls.name);

      var right = el("div", "toolbar-group");
      right.append(el("span", "meta", formatInt(ls.distinct_values) + " distinct"));

      var dropLabelBtn = el("button", "btn btn-sm btn-danger", "Drop label on this metric");
      dropLabelBtn.type = "button";
      dropLabelBtn.addEventListener("click", function () {
        actionDropMetricLabel(m.name, ls.name);
      });
      right.append(dropLabelBtn);

      head.append(checkWrap, right);
      card.append(head);

      var tableWrap = el("div", "table-wrap");
      var table = el("table", "data-table");
      var thead = el("thead");
      var htr = el("tr");
      htr.append(el("th", "", "Top value"), el("th", "col-num", "Series"), el("th", "", "Action"));
      thead.append(htr);

      var tbody = el("tbody");
      (ls.top_values || []).forEach(function (tv) {
        var tr = el("tr");
        tr.append(el("td", "mono-cell", tv.value));
        tr.append(el("td", "col-num", formatInt(tv.series_count)));
        var actTd = el("td", "actions-cell");
        var dropValBtn = el("button", "btn btn-sm", "Drop series matching value");
        dropValBtn.type = "button";
        dropValBtn.addEventListener("click", function () {
          actionDropSeriesValue(ls.name, tv.value);
        });
        actTd.append(dropValBtn);
        tr.append(actTd);
        tbody.append(tr);
      });

      table.append(thead, tbody);
      tableWrap.append(table);
      card.append(tableWrap);
      container.append(card);
    });
  }

  /* Labels View & Drawer */
  function renderLabelsTable(resp) {
    state.labels.total = resp.total;
    state.labels.items = resp.items || [];
    byId("labels-count-label").textContent = formatInt(resp.total) + " labels";

    var tbody = byId("labels-tbody");
    tbody.replaceChildren();
    if (state.labels.items.length === 0) {
      var tr = el("tr");
      var td = el("td", "meta", "No labels observed yet.");
      td.setAttribute("colspan", "4");
      tr.append(td);
      tbody.append(tr);
    } else {
      state.labels.items.forEach(function (lr) {
        var tr = el("tr");
        tr.append(
          el("td", "mono-cell", lr.name),
          el("td", "col-num", formatInt(lr.distinct_values)),
          el("td", "col-num", formatInt(lr.metric_count))
        );
        var actTd = el("td", "actions-cell");
        var inspectBtn = el("button", "btn btn-sm btn-primary", "Inspect");
        inspectBtn.type = "button";
        inspectBtn.addEventListener("click", function () {
          openLabelDetail(lr.label_id);
        });
        var dropBtn = el("button", "btn btn-sm btn-danger", "Drop globally");
        dropBtn.type = "button";
        dropBtn.addEventListener("click", function () {
          actionDropLabelGlobally(lr.name);
        });
        actTd.append(inspectBtn, dropBtn);
        tr.append(actTd);
        tbody.append(tr);
      });
    }

    var totalPages = Math.max(1, Math.ceil(resp.total / state.labels.limit));
    byId("labels-page-info").textContent = "Page " + state.labels.page + " of " + totalPages;
    byId("labels-prev").disabled = state.labels.page <= 1;
    byId("labels-next").disabled = state.labels.page >= totalPages;
  }

  async function openLabelDetail(labelId) {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    if (!reqSession) {
      return;
    }
    try {
      var detail = await apiFetch(sessionBase() + "/labels/" + labelId + "?top_k=20");
      if (!isCurrentSession(reqEpoch, reqSession)) {
        return;
      }
      state.openLabelDetail = detail;
      renderLabelDrawer(detail);
      byId("label-drawer-backdrop").hidden = false;
    } catch (err) {
      if (isCurrentSession(reqEpoch, reqSession)) {
        showToast("Failed to load label detail: " + err.message);
      }
    }
  }

  function closeLabelDrawer() {
    byId("label-drawer-backdrop").hidden = true;
    state.openLabelDetail = null;
  }

  function renderLabelDrawer(detail) {
    byId("label-drawer-title").textContent = detail.label.name;
    byId("label-drawer-meta").textContent =
      formatInt(detail.label.distinct_values) +
      " distinct values across " +
      formatInt(detail.label.metric_count) +
      " metrics";

    var body = byId("label-drawer-body");
    body.replaceChildren();

    var dropBtn = el("button", "btn btn-danger btn-sm", "Drop label globally");
    dropBtn.type = "button";
    dropBtn.addEventListener("click", function () {
      actionDropLabelGlobally(detail.label.name);
    });
    body.append(dropBtn);

    var tableWrap = el("div", "table-wrap");
    var table = el("table", "data-table");
    var thead = el("thead");
    var htr = el("tr");
    htr.append(el("th", "", "Top value"), el("th", "col-num", "Series"), el("th", "", "Action"));
    thead.append(htr);

    var tbody = el("tbody");
    (detail.top_values || []).forEach(function (tv) {
      var tr = el("tr");
      tr.append(el("td", "mono-cell", tv.value), el("td", "col-num", formatInt(tv.series_count)));
      var actTd = el("td", "actions-cell");
      var dropValBtn = el("button", "btn btn-sm", "Drop series matching value");
      dropValBtn.type = "button";
      dropValBtn.addEventListener("click", function () {
        actionDropSeriesValue(detail.label.name, tv.value);
      });
      actTd.append(dropValBtn);
      tr.append(actTd);
      tbody.append(tr);
    });
    table.append(thead, tbody);
    tableWrap.append(table);
    body.append(el("p", "stat-label", "Top values"), tableWrap);

    var chips = el("div", "metrics-chip-list");
    (detail.metrics || []).forEach(function (name) {
      chips.append(el("span", "metric-chip", name));
    });
    body.append(el("p", "stat-label", "Affected metrics (up to 100)"), chips);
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
          (r.replacement === undefined || r.replacement === null ? "$1" : JSON.stringify(r.replacement))
        );
      default:
        return r.kind;
    }
  }

  function renderValidationErrors(fieldErrors) {
    var list = byId("rules-errors");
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

  function renderRulesList() {
    renderRulesSummaryBadges();
    var container = byId("rules-list");
    container.replaceChildren();
    if (!state.rulesLoaded) {
      return;
    }
    var rules = (state.ruleset && state.ruleset.rules) || [];
    var pred = state.summary ? state.summary.prediction : null;

    if (rules.length === 0) {
      container.append(el("p", "meta", "No rules configured yet. Use Overview actions, Metric Detail, or Add rule."));
      return;
    }

    rules.forEach(function (r, idx) {
      var ruleId = r.id;
      var row = el("div", r.enabled ? "rule-item" : "rule-item rule-disabled");
      var main = el("div", "rule-main");
      var head = el("div", "rule-head");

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

      head.append(toggle, el("span", "type-badge", r.kind));
      if (pred && pred.dropped_by_rule && pred.dropped_by_rule[r.id]) {
        head.append(el("span", "mini-badge mini-badge-ok", "-" + formatInt(pred.dropped_by_rule[r.id]) + " dropped"));
      }
      if (pred && pred.collapsed_by_rule && pred.collapsed_by_rule[r.id]) {
        head.append(el("span", "mini-badge mini-badge-warn", formatInt(pred.collapsed_by_rule[r.id]) + " collapsed"));
      }
      if (ruleUsesNonLegacyName(r)) {
        head.append(el("span", "mini-badge mini-badge-accent", "UTF-8 (Prom 3.x+)"));
      }
      main.append(head, el("div", "rule-desc", describeRule(r)));
      if (r.comment) {
        main.append(el("div", "helper-note", r.comment));
      }

      var controls = el("div", "toolbar-group");
      var upBtn = el("button", "btn btn-sm", "Up");
      upBtn.type = "button";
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

      var downBtn = el("button", "btn btn-sm", "Down");
      downBtn.type = "button";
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

      var delBtn = el("button", "btn btn-sm btn-danger", "Delete");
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

      controls.append(upBtn, downBtn, delBtn);
      row.append(main, controls);
      container.append(row);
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

  // Serialise every rule mutation so overlapping clicks wait for the previous
  // PUT /rules response, clone the latest state.ruleset, and never overwrite
  // earlier edits. Captures sessionEpoch and sessionId at enqueue time so a
  // queued edit is aborted if the operator switches sessions before it runs.
  function enqueueRuleEdit(mutatorFn) {
    var editEpoch = state.sessionEpoch;
    var editSession = state.sessionId;
    if (!editSession || !state.rulesLoaded) {
      if (editSession && !state.rulesLoaded) {
        showToast("Session rules are still loading");
      }
      return Promise.resolve(false);
    }
    pendingRuleEditsByEpoch[editEpoch] = epochPendingEdits(editEpoch) + 1;
    rulesMutationSeq++;
    var run = ruleEditQueue.then(async function () {
      try {
        if (!state.rulesLoaded || !isCurrentSession(editEpoch, editSession)) {
          return false;
        }
        var current = cloneRules();
        var plan = mutatorFn(current);
        if (!plan || !plan.ruleset) {
          return false;
        }
        if (!state.rulesLoaded || !isCurrentSession(editEpoch, editSession)) {
          return false;
        }
        var ok = await saveRules(plan.ruleset, plan.toast, editEpoch, editSession);
        if (ok && isCurrentSession(editEpoch, editSession)) {
          if (typeof plan.onSuccess === "function") {
            plan.onSuccess();
          }
          needsPostEditRefresh = true;
        }
        return ok;
      } catch (err) {
        if (isCurrentSession(editEpoch, editSession)) {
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
        if (remaining === 0 && needsPostEditRefresh && isCurrentSession(editEpoch, editSession)) {
          needsPostEditRefresh = false;
          await refreshAll();
          if (state.openMetricDetail && isCurrentSession(editEpoch, editSession)) {
            await openMetricDetail(state.openMetricDetail.metric.metric_id);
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

  async function saveRules(ruleset, toastMsg, editEpoch, editSession) {
    var targetEpoch = editEpoch === undefined ? state.sessionEpoch : editEpoch;
    var targetSession = editSession === undefined ? state.sessionId : editSession;
    if (!targetSession || !isCurrentSession(targetEpoch, targetSession)) {
      return false;
    }
    renderValidationErrors([]);
    try {
      var resp = await apiFetch("/api/v1/sessions/" + encodeURIComponent(targetSession) + "/rules", {
        method: "PUT",
        json: ruleset
      });
      if (!isCurrentSession(targetEpoch, targetSession)) {
        return false;
      }
      state.ruleset = resp.ruleset;
      state.rulesRevision = Number(resp.revision || 0);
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
      if (!isCurrentSession(targetEpoch, targetSession)) {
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

  /* Interactive rule actions */
  function actionDropMetric(metricName) {
    return enqueueRuleEdit(function (next) {
      var already = next.rules.some(function (r) {
        return r.enabled && r.kind === "drop_metric" && r.match_type === "exact" && r.metric === metricName;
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

  function actionKeepMetric(metricName) {
    return enqueueRuleEdit(function (next) {
      // If an enabled exact drop_metric targets this metric, remove it first.
      var removedDrop = false;
      next.rules = next.rules.filter(function (r) {
        if (r.enabled && r.kind === "drop_metric" && r.match_type === "exact" && r.metric === metricName) {
          removedDrop = true;
          return false;
        }
        return true;
      });
      if (removedDrop) {
        return { ruleset: next, toast: "Removed drop rule for " + metricName };
      }

      // Otherwise create or append to the single enabled keep_metrics rule.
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

  function actionKeepOnlySelectedLabels() {
    if (!state.openMetricDetail) {
      return;
    }
    var metricName = state.openMetricDetail.metric.name;
    var checks = byId("metric-drawer-labels").querySelectorAll("input[data-keep-label]");
    var unselected = [];
    checks.forEach(function (cb) {
      if (!cb.checked) {
        var name = cb.getAttribute("data-keep-label");
        if (name && name !== "__name__") {
          unselected.push(name);
        }
      }
    });
    if (unselected.length === 0) {
      showToast("Uncheck at least one label to drop unselected labels");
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
            comment: "Keep only selected labels on " + metricName
          });
          added++;
        }
      });
      if (added === 0) {
        showToast("All unchecked labels already have drop rules");
        return null;
      }
      return {
        ruleset: next,
        toast: "Added " + added + " drop_metric_label rule(s). Future labels are not dropped automatically."
      };
    });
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

  /* Add-rule form helpers */
  function updateRuleFormFields() {
    var kind = byId("rule-kind").value;
    byId("field-metric").hidden = !(kind === "drop_metric" || kind === "drop_metric_label");
    byId("field-match-type").hidden = !(kind === "drop_metric" || kind === "drop_metric_label");
    byId("field-metrics").hidden = kind !== "keep_metrics";
    byId("field-label").hidden = !(kind === "drop_metric_label" || kind === "drop_series" || kind === "keep_series");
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

  function buildRuleFromForm() {
    var kind = byId("rule-kind").value;
    var r = { kind: kind, enabled: true };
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
      var res = await apiFetch(sessionBase() + "/rules/validate", {
        method: "POST",
        json: ruleset
      });
      if (!res.valid) {
        renderValidationErrors(res.field_errors);
        target.textContent = "Invalid (" + res.field_errors.length + " error(s))";
        return false;
      }
      target.textContent =
        "Valid: " +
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

  /* Alloy Output View */
  function buildAlloyURL(download) {
    var params = new URLSearchParams();
    var comp = byId("alloy-component-label").value.trim();
    var fwd = byId("alloy-forward-to").value.trim();
    var fleet = byId("alloy-fleet-pipeline").checked;
    var pipeName = byId("alloy-pipeline-name").value.trim();
    var matchers = byId("alloy-matchers")
      .value.split(/\r?\n/)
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
    return sessionBase() + "/emit/alloy" + (qs ? "?" + qs : "");
  }

  async function loadAlloyOutput() {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    if (!reqSession) {
      return;
    }
    updateExportLinks();
    var out = byId("alloy-output");
    try {
      var resp = await apiFetch(buildAlloyURL(false));
      if (!isCurrentSession(reqEpoch, reqSession)) {
        return;
      }
      out.textContent = resp.content || "";
    } catch (err) {
      if (isCurrentSession(reqEpoch, reqSession)) {
        out.textContent = "// Error generating Alloy configuration: " + err.message;
      }
    }
  }

  function expressibilityBadge(status) {
    var badge = el("span", "status-badge");
    var sym = el("span");
    sym.setAttribute("aria-hidden", "true");
    if (status === "exact") {
      badge.classList.add("status-ok");
      sym.textContent = "\u25A0";
    } else if (status === "warning" || status === "needs_aggregation_choice") {
      badge.classList.add("status-warn");
      sym.textContent = "\u25B2";
    } else {
      badge.classList.add("status-fail");
      sym.textContent = "\u25CF";
    }
    badge.append(sym, " " + status);
    return badge;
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
          state.lastAMExpressibilityKey = "";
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

  function renderAdaptiveMetricsOutput(resp) {
    var out = byId("am-output");
    var rulesArr = (resp && resp.rules) || [];
    out.textContent = JSON.stringify(rulesArr, null, 2);

    var tbody = byId("am-expressibility-tbody");
    var items = (resp && resp.expressibility && resp.expressibility.items) || [];
    var expKey = JSON.stringify({ rev: state.rulesRevision, items: items });
    var hasDrafts = Object.keys(state.amDraftAggs).length > 0;
    var activeInside =
      typeof tbody.contains === "function" &&
      document.activeElement &&
      tbody.contains(document.activeElement);
    if (expKey === state.lastAMExpressibilityKey && (hasDrafts || activeInside)) {
      return;
    }
    state.lastAMExpressibilityKey = expKey;
    pruneAMDrafts(items);

    tbody.replaceChildren();
    if (items.length === 0) {
      var emptyTr = el("tr");
      var emptyTd = el("td", "meta", "No enabled rules to translate.");
      emptyTd.setAttribute("colspan", "4");
      emptyTr.append(emptyTd);
      tbody.append(emptyTr);
      return;
    }

    items.forEach(function (item) {
      var tr = el("tr");
      var found = findRuleByID(item.rule_id);
      var ruleText = found ? describeRule(found.rule) : item.rule_id;

      tr.append(el("td", "mono-cell", ruleText));

      var statusTd = el("td");
      statusTd.append(expressibilityBadge(item.status));
      tr.append(statusTd);

      var detailText = item.reason || "";
      if (item.guidance) {
        detailText = detailText ? detailText + " — " + item.guidance : item.guidance;
      }
      tr.append(el("td", "helper-note", detailText));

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
      tbody.append(tr);
    });
  }

  async function loadAdaptiveMetricsOutput() {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    if (!reqSession) {
      return;
    }
    updateExportLinks();
    var out = byId("am-output");
    try {
      var resp = await apiFetch(sessionBase() + "/emit/adaptive-metrics");
      if (!isCurrentSession(reqEpoch, reqSession)) {
        return;
      }
      renderAdaptiveMetricsOutput(resp);
    } catch (err) {
      if (isCurrentSession(reqEpoch, reqSession)) {
        out.textContent = "// Error generating Adaptive Metrics JSON: " + err.message;
      }
    }
  }

  async function loadSummaryOutput() {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    if (!reqSession) {
      return;
    }
    updateExportLinks();
    var out = byId("summary-output");
    try {
      var resp = await apiFetch(sessionBase() + "/emit/summary");
      if (!isCurrentSession(reqEpoch, reqSession)) {
        return;
      }
      out.textContent = (resp && resp.markdown) || "";
    } catch (err) {
      if (isCurrentSession(reqEpoch, reqSession)) {
        out.textContent = "# Error generating summary\n\n" + err.message;
      }
    }
  }

  function switchOutputSubTab(subtab) {
    if (subtab !== "alloy" && subtab !== "adaptive" && subtab !== "summary") {
      subtab = "alloy";
    }
    state.outputSubTab = subtab;
    document.querySelectorAll(".subtab-btn").forEach(function (btn) {
      var selected = btn.getAttribute("data-output-tab") === subtab;
      btn.setAttribute("aria-selected", selected ? "true" : "false");
    });
    ["alloy", "adaptive", "summary"].forEach(function (name) {
      var panel = byId("output-panel-" + name);
      if (panel) {
        panel.hidden = name !== subtab;
      }
    });
    refreshOutputSubTab();
  }

  async function refreshOutputSubTab() {
    if (state.outputSubTab === "adaptive") {
      await loadAdaptiveMetricsOutput();
    } else if (state.outputSubTab === "summary") {
      await loadSummaryOutput();
    } else {
      await loadAlloyOutput();
    }
  }

  /* Paste Exposition Modal */
  function setExpositionFeedback(msg, isError) {
    var box = byId("exposition-feedback");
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
    byId("exposition-text").focus();
  }

  function closeExpositionModal() {
    byId("exposition-modal-backdrop").hidden = true;
  }

  async function submitExpositionPayload(ev) {
    ev.preventDefault();
    if (!state.sessionId) {
      setExpositionFeedback("No active session selected.", true);
      return;
    }
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    var ct = byId("exposition-content-type").value || "text/plain";
    var body = byId("exposition-text").value;
    if (!body || !body.trim()) {
      setExpositionFeedback("Paste Prometheus or OpenMetrics exposition lines first.", true);
      return;
    }
    var submitBtn = byId("btn-submit-exposition");
    submitBtn.disabled = true;
    try {
      var resp = await apiFetch(sessionBase() + "/ingest/exposition", {
        method: "POST",
        headers: { "Content-Type": ct },
        body: body
      });
      if (!isCurrentSession(reqEpoch, reqSession)) {
        return;
      }
      setExpositionFeedback(
        "Ingested " +
          formatInt(resp.series_ingested) +
          " series across " +
          formatInt(resp.metrics_updated) +
          " metric(s).",
        false
      );
      showToast("Exposition ingested (" + formatInt(resp.series_ingested) + " series)");
      await refreshAll();
    } catch (err) {
      if (isCurrentSession(reqEpoch, reqSession)) {
        setExpositionFeedback("Exposition ingest failed: " + err.message, true);
      }
    } finally {
      submitBtn.disabled = false;
    }
  }

  async function copyElementText(elementId, label) {
    var text = byId(elementId).textContent || "";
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
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    if (!reqSession) {
      return;
    }
    var data = await apiFetch(sessionBase() + "/summary");
    if (!isCurrentSession(reqEpoch, reqSession)) {
      return;
    }
    if (reconcileSessionIncarnation(data && data.session)) {
      await refreshAll();
      return;
    }
    renderSummary(data);
  }

  async function loadRules() {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    var reqSeq = rulesMutationSeq;
    if (!reqSession) {
      return;
    }
    var data = await apiFetch(sessionBase() + "/rules");
    var incomingRev = Number(data.revision || 0);
    if (
      !isCurrentSession(reqEpoch, reqSession) ||
      epochPendingEdits(reqEpoch) > 0 ||
      reqSeq !== rulesMutationSeq ||
      incomingRev < state.rulesRevision
    ) {
      return;
    }
    state.ruleset = data.ruleset || { schema_version: 1, rules: [] };
    state.rulesRevision = incomingRev;
    state.rulesLoaded = true;
    renderRulesList();
  }

  async function loadMetrics() {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    if (!reqSession) {
      return;
    }
    var p = new URLSearchParams();
    if (state.metrics.q) {
      p.set("q", state.metrics.q);
    }
    if (state.metrics.type) {
      p.set("type", state.metrics.type);
    }
    p.set("sort", state.metrics.sort);
    p.set("page", String(state.metrics.page));
    p.set("limit", String(state.metrics.limit));
    var resp = await apiFetch(sessionBase() + "/metrics?" + p.toString());
    if (!isCurrentSession(reqEpoch, reqSession)) {
      return;
    }
    renderMetricsTable(resp);
  }

  async function loadLabels() {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    if (!reqSession) {
      return;
    }
    var p = new URLSearchParams();
    if (state.labels.q) {
      p.set("q", state.labels.q);
    }
    p.set("sort", state.labels.sort);
    p.set("page", String(state.labels.page));
    p.set("limit", String(state.labels.limit));
    var resp = await apiFetch(sessionBase() + "/labels?" + p.toString());
    if (!isCurrentSession(reqEpoch, reqSession)) {
      return;
    }
    renderLabelsTable(resp);
  }

  async function refreshActiveTab() {
    var reqEpoch = state.sessionEpoch;
    var reqSession = state.sessionId;
    try {
      if (state.activeTab === "sessions") {
        var changed = await loadSessions();
        if (changed && state.sessionId) {
          await refreshAll();
        }
        return;
      }
      if (!reqSession) {
        return;
      }
      if (state.activeTab === "overview") {
        await loadMetrics();
      } else if (state.activeTab === "labels") {
        await loadLabels();
      } else if (state.activeTab === "rules") {
        await loadRules();
      } else if (state.activeTab === "output") {
        await refreshOutputSubTab();
      }
    } catch (err) {
      if (isCurrentSession(reqEpoch, reqSession)) {
        setErrorBanner("Refresh failed: " + err.message);
        setPollStatus("error");
      }
    }
  }

  async function refreshAll() {
    try {
      if (state.scope === "admin") {
        await loadSessions();
      }
      if (!state.sessionId) {
        setErrorBanner("");
        setPollStatus(state.paused ? "paused" : "live");
        return;
      }
      var reqEpoch = state.sessionEpoch;
      var reqSession = state.sessionId;
      await Promise.all([loadSummary(), loadRules()]);
      if (!isCurrentSession(reqEpoch, reqSession)) {
        return;
      }
      await refreshActiveTab();
      if (!isCurrentSession(reqEpoch, reqSession)) {
        return;
      }
      setErrorBanner("");
      setPollStatus(state.paused ? "paused" : "live");
    } catch (err) {
      setErrorBanner("API poll failed: " + err.message);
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

  /* Bind DOM listeners */
  function bindEvents() {
    document.querySelectorAll(".tab-btn").forEach(function (btn) {
      btn.addEventListener("click", function () {
        switchTab(btn.getAttribute("data-tab"), true);
      });
    });

    window.addEventListener("hashchange", function () {
      var hashTab = window.location.hash.replace(/^#/, "");
      if (validTab(hashTab) && hashTab !== state.activeTab) {
        switchTab(hashTab, false);
      }
    });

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

    byId("btn-purge").addEventListener("click", async function () {
      if (!state.sessionId) {
        showToast("No active session selected");
        return;
      }
      try {
        await apiFetch(sessionBase() + "/purge", { method: "POST" });
        closeMetricDrawer();
        closeLabelDrawer();
        showToast("Catalogue purged (rules preserved)");
        await refreshAll();
      } catch (err) {
        showToast("Purge failed: " + err.message);
      }
    });

    byId("btn-logout").addEventListener("click", async function () {
      try {
        await apiFetch("/api/v1/auth/logout", { method: "POST" });
      } catch (_err) {
        // Reload regardless so browser re-checks session state.
      }
      window.location.reload();
    });

    byId("session-selector").addEventListener("change", function (ev) {
      if (ev.target.value) {
        selectSession(ev.target.value, false);
      }
    });

    byId("btn-refresh-sessions").addEventListener("click", async function () {
      try {
        var changed = await loadSessions();
        if (changed && state.sessionId) {
          await refreshAll();
        }
      } catch (err) {
        showToast("Failed to refresh sessions: " + err.message);
      }
    });

    byId("create-session-form").addEventListener("submit", async function (ev) {
      ev.preventDefault();
      renderSessionErrors([]);
      var idVal = byId("create-session-id").value.trim();
      var ttlRaw = byId("create-session-ttl").value.trim();
      var dpmRaw = byId("create-session-dpm").value.trim();
      var payload = { id: idVal };
      if (ttlRaw !== "") {
        payload.ttl_seconds = Number(ttlRaw);
      }
      if (dpmRaw !== "") {
        payload.included_dpm = Number(dpmRaw);
      }
      var btn = byId("btn-create-session");
      btn.disabled = true;
      try {
        var created = await apiFetch("/api/v1/sessions", {
          method: "POST",
          json: payload
        });
        byId("create-session-id").value = "";
        resetSessionContext(created.session.id, sessionIncarnationKey(created.session));
        openSessionTokensModal(created);
        await loadSessions();
        await refreshAll();
      } catch (err) {
        if (err.status === 422 && err.payload && err.payload.field_errors) {
          renderSessionErrors(err.payload.field_errors);
        } else {
          showToast("Create session failed: " + err.message);
        }
      } finally {
        btn.disabled = false;
      }
    });

    byId("btn-close-session-tokens-modal").addEventListener("click", closeSessionTokensModal);
    byId("session-tokens-modal-backdrop").addEventListener("click", function (ev) {
      if (ev.target === byId("session-tokens-modal-backdrop")) {
        closeSessionTokensModal();
      }
    });
    byId("btn-copy-ingest-token").addEventListener("click", function () {
      copyElementText("created-ingest-token", "ingest token");
    });
    byId("btn-copy-session-token").addEventListener("click", function () {
      copyElementText("created-session-token", "session access token");
    });
    byId("btn-copy-created-alloy").addEventListener("click", function () {
      copyElementText("created-alloy-snippet", "Alloy configuration");
    });

    byId("included-dpm-form").addEventListener("submit", async function (ev) {
      ev.preventDefault();
      if (!state.sessionId) {
        showToast("No active session selected");
        return;
      }
      var reqEpoch = state.sessionEpoch;
      var reqSession = state.sessionId;
      var val = Number(byId("included-dpm-input").value);
      try {
        await apiFetch(sessionBase(), {
          method: "PATCH",
          json: { included_dpm: val }
        });
        if (!isCurrentSession(reqEpoch, reqSession)) {
          return;
        }
        showToast("Updated included_dpm to " + val);
        await refreshAll();
      } catch (err) {
        if (isCurrentSession(reqEpoch, reqSession)) {
          showToast("Update failed: " + err.message);
        }
      }
    });

    /* Overview filters & paging */
    function safeLoadMetrics() {
      loadMetrics().catch(function (err) {
        setErrorBanner("Failed to load metrics: " + err.message);
      });
    }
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

    /* Labels filters & paging */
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

    /* Drawers */
    byId("btn-close-metric-drawer").addEventListener("click", closeMetricDrawer);
    byId("metric-drawer-backdrop").addEventListener("click", function (ev) {
      if (ev.target === byId("metric-drawer-backdrop")) {
        closeMetricDrawer();
      }
    });
    byId("btn-keep-selected-labels").addEventListener("click", actionKeepOnlySelectedLabels);

    byId("btn-close-label-drawer").addEventListener("click", closeLabelDrawer);
    byId("label-drawer-backdrop").addEventListener("click", function (ev) {
      if (ev.target === byId("label-drawer-backdrop")) {
        closeLabelDrawer();
      }
    });

    document.addEventListener("keydown", function (ev) {
      if (ev.key === "Escape") {
        closeMetricDrawer();
        closeLabelDrawer();
        closeExpositionModal();
        closeSessionTokensModal();
      }
    });

    /* Paste Exposition modal */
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
      byId("import-rules-panel").hidden = true;
      var form = byId("add-rule-form");
      form.hidden = !form.hidden;
    });
    byId("btn-cancel-add-rule").addEventListener("click", function () {
      byId("add-rule-form").hidden = true;
      renderValidationErrors([]);
    });

    byId("btn-validate-rule").addEventListener("click", function () {
      if (!state.sessionId || !state.rulesLoaded) {
        showToast("Session rules are still loading");
        return;
      }
      var candidate = cloneRules();
      candidate.rules.push(buildRuleFromForm());
      dryRunValidate(candidate, "rule-dryrun-summary");
    });

    byId("add-rule-form").addEventListener("submit", async function (ev) {
      ev.preventDefault();
      var newRule = buildRuleFromForm();
      var ok = await enqueueRuleEdit(function (next) {
        next.rules.push(newRule);
        return { ruleset: next, toast: "Rule added" };
      });
      if (ok) {
        byId("add-rule-form").hidden = true;
        byId("rule-dryrun-summary").textContent = "";
      }
    });

    byId("btn-toggle-import-rules").addEventListener("click", function () {
      byId("add-rule-form").hidden = true;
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
      } catch (err) {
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
      } catch (err) {
        byId("import-dryrun-summary").textContent = "Invalid JSON syntax";
      }
    });

    byId("btn-clear-rules").addEventListener("click", function () {
      enqueueRuleEdit(function () {
        return { ruleset: { schema_version: 1, rules: [] }, toast: "All rules cleared" };
      });
    });

    /* Output sub-tabs and copy/refresh controls */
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
    byId("btn-refresh-am").addEventListener("click", loadAdaptiveMetricsOutput);
    byId("btn-copy-am").addEventListener("click", function () {
      copyElementText("am-output", "Adaptive Metrics JSON");
    });
    byId("btn-refresh-summary").addEventListener("click", loadSummaryOutput);
    byId("btn-copy-summary").addEventListener("click", function () {
      copyElementText("summary-output", "Markdown summary");
    });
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
      state.scope = me.scope || "loopback";
      state.sessionId = me.session_id || (state.authEnabled ? "" : "default");

      if (state.authEnabled) {
        byId("btn-logout").hidden = false;
      }
      if (canManageSessions()) {
        byId("tab-sessions").hidden = false;
      }
      if (state.scope === "admin") {
        await loadSessions();
      }
    } catch (err) {
      if (err.status === 401) {
        window.location.reload();
        return;
      }
      setErrorBanner("Failed to initialise session: " + err.message);
      setPollStatus("error");
    }

    updateExportLinks();
    renderSessionSelector();
    var initialHash = window.location.hash.replace(/^#/, "");
    var startTab = validTab(initialHash) ? initialHash : "overview";
    if (!state.sessionId && canManageSessions()) {
      startTab = "sessions";
    }
    switchTab(startTab, false);
    await refreshAll();
    startPolling();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", bootstrap);
  } else {
    bootstrap();
  }
})();
