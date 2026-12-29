/* SPDX-License-Identifier: Apache-2.0 */
/* Shared state, DOM/formatting helpers, HTTP client, theme, and login for cardiscope. */
(() => {
  "use strict";

  if (!window.Cardiscope) {
    window.Cardiscope = {};
  }
  const C = window.Cardiscope;

  const POLL_INTERVAL_MS = 5000;
  const EXPLORE_REFRESH_MS = 15000;
  const SEARCH_DEBOUNCE_MS = 220;
  const LEGACY_LABEL_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
  const AM_AGGREGATION_CHOICES = ["sum:counter", "sum", "min", "max", "count"];
  const SNAPSHOT_HISTORY_OFF =
    "This workspace holds an imported snapshot, which has no sample history, so charts and queries have no data. Reset the workspace to receive live data again.";

  const state = {
    workspaceEpoch: 0,
    workspaceStartedAt: "",
    authEnabled: false,
    scrapeEnabled: false,
    scrapeTargets: [],
    forwardingActive: false,
    forwardingConfigured: false,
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
    rulesMutationSeq: 0,
    needsPostEditRefresh: false,
    pendingRuleEditsByEpoch: Object.create(null),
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
      chartSeq: 0,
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
      querySeq: 0,
      zoomed: false,
      zoomBounds: null,
      chartHandle: null,
      lastFormatted: null
    },
    outputSeqs: {
      alloy: 0,
      otel: 0,
      am: 0,
      tf: 0,
      summary: 0
    },
    amDraftAggs: Object.create(null),
    lastExpressibilityKeys: Object.create(null),
    otelOptions: { processorName: "cardiscope" },
    tfOptions: { segment: "", includeProvider: false },
    toastTimer: null
  };

  function byId(id) {
    return document.getElementById(id);
  }

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  function setStyleProp(node, prop, val) {
    if (node?.style) {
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
    const s = str === null || str === undefined ? "" : String(str);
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
    if (v === null || v === undefined || !Number.isFinite(v)) {
      return "-";
    }
    if (window.CardiscopeCharts && typeof window.CardiscopeCharts.formatChartValue === "function") {
      return window.CardiscopeCharts.formatChartValue(v, "");
    }
    return Number(v).toFixed(2);
  }

  function formatDurationSeconds(sec) {
    const n = Number(sec);
    if (!Number.isFinite(n) || n <= 0) {
      return "0s";
    }
    const total = Math.floor(n);
    if (total < 60) {
      return `${total}s`;
    }
    if (total < 3600) {
      const mins = Math.floor(total / 60);
      const remSecs = total % 60;
      return remSecs === 0 ? `${mins}m` : `${mins}m ${remSecs}s`;
    }
    const hrs = Math.floor(total / 3600);
    const remMins = Math.floor((total % 3600) / 60);
    const secs = total % 60;
    if (remMins === 0 && secs === 0) {
      return `${hrs}h`;
    }
    if (secs === 0) {
      return `${hrs}h ${remMins}m`;
    }
    return `${hrs}h ${remMins}m ${secs}s`;
  }

  function formatBytes(bytes) {
    const n = Number(bytes);
    if (!Number.isFinite(n) || n <= 0) {
      return "0 B";
    }
    if (n < 1024) {
      return `${Math.round(n)} B`;
    }
    if (n < 1024 * 1024) {
      return `${(n / 1024).toFixed(1)} KiB`;
    }
    if (n < 1024 * 1024 * 1024) {
      return `${(n / (1024 * 1024)).toFixed(1)} MiB`;
    }
    return `${(n / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
  }

  function formatAgeMs(tsMs) {
    const n = Number(tsMs);
    if (!Number.isFinite(n) || n <= 0) {
      return "";
    }
    const diffSec = Math.max(0, Math.floor((Date.now() - n) / 1000));
    if (diffSec < 60) {
      return `${diffSec}s ago`;
    }
    if (diffSec < 3600) {
      return `${Math.floor(diffSec / 60)}m ago`;
    }
    return `${Math.floor(diffSec / 3600)}h ago`;
  }

  function formatTimestamp(iso) {
    if (!iso) {
      return "Never";
    }
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) {
      return String(iso);
    }
    return d
      .toISOString()
      .replace("T", " ")
      .replace(/\.\d+Z$/, "Z");
  }

  function formatMetricSelector(name) {
    if (LEGACY_LABEL_RE.test(name)) {
      return name;
    }
    const escaped = String(name).replace(/\\/g, "\\\\").replace(/"/g, '\\"');
    return `{"${escaped}"}`;
  }

  function formatLabelMap(labelsObj, omitName) {
    if (!labelsObj || typeof labelsObj !== "object") {
      return "{}";
    }
    const keys = Object.keys(labelsObj)
      .filter((k) => !omitName || k !== "__name__")
      .sort();
    if (keys.length === 0) {
      return omitName ? "{}" : labelsObj.__name__ || "{}";
    }
    return `{${keys.map((k) => `${k}="${String(labelsObj[k])}"`).join(", ")}}`;
  }

  function formatCompactCount(n) {
    const v = Math.max(0, Number(n) || 0);
    if (v < 1000) {
      return String(Math.round(v));
    }
    if (v < 10000) {
      return `${(v / 1000).toFixed(1).replace(/\.0$/, "")}k`;
    }
    if (v < 999500) {
      return `${Math.round(v / 1000)}k`;
    }
    return `${(v / 1000000).toFixed(1).replace(/\.0$/, "")}M`;
  }

  // formatLiveWindow returns 3 * (active window / 4): how long after the last
  // refusal a live overflow state clears by itself.
  function formatLiveWindow(activeWindowSeconds) {
    const sec = Math.floor((3 * (Number(activeWindowSeconds) || 0)) / 4);
    if (sec > 0 && sec % 60 === 0) {
      const mins = sec / 60;
      return `${mins}${mins === 1 ? " minute" : " minutes"}`;
    }
    return formatDurationSeconds(sec);
  }

  function statusBadge(level, symbol, word) {
    const badge = el("span", "status-badge");
    if (level === "ok") {
      badge.classList.add("status-ok");
    } else if (level === "warn") {
      badge.classList.add("status-warn");
    } else if (level === "neutral") {
      badge.classList.add("status-neutral");
    } else {
      badge.classList.add("status-fail");
    }
    const sym = el("span", "", symbol);
    sym.setAttribute("aria-hidden", "true");
    badge.append(sym, ` ${word}`);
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

  function showToast(msg) {
    const toast = byId("toast");
    if (!toast) {
      return;
    }
    toast.textContent = msg;
    toast.hidden = false;
    if (state.toastTimer) {
      window.clearTimeout(state.toastTimer);
    }
    state.toastTimer = window.setTimeout(() => {
      toast.hidden = true;
    }, 3500);
  }

  function setErrorBanner(msg) {
    const banner = byId("banner-error");
    const text = byId("banner-error-text");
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
    const badge = byId("poll-status");
    if (!badge) {
      return;
    }
    badge.replaceChildren();
    badge.className = "status-badge";
    const sym = el("span");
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

  function isCurrentWorkspace(reqEpoch) {
    return state.workspaceEpoch === reqEpoch;
  }

  function isAbortError(err) {
    return err?.name === "AbortError";
  }

  function createLatestRequest() {
    let seq = 0;
    let controller = null;
    return {
      next(reqEpoch) {
        seq++;
        if (controller) {
          controller.abort();
          controller = null;
        }
        const AbortCtor =
          typeof AbortController === "function" ? AbortController : window.AbortController;
        const nextController = typeof AbortCtor === "function" ? new AbortCtor() : null;
        controller = nextController;
        const mySeq = seq;
        return {
          signal: nextController ? nextController.signal : undefined,
          isCurrent() {
            return isCurrentWorkspace(reqEpoch) && mySeq === seq;
          },
          wasAborted(err) {
            return (
              isAbortError(err) &&
              (Boolean(nextController?.signal.aborted) ||
                !isCurrentWorkspace(reqEpoch) ||
                mySeq !== seq)
            );
          },
          finish() {
            if (controller === nextController) {
              controller = null;
            }
          }
        };
      },
      abort() {
        seq++;
        if (controller) {
          controller.abort();
          controller = null;
        }
      }
    };
  }

  async function apiFetch(path, options) {
    const opts = Object.assign({}, options || {});
    const onResponse = typeof opts.onResponse === "function" ? opts.onResponse : null;
    delete opts.onResponse;
    const method = (opts.method || "GET").toUpperCase();
    const headers = Object.assign({}, opts.headers || {});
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

    const resp = await window.fetch(path, opts);
    if (onResponse) {
      onResponse(resp);
    }
    const ct = resp.headers.get("Content-Type") || "";
    let payload = null;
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
      const errMsg =
        payload?.error && typeof payload.error === "string"
          ? payload.error
          : payload?.error?.message
            ? payload.error.message
            : `HTTP ${resp.status}`;
      const err = new Error(errMsg);
      err.status = resp.status;
      err.payload = payload;
      throw err;
    }
    return payload;
  }

  async function promPost(endpoint, paramsObj) {
    const form = new URLSearchParams();
    Object.keys(paramsObj || {}).forEach((k) => {
      const v = paramsObj[k];
      if (v === undefined || v === null || v === "") {
        return;
      }
      if (Array.isArray(v)) {
        v.forEach((item) => {
          form.append(k, String(item));
        });
      } else {
        form.set(k, String(v));
      }
    });
    return apiFetch(`/api/v1/prom/api/v1/${endpoint}`, {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: form.toString()
    });
  }

  async function copyElementText(elementId, label) {
    const node = byId(elementId);
    const text = node ? node.textContent || "" : "";
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
        showToast(`Copied ${label} to clipboard`);
      } else {
        showToast("Clipboard unavailable; use Download");
      }
    } catch (err) {
      showToast(`Clipboard copy failed: ${err.message}`);
    }
  }

  function syncThemeToggle(toggle, theme) {
    if (!toggle) {
      return;
    }
    toggle.setAttribute("aria-label", "Dark theme");
    toggle.setAttribute("aria-pressed", theme === "dark" ? "true" : "false");
  }

  function resolveTheme(root, mql) {
    const attrTheme = root.getAttribute("data-theme");
    if (attrTheme === "light" || attrTheme === "dark") {
      return attrTheme;
    }
    return mql?.matches ? "dark" : "light";
  }

  function initTheme() {
    const root = document.documentElement;
    const saved = window.localStorage.getItem("cardiscope-theme");
    if (saved === "light" || saved === "dark") {
      root.setAttribute("data-theme", saved);
    }
    const mql =
      typeof window.matchMedia === "function"
        ? window.matchMedia("(prefers-color-scheme: dark)")
        : null;
    const toggle = byId("theme-toggle");
    syncThemeToggle(toggle, resolveTheme(root, mql));
    if (mql && typeof mql.addEventListener === "function") {
      mql.addEventListener("change", () => {
        if (!root.getAttribute("data-theme")) {
          syncThemeToggle(toggle, resolveTheme(root, mql));
        }
      });
    }
    if (toggle) {
      toggle.addEventListener("click", () => {
        const current = resolveTheme(root, mql);
        const next = current === "dark" ? "light" : "dark";
        root.setAttribute("data-theme", next);
        window.localStorage.setItem("cardiscope-theme", next);
        syncThemeToggle(toggle, next);
        if (window.CardiscopeCharts && typeof window.CardiscopeCharts.applyTheme === "function") {
          window.CardiscopeCharts.applyTheme();
        }
      });
    }
  }

  function initLoginPage() {
    const form = byId("login-form");
    const tokenInput = byId("login-token");
    const submitBtn = byId("btn-login-submit");
    const errBanner = byId("login-error");
    const errText = byId("login-error-text");

    if (!form) {
      return;
    }
    if (tokenInput) {
      tokenInput.focus();
    }

    form.addEventListener("submit", async (ev) => {
      ev.preventDefault();
      errBanner.hidden = true;
      errText.textContent = "";
      const token = (tokenInput.value || "").trim();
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
        tokenInput.focus();
      }
    });
  }

  Object.assign(C, {
    POLL_INTERVAL_MS: POLL_INTERVAL_MS,
    EXPLORE_REFRESH_MS: EXPLORE_REFRESH_MS,
    SEARCH_DEBOUNCE_MS: SEARCH_DEBOUNCE_MS,
    LEGACY_LABEL_RE: LEGACY_LABEL_RE,
    AM_AGGREGATION_CHOICES: AM_AGGREGATION_CHOICES,
    SNAPSHOT_HISTORY_OFF: SNAPSHOT_HISTORY_OFF,
    state: state,
    byId: byId,
    el: el,
    setStyleProp: setStyleProp,
    stopEv: stopEv,
    escapeRE2: escapeRE2,
    exactValueRegex: exactValueRegex,
    formatInt: formatInt,
    formatFloat: formatFloat,
    formatStatValue: formatStatValue,
    formatDurationSeconds: formatDurationSeconds,
    formatBytes: formatBytes,
    formatAgeMs: formatAgeMs,
    formatTimestamp: formatTimestamp,
    formatMetricSelector: formatMetricSelector,
    formatLabelMap: formatLabelMap,
    formatCompactCount: formatCompactCount,
    formatLiveWindow: formatLiveWindow,
    statusBadge: statusBadge,
    outcomeBadge: outcomeBadge,
    showToast: showToast,
    setErrorBanner: setErrorBanner,
    setPollStatus: setPollStatus,
    isCurrentWorkspace: isCurrentWorkspace,
    isAbortError: isAbortError,
    createLatestRequest: createLatestRequest,
    apiFetch: apiFetch,
    promPost: promPost,
    copyElementText: copyElementText,
    initTheme: initTheme,
    initLoginPage: initLoginPage
  });
})();
