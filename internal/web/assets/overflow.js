/* SPDX-License-Identifier: Apache-2.0 */
/* Overflow banners, sidebar indicator, and Overview overflow filter. */
(() => {
  "use strict";

  const C = window.Cardiscope;

  const OVERFLOW_LIMIT_LABELS = {
    series_limit: "Series cap",
    metric_series_limit: "Per-metric cap",
    label_pair_limit: "Label-pair limit",
    label_name_limit: "Label-name limit",
    string_memory: "String memory limit",
    metric_limit: "Metric limit"
  };

  const OVERFLOW_LIMIT_NEEDS = {
    label_pair_limit: "new label pairs",
    label_name_limit: "new label names",
    string_memory: "new label strings",
    metric_limit: "a new metric"
  };

  function overflowLimitLabel(reason) {
    return OVERFLOW_LIMIT_LABELS[reason] || String(reason || "Limit");
  }

  function hasEstimate(est) {
    return est !== null && est !== undefined;
  }

  // overflowFixText names the flag that raises the limit behind reason, or
  // says plainly that it cannot be raised.
  function overflowFixText(reason, limits) {
    const lim = limits?.[reason];
    if (!lim) {
      return "";
    }
    if (lim.flag && lim.raisable) {
      return `Restart with ${lim.flag} (${lim.env}) above ${C.formatInt(lim.value)}; a restart clears captured data and rules, so export rules first.`;
    }
    const why = lim.flag
      ? `${lim.flag} is already at its maximum (${C.formatInt(lim.max)}), so this limit cannot be raised.`
      : `${reason} is a fixed limit and cannot be raised.`;
    return `${why} Split the stream across two cardiscope instances, or drop series in Alloy before they reach cardiscope.`;
  }

  function overflowState(ingest) {
    const ov = ingest?.overflow || {};
    if (ov.cap_overflowing) {
      return "fail";
    }
    if (Number(ov.metrics_overflowing || 0) > 0) {
      return "warn";
    }
    if (ingest?.cap_reached) {
      return "earlier";
    }
    return "";
  }

  const overflowKeys = new WeakMap();

  function renderOverflow(ingest) {
    const ov = ingest?.overflow || {};
    const kind = overflowState(ingest);
    const count = Number(ov.metrics_overflowing || 0);
    const live = C.formatLiveWindow(ingest?.active_window_seconds);
    const reason = ov.cap_overflow_reason || "series_limit";
    const liveOverflow = kind === "fail" || kind === "warn";
    const showFilter = count > 0;
    let headline = "";
    let sidebarText = "";
    if (kind === "fail") {
      const refusal =
        reason === "series_limit"
          ? "Series cap reached: new series of every metric are being refused."
          : `${overflowLimitLabel(reason)} reached (${reason}): only new series that need ${OVERFLOW_LIMIT_NEEDS[reason] || "more of it"} are being refused; other new series are still captured.`;
      headline = `${refusal} This clears by itself ${live} after the last refusal.`;
      sidebarText = overflowLimitLabel(reason);
    } else if (kind === "warn") {
      const metrics = `${count}${count === 1 ? " metric" : " metrics"}`;
      headline = `${metrics} over the per-metric cap: new series of ${count === 1 ? "this metric are" : "these metrics are"} being refused while other metrics are still captured. This clears by itself ${live} after the last refusal.`;
      sidebarText = `Overflow: ${metrics}`;
    } else if (kind === "earlier") {
      if (C.currentSnapshot()) {
        // A frozen snapshot reports the source's cap: say what the file lacks.
        const missing = Number(ingest.overflow_estimated_series || 0);
        headline = `The source hit ${ingest.cap_reason || "a limit"}; ${missing > 0 ? `about ${C.formatInt(missing)} series were` : "some series were"} not captured and are not in this snapshot. Predictions cover captured series only.`;
        sidebarText = "Source hit a limit";
      } else {
        headline = `A workspace limit (${ingest.cap_reason || "limit"}) was reached earlier; data captured around then may be incomplete. No series has been refused for ${live}. No reset is needed for capture to continue; Reset workspace clears this notice together with all captured data.`;
        sidebarText = "Limit reached earlier";
      }
    }
    const badge = () =>
      kind === "fail"
        ? C.statusBadge("fail", "\u25CF", "FAIL")
        : C.statusBadge("warn", "\u25C6", "WARN");

    const banner = C.byId("banner-overflow");
    if (banner) {
      const top = liveOverflow && Array.isArray(ov.top) ? ov.top : [];
      const rows = top.map((m) => {
        const captured = C.formatInt(m.captured_series);
        const detail = hasEstimate(m.estimated_series)
          ? `${m.estimate_partial ? "at least " : "about "}${C.formatInt(m.estimated_series)} series not captured (${captured} captured)`
          : `count not estimated (${captured} captured)`;
        return [m.name, detail];
      });
      const more = rows.length > 0 ? Math.max(0, count - rows.length) : 0;
      const fix = liveOverflow
        ? overflowFixText(kind === "fail" ? reason : "metric_series_limit", ov.limits)
        : "";
      const showButton = liveOverflow && showFilter;
      // Key the visible content, not the whole summary, so quiet polls leave the live region alone.
      const key = JSON.stringify([kind, headline, rows, more, fix, showButton]);
      if (overflowKeys.get(banner) !== key) {
        banner.className = kind === "fail" ? "banner banner-fail" : "banner banner-warn";
        banner.setAttribute("role", kind === "fail" ? "alert" : "status");
        if (!kind) {
          banner.hidden = true;
          banner.replaceChildren();
        } else {
          const body = C.el("div", "banner-body");
          body.append(C.el("p", "banner-line", headline));
          if (rows.length > 0) {
            const list = C.el("ul", "banner-list");
            rows.forEach(([name, detail]) => {
              const li = C.el("li");
              li.append(C.el("code", "mono", name), `: ${detail}`);
              list.append(li);
            });
            if (more > 0) {
              list.append(
                C.el(
                  "li",
                  "",
                  `and ${more}${more === 1 ? " more overflowing metric" : " more overflowing metrics"}`
                )
              );
            }
            body.append(list);
          }
          if (liveOverflow) {
            body.append(
              C.el(
                "p",
                "banner-note",
                "Label statistics, predictions, exports and history cover captured series only; a capped metric keeps the series that arrived first."
              )
            );
          }
          if (fix) {
            body.append(C.el("p", "banner-line", fix));
          }
          const children = [badge(), body];
          if (showButton) {
            const showBtn = C.el("button", "btn btn-sm", "Show overflowing metrics");
            showBtn.type = "button";
            showBtn.addEventListener("click", showOverflowingMetrics);
            children.push(showBtn);
          }
          banner.replaceChildren(...children);
          banner.hidden = false;
        }
        overflowKeys.set(banner, key);
      }
    }

    const line = C.byId("sidebar-overflow-line");
    if (line) {
      // The link's action can change even when its wording does not.
      const key = JSON.stringify([kind, sidebarText, showFilter]);
      if (overflowKeys.get(line) !== key) {
        if (!kind) {
          line.hidden = true;
          line.replaceChildren();
        } else {
          const link = C.el("a", "sidebar-overflow-link");
          link.setAttribute("href", "#overview");
          link.append(badge(), ` ${sidebarText}`);
          link.addEventListener("click", (ev) => {
            if (ev && typeof ev.preventDefault === "function") {
              ev.preventDefault();
            }
            if (showFilter) {
              showOverflowingMetrics();
            } else {
              C.switchTab("overview", true);
            }
          });
          line.replaceChildren(link);
          line.hidden = false;
        }
        overflowKeys.set(line, key);
      }
    }

    renderOverflowToggle(count);
  }

  function renderOverflowToggle(count) {
    const toggle = C.byId("btn-metrics-overflow-only");
    if (!toggle) {
      return;
    }
    const only = C.state.metrics.overflow === "only";
    toggle.textContent = `Overflowing only (${C.formatInt(count)})`;
    toggle.setAttribute("aria-pressed", only ? "true" : "false");
    toggle.hidden = count === 0 && !only;
  }

  function currentOverflowCount() {
    const ov = C.state.summary?.ingest?.overflow;
    return Number(ov?.metrics_overflowing || 0);
  }

  function setOverflowFilter(only) {
    C.state.metrics.overflow = only ? "only" : "all";
    C.state.metrics.page = 1;
    renderOverflowToggle(currentOverflowCount());
  }

  // showOverflowingMetrics opens Overview filtered to overflowing metrics,
  // largest overflow first.
  function showOverflowingMetrics() {
    setOverflowFilter(true);
    C.state.metrics.sort = "overflow_desc";
    const sortSel = C.byId("metrics-sort");
    if (sortSel) {
      sortSel.value = "overflow_desc";
    }
    if (C.state.activeTab === "overview") {
      C.loadMetrics().catch((err) => {
        if (C.isAbortError?.(err)) {
          return;
        }
        C.setErrorBanner(`Failed to load metrics: ${err.message}`);
      });
    } else {
      C.switchTab("overview", true);
    }
  }

  Object.assign(C, {
    overflowLimitLabel: overflowLimitLabel,
    hasEstimate: hasEstimate,
    overflowFixText: overflowFixText,
    overflowState: overflowState,
    renderOverflow: renderOverflow,
    renderOverflowToggle: renderOverflowToggle,
    currentOverflowCount: currentOverflowCount,
    setOverflowFilter: setOverflowFilter,
    showOverflowingMetrics: showOverflowingMetrics
  });
})();
