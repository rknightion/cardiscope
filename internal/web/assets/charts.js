/* SPDX-License-Identifier: Apache-2.0 */
/* Strict-CSP uPlot 1.6.32 charting module for cardiscope. */
(() => {
  "use strict";

  const DASH_PATTERNS = [[], [6, 3], [2, 3], [10, 4, 2, 4], [8, 2, 2, 2], [4, 4]];

  const DASH_GLYPHS = ["\u2501", "\u254C", "\u2508", "\u254D", "\u2504", "\u2500"];

  const SERIES_COLOR_CLASSES = [
    "series-swatch-0",
    "series-swatch-1",
    "series-swatch-2",
    "series-swatch-3",
    "series-swatch-4",
    "series-swatch-5",
    "series-swatch-6",
    "series-swatch-7"
  ];

  const activeHandles = new Set();

  function readCSSVar(style, name, fallback) {
    if (!style || typeof style.getPropertyValue !== "function") {
      return fallback;
    }
    const val = style.getPropertyValue(name);
    if (!val) {
      return fallback;
    }
    const trimmed = String(val).trim();
    return trimmed || fallback;
  }

  function readThemeTokens() {
    let style = null;
    if (
      typeof window !== "undefined" &&
      typeof window.getComputedStyle === "function" &&
      typeof document !== "undefined" &&
      document.documentElement
    ) {
      style = window.getComputedStyle(document.documentElement);
    }
    const accent = readCSSVar(style, "--t2o-accent", "#1d6a8a");
    const ok = readCSSVar(style, "--t2o-ok", "#2f7d4f");
    const warn = readCSSVar(style, "--t2o-warn", "#8f6410");
    const fail = readCSSVar(style, "--t2o-fail", "#a83a2e");
    const s5 = readCSSVar(style, "--t2o-series-5", "#6a4c93");
    const s6 = readCSSVar(style, "--t2o-series-6", "#0f766e");
    const s7 = readCSSVar(style, "--t2o-series-7", "#9a4c16");
    const s8 = readCSSVar(style, "--t2o-series-8", "#475569");
    return {
      palette: [accent, ok, warn, fail, s5, s6, s7, s8],
      fg: readCSSVar(style, "--t2o-fg", "#192124"),
      fgMuted: readCSSVar(style, "--t2o-fg-muted", "#59666b"),
      line: readCSSVar(style, "--t2o-line", "#d9dfe2"),
      lineStrong: readCSSVar(style, "--t2o-line-strong", "#bec5c9"),
      surface: readCSSVar(style, "--t2o-surface", "#f6fafb"),
      mono: readCSSVar(style, "--t2o-mono", "ui-monospace, monospace")
    };
  }

  function parsePromValue(raw) {
    if (raw === null || raw === undefined) {
      return null;
    }
    if (typeof raw === "number") {
      return Number.isFinite(raw) ? raw : null;
    }
    const s = String(raw).trim();
    if (!s || s === "NaN" || s === "+Inf" || s === "-Inf" || s === "Inf") {
      return null;
    }
    const n = parseFloat(s);
    return Number.isFinite(n) ? n : null;
  }

  function formatSeriesLabel(metricObj, includeName) {
    if (!metricObj || typeof metricObj !== "object") {
      return "{}";
    }
    const name = metricObj.__name__ || "";
    const keys = Object.keys(metricObj)
      .filter((k) => k !== "__name__")
      .sort();
    const parts = keys.map((k) => `${k}="${String(metricObj[k])}"`);
    if (keys.length === 0) {
      return name || "{}";
    }
    const brace = `{${parts.join(", ")}}`;
    if (includeName && name) {
      return name + brace;
    }
    return brace;
  }

  function computeSeriesStats(values) {
    let min = null;
    let max = null;
    let sum = 0;
    let count = 0;
    let latest = null;
    for (let i = 0; i < values.length; i++) {
      const v = values[i];
      if (v === null || v === undefined || !Number.isFinite(v)) {
        continue;
      }
      if (min === null || v < min) {
        min = v;
      }
      if (max === null || v > max) {
        max = v;
      }
      sum += v;
      count++;
      latest = v;
    }
    return {
      min: min,
      avg: count > 0 ? sum / count : null,
      max: max,
      latest: latest,
      count: count
    };
  }

  function formatChartValue(v, unit) {
    if (v === null || v === undefined || !Number.isFinite(v)) {
      return "-";
    }
    const abs = Math.abs(v);
    let text;
    if (abs === 0) {
      text = "0";
    } else if (abs >= 1e9) {
      text = `${(v / 1e9).toFixed(2)}G`;
    } else if (abs >= 1e6) {
      text = `${(v / 1e6).toFixed(2)}M`;
    } else if (abs >= 1e4) {
      text = `${(v / 1e3).toFixed(1)}k`;
    } else if (abs >= 100) {
      text = v.toFixed(1);
    } else if (abs >= 1) {
      text = v.toFixed(2);
    } else if (abs >= 0.01) {
      text = v.toFixed(3);
    } else {
      text = v.toExponential(2);
    }
    return unit ? text + unit : text;
  }

  function pad2(n) {
    return n < 10 ? `0${n}` : String(n);
  }

  function formatShortTime(sec, includeSeconds) {
    if (sec === null || sec === undefined || !Number.isFinite(sec)) {
      return "";
    }
    const d = new Date(sec * 1000);
    const hh = pad2(d.getHours());
    const mm = pad2(d.getMinutes());
    if (includeSeconds) {
      return `${hh}:${mm}:${pad2(d.getSeconds())}`;
    }
    return `${hh}:${mm}`;
  }

  function formatPromMatrixToUPlot(matrixResult) {
    const list = Array.isArray(matrixResult) ? matrixResult : [];
    const tsSet = new Set();
    const uniqueNames = new Set();

    for (let i = 0; i < list.length; i++) {
      const item = list[i];
      if (item?.metric?.__name__) {
        uniqueNames.add(item.metric.__name__);
      }
      const pairs = item?.values || [];
      for (let j = 0; j < pairs.length; j++) {
        const ts = Number(pairs[j][0]);
        if (Number.isFinite(ts)) {
          tsSet.add(ts);
        }
      }
    }

    const xs = Array.from(tsSet).sort((a, b) => a - b);
    const tsToIdx = new Map();
    for (let t = 0; t < xs.length; t++) {
      tsToIdx.set(xs[t], t);
    }

    const includeName = uniqueNames.size > 1;
    const data = [xs];
    const seriesMeta = [];

    for (let s = 0; s < list.length; s++) {
      const entry = list[s] || {};
      const arr = new Array(xs.length);
      for (let k = 0; k < xs.length; k++) {
        arr[k] = null;
      }
      const pts = entry.values || [];
      for (let p = 0; p < pts.length; p++) {
        const pTs = Number(pts[p][0]);
        const idx = tsToIdx.get(pTs);
        if (idx !== undefined) {
          arr[idx] = parsePromValue(pts[p][1]);
        }
      }
      data.push(arr);
      seriesMeta.push({
        index: s,
        label: formatSeriesLabel(entry.metric, includeName),
        metric: entry.metric || {},
        colorIndex: s % 8,
        swatchClass: SERIES_COLOR_CLASSES[s % SERIES_COLOR_CLASSES.length],
        dash: DASH_PATTERNS[s % DASH_PATTERNS.length],
        dashGlyph: DASH_GLYPHS[s % DASH_GLYPHS.length],
        stats: computeSeriesStats(arr)
      });
    }

    return {
      data: data,
      series: seriesMeta,
      minTs: xs.length > 0 ? xs[0] : null,
      maxTs: xs.length > 0 ? xs[xs.length - 1] : null
    };
  }

  function renderTimeSeries(container, formatted, options) {
    const opts = options || {};
    const height = Number(opts.height) > 0 ? Number(opts.height) : 240;
    const unit = opts.unit || "";

    if (!container) {
      return null;
    }
    Array.from(activeHandles).forEach((existing) => {
      if (existing && existing.container === container) {
        destroy(existing);
      }
    });
    container.replaceChildren();

    const hasData =
      formatted &&
      Array.isArray(formatted.data) &&
      formatted.data.length > 1 &&
      Array.isArray(formatted.data[0]) &&
      formatted.data[0].length > 0;

    if (!hasData || typeof window === "undefined" || typeof window.uPlot !== "function") {
      const emptyMsg = document.createElement("div");
      emptyMsg.className = "chart-empty-note";
      emptyMsg.textContent = !hasData
        ? "No time-series data points in this range."
        : "Chart renderer unavailable.";
      container.append(emptyMsg);
      return null;
    }

    const prompt = "Hover or use arrows to inspect values · drag or use +/− to zoom · 0 to reset";
    const readoutEl = document.createElement("div");
    readoutEl.className = "chart-hover-readout";
    readoutEl.textContent = prompt;

    const mountEl = document.createElement("div");
    mountEl.className = "chart-uplot-mount";
    mountEl.tabIndex = 0;

    container.append(mountEl, readoutEl);

    const handle = {
      uplot: null,
      observer: null,
      container: container,
      mountEl: mountEl,
      readoutEl: readoutEl,
      formatted: formatted,
      options: opts,
      height: height,
      unit: unit,
      isolatedIndex: null,
      zoomBounds: opts.initialBounds || null,
      onKeyDown: onChartKey,
      destroyed: false
    };

    function updateReadout(u) {
      if (!u?.cursor) {
        return;
      }
      const idx = u.cursor.idx;
      if (idx === null || idx === undefined || idx < 0 || idx >= formatted.data[0].length) {
        readoutEl.textContent = prompt;
        if (typeof opts.onHover === "function") {
          opts.onHover(null);
        }
        return;
      }
      const ts = formatted.data[0][idx];
      const parts = [formatShortTime(ts, true)];
      if (handle.isolatedIndex !== null) {
        const isoIdx = handle.isolatedIndex;
        if (isoIdx >= 0 && isoIdx < formatted.series.length) {
          const isoVal = formatted.data[isoIdx + 1][idx];
          parts.push(`${formatted.series[isoIdx].label}: ${formatChartValue(isoVal, unit)}`);
        }
      } else {
        const maxShow = Math.min(formatted.series.length, 4);
        for (let i = 0; i < maxShow; i++) {
          const v = formatted.data[i + 1][idx];
          parts.push(`${formatted.series[i].label}: ${formatChartValue(v, unit)}`);
        }
        if (formatted.series.length > maxShow) {
          parts.push(`+${formatted.series.length - maxShow} more`);
        }
      }
      readoutEl.textContent = parts.join("  |  ");
      if (typeof opts.onHover === "function") {
        opts.onHover({ idx: idx, ts: ts });
      }
    }

    function zoomTo(u, min, max) {
      handle.zoomBounds = { min: min, max: max };
      u.setScale("x", handle.zoomBounds);
      if (typeof opts.onZoom === "function") {
        opts.onZoom({ startSec: min, endSec: max });
      }
    }

    function resetFromKeyboard() {
      // Use the page's reset action so its button and auto-refresh state stay in sync.
      if (opts.resetButton && !opts.resetButton.disabled) {
        opts.resetButton.click();
      } else if (handle.zoomBounds) {
        handle.resetZoom();
      }
    }

    function onChartKey(ev) {
      const u = handle.uplot;
      if (
        ev.target !== mountEl ||
        ev.defaultPrevented ||
        ev.ctrlKey ||
        ev.metaKey ||
        ev.altKey ||
        !u
      ) {
        return;
      }
      const key = ev.key;
      const step =
        key === "ArrowLeft" || key === "ArrowDown"
          ? -1
          : key === "ArrowRight" || key === "ArrowUp"
            ? 1
            : 0;
      if (!step && key !== "+" && key !== "-" && key !== "0") {
        return;
      }
      ev.preventDefault();
      if (key === "0") {
        resetFromKeyboard();
        return;
      }

      const xs = formatted.data[0];
      const { min, max } = u.scales.x;
      const nearMin = u.valToIdx(min);
      const nearMax = u.valToIdx(max);
      const first = nearMin + (xs[nearMin] < min ? 1 : 0);
      const last = nearMax - (xs[nearMax] > max ? 1 : 0);
      const idx = u.cursor.idx;
      const hasCursor = Number.isInteger(idx) && idx >= first && idx <= last;

      if (step) {
        if (first <= last) {
          const next = hasCursor
            ? Math.max(first, Math.min(last, idx + step))
            : step > 0
              ? first
              : last;
          u.setCursor({ left: u.valToPos(xs[next], "x"), top: u.rect.height / 2 });
        }
        return;
      }

      const fullMin = xs[0];
      const fullMax = xs[xs.length - 1];
      if (key === "+" && first >= last) {
        return;
      }
      const span = (max - min) * (key === "+" ? 0.5 : 2);
      if (span >= fullMax - fullMin) {
        resetFromKeyboard();
        return;
      }
      const centre = hasCursor
        ? xs[idx]
        : first <= last
          ? xs[Math.floor((first + last) / 2)]
          : min + (max - min) / 2;
      const start = Math.max(fullMin, Math.min(fullMax - span, centre - span / 2));
      zoomTo(u, start, start + span);
    }

    function buildPlot() {
      if (handle.destroyed) {
        return;
      }
      if (handle.uplot) {
        try {
          handle.uplot.destroy();
        } catch (_e) {
          // ignore teardown errors
        }
        handle.uplot = null;
      }
      mountEl.replaceChildren();

      const theme = readThemeTokens();
      const width = Math.max(320, Math.floor(mountEl.clientWidth || container.clientWidth || 720));
      const fewPoints = formatted.data[0].length <= 2;

      const uSeries = [{ label: "Time" }];
      for (let i = 0; i < formatted.series.length; i++) {
        const meta = formatted.series[i];
        const shown = handle.isolatedIndex === null || handle.isolatedIndex === i;
        uSeries.push({
          label: meta.label,
          stroke: theme.palette[meta.colorIndex % theme.palette.length],
          width: 1.75,
          dash: meta.dash,
          show: shown,
          spanGaps: false,
          points: {
            show: fewPoints,
            size: 5
          }
        });
      }

      const xRange =
        handle.zoomBounds &&
        Number.isFinite(handle.zoomBounds.min) &&
        Number.isFinite(handle.zoomBounds.max) &&
        handle.zoomBounds.max > handle.zoomBounds.min
          ? { min: handle.zoomBounds.min, max: handle.zoomBounds.max }
          : undefined;

      const xScale = { time: true };
      if (xRange) {
        xScale.min = xRange.min;
        xScale.max = xRange.max;
      }

      const axisFont = `11px ${theme.mono}`;

      function formatXTicks(ticks) {
        if (!Array.isArray(ticks) || ticks.length === 0) {
          return [];
        }
        let minGap = Infinity;
        for (let ti = 1; ti < ticks.length; ti++) {
          const diff = Math.abs(ticks[ti] - ticks[ti - 1]);
          if (diff > 0 && diff < minGap) {
            minGap = diff;
          }
        }
        let useSeconds = minGap < 60;
        if (!useSeconds) {
          let prevLabel = null;
          for (let tj = 0; tj < ticks.length; tj++) {
            const lbl = formatShortTime(ticks[tj], false);
            if (lbl && lbl === prevLabel) {
              useSeconds = true;
              break;
            }
            prevLabel = lbl;
          }
        }
        return ticks.map((t) => formatShortTime(t, useSeconds));
      }

      const uOpts = {
        width: width,
        height: height,
        padding: [10, 32, 0, 0],
        legend: { show: false },
        cursor: {
          show: true,
          drag: { x: true, y: false, setScale: false },
          points: { size: 6 }
        },
        scales: {
          x: xScale,
          y: { auto: true }
        },
        axes: [
          {
            scale: "x",
            stroke: theme.fgMuted,
            font: axisFont,
            space: 64,
            grid: { show: true, stroke: theme.line, width: 1 },
            ticks: { show: true, stroke: theme.lineStrong, width: 1, size: 5 },
            values: (_u, ticks) => formatXTicks(ticks)
          },
          {
            scale: "y",
            stroke: theme.fgMuted,
            font: axisFont,
            size: 58,
            grid: { show: true, stroke: theme.line, width: 1 },
            ticks: { show: true, stroke: theme.lineStrong, width: 1, size: 5 },
            values: (_u, ticks) => ticks.map((v) => formatChartValue(v, unit))
          }
        ],
        series: uSeries,
        hooks: {
          setSelect: [
            (u) => {
              if (!u.select || u.select.width < 4) {
                return;
              }
              const startSec = u.posToVal(u.select.left, "x");
              const endSec = u.posToVal(u.select.left + u.select.width, "x");
              u.setSelect({ left: 0, top: 0, width: 0, height: 0 }, false);
              if (!Number.isFinite(startSec) || !Number.isFinite(endSec) || endSec <= startSec) {
                return;
              }
              zoomTo(u, startSec, endSec);
            }
          ],
          setCursor: [updateReadout]
        }
      };

      handle.uplot = new window.uPlot(uOpts, formatted.data, mountEl);
    }

    buildPlot();

    if (typeof window.ResizeObserver === "function") {
      handle.observer = new window.ResizeObserver(() => {
        if (handle.destroyed || !handle.uplot) {
          return;
        }
        const rawW = mountEl.clientWidth || container.clientWidth || 0;
        if (rawW <= 0) {
          return;
        }
        const nextW = Math.max(320, Math.floor(rawW));
        if (handle.uplot.width !== nextW) {
          handle.uplot.setSize({ width: nextW, height: height });
        }
      });
      handle.observer.observe(mountEl);
    }

    handle.isolateSeries = (seriesIdx) => {
      if (handle.destroyed || !handle.uplot) {
        return null;
      }
      if (handle.isolatedIndex === seriesIdx) {
        handle.isolatedIndex = null;
      } else {
        handle.isolatedIndex = seriesIdx;
      }
      for (let i = 0; i < formatted.series.length; i++) {
        const visible = handle.isolatedIndex === null || handle.isolatedIndex === i;
        handle.uplot.setSeries(i + 1, { show: visible });
      }
      if (typeof opts.onIsolate === "function") {
        opts.onIsolate(handle.isolatedIndex);
      }
      return handle.isolatedIndex;
    };

    handle.resetZoom = () => {
      if (handle.destroyed || !handle.uplot) {
        return;
      }
      handle.zoomBounds = null;
      if (formatted.minTs !== null && formatted.maxTs !== null) {
        const maxT = formatted.maxTs > formatted.minTs ? formatted.maxTs : formatted.minTs + 60;
        handle.uplot.setScale("x", { min: formatted.minTs, max: maxT });
      }
    };

    handle.getZoomBounds = () => handle.zoomBounds;

    handle.redrawTheme = () => {
      buildPlot();
    };

    handle.destroy = () => {
      destroy(handle);
    };

    mountEl.addEventListener("keydown", onChartKey);
    activeHandles.add(handle);
    return handle;
  }

  function destroy(handle) {
    if (!handle || handle.destroyed) {
      return;
    }
    handle.destroyed = true;
    handle.mountEl.removeEventListener("keydown", handle.onKeyDown);
    handle.mountEl.tabIndex = -1;
    activeHandles.delete(handle);
    if (handle.observer) {
      try {
        handle.observer.disconnect();
      } catch (_e) {
        // ignore
      }
      handle.observer = null;
    }
    if (handle.uplot) {
      try {
        handle.uplot.destroy();
      } catch (_e) {
        // ignore
      }
      handle.uplot = null;
    }
  }

  function applyTheme() {
    activeHandles.forEach((handle) => {
      if (handle && !handle.destroyed && typeof handle.redrawTheme === "function") {
        handle.redrawTheme();
      }
    });
  }

  const api = Object.freeze({
    version: 1,
    DASH_PATTERNS: DASH_PATTERNS,
    DASH_GLYPHS: DASH_GLYPHS,
    readThemeTokens: readThemeTokens,
    parsePromValue: parsePromValue,
    formatSeriesLabel: formatSeriesLabel,
    computeSeriesStats: computeSeriesStats,
    formatChartValue: formatChartValue,
    formatShortTime: formatShortTime,
    formatPromMatrixToUPlot: formatPromMatrixToUPlot,
    renderTimeSeries: renderTimeSeries,
    destroy: destroy,
    applyTheme: applyTheme
  });

  if (typeof window !== "undefined") {
    window.CardiscopeCharts = api;
  }
})();
