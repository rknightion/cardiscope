/* SPDX-License-Identifier: Apache-2.0 */
/* Strict-CSP uPlot 1.6.32 charting module for cardiscope. */
(function () {
  "use strict";

  var DASH_PATTERNS = [
    [],
    [6, 3],
    [2, 3],
    [10, 4, 2, 4],
    [8, 2, 2, 2],
    [4, 4]
  ];

  var DASH_GLYPHS = ["\u2501", "\u254C", "\u2508", "\u254D", "\u2504", "\u2500"];

  var SERIES_COLOR_CLASSES = [
    "series-swatch-0",
    "series-swatch-1",
    "series-swatch-2",
    "series-swatch-3",
    "series-swatch-4",
    "series-swatch-5",
    "series-swatch-6",
    "series-swatch-7"
  ];

  var activeHandles = new Set();

  function readCSSVar(style, name, fallback) {
    if (!style || typeof style.getPropertyValue !== "function") {
      return fallback;
    }
    var val = style.getPropertyValue(name);
    if (!val) {
      return fallback;
    }
    var trimmed = String(val).trim();
    return trimmed || fallback;
  }

  function readThemeTokens() {
    var style = null;
    if (
      typeof window !== "undefined" &&
      typeof window.getComputedStyle === "function" &&
      typeof document !== "undefined" &&
      document.documentElement
    ) {
      style = window.getComputedStyle(document.documentElement);
    }
    var accent = readCSSVar(style, "--t2o-accent", "#1d6a8a");
    var ok = readCSSVar(style, "--t2o-ok", "#2f7d4f");
    var warn = readCSSVar(style, "--t2o-warn", "#8f6410");
    var fail = readCSSVar(style, "--t2o-fail", "#a83a2e");
    var s5 = readCSSVar(style, "--t2o-series-5", "#6a4c93");
    var s6 = readCSSVar(style, "--t2o-series-6", "#0f766e");
    var s7 = readCSSVar(style, "--t2o-series-7", "#9a4c16");
    var s8 = readCSSVar(style, "--t2o-series-8", "#475569");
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
      return isFinite(raw) ? raw : null;
    }
    var s = String(raw).trim();
    if (!s || s === "NaN" || s === "+Inf" || s === "-Inf" || s === "Inf") {
      return null;
    }
    var n = parseFloat(s);
    return isFinite(n) ? n : null;
  }

  function formatSeriesLabel(metricObj, includeName) {
    if (!metricObj || typeof metricObj !== "object") {
      return "{}";
    }
    var name = metricObj.__name__ || "";
    var keys = Object.keys(metricObj)
      .filter(function (k) {
        return k !== "__name__";
      })
      .sort();
    var parts = keys.map(function (k) {
      return k + '="' + String(metricObj[k]) + '"';
    });
    if (keys.length === 0) {
      return name || "{}";
    }
    var brace = "{" + parts.join(", ") + "}";
    if (includeName && name) {
      return name + brace;
    }
    return brace;
  }

  function computeSeriesStats(values) {
    var min = null;
    var max = null;
    var sum = 0;
    var count = 0;
    var latest = null;
    for (var i = 0; i < values.length; i++) {
      var v = values[i];
      if (v === null || v === undefined || !isFinite(v)) {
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
    if (v === null || v === undefined || !isFinite(v)) {
      return "-";
    }
    var abs = Math.abs(v);
    var text;
    if (abs === 0) {
      text = "0";
    } else if (abs >= 1e9) {
      text = (v / 1e9).toFixed(2) + "G";
    } else if (abs >= 1e6) {
      text = (v / 1e6).toFixed(2) + "M";
    } else if (abs >= 1e4) {
      text = (v / 1e3).toFixed(1) + "k";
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
    return n < 10 ? "0" + n : String(n);
  }

  function formatShortTime(sec, includeSeconds) {
    if (sec === null || sec === undefined || !isFinite(sec)) {
      return "";
    }
    var d = new Date(sec * 1000);
    var hh = pad2(d.getHours());
    var mm = pad2(d.getMinutes());
    if (includeSeconds) {
      return hh + ":" + mm + ":" + pad2(d.getSeconds());
    }
    return hh + ":" + mm;
  }

  function formatPromMatrixToUPlot(matrixResult) {
    var list = Array.isArray(matrixResult) ? matrixResult : [];
    var tsSet = new Set();
    var uniqueNames = new Set();

    for (var i = 0; i < list.length; i++) {
      var item = list[i];
      if (item && item.metric && item.metric.__name__) {
        uniqueNames.add(item.metric.__name__);
      }
      var pairs = (item && item.values) || [];
      for (var j = 0; j < pairs.length; j++) {
        var ts = Number(pairs[j][0]);
        if (isFinite(ts)) {
          tsSet.add(ts);
        }
      }
    }

    var xs = Array.from(tsSet).sort(function (a, b) {
      return a - b;
    });
    var tsToIdx = new Map();
    for (var t = 0; t < xs.length; t++) {
      tsToIdx.set(xs[t], t);
    }

    var includeName = uniqueNames.size > 1;
    var data = [xs];
    var seriesMeta = [];

    for (var s = 0; s < list.length; s++) {
      var entry = list[s] || {};
      var arr = new Array(xs.length);
      for (var k = 0; k < xs.length; k++) {
        arr[k] = null;
      }
      var pts = entry.values || [];
      for (var p = 0; p < pts.length; p++) {
        var pTs = Number(pts[p][0]);
        var idx = tsToIdx.get(pTs);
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
    var opts = options || {};
    var height = Number(opts.height) > 0 ? Number(opts.height) : 240;
    var unit = opts.unit || "";

    if (!container) {
      return null;
    }
    Array.from(activeHandles).forEach(function (existing) {
      if (existing && existing.container === container) {
        destroy(existing);
      }
    });
    container.replaceChildren();

    var hasData =
      formatted &&
      Array.isArray(formatted.data) &&
      formatted.data.length > 1 &&
      Array.isArray(formatted.data[0]) &&
      formatted.data[0].length > 0;

    if (!hasData || typeof window === "undefined" || typeof window.uPlot !== "function") {
      var emptyMsg = document.createElement("div");
      emptyMsg.className = "chart-empty-note";
      emptyMsg.textContent = !hasData
        ? "No time-series data points in this range."
        : "Chart renderer unavailable.";
      container.append(emptyMsg);
      return null;
    }

    var readoutEl = document.createElement("div");
    readoutEl.className = "chart-hover-readout";
    readoutEl.textContent = "Hover chart to inspect values · drag across chart to zoom";

    var mountEl = document.createElement("div");
    mountEl.className = "chart-uplot-mount";

    container.append(mountEl, readoutEl);

    var handle = {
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
      destroyed: false
    };

    function updateReadout(u) {
      if (!u || !u.cursor) {
        return;
      }
      var idx = u.cursor.idx;
      if (idx === null || idx === undefined || idx < 0 || idx >= formatted.data[0].length) {
        readoutEl.textContent = "Hover chart to inspect values · drag across chart to zoom";
        if (typeof opts.onHover === "function") {
          opts.onHover(null);
        }
        return;
      }
      var ts = formatted.data[0][idx];
      var parts = [formatShortTime(ts, true)];
      if (handle.isolatedIndex !== null) {
        var isoIdx = handle.isolatedIndex;
        if (isoIdx >= 0 && isoIdx < formatted.series.length) {
          var isoVal = formatted.data[isoIdx + 1][idx];
          parts.push(formatted.series[isoIdx].label + ": " + formatChartValue(isoVal, unit));
        }
      } else {
        var maxShow = Math.min(formatted.series.length, 4);
        for (var i = 0; i < maxShow; i++) {
          var v = formatted.data[i + 1][idx];
          parts.push(formatted.series[i].label + ": " + formatChartValue(v, unit));
        }
        if (formatted.series.length > maxShow) {
          parts.push("+" + (formatted.series.length - maxShow) + " more");
        }
      }
      readoutEl.textContent = parts.join("  |  ");
      if (typeof opts.onHover === "function") {
        opts.onHover({ idx: idx, ts: ts });
      }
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

      var theme = readThemeTokens();
      var width = Math.max(320, Math.floor(mountEl.clientWidth || container.clientWidth || 720));
      var fewPoints = formatted.data[0].length <= 2;

      var uSeries = [{ label: "Time" }];
      for (var i = 0; i < formatted.series.length; i++) {
        var meta = formatted.series[i];
        var shown = handle.isolatedIndex === null || handle.isolatedIndex === i;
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

      var xRange =
        handle.zoomBounds &&
        isFinite(handle.zoomBounds.min) &&
        isFinite(handle.zoomBounds.max) &&
        handle.zoomBounds.max > handle.zoomBounds.min
          ? { min: handle.zoomBounds.min, max: handle.zoomBounds.max }
          : undefined;

      var xScale = { time: true };
      if (xRange) {
        xScale.min = xRange.min;
        xScale.max = xRange.max;
      }

      var axisFont = "10.5px " + theme.mono;

      function formatXTicks(ticks) {
        if (!Array.isArray(ticks) || ticks.length === 0) {
          return [];
        }
        var minGap = Infinity;
        for (var ti = 1; ti < ticks.length; ti++) {
          var diff = Math.abs(ticks[ti] - ticks[ti - 1]);
          if (diff > 0 && diff < minGap) {
            minGap = diff;
          }
        }
        var useSeconds = minGap < 60;
        if (!useSeconds) {
          var prevLabel = null;
          for (var tj = 0; tj < ticks.length; tj++) {
            var lbl = formatShortTime(ticks[tj], false);
            if (lbl && lbl === prevLabel) {
              useSeconds = true;
              break;
            }
            prevLabel = lbl;
          }
        }
        return ticks.map(function (t) {
          return formatShortTime(t, useSeconds);
        });
      }

      var uOpts = {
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
            values: function (_u, ticks) {
              return formatXTicks(ticks);
            }
          },
          {
            scale: "y",
            stroke: theme.fgMuted,
            font: axisFont,
            size: 58,
            grid: { show: true, stroke: theme.line, width: 1 },
            ticks: { show: true, stroke: theme.lineStrong, width: 1, size: 5 },
            values: function (_u, ticks) {
              return ticks.map(function (v) {
                return formatChartValue(v, unit);
              });
            }
          }
        ],
        series: uSeries,
        hooks: {
          setSelect: [
            function (u) {
              if (!u.select || u.select.width < 4) {
                return;
              }
              var startSec = u.posToVal(u.select.left, "x");
              var endSec = u.posToVal(u.select.left + u.select.width, "x");
              u.setSelect({ left: 0, top: 0, width: 0, height: 0 }, false);
              if (!isFinite(startSec) || !isFinite(endSec) || endSec <= startSec) {
                return;
              }
              handle.zoomBounds = { min: startSec, max: endSec };
              u.setScale("x", { min: startSec, max: endSec });
              if (typeof opts.onZoom === "function") {
                opts.onZoom({ startSec: startSec, endSec: endSec });
              }
            }
          ],
          setCursor: [updateReadout]
        }
      };

      handle.uplot = new window.uPlot(uOpts, formatted.data, mountEl);
    }

    buildPlot();

    if (typeof window.ResizeObserver === "function") {
      handle.observer = new window.ResizeObserver(function () {
        if (handle.destroyed || !handle.uplot) {
          return;
        }
        var rawW = mountEl.clientWidth || container.clientWidth || 0;
        if (rawW <= 0) {
          return;
        }
        var nextW = Math.max(320, Math.floor(rawW));
        if (handle.uplot.width !== nextW) {
          handle.uplot.setSize({ width: nextW, height: height });
        }
      });
      handle.observer.observe(mountEl);
    }

    handle.isolateSeries = function (seriesIdx) {
      if (handle.destroyed || !handle.uplot) {
        return null;
      }
      if (handle.isolatedIndex === seriesIdx) {
        handle.isolatedIndex = null;
      } else {
        handle.isolatedIndex = seriesIdx;
      }
      for (var i = 0; i < formatted.series.length; i++) {
        var visible = handle.isolatedIndex === null || handle.isolatedIndex === i;
        handle.uplot.setSeries(i + 1, { show: visible });
      }
      if (typeof opts.onIsolate === "function") {
        opts.onIsolate(handle.isolatedIndex);
      }
      return handle.isolatedIndex;
    };

    handle.resetZoom = function () {
      if (handle.destroyed || !handle.uplot) {
        return;
      }
      handle.zoomBounds = null;
      if (formatted.minTs !== null && formatted.maxTs !== null) {
        var maxT = formatted.maxTs > formatted.minTs ? formatted.maxTs : formatted.minTs + 60;
        handle.uplot.setScale("x", { min: formatted.minTs, max: maxT });
      }
    };

    handle.getZoomBounds = function () {
      return handle.zoomBounds;
    };

    handle.redrawTheme = function () {
      buildPlot();
    };

    handle.destroy = function () {
      destroy(handle);
    };

    activeHandles.add(handle);
    return handle;
  }

  function destroy(handle) {
    if (!handle || handle.destroyed) {
      return;
    }
    handle.destroyed = true;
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
    activeHandles.forEach(function (handle) {
      if (handle && !handle.destroyed && typeof handle.redrawTheme === "function") {
        handle.redrawTheme();
      }
    });
  }

  var api = Object.freeze({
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
