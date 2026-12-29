---
title: Workbench
description: A tour of the cardiscope web UI - Overview, Metric Detail, Labels, Explore, Rules and Output - and how to read what each one shows.
kind: guide
reader: user
---

# Workbench

The web UI is a desktop workbench with a sidebar and six views: Overview, Explore, Labels, Rules and
Output, plus a full-page Metric Detail you reach from the Overview. It works in a light or dark theme
(the **Theme** button, which starts from your system preference) and refreshes every five seconds
unless you press **Pause**.

During refresh, keyboard focus stays on the same control in the Overview, Labels, Rules and scrape
target tables when that control remains available. In a dialog, `Tab` and `Shift+Tab` stay within
the dialog. `Escape` closes it and returns focus to the opener when available. A snapshot import
dialog stays open while the import is in progress.

<video controls preload="metadata" poster="assets/screenshots/overview.png" style="width: 100%; border-radius: 6px;">
  <source src="assets/videos/docs-workbench.mp4" type="video/mp4">
  Your browser does not support embedded video. <a href="assets/videos/docs-workbench.mp4">Download the Workbench walkthrough (MP4)</a>.
</video>

## The sidebar

The sidebar keeps the numbers that frame every view:

- **Included DPM / series** is the data points per minute your plan includes for each series (`1` by
  default). Billable series are estimated samples per minute divided by this figure. Change it and press
  **Apply**.
- A **Live** badge shows the UI is polling, and a **History** line shows how much sample history is held
  against the scratch-disk budget.
- When forwarding is configured, a **Forward** line shows whether the workspace is previewing or
  enforcing rules. See [Rules and exports](rules-and-exports.md#enforcing-rules-and-forwarding).

## Overview

The Overview answers one question: where do my series come from, and what do my rules change?

![The Overview in the light theme, with five rules applied.](assets/screenshots/overview.png)

- The four stat cards show active series now, series after rules, billable series under Alloy rules, and
  billable series under Adaptive Metrics. The after figures move as soon as you change a rule.
- **Where series come from** is a bar of the largest metrics by share.
- The table lists every metric with its type, series count, share, estimated samples per minute, series
  after rules, and the rule outcome: **kept**, **collapsed** (series merge because a label is dropped) or
  **dropped**. Filter by outcome or type, search by name, and tick rows to **Drop selected** or
  **Keep only selected** in one step. Click a row for its detail.

When the selection bar appears or grows over a focused table or pagination control, cardiscope scrolls
the control into view.

The header buttons paste a snapshot, download or import a [snapshot file](snapshots.md), reset the
workspace, and copy the current Alloy rules. **Scrape URL** appears when active scraping is enabled.
An empty catalogue with no filters hides the table and filters; a filter with no matches leaves them
visible. Resetting the workspace clears the Overview filters.

After a successful paste, the dialog clears and closes if you have not edited the text while it was
being sent. If samples were outside the history window, a dismissible warning in Overview reports how
many were dropped from history. Their series can still appear in the catalogue; see
[History limits](limits.md#history). If the paste fails, the dialog keeps the text so you can correct it
and retry.

If one metric hits its per-metric cap, a warning banner names it and the flag that raises the cap, and an
**Overflowing only** filter appears. See [the per-metric cap](configuration.md#the-per-metric-cap).

![The same Overview in the dark theme.](assets/screenshots/overview-dark.png)

## Metric Detail

Click any metric for its own page. It shows the series count, the count after rules, samples per minute
and the labels in use, with a chart of the rate over time. Toggle the chart between **Before rules** and
**After rules**, pick 15 minutes, 1 hour, 6 hours or 24 hours (within your retention), and drag across the
chart to zoom. The series table under it lists min, average, max and latest for each line, and clicking a
row isolates that line.

![Metric Detail for a gauge in the After rules view: 100 series become 5.](assets/screenshots/metric-detail.png)

The **After rules** view previews relabelling. It does not sum the series that a rule collapses: one
sample wins per timestamp, and a banner says so. See
[Reading the preview](rules-and-exports.md#reading-the-preview) for how Alloy relabelling compares with
Grafana Cloud Adaptive Metrics aggregation.

Lower on the page, the labels table shows each label's distinct values and top values. Tick the labels
worth keeping and press **Keep only ticked labels** to write the matching `drop_metric_label` rules, or
use **Dry run** to see the effect first. **Drop metric** and **Open in Explore** are in the header.
Native histograms show their buckets here too.

Select **Show values** for a label to drop series with a displayed value. **Drop series on this
metric** adds a filter at the start of the rules, matching the received metric name and label value.
**Drop series on all metrics** adds a rule at the end, affecting every metric with a matching label
value at that point in the rules. Check the [export limitations](rules-and-exports.md#rules) before
applying a metric-specific filter downstream.

In the Series table, choose **Before rules** and select **Trace rules** on an active series to see
how the saved rules change its labels. An After row can combine several inputs, so it cannot identify
one series to trace. See [Relabel traces](api.md#relabel-traces) for the outcomes and limits.

## Labels

Labels is a split view of every label name across the workspace, ranked by distinct values. It is the
quickest way to find the label that explodes cardinality.

![Labels, ranked by distinct values, with the values of the selected label.](assets/screenshots/labels.png)

Select a label to see its values and how many series each carries. **Drop series matching value** writes
a `drop_series` rule for one value, and **Drop everywhere** drops the label from every metric that has it.

## Explore

Explore runs PromQL over the sample history cardiscope holds, so nothing here queries your remote
backend. Pick an example derived from your live metrics or type a query (`Ctrl+Enter` runs it), choose
the range and step, and switch between **Before** and **After** rules to see what a query would return
once your rules are live. Auto-refresh re-runs the query every 15 seconds and pauses while you zoom. See
[History and querying](history-and-querying.md) for the same engine through the API.

![Explore running a PromQL query after rules.](assets/screenshots/explore.png)

## Rules and Output

Rules is the ordered list that every preview number comes from, and Output turns it into config. They are
covered on [Rules and exports](rules-and-exports.md).
