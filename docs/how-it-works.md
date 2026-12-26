---
title: How it works
description: What cardiscope does with the data it receives, how it predicts the effect of rules, what history it keeps and what it forgets.
kind: explanation
reader: user
---

# How it works

This page explains what happens to the data you send to `cardiscope`, so you can tell what the
numbers in the workbench mean.

## From a sender to the workbench

Data arrives as Prometheus Remote-Write, as pasted or posted exposition text, or from the opt-in
scraper. All of it goes through the same steps:

1. **Receive.** The request is checked against authentication and size limits.
2. **Decode.** It is turned into series, samples, histograms, exemplars and metric metadata.
3. **Record.** The catalogue and the sample history store each take what they need.

If you turn on [forwarding enforcement](rules-and-exports.md#enforcing-rules-and-forwarding), the
current rules are also applied to Remote-Write traffic, and the surviving series are sent downstream
before the sender's write is acknowledged.

## The catalogue

The catalogue is held in memory. It tracks each series and its labels, each metric's type and an
estimate of samples per minute. A series counts as active while it has been seen within the active
window (`-active-window`, `20m` by default).

The catalogue has a fixed size. Series that arrive after a cap is reached are not stored. They are
only counted, as an estimate, and the workbench warns you. Predictions and history leave them out.
See [Limits](limits.md).

## Rules and predictions

A workspace has one ordered rule set. The workbench preview, the **After** view of history and
saved-rule exports read that same set. API clients can also
[preview and export unsaved candidates](api.md#unsaved-candidates).

A prediction applies the rules to the series the catalogue holds and reports how many are kept,
collapsed into one another or dropped. It does not change the data you captured. What the billable
figures mean is on [Rules and exports](rules-and-exports.md#reading-the-preview).

## Sample history

Alongside the catalogue, `cardiscope` keeps a rolling window of float samples, native histograms and
the latest exemplar of each series on local scratch disk. The charts, Explore and the
[Prometheus API](history-and-querying.md) read it. See
[Sample history on disk](configuration.md#sample-history-on-disk).

## What it forgets

Captured data does not survive a restart, and neither do the rules. **Reset workspace** clears the
captured series and the history but keeps your rules. To keep what you captured, save a
[snapshot](snapshots.md). To keep your rules, export them.

## One workspace

A process holds one workspace, and everyone who can sign in sees the same data and rules. Run two
instances if two groups must not see each other's data.

The reasoning behind these choices is in the [design record](design.md).
