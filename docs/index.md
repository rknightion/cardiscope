---
title: cardiscope
description: A single Go binary with an embedded web UI that receives Prometheus remote-write, catalogues series and label cardinality, and previews keep and drop rules before metrics reach a paid backend.
---

# cardiscope

**Prometheus remote-write metric preview and drop-rule workbench.**

`cardiscope` is a single static Go binary with an embedded web UI and no runtime dependencies. Point
Grafana Alloy (or any Prometheus remote-write sender) at it, or paste a `/metrics` snapshot, and it
catalogues the incoming metrics, native histograms and label cardinality in memory. You then test keep,
drop and relabel rules interactively, see the effect on active series and billable cost before anything
reaches a paid backend, and export the rules you settle on.

<video controls preload="metadata" poster="assets/screenshots/overview.png" style="width: 100%; border-radius: 6px;">
  <source src="assets/videos/cardiscope-overview.mp4" type="video/mp4">
  Your browser does not support embedded video. <a href="assets/videos/cardiscope-overview.mp4">Download the cardiscope overview video (MP4)</a>.
</video>

*Full narrated introduction (2 min 50 s): live Remote-Write ingest, label cardinality diagnosis, rule previews, local PromQL, multi-backend exports, and ephemeral security.*

## What you can do

- **See where series come from.** Every metric, its type, series count, share of the workspace and
  estimated samples per minute, with the label values that drive cardinality.
- **Preview rules before you ship them.** Add drop, keep and relabel rules and watch active series,
  billable series and projected cost change at once. A dry run changes nothing.
- **Export copy-ready config.** Grafana Alloy `prometheus.relabel` blocks, Prometheus relabel YAML,
  OpenTelemetry Collector `filter` and `transform` YAML, Grafana Cloud Adaptive Metrics JSON,
  Terraform HCL, and a Markdown change summary.
- **Query what arrived.** Rolling sample history feeds charts, a PromQL Explore view and a read-only
  Prometheus API that you can point Grafana at.
- **Review offline.** Save a [snapshot](snapshots.md) of the captured series and load it into another
  instance to review rules later.

## Where to start

1. [Getting started](getting-started.md) starts `cardiscope` with Docker Compose and streams live
   metrics from Grafana Alloy.
2. [Sending metrics](sending-metrics.md) covers Alloy, pasted snapshots and active scraping. Using a
   coding agent to set it up? Point it at [For coding agents](agents.md).
3. [Workbench](workbench.md) tours the views, and [Rules and exports](rules-and-exports.md) shows how to
   turn what you find into config.
4. [Configuration](configuration.md), [Deployment](deployment.md) and [Security](security.md) cover
   running it somewhere shared.
5. [How it works](how-it-works.md) and [Limits](limits.md) explain what the figures mean, and
   [HTTP API](api.md) lists the routes.
6. [Design](design.md) is the design record, for anyone who wants the reasoning.

!!! note "Personal project"
    `cardiscope` is an independent open-source project maintained by `rknightion`. It is not
    affiliated with, endorsed by, or a product of Grafana Labs.
