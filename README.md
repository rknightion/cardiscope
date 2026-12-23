# cardiscope - Prometheus remote-write cardinality and relabel workbench

[![Docs](https://img.shields.io/badge/docs-m7kni.io-003f40)](https://m7kni.io/cardiscope/)
[![Release](https://img.shields.io/github/v/release/rknightion/cardiscope)](https://github.com/rknightion/cardiscope/releases/latest)
[![CI](https://github.com/rknightion/cardiscope/actions/workflows/ci.yml/badge.svg)](https://github.com/rknightion/cardiscope/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/rknightion/cardiscope/badge)](https://scorecard.dev/viewer/?uri=github.com/rknightion/cardiscope)
[![Licence: Apache-2.0](https://img.shields.io/badge/licence-Apache--2.0-003f40)](./LICENSE)

`cardiscope` is a single static Go binary with an embedded web UI and zero runtime dependencies.
Point Grafana Alloy or any Prometheus remote-write sender at it - or paste a `/metrics`
exposition snapshot - to inspect incoming metrics, native histograms, and label cardinality in
memory before data reaches a paid backend. Test keep, drop, and relabel rules interactively,
preview active-series and billable cost impact, and export validated configs for Grafana Alloy,
OpenTelemetry Collector, Grafana Cloud Adaptive Metrics, and Terraform.

`cardiscope` is an ephemeral preview workbench, not a long-term time-series database. It runs
read-only and non-forwarding by default, and wipes scratch sample history on restart.

![Animated walkthrough of cardiscope: inspect live series, diagnose high-cardinality labels, preview drop and relabel rules, and export Alloy, OpenTelemetry, Adaptive Metrics, and Terraform configs.](docs/assets/readme-hero.gif)

*Prefer a guided tour? Watch the narrated walkthrough videos on the [cardiscope documentation site](https://m7kni.io/cardiscope/).*

> **Personal project notice:** `cardiscope` is an independent open-source project maintained by
> `rknightion`. It is not affiliated with, endorsed by, or a product of Grafana Labs.

## Getting started

The fastest way to try `cardiscope` with live metrics is the Docker Compose example in
[`examples/docker-compose/`](./examples/docker-compose). It starts `cardiscope` alongside Grafana
Alloy scraping both containers and streaming Remote-Write 2.0 into `cardiscope`:

```bash
git clone https://github.com/rknightion/cardiscope.git
cd cardiscope/examples/docker-compose
docker compose up -d
```

Open `http://127.0.0.1:8080/`. Live metrics from `alloy` and `cardiscope` appear in the Overview
within 15 seconds. Check health with `curl -fsS http://127.0.0.1:8080/healthz`, and stop the stack
with `docker compose down`.

To run `cardiscope` on its own in Docker (for pasting `/metrics` snapshots or pointing an existing
Alloy instance at it):

```bash
docker run --rm -p 127.0.0.1:8080:8080 -e CARDISCOPE_ALLOW_UNAUTHENTICATED=true \
  ghcr.io/rknightion/cardiscope:latest
```

Prebuilt Linux, macOS, and Windows binaries (with `SHA256SUMS`, SBOMs, and cosign signatures) are
published on [GitHub Releases](https://github.com/rknightion/cardiscope/releases).

`CARDISCOPE_ALLOW_UNAUTHENTICATED=true` is only for trusted local testing with the port bound to
`127.0.0.1`. Anything shared needs a token and TLS: see [Deployment](docs/deployment.md) for
production sizing and authentication, and [Getting started](docs/getting-started.md) for the full
copy-ready Compose files, prebuilt binaries, and building from source.

Using a coding agent to set it up? Point it at [`docs/agents.md`](docs/agents.md): it has the
decisions, exact commands and success checks for each setup.

## How it works

```mermaid
flowchart LR
    subgraph inputs["Inputs"]
        rw["Prometheus Remote-Write 2.0 / 1.0"]
        snap["Pasted or posted /metrics snapshots"]
        scrape["Opt-in active HTTP scraper"]
    end

    subgraph workbench["cardiscope (single Go binary)"]
        cat["In-memory cardinality catalogue"]
        hist["Ephemeral scratch history and PromQL"]
        rules["Interactive keep, drop, and relabel preview"]
    end

    subgraph outputs["Exports and APIs"]
        alloy["Grafana Alloy prometheus.relabel"]
        otel["OpenTelemetry Collector YAML"]
        am["Adaptive Metrics JSON and Terraform HCL"]
        summary["Markdown change summary"]
        prom["Read-only Prometheus API (/api/v1/prom)"]
    end

    rw --> cat
    snap --> cat
    scrape --> cat
    cat --> rules
    cat --> hist
    hist --> rules
    rules --> alloy
    rules --> otel
    rules --> am
    rules --> summary
    hist --> prom
```

- **Live cardinality catalogue** - ranks metrics and labels by active series, workspace share, and
  estimated data points per minute (DPM), including native histograms.
- **Interactive rule preview** - test drop, keep, and `replace` relabel rules (matching Prometheus
  `model/relabel` semantics) and see before-and-after series and billable cost projections.
- **Rolling history and PromQL** - query recent samples in the embedded Explore view or point
  Grafana at the read-only `/api/v1/prom` API, comparing results before and after rules.
- **Validated multi-backend exports** - generate copy-ready Grafana Alloy `prometheus.relabel`
  blocks, OpenTelemetry Collector OTTL `filter`/`transform` YAML, Grafana Cloud Adaptive Metrics
  JSON, Terraform HCL (`grafana-adaptive-metrics_rule`), and Markdown change summaries.
- **Offline snapshots and safe defaults** - save and reload catalogue snapshots for offline
  reviews, with loopback-only unauthenticated access by default, optional shared bearer token
  authentication, and content-free self-logs.

## Sending metrics

Add a `prometheus.remote_write` block to Grafana Alloy that points at your instance. `cardiscope`
accepts Remote-Write 2.0 and 1.0 at `POST /api/v1/write`:

```alloy
prometheus.remote_write "cardiscope" {
	endpoint {
		url              = "http://127.0.0.1:8080/api/v1/write"
		protobuf_message = "io.prometheus.write.v2.Request"
	}
}
```

No Alloy handy? Click **Paste metrics** in the UI and paste the output of any `/metrics` endpoint.
Full example pipelines are in [`examples/`](./examples), and
[Sending metrics](docs/sending-metrics.md) covers authentication, Remote-Write 1.0, pasted and posted
snapshots, and the opt-in active scraper.

## What it looks like

Find the label that explodes cardinality, preview the rule that removes it, then export the config.

| | |
| --- | --- |
| ![Labels ranked by distinct values, with the values of one label.](docs/assets/screenshots/labels.png) | ![A metric's rate chart with its per-series table.](docs/assets/screenshots/metric-detail.png) |
| ![Rules with the series before and after.](docs/assets/screenshots/rules.png) | ![Generated Alloy prometheus.relabel blocks.](docs/assets/screenshots/export-alloy.png) |

The UI follows your system light or dark preference:

![The Overview in the dark theme.](docs/assets/screenshots/overview-dark.png)

## Documentation

The documentation is published at <https://m7kni.io/cardiscope/> and lives in [`docs/`](./docs):

- [Getting started](docs/getting-started.md) and [Sending metrics](docs/sending-metrics.md)
- [Workbench](docs/workbench.md) and [Rules and exports](docs/rules-and-exports.md)
- [Offline snapshots](docs/snapshots.md) and [History and querying](docs/history-and-querying.md)
- [Configuration](docs/configuration.md), [Deployment](docs/deployment.md) and [Security](docs/security.md)
- [How it works](docs/how-it-works.md), [Limits](docs/limits.md) and [HTTP API](docs/api.md)
- [Design](docs/design.md): the design record, with the architecture and pipeline contracts

[`SECURITY.md`](./SECURITY.md) covers vulnerability reporting. CLI flags take precedence over
`CARDISCOPE_*` environment variables, which override built-in defaults; the full list is in
[Configuration](docs/configuration.md), and `cardiscope -help` prints it for your build.

## Development

The task surface is [`justfile`](./justfile) (see [`CONTRIBUTING.md`](./CONTRIBUTING.md) for
contributor workflow):

```bash
just setup </dev/null            # install pinned gate tools and emitter validators into .tools/, download Go modules
just setup-validators </dev/null # install pinned otelcol-contrib, terraform, and Adaptive Metrics provider mirror
just check-fast </dev/null       # forbidden-words, format check, vet, race tests, and build
just check </dev/null            # full local and CI gate (adds golangci-lint, tidy-check, govulncheck)
just tools-check </dev/null      # differential relabel and wire-decode tests in tools/relabeldiff
just bench-load </dev/null       # 100k load-budget tests and throughput benchmarks
just bench-load-1m </dev/null    # owner-run 1M memory, Predict and history gates (minutes, several GiB)
just fuzz </dev/null             # run the ingest and snapshot loader fuzz targets (15s each)
```

To fail closed when emitter validator CLIs are missing locally, run:

```bash
CARDISCOPE_REQUIRE_OTELCOL=1 CARDISCOPE_REQUIRE_TERRAFORM=1 CGO_ENABLED=1 go test -race ./internal/emit/... </dev/null
```

## Licence

Licensed under the Apache License, Version 2.0 (`Apache-2.0`). See [`LICENSE`](./LICENSE).
