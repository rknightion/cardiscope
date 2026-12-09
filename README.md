# cardiscope

**Prometheus remote-write metric preview and drop-rule workbench.**

`cardiscope` is a single static Go binary with an embedded web UI and zero runtime dependencies.
Point Grafana Alloy (or another Prometheus remote-write sender) at it, or paste a `/metrics`
exposition snapshot, to inspect incoming metrics, native histograms, and label cardinality in
memory. You can test keep, drop, and relabel rules interactively, preview active-series and
cost-shape impact before metrics reach a paid backend, and export copy-ready Grafana Alloy
`prometheus.relabel` blocks, OpenTelemetry Collector `filter`/`transform` processor YAML, Grafana
Cloud Adaptive Metrics JSON and Terraform HCL (`grafana-adaptive-metrics_rule`), and Markdown
change summaries.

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
docker run --rm -p 127.0.0.1:8080:8080 --memory=512m -e GOMEMLIMIT=400MiB \
  ghcr.io/rknightion/cardiscope:latest -listen 0.0.0.0:8080 -allow-unauthenticated -max-series=250000
```

`-allow-unauthenticated` is only for trusted local or private-network testing. Anything shared
needs a token and TLS: see [Deployment](docs/deployment.md) for production sizing and
authentication, and [Getting started](docs/getting-started.md) for the full copy-ready Compose
files, prebuilt binaries, and building from source.

Using a coding agent to set it up? Point it at [`docs/agents.md`](docs/agents.md): it has the
decisions, exact commands and success checks for each setup.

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
- [Design](docs/design.md): the architecture, pipeline contracts and internal limits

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
