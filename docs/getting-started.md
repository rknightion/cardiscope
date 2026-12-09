---
title: Getting started
description: Start cardiscope with Docker Compose and Grafana Alloy streaming live metrics, or run a single container, check it is healthy, and inspect your first series.
---

# Getting started

`cardiscope` runs as one process with one workspace. The quickest way to see it working with live
metrics is Docker Compose with Grafana Alloy.

<video controls preload="metadata" poster="assets/screenshots/overview.png" style="width: 100%; border-radius: 6px;">
  <source src="assets/videos/docs-quickstart-snapshots.mp4" type="video/mp4">
  Your browser does not support embedded video. <a href="assets/videos/docs-quickstart-snapshots.mp4">Download the Quickstart and snapshots walkthrough (MP4)</a>.
</video>

## Run with Docker Compose

The example in [`examples/docker-compose/`](https://github.com/rknightion/cardiscope/tree/main/examples/docker-compose)
starts `cardiscope` alongside Grafana Alloy scraping both containers and sending Prometheus
Remote-Write 2.0 into `cardiscope`.

If you have cloned the repository:

```bash
cd examples/docker-compose
docker compose up -d
```

Otherwise, save these two files in an empty directory and run `docker compose up -d`.

`compose.yaml`:

```yaml
services:
  cardiscope:
    image: ghcr.io/rknightion/cardiscope:latest
    command:
      - -listen=0.0.0.0:8080
      - -allow-unauthenticated
      - -allowed-hosts=cardiscope
      - -max-series=250000
    environment:
      GOMEMLIMIT: 400MiB
    ports:
      - "127.0.0.1:8080:8080"
    mem_limit: 512m
    restart: unless-stopped

  alloy:
    image: grafana/alloy:v1.22.0
    command:
      - run
      - --stability.level=experimental
      - /etc/alloy/config.alloy
    volumes:
      - ./config.alloy:/etc/alloy/config.alloy:ro
    depends_on:
      - cardiscope
    restart: unless-stopped
```

`config.alloy`:

```alloy
// Scrapes cardiscope and Alloy itself and sends Remote-Write 2.0 to cardiscope.
// Add your own scrape targets here to preview their series and label cardinality.

prometheus.scrape "demo" {
	targets = [
		{
			__address__ = "cardiscope:8080",
			job         = "cardiscope",
		},
		{
			__address__ = "127.0.0.1:12345",
			job         = "alloy",
		},
	]

	scrape_interval = "15s"
	forward_to      = [prometheus.remote_write.cardiscope.receiver]
}

prometheus.remote_write "cardiscope" {
	endpoint {
		url                    = "http://cardiscope:8080/api/v1/write"
		protobuf_message       = "io.prometheus.write.v2.Request"
		send_native_histograms = true
	}
}
```

`-allowed-hosts=cardiscope` lets Alloy reach `cardiscope` by its Compose service name while the
loopback Host guard still restricts browser traffic to `127.0.0.1` and `localhost`.
`-allow-unauthenticated` is only for trusted local testing; for anything shared, configure a token
and TLS as described in [Deployment](deployment.md).

Stop and remove the stack when you are done:

```bash
docker compose down
```

## Run a single container

If you already have a remote-write sender, or want to paste a `/metrics` snapshot without running
Alloy, start `cardiscope` on its own:

```bash
docker run --rm -p 127.0.0.1:8080:8080 --memory=512m -e GOMEMLIMIT=400MiB \
  ghcr.io/rknightion/cardiscope:latest -listen 0.0.0.0:8080 -allow-unauthenticated -max-series=250000
```

See [Deployment](deployment.md#containers) for sizing up to the default one-million-series
workspace.

## Check it is running

Open `http://127.0.0.1:8080/` in a browser, and check health and readiness:

```bash
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
```

With the Docker Compose setup, metrics for `job="alloy"` and `job="cardiscope"` appear in the
Overview within 15 seconds. Add your own exporters to `targets` in `config.alloy` and restart Alloy
to preview their series.

With a single container and nothing sent yet, the Overview shows an empty state with a snippet you
can copy into Alloy and a **Paste metrics** button for raw `/metrics` exposition text.
[Sending metrics](sending-metrics.md) covers Remote-Write 1.0, authentication, pasted and posted
snapshots, and the opt-in active scraper.

## Your first 5 minutes

Once metrics appear in the Overview, run through the core loop on the live data:

1. **Find the biggest metrics.** Sort the Overview table by **Series**, or look at the **Where
   series come from** bar, to see which metrics dominate cardinality.
2. **Preview a rule.** Open **Labels** to spot the label with the most distinct values, or click a
   metric row to open **Metric Detail**, untick labels you do not need, and press **Dry run** or
   **Keep only ticked labels**.
3. **Check the impact.** Watch **Series after rules** and **Billable series** drop immediately in
   the Overview. Open **Explore** and toggle **Before** and **After** to check that a PromQL query
   still returns what you expect.
4. **Export the config.** Open **Output**, pick Grafana Alloy, OpenTelemetry Collector, Adaptive
   Metrics JSON, or Terraform HCL, and copy the generated rules into your pipeline.

## Other ways to install

- **Prebuilt binaries.** Download an archive from
  [GitHub Releases](https://github.com/rknightion/cardiscope/releases) (Linux, macOS and Windows
  binaries with `SHA256SUMS` and cosign signatures) and run `./cardiscope`. By default it listens
  on `127.0.0.1:8080` with no authentication.
- **From source.** With Go 1.27 or newer and [`just`](https://github.com/casey/just), run
  `just build </dev/null` and `./bin/cardiscope` (or `just run </dev/null` during development).

## What to do next

- Sort the Overview by series count and open the biggest metric. See [Workbench](workbench.md).
- Add a drop rule and watch the projected series fall. See [Rules and exports](rules-and-exports.md).
- Before you share the instance, read [Deployment](deployment.md) and [Security](security.md).

## Setting it up with a coding agent

Point your agent at [For coding agents](agents.md). It lists the decisions to take, the exact commands
for each setup and how to prove the result works.

## Scripting it

There is nothing to install in the browser, and no database to run. The whole API is under `/api/v1/`,
so a script can send metrics, set rules and fetch exports. The routes and their contracts are in
[Section 7 of the design](design.md#7-versioned-json-api-apiv1-internalapi).
