---
title: Getting started
description: Install cardiscope from a release, a container image or source, start it on loopback, check it is healthy, and send your first metrics.
---

# Getting started

`cardiscope` runs as one process with one workspace. By default it listens on `127.0.0.1:8080` with no
authentication, which is right for trying it on your own machine.

## Install

**From a release.** Download an archive from
[GitHub Releases](https://github.com/rknightion/cardiscope/releases). There are Linux, macOS and Windows
binaries, with `SHA256SUMS` and cosign signatures.

**From source.** You need Go 1.27 or newer and [`just`](https://github.com/casey/just):

```bash
just build </dev/null
./bin/cardiscope
```

For development, `just run </dev/null` builds and starts the server on `127.0.0.1:8080`.

**As a container.** The image is distroless. See [Deployment](deployment.md#containers) for the memory
sizing and a `docker run` line.

## Check it is running

Open `http://127.0.0.1:8080/` in a browser. Then check health and readiness:

```bash
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
```

With nothing sent yet, the Overview shows an empty state with a snippet you can copy into Alloy and a
button to paste metrics.

## Send your first metrics

The quickest route needs no other software. Open the Overview, click **Paste metrics**, and paste the
output of any `/metrics` endpoint. The metrics appear at once.

For a live stream, add a `prometheus.remote_write` block to Grafana Alloy that points at
`http://127.0.0.1:8080/api/v1/write`. [Sending metrics](sending-metrics.md) has the block, the
Remote-Write 1.0 variant, authentication, and the opt-in scraper.

## What to do next

- Sort the Overview by series count and open the biggest metric. See [Workbench](workbench.md).
- Add a drop rule and watch the projected series fall. See [Rules and exports](rules-and-exports.md).
- Before you share the instance, read [Deployment](deployment.md) and [Security](security.md).

## Scripting it

There is nothing to install in the browser, and no database to run. The whole API is under `/api/v1/`,
so a script can send metrics, set rules and fetch exports. The routes and their contracts are in
[Section 7 of the design](design.md#7-versioned-json-api-apiv1-internalapi).
