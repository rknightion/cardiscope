---
title: Security
description: How cardiscope handles the metric data it receives, what it keeps and never keeps, its network defaults, and how to report a vulnerability.
---

# Security

`cardiscope` receives live metric streams and shows every incoming metric name, label and value as
received, so you can author exact drop rules. Treat access to a running workbench, and any file you
export from it, accordingly. The vulnerability policy, supported versions and response targets are in
[`SECURITY.md`](https://github.com/rknightion/cardiscope/blob/main/SECURITY.md). Report a problem
privately through the repository's **Security** tab. Do not open a public issue.

## What it keeps

- **Memory and scratch disk only.** Active cardinality state lives in memory and is discarded by a
  workspace reset or a restart. Rolling sample history uses local scratch disk and is wiped on startup,
  on clean shutdown and on reset. Nothing is persisted across restarts unless you export rules, a
  summary or a [snapshot](snapshots.md).
- **Raw data in the workbench, none in its own telemetry.** Metric names, labels and values appear as
  received in the UI, the API and your exports. `cardiscope`'s own logs, error responses and
  `/metrics` endpoint stay free of raw label values, sample values and credentials.
- **Bounded resources.** Workspace-wide memory, series and scratch-disk caps limit what an untrusted or
  runaway sender can use. The per-metric cap stops one metric taking the whole workspace.

## Network defaults

- It binds to loopback with `Host` header validation when authentication is off, and refuses a
  non-loopback listener unless you configure a token or opt in explicitly.
- The Remote-Write endpoint enforces request-size limits, Snappy decoded-size checks, timeouts and rate
  limits.
- Outside loopback, terminate TLS at a reverse proxy and pass `-cookie-secure`. See
  [Deployment](deployment.md#shared-staging-mode).
- One shared token carries every power. Anyone holding it can reset the workspace, edit rules, switch on
  forwarding and manage scrape targets. Treat it like any other shared credential.
- File-backed tokens (`-auth-token-file` or `CARDISCOPE_AUTH_TOKEN_FILE`) are polled every 30 seconds
  and swapped atomically without a restart; rotation revokes existing login cookies, and an invalid or
  unreadable replacement file keeps the active token and logs a content-free warning naming
  `-auth-token-file`. Value tokens (`-auth-token`, `CARDISCOPE_AUTH_TOKEN`) stay static until restart.

## Outbound features

Forwarding and active scraping are the two ways `cardiscope` makes outbound requests. Both are off by
default.

- **Forwarding** is configured only at startup. It refuses HTTP redirects, so credentials cannot leak,
  and enforces verified TLS by default. Enforcement is a workspace setting that starts `false` and is
  set back to `false` by every reset.
- **Active scraping** needs an explicit allowlist, refuses redirects and proxies, and blocks cloud
  metadata and other sensitive address ranges even when private ranges are allowed. Its errors are
  fixed, content-free codes.

## Snapshot files

A snapshot holds captured labels raw, so handle it like the data it came from. It never holds
credentials, cookies, this instance's address, forwarding or scrape settings, sample values or
exemplars. Import treats every record as untrusted and bounds its size and shape. Details are on the
[snapshots page](snapshots.md).
