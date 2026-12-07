# Security Policy

This document covers how to report a vulnerability in `cardiscope` and the operational security
posture of the service.

## Reporting a vulnerability

**Report privately. Do not open a public issue for a security vulnerability.**

Use GitHub private vulnerability reporting on this repository (**Security -> Report a
vulnerability**):

- **<https://github.com/rknightion/cardiscope/security/advisories/new>**

Include the affected version or commit, reproduction steps, and the security impact. Redact any
real hostnames, tokens, or label values from your report.

### Supported versions

Only the **latest release** is supported. Fixes land on `main` and ship in the next release;
older tags are not backported.

### Disclosure targets

This is a single-maintainer open-source project. Target response times:

| Stage | Target |
| --- | --- |
| Acknowledge report | Within 5 working days |
| Initial assessment | Within 10 working days |
| Fix released for accepted vulnerability | Within 90 days of acknowledgement |

## Scope

In scope: the `cardiscope` binary, embedded web UI, HTTP/remote-write decoders, and container
image. Particularly in scope:

- decompression bombs, memory exhaustion, or denial-of-service bypasses on the remote-write
  endpoint;
- cross-site scripting (XSS) or injection via untrusted metric names, help strings, or label
  values rendered in the web UI or emitted into Alloy / Adaptive Metrics configs;
- authentication bypasses, including use of the shared token or login cookie on a route that does
  not accept it;
- SSRF, DNS-rebinding, redirect, or allowlist bypasses on the opt-in active `/metrics` scraper;
- raw incoming label values or credentials leaking into `cardiscope`'s own logs, self-telemetry, or
  error responses;
- a crafted snapshot file that escapes the import's size, line, and catalogue limits, or makes
  `cardiscope` echo file content in an error.

Out of scope: vulnerabilities in Grafana Alloy, Prometheus, Grafana Cloud, or reverse proxies
deployed in front of `cardiscope`.

## Runtime data handling

`cardiscope` receives live metric streams and displays all incoming metric names, labels, and
values as-is so operators can inspect cardinality and author exact drop rules. Treat access to a
running workbench and any files you explicitly export accordingly.

- **Ephemeral memory and scratch-only history**: active cardinality state stays in memory and
  is discarded by a workspace reset or a restart. Rolling metric sample history (`-history-retention`,
  default `1h`, up to `24h`, or `0s` to keep no history on disk) uses local scratch disk only and is wiped
  on startup, graceful shutdown, and workspace reset so history never survives a
  restart. Explicit `-data-dir` paths fail closed on symlinks, lock contention, or non-empty
  foreign directories without deleting foreign files.
- **Bounded memory and scratch disk**: workspace-wide memory, series, and scratch-disk caps
  bound resource usage on untrusted or runaway senders.
- **Content-free self-logs and errors**: `cardiscope`'s own structured logs, self-telemetry, and
  error responses never include raw incoming label values, sample values, filesystem scratch
  paths, or credentials.
- **Snapshot files**: an exported snapshot (`cardiscope-snapshot.v1.ndjson.gz`) holds every
  captured metric name, label name, label value, help and unit text, and the rule set, raw. Handle
  it like the metric data it came from: share it only with people who may see that data, and delete
  it when the review is done. It never holds the auth token, cookies, this instance's address,
  forwarding or scrape settings, sample values, exemplars, or sample history. `cardiscope` streams
  export and import through memory and never writes the file to its own disk. Import treats every
  record as untrusted (bounded compressed and decompressed size, line length, label checks, and the
  normal catalogue caps), reports failures by fixed reason code and line number only, and needs the
  shared token (or loopback) with the CSRF header; export applies the same-origin browser guard.
  Importing replaces the workspace's data, so anyone holding the token can empty it, as a reset can.
- **Safe network defaults**: binds to loopback (`127.0.0.1:8080`) with `Host` header validation
  when authentication is disabled, and refuses non-loopback listeners unless authentication or an
  explicit opt-in is configured.
- **Untrusted endpoint posture**: the remote-write endpoint enforces strict request-size limits,
  pre-allocation Snappy decoded-size checks, timeouts, and rate limits. When exposing `cardiscope`
  outside loopback, enable native TLS via `-tls-cert` and `-tls-key` (TLS 1.2+ ECDHE AEAD and
  TLS 1.3, automatic `Secure` login cookies, cross-scheme `Origin` rejection on `/api/v1/prom/`, `60s`
  rotation with active-certificate retention on failure, and zero PEM, private-key, or SAN data in
  logs or errors) or deploy behind a TLS-terminating reverse proxy with `-cookie-secure`.
- **Outbound forwarding controls**: downstream Remote-Write forwarding (`-forward-url`) is
  startup-only operator configuration with zero API or UI target controls, refuses HTTP redirects
  to prevent credential leakage, enforces verified TLS 1.2+ by default (failing closed on
  non-loopback `http://` unless `-forward-allow-insecure-http` is set), zeroes downstream secrets
  from startup configuration before initialising the workspace or history store, makes `enforce_forwarding`
  a workspace setting that starts `false` and is set back to `false` by reset (any authenticated
  caller can change it, because one token carries every power), and bounds Stage 3 verdict expansion
  and Stage 4 encode/wire buffers with process-wide admission pools.
- **Opt-in active `/metrics` scraper guardrails**: disabled by default (`-scrape-enabled=false`)
  and refused at startup without an explicit `-scrape-allow-hosts` allowlist, or when combined with
  unauthenticated non-loopback listeners or relaxed loopback `-allowed-hosts`. Scrape endpoints
  require the shared token (or loopback) with CSRF and same-origin browser guards, never forward
  incoming credentials, block all `3xx` redirects, ignore `HTTP_PROXY`/`HTTPS_PROXY`, validate all
  DNS answers once before dialling literal IPs (with a `net.Dialer.Control` pre-`connect(2)` check),
  and unconditionally deny cloud metadata, link-local, multicast, unspecified, NAT64, Teredo, 6to4,
  and non-`2000::/3` IPv6 ranges even when `-scrape-allow-private` is set. Upstream errors and
  policy blocks are coalesced into static content-free error codes with zero raw IPs, URLs, or
  response bodies in API responses, logs, or `/metrics`.

## Licence

`cardiscope` is licensed under the Apache License, Version 2.0 (`Apache-2.0`). See
[`LICENSE`](./LICENSE).
