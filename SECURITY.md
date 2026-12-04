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
- cross-session data leaks or authentication bypasses;
- raw incoming label values or credentials leaking into `cardiscope`'s own logs, self-telemetry, or
  error responses.

Out of scope: vulnerabilities in Grafana Alloy, Prometheus, Grafana Cloud, or reverse proxies
deployed in front of `cardiscope`.

## Runtime data handling

`cardiscope` receives live metric streams and displays all incoming metric names, labels, and
values as-is so operators can inspect cardinality and author exact drop rules. Treat access to a
running workbench and any files you explicitly export accordingly.

- **Ephemeral in memory by default**: received samples and cardinality state stay in memory and
  expire automatically with their session. No raw samples are written to disk by default.
- **Bounded memory**: per-session and global memory/series caps bound resource usage on untrusted
  or runaway senders.
- **Content-free self-logs and errors**: `cardiscope`'s own structured logs, self-telemetry, and
  error responses never include raw incoming label values or credentials.
- **Safe network defaults**: binds to loopback (`127.0.0.1:8080`) with `Host` header validation
  when authentication is disabled, and refuses non-loopback listeners unless authentication or an
  explicit opt-in is configured.
- **Untrusted endpoint posture**: the remote-write endpoint enforces strict request-size limits,
  pre-allocation Snappy decoded-size checks, timeouts, and rate limits. Deploy behind a
  TLS-terminating reverse proxy when exposing outside loopback.

## Licence

`cardiscope` is licensed under the Apache License, Version 2.0 (`Apache-2.0`). See
[`LICENSE`](./LICENSE).
