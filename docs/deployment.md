---
title: Deployment
description: Run cardiscope in a container or on a shared host, secure it with one shared token and TLS, and watch it with its own health and metrics endpoints.
---

# Deployment

By default `cardiscope` binds to `127.0.0.1:8080` with no authentication. That is right for a
workstation. This page covers running it somewhere other people can reach.

## One workspace per process

Each `cardiscope` process holds one workspace and shows whatever data is sent to it. There is no
tenancy inside a process. When two groups must not see each other's data, run two instances: that
isolates them more strongly than any in-process split could.

## Containers

For a quick local container bound to host loopback, the image's default command already listens on
`0.0.0.0:8080`:

```bash
docker run --rm -p 127.0.0.1:8080:8080 -e CARDISCOPE_ALLOW_UNAUTHENTICATED=true \
  ghcr.io/rknightion/cardiscope:latest
```

For sustained load at the default one-million-series workspace, give the container 2 GiB and set
`GOMEMLIMIT=1600MiB`:

```bash
docker run --rm -p 127.0.0.1:8080:8080 --memory=2g --cpus=4 -e GOMEMLIMIT=1600MiB \
  -e CARDISCOPE_ALLOW_UNAUTHENTICATED=true ghcr.io/rknightion/cardiscope:latest
```

`CARDISCOPE_ALLOW_UNAUTHENTICATED=true` (`-allow-unauthenticated`) is only for trusted local or
private-network testing. For anything shared, use a token as described below.

For a smaller host, lower `-max-series` and scale memory with it. A 250,000-series workspace fits
512 MiB:

```bash
docker run --rm -p 127.0.0.1:8080:8080 --memory=512m -e GOMEMLIMIT=400MiB \
  -e CARDISCOPE_ALLOW_UNAUTHENTICATED=true ghcr.io/rknightion/cardiscope:latest \
  -listen 0.0.0.0:8080 -max-series=250000
```

See [Sizing memory](configuration.md#sizing-memory) and
[Sample history on disk](configuration.md#sample-history-on-disk) for the memory and scratch-disk
rules, including Kubernetes `ephemeral-storage`.

### Docker Compose (shared staging)

For a shared host behind a TLS-terminating reverse proxy, mount the shared token file read-only, pass
`-cookie-secure`, and give rolling sample history a disk-backed volume instead of container tmpfs:

```yaml
services:
  cardiscope:
    image: ghcr.io/rknightion/cardiscope:latest
    command:
      - -listen=0.0.0.0:8080
      - -auth-token-file=/run/secrets/cardiscope-auth-token
      - -cookie-secure
      - -data-dir=/var/lib/cardiscope
    environment:
      GOMEMLIMIT: 1600MiB
    ports:
      - "127.0.0.1:8080:8080"
    volumes:
      - ./cardiscope-auth-token:/run/secrets/cardiscope-auth-token:ro
      - cardiscope-scratch:/var/lib/cardiscope
    mem_limit: 2g
    cpus: 4
    restart: unless-stopped

volumes:
  cardiscope-scratch:
```

## Shared staging mode

A non-loopback listener fails closed at startup until you configure one shared token through exactly
one of `-auth-token-file`, `CARDISCOPE_AUTH_TOKEN_FILE`, `CARDISCOPE_AUTH_TOKEN` or `-auth-token`. The
token must be at least 32 bytes. Prefer the file or environment forms, because the `-auth-token` value
is visible to other local users through `ps`.

```bash
cardiscope \
  -listen 0.0.0.0:8080 \
  -auth-token-file /run/secrets/cardiscope-auth-token \
  -cookie-secure
```

The one token carries every power: reset, rule edits, `enforce_forwarding` and scrape targets. How it
is accepted depends on the route:

- **Bearer** (`Authorization: Bearer <token>`) is accepted on every authenticated route, including
  `POST /api/v1/write`, the `/api/v1/` workbench and Prometheus routes, and `GET /metrics`.
- **Basic** (any username, the token as the password) is accepted on `POST /api/v1/write` only, for
  senders such as Grafana Alloy `basic_auth`.
- **Login cookie** (`cardiscope_sid`, issued by `POST /api/v1/auth/login` or the UI login page) is
  accepted for the UI and the `/api/v1/` workbench, never on `POST /api/v1/write` or `GET /metrics`.

When configured with `-auth-token-file` or `CARDISCOPE_AUTH_TOKEN_FILE`, the token file is polled
every 30 seconds and swapped atomically in place without a restart, so the captured data, scratch
history and in-memory rules survive rotation. Rotating the token revokes existing login cookies so
browsers sign in with the new token. If the replacement file is empty, unreadable, too short or
otherwise invalid, the current token stays active and `cardiscope` logs a warning naming
`-auth-token-file` without logging the token value.

Tokens set directly with `-auth-token` or `CARDISCOPE_AUTH_TOKEN` stay static for the lifetime of
the process and still need a restart to rotate. A restart discards the captured data and the
in-memory rules, so export your rules first.

### Behind a reverse proxy

Terminate TLS at a reverse proxy (such as Caddy, nginx or a Kubernetes ingress) and pass
`-cookie-secure` so the login cookie carries the `Secure` attribute.

### Loopback host guard

When authentication is off, requests with a `Host` header outside loopback (`127.0.0.1`, `::1`,
`localhost`) or `-allowed-hosts` are refused with `403`. Only `GET /healthz` and `GET /readyz` are
exempt.

## Health and self-observability

- `GET /healthz` is the liveness check. It is exempt from the `Host` guard and from authentication.
- `GET /readyz` is the readiness check. It returns `503` while draining during
  `-shutdown-drain-delay`.
- `GET /metrics` serves Prometheus 0.0.4 self-observability: `cardiscope_*` counters, histograms and
  gauges plus Go runtime metrics, including the per-metric overflow families
  (`cardiscope_catalogue_overflow_records_total{reason}`, `cardiscope_catalogue_overflow_metrics` and
  `cardiscope_catalogue_overflow_sketches`). It carries no incoming metric names or label values. It
  needs the Bearer token when authentication is enabled.

## Workspace lifecycle

`POST /api/v1/workspace/reset` clears the captured data and the scratch history and keeps the rules,
settings and interval scrape targets. It sets `enforce_forwarding` back to `false`. The **Reset
workspace** button in the UI does the same. Stopping the process is the only full teardown, and it
wipes the scratch history.
