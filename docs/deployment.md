---
title: Deployment
description: Run cardiscope for a team behind a TLS-terminating reverse proxy with one shared token, understand why each security setting exists, and watch health and metrics.
kind: guide
reader: operator
---

# Deployment

By default `cardiscope` binds to `127.0.0.1:8080` with no authentication. That is right for a
workstation. Follow the recipe below when other people or remote collectors need to reach it.

## Run it for a team

This recipe runs `cardiscope` in Docker behind Caddy for TLS, with one shared token and a
disk-backed scratch volume for sample history.

1. **Create a shared token file** (at least 32 bytes) without printing it. Keeping it in a `0700`
   directory hides it from other local users while letting the container's `nonroot` user (`65532`)
   read the mounted file:

   ```bash
   mkdir -m 0700 secrets
   head -c 48 /dev/urandom | base64 | tr -d '=+/\n' > secrets/cardiscope-auth-token
   chmod 0444 secrets/cardiscope-auth-token
   ```

2. **Configure a reverse proxy for TLS.** Save a `Caddyfile` with your hostname (nginx and a
   Kubernetes ingress work the same way: terminate HTTPS and proxy plain HTTP to port `8080`):

   ```caddyfile
   cardiscope.example.com {
   	reverse_proxy cardiscope:8080
   }
   ```

3. **Start `cardiscope` and Caddy** with `compose.yaml`, mounting the token file, `-cookie-secure`,
   and a disk-backed volume for rolling history:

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
       volumes:
         - ./secrets/cardiscope-auth-token:/run/secrets/cardiscope-auth-token:ro
         - cardiscope-scratch:/var/lib/cardiscope
       mem_limit: 2g
       cpus: 4
       restart: unless-stopped

     caddy:
       image: caddy:2-alpine
       ports:
         - "80:80"
         - "443:443"
       volumes:
         - ./Caddyfile:/etc/caddy/Caddyfile:ro
         - caddy-data:/data
       depends_on:
         - cardiscope
       restart: unless-stopped

   volumes:
     cardiscope-scratch:
     caddy-data:
   ```

   ```bash
   docker compose up -d
   ```

4. **Point Grafana Alloy at the HTTPS address** with the same token:

   ```alloy
   prometheus.remote_write "cardiscope" {
   	endpoint {
   		url              = "https://cardiscope.example.com/api/v1/write"
   		protobuf_message = "io.prometheus.write.v2.Request"
   		bearer_token     = sys.env("CARDISCOPE_AUTH_TOKEN")
   	}
   }
   ```

5. **Check it works.** `/healthz` returns `200`, an unauthenticated summary returns `401`, and an
   authenticated summary returns `200`:

   ```bash
   curl -fsS https://cardiscope.example.com/healthz
   curl -s -o /dev/null -w '%{http_code}\n' https://cardiscope.example.com/api/v1/summary # 401
   curl -s -o /dev/null -w '%{http_code}\n' \
     -H "Authorization: Bearer $(cat secrets/cardiscope-auth-token)" \
     https://cardiscope.example.com/api/v1/summary # 200
   ```

Share the token securely with the people who need the browser UI. They sign in once at
`https://cardiscope.example.com/`.

## Why each setting matters

- **Why a non-loopback bind needs a token.** Anyone who can reach `cardiscope` sees raw metric
  names and label values, and can edit rules, reset the workspace, turn on forwarding, or add
  scrape targets. Refusing to start on `0.0.0.0` without a token stops an accidental public
  deployment from exposing that. One token carries every power; run two instances if two groups
  must not see each other's data.
- **Why `-cookie-secure` matters behind a proxy.** `cardiscope` only sees plain HTTP from Caddy,
  nginx, or an ingress, and it never trusts `X-Forwarded-Proto`. Setting `-cookie-secure` tells
  browsers to send the `cardiscope_sid` login cookie only over HTTPS, so it cannot leak if someone
  follows an `http://` link.
- **What the `Host` guard protects against.** When authentication is off (local mode), `cardiscope`
  rejects any request whose `Host` header is outside `127.0.0.1`, `::1`, `localhost`, or
  `-allowed-hosts` (`403`). Only `/healthz` and `/readyz` are exempt. That stops a malicious
  website using DNS rebinding to talk to a local instance from your browser.
- **What the `X-Cardiscope-CSRF: 1` header protects against.** Browsers attach the login cookie to
  requests from other tabs on the same site. Requiring `X-Cardiscope-CSRF: 1` (or a Bearer token)
  on every mutating `/api/v1/` route stops another tab from changing rules or resetting the
  workspace on your behalf.
- **Rotating the token without losing data.** When you use `-auth-token-file` (or
  `CARDISCOPE_AUTH_TOKEN_FILE`), `cardiscope` re-reads the file every 30 seconds and swaps the
  token in place. Captured series, history, and rules stay intact, and existing browser sessions
  sign in again with the new token. A bad replacement file keeps the active token and logs a
  warning without printing token bytes. Direct tokens (`-auth-token`, `CARDISCOPE_AUTH_TOKEN`)
  stay fixed until restart.

## Who sends which credential where

Configure one shared token (at least 32 bytes) through exactly one of `-auth-token-file`,
`CARDISCOPE_AUTH_TOKEN_FILE`, `CARDISCOPE_AUTH_TOKEN`, or `-auth-token`.

| Caller | Credential | Accepted on |
| --- | --- | --- |
| Collectors, scripts, Prometheus scrapes | `Authorization: Bearer <token>` | Every authenticated route (`POST /api/v1/write`, `/api/v1/*`, `GET /metrics`) |
| Senders using Basic auth (such as Alloy `basic_auth`) | HTTP Basic (any username, token as password) | `POST /api/v1/write` only |
| Browser UI | `cardiscope_sid` cookie (from the login page or `POST /api/v1/auth/login`) | UI and `/api/v1/*` workbench (never `POST /api/v1/write` or `GET /metrics`) |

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

`CARDISCOPE_ALLOW_UNAUTHENTICATED=true` (`-allow-unauthenticated`) is only for trusted local
testing. For anything shared, follow [Run it for a team](#run-it-for-a-team).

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
