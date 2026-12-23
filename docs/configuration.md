---
title: Configuration
description: Every cardiscope command-line flag and CARDISCOPE environment variable with defaults, ranges, and memory sizing.
kind: reference
reader: operator
---

# Configuration

`cardiscope` is configured with command-line flags or `CARDISCOPE_*` environment variables. A flag
beats the matching environment variable, and an environment variable beats the built-in default.
Run `cardiscope -help` for the flag list of the build you have. The parser and its validation rules
live in [`internal/config/config.go`](https://github.com/rknightion/cardiscope/blob/main/internal/config/config.go),
which is the authority if this page and the binary ever disagree.

A process holds one workspace. There are no sessions, tenants or per-session settings. Two groups that
must not see each other's data run two instances.

## Listener and authentication

| CLI flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `-listen` | `CARDISCOPE_LISTEN` | `127.0.0.1:8080` | HTTP listen address (`host:port`) |
| `-auth-token-file` | `CARDISCOPE_AUTH_TOKEN_FILE` | empty | Path to the shared token file (at least 32 bytes). Polled every 30 seconds for rotation without a restart. Set at most one of the four token sources |
| `-auth-token` | `CARDISCOPE_AUTH_TOKEN` | empty | Static shared token string (at least 32 bytes; stays fixed until restart). The flag is visible in `ps`, so prefer the file or environment form |
| `-cookie-secure` | `CARDISCOPE_COOKIE_SECURE` | `false` | Set the `Secure` attribute on login cookies (use behind a TLS-terminating reverse proxy) |
| `-allow-unauthenticated` | `CARDISCOPE_ALLOW_UNAUTHENTICATED` | `false` | Allow an unauthenticated non-loopback bind. Conflicts with every token source |
| `-allowed-hosts` | `CARDISCOPE_ALLOWED_HOSTS` | empty | Comma-separated extra allowed `Host` values (or `*`) when authentication is off |
| `-shutdown-drain-delay` | `CARDISCOPE_SHUTDOWN_DRAIN_DELAY` | `0s` | How long `/readyz` returns `503` before shutdown (`0s` to `60s`) |
| `-log-level` | `CARDISCOPE_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `-version` | none | `false` | Print version information and exit |

A non-loopback listener refuses to start until you set one token source or opt in with
`-allow-unauthenticated`. See [Run it for a team](deployment.md#run-it-for-a-team) for the
shared-host recipe and [Why each setting matters](deployment.md#why-each-setting-matters) for how
tokens, `-cookie-secure`, and `-allowed-hosts` work together.

## Capacity and history

| CLI flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `-max-series` | `CARDISCOPE_MAX_SERIES` | `1000000` | Maximum active series in the workspace (`100` to `1000000`) |
| `-max-series-per-metric-percent` | `CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT` | `50` | Largest share of `-max-series` one metric may hold, in percent (`1` to `100`). `100` turns the per-metric cap off |
| `-active-window` | `CARDISCOPE_ACTIVE_WINDOW` | `20m` | Rolling window that decides which series count as active (`1m` to `2h`) |
| `-data-dir` | `CARDISCOPE_DATA_DIR` | empty | Scratch directory for rolling sample history. Empty uses a per-run directory under the OS temp directory |
| `-history-retention` | `CARDISCOPE_HISTORY_RETENTION` | `1h` | Rolling sample history: `0s` (off, no disk use) or `5m` to `24h` |
| `-history-max-disk-bytes` | `CARDISCOPE_HISTORY_MAX_DISK_BYTES` | `10737418240` (10 GiB) | Scratch disk budget (`64 MiB` to `100 GiB`). Clamped to 80% of free space, and on Linux `tmpfs` to the smaller of 64 MiB and half of free space when you leave it unset |
| `-snapshot-max-bytes` | `CARDISCOPE_SNAPSHOT_MAX_BYTES` | `2147483648` (2 GiB) | Maximum decompressed snapshot size in bytes for both export and import (`1 MiB` to `16 GiB`). The compressed import body cap stays fixed at 256 MiB |

### Sizing memory

The default workspace holds up to one million series. Give the container about 2 GiB and set
`GOMEMLIMIT` to 78% of it (`1600MiB`). For a smaller host, lower `-max-series` and scale both
figures down: about `2 GiB * max_series / 1,000,000`, never below 512 MiB. A `250000`-series workspace
fits a 512 MiB container with `GOMEMLIMIT=400MiB`.

When `GOMEMLIMIT` is set below `1600 MiB` per million series of `-max-series`, `cardiscope` logs one
startup `WARN` that names both values. It does not read the container's own memory limit.

### The per-metric cap

By default no single metric may hold more than half of `-max-series`. A metric that floods the
workspace is capped, its refused series are counted and estimated, and the workbench shows a warning
banner that names the overflowing metrics and the flag to raise. This keeps one runaway metric from
stopping the others being catalogued. Set `-max-series-per-metric-percent=100` to let one metric fill
the workspace.

### Sample history on disk

History lives on local scratch disk only. It is wiped on startup, on clean shutdown and on workspace
reset, so it never survives a restart. In containers, mount a disk-backed writable volume instead of a
RAM-backed `tmpfs` (for example `-v cardiscope-scratch:/var/lib/cardiscope` with
`-data-dir /var/lib/cardiscope`). On Kubernetes, set `-history-max-disk-bytes` below the pod's
`ephemeral-storage` limit, because the 80% free-space clamp reads the node's filesystem and not the
pod limit. Use `-history-retention=0s` for a diskless `--read-only` container.

## Active scraping

Scraping a `/metrics` URL is off by default. See [Sending metrics](sending-metrics.md#active-metrics-url-scraping-opt-in)
for how it behaves.

| CLI flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `-scrape-enabled` | `CARDISCOPE_SCRAPE_ENABLED` | `false` | Turn on SSRF-hardened active scraping. Needs `-scrape-allow-hosts` |
| `-scrape-allow-hosts` | `CARDISCOPE_SCRAPE_ALLOW_HOSTS` | empty | Comma-separated allowlist: `host[:port]`, `*.suffix[:port]`, `ip[:port]` or a CIDR. One to 256 entries when scraping is enabled |
| `-scrape-allow-private` | `CARDISCOPE_SCRAPE_ALLOW_PRIVATE` | `false` | Allow RFC 1918 and ULA private addresses. Loopback is allowed only when an explicit literal loopback rule is in `-scrape-allow-hosts` |

## Forwarding

Forwarding is set at startup and has no API or UI target controls. See
[Rules and exports](rules-and-exports.md#enforcing-rules-and-forwarding) for how enforcement works.

| CLI flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `-forward-url` | `CARDISCOPE_FORWARD_URL` | empty | Downstream Remote-Write URL. Empty turns forwarding off. A non-loopback `http://` URL is refused without `-forward-allow-insecure-http` |
| `-forward-protocol` | `CARDISCOPE_FORWARD_PROTOCOL` | `auto` | `auto` keeps Remote-Write 2.0 or 1.0 as received. `prw1` downgrades to 1.0 |
| `-forward-ca-file` | `CARDISCOPE_FORWARD_CA_FILE` | empty | PEM CA bundle (up to 1 MiB) added to the system roots for downstream TLS 1.2 or newer |
| `-forward-allow-insecure-http` | `CARDISCOPE_FORWARD_ALLOW_INSECURE_HTTP` | `false` | Opt in to plaintext `http://` to a non-loopback target |
| `-forward-bearer-token-file` | `CARDISCOPE_FORWARD_BEARER_TOKEN_FILE` | empty | File that holds the downstream Bearer token. Conflicts with the Bearer environment variable and with Basic auth |
| none | `CARDISCOPE_FORWARD_BEARER_TOKEN` | empty | Downstream Bearer token string |
| `-forward-basic-auth-user` | `CARDISCOPE_FORWARD_BASIC_AUTH_USER` | empty | Downstream Basic auth user. Needs a password file or variable. Conflicts with Bearer |
| `-forward-basic-auth-password-file` | `CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD_FILE` | empty | File that holds the downstream Basic auth password |
| none | `CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD` | empty | Downstream Basic auth password string |

## Removed settings

`cardiscope` refuses to start when any removed environment variable below is set, and reports what
to use instead, so a stale environment cannot leave you running with a weaker posture by accident.
The matching removed CLI flags fail through the flag parser as unknown flags.

| Removed setting | Use instead |
| --- | --- |
| `CARDISCOPE_ADMIN_TOKEN`, `CARDISCOPE_ADMIN_TOKEN_FILE` | `CARDISCOPE_AUTH_TOKEN`, `CARDISCOPE_AUTH_TOKEN_FILE` |
| `CARDISCOPE_MAX_SERIES_GLOBAL`, `CARDISCOPE_MAX_SERIES_PER_SESSION` | `CARDISCOPE_MAX_SERIES` |
| `CARDISCOPE_MAX_SESSIONS`, `CARDISCOPE_DEFAULT_SESSION_TTL` | nothing; there are no sessions |
| `-tls-cert`, `-tls-key`, `CARDISCOPE_TLS_CERT`, `CARDISCOPE_TLS_KEY` | terminate TLS at a reverse proxy and pass `-cookie-secure` |
