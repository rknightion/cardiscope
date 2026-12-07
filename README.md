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

> **Personal project notice:** `cardiscope` is an independent open-source project maintained by
> `rknightion`. It is not affiliated with, endorsed by, or a product of Grafana Labs.

## Quick start

### Local loopback

Download a prebuilt archive from [GitHub Releases](https://github.com/rknightion/cardiscope/releases)
(Linux, macOS, and Windows binaries with `SHA256SUMS` and cosign signatures), or build from source
with Go 1.27+:

```bash
just build </dev/null
./bin/cardiscope
```

For development, `just run </dev/null` builds and starts the server on `127.0.0.1:8080`.

Open `http://127.0.0.1:8080/` in a browser, and verify health and readiness:

```bash
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
```

### Docker local preview

Run the distroless container image with the recommended `2 GiB` memory envelope for the default
`1,000,000`-series workspace:

```bash
docker run --rm -p 127.0.0.1:8080:8080 --memory=2g --cpus=4 -e GOMEMLIMIT=1600MiB \
  ghcr.io/rknightion/cardiscope:latest -listen 0.0.0.0:8080 -allow-unauthenticated
```

For a smaller host, lower `-max-series` and size the container at about
`2 GiB * max_series / 1,000,000` (`512 MiB` at least), with `GOMEMLIMIT` at `78%` of it. A
`250,000`-series workspace fits a `512 MiB` container:

```bash
docker run --rm -p 127.0.0.1:8080:8080 --memory=512m -e GOMEMLIMIT=400MiB \
  ghcr.io/rknightion/cardiscope:latest -listen 0.0.0.0:8080 -allow-unauthenticated -max-series=250000
```

When `GOMEMLIMIT` is set below `1600 MiB` per `1,000,000` series of `-max-series`, `cardiscope`
logs one startup `WARN` naming both values. It does not read the container's own memory limit.

`-allow-unauthenticated` is only for trusted local or private-network testing. See
[Shared staging mode](#shared-staging-mode) before exposing `cardiscope` to a shared
network.

Rolling scratch-disk sample history is enabled by default (`-history-retention=1h`, up to `24h`).
In containers, mount a disk-backed writable volume instead of a RAM-backed `tmpfs` (for example
`-v cardiscope-scratch:/var/lib/cardiscope` with `-data-dir /var/lib/cardiscope`). On Kubernetes,
set `-history-max-disk-bytes` explicitly below the pod's `ephemeral-storage` limit because the
startup `80%` free-space clamp inspects the node filesystem rather than the pod limit. Pass
`-history-retention=0s` for diskless `--read-only` containers.

## Sending metrics

### From Grafana Alloy

`cardiscope` accepts Prometheus Remote-Write 2.0 (`io.prometheus.write.v2.Request`) and 1.0
(`prometheus.WriteRequest`) at `POST /api/v1/write`. When authentication is enabled, send the shared
token as `bearer_token`, or as the `basic_auth` password with any username. Add a `prometheus.remote_write` block pointing
at your running instance:

```alloy
prometheus.remote_write "cardiscope" {
	endpoint {
		url              = "http://127.0.0.1:8080/api/v1/write"
		protobuf_message = "io.prometheus.write.v2.Request"
	}
}
```

Grafana Alloy `v1.22.0`+ requires `--stability.level=experimental` when sending Remote-Write 2.0
(`io.prometheus.write.v2.Request`). For Remote-Write 1.0 senders, set
`protobuf_message = "prometheus.WriteRequest"` (or omit `protobuf_message`).

Full example pipelines live in [`examples/`](./examples):

- [`examples/alloy-remote-write-v2.alloy`](./examples/alloy-remote-write-v2.alloy) for Remote-Write 2.0 with native histograms
- [`examples/alloy-remote-write-v1.alloy`](./examples/alloy-remote-write-v1.alloy) for Remote-Write 1.0
- [`examples/fleet-management-pipeline.alloy`](./examples/fleet-management-pipeline.alloy) for deploying exported `prometheus.relabel` rules in Fleet Management

### Without Alloy (paste exposition)

To preview metrics without running Alloy, open the UI, click **Paste exposition**, and paste raw
Prometheus text (`0.0.4`) or OpenMetrics (`1.0`) exposition output from any `/metrics` endpoint.

You can also push an exposition snapshot directly over HTTP:

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/v1/ingest/exposition \
  -H 'Content-Type: text/plain' \
  -H 'X-Cardiscope-CSRF: 1' \
  --data-binary @metrics.txt
```

Use `Content-Type: application/openmetrics-text` for OpenMetrics payloads.

### Active `/metrics` URL scraping (opt-in)

Active scraping is disabled by default (`-scrape-enabled=false`). Enable it with an explicit
allowlist (`-scrape-allow-hosts`) when you want to preview a `/metrics` exporter directly through
the **Scrape URL** modal or `/api/v1/scrape` endpoints without standing up Grafana
Alloy.

- **Local workstation (loopback exporter on port 9100):** pin the exact loopback address and port so
  cardiscope cannot scrape itself:

  ```bash
  ./bin/cardiscope -scrape-enabled -scrape-allow-private -scrape-allow-hosts 127.0.0.1:9100
  ```

- **Shared staging host (token auth required on non-loopback listeners):**

  ```bash
  ./bin/cardiscope \
    -listen 0.0.0.0:8080 \
    -auth-token-file /run/secrets/cardiscope-auth-token \
    -cookie-secure \
    -scrape-enabled \
    -scrape-allow-private \
    -scrape-allow-hosts '*.staging.example.com:9100,198.51.100.0/24'
  ```

Active scraping is restricted to authenticated callers (or loopback), never follows HTTP redirects, ignores
`HTTP_PROXY`/`HTTPS_PROXY`, validates every resolved IP once at dial time (closing DNS rebinding),
and unconditionally blocks cloud metadata, link-local, multicast, NAT64, Teredo, and 6to4 ranges.
Interval targets (`5s` to `3600s`, up to `64`) live only in memory and
use a disjoint `8 MiB` read pool (`ScrapePoolA`) so slow scrapes never starve `POST /api/v1/write`.

## Exporting rules

From the **Output** view or the `/api/v1/emit/*` endpoints (add `?download=true` for
file downloads), `cardiscope` emits five formats from the same workspace ruleset:

- **Alloy `prometheus.relabel`** (`GET /api/v1/emit/alloy`): copy-ready River blocks
  validated against `alloy fmt` and `alloy validate`, with optional Fleet Management pipeline
  headers.
- **OpenTelemetry Collector** (`GET /api/v1/emit/otel`): `filter` and `transform`
  processor YAML (`error_mode: ignore`) using modern OTTL `metric_conditions` and
  `metric_statements`, with per-rule expressibility diagnostics and optional `processor_name`.
- **Adaptive Metrics JSON** (`GET /api/v1/emit/adaptive-metrics`): Grafana Cloud
  Adaptive Metrics JSON rules with per-rule expressibility and aggregation selection.
- **Terraform HCL** (`GET /api/v1/emit/terraform`): `terraform fmt`-canonical
  `grafana-adaptive-metrics_rule` resources for the `grafana/grafana-adaptive-metrics` provider,
  with optional `segment` and `include_provider=true`.
- **Markdown summary** (`GET /api/v1/emit/summary`): change summary report combining
  projections, top metrics, active rules, Alloy config, and Adaptive Metrics JSON.

## Offline catalogue snapshots

A snapshot puts the workspace's captured series in a file you keep, so someone who cannot reach this
instance or the exporter can review rules later against the same cardinality. Download it with
**Download snapshot** in the Overview header, and load it into any `cardiscope` with **Import
snapshot**, or use the API:

```bash
curl -fsS -o cardiscope-snapshot.v1.ndjson.gz http://127.0.0.1:8080/api/v1/workspace/snapshot

curl -fsS -X POST 'http://127.0.0.1:8080/api/v1/workspace/import?rules=replace' \
  -H 'Content-Type: application/gzip' \
  -H 'X-Cardiscope-CSRF: 1' \
  --data-binary @cardiscope-snapshot.v1.ndjson.gz
```

With authentication enabled, send the shared token as for any other API call. `rules=replace`
installs the snapshot's rules and `rules=keep` keeps the workspace's; an optional `included_dpm`
overrides the snapshot's value.

**Import replaces the workspace's data.** It resets the workspace first, so the captured series and
sample history are gone even when the file is rejected part way through (a file that is not a
snapshot, is a newer format, or holds more series than `-max-series` is refused before the reset).
Import is refused while interval scrape targets exist. Afterwards the workspace is read-only until you
reset it: Remote-Write gets `409` and senders drop those batches, and paste, scrapes and forwarding
are refused. Rules, dry runs, predictions and every export work as on a live workspace. Samples per
minute are frozen at capture, there is no sample history for charts or Explore, and nothing is
written to disk.

Predictions on the import match the source's totals exactly. Per-metric results can differ when
rules rename or merge metrics, because which source metric keeps a merged series depends on visit
order.

**What the file holds**, raw and unredacted: every captured series' full label set, each metric's
type, help, unit and estimated samples per minute, the workspace's cap and overflow state, the rule
set, and the exporting `cardiscope` version and times. **What it never holds:** the auth token,
login cookies, this instance's address or host name, the forwarding URL or credentials, scrape
target URLs, other settings, sample values or timestamps, histogram buckets, exemplars, or sample
history. Host names that a sender put into label values (an `instance` label, say) are captured
data and are in the file. Anyone with the file can read everything in it, and `cardiscope` keeps
no copy. The file is gzip-compressed JSON lines (`gunzip -c` it to read it); the format, limits and
validation are in [`docs/design.md`](./docs/design.md) Section 15.

## Querying rolling history

When `-history-retention` is non-zero (default `1h`, up to `24h`), `cardiscope` exposes a
read-only Prometheus HTTP API v1 subset alongside paginated series inspection:

- **Prometheus HTTP API v1** (`/api/v1/prom/api/v1/*`): `query`, `query_range`,
  `series`, `labels`, `label/{name}/values`, `query_exemplars`, and `metadata`. Pass
  `rule_mode=after` (default `before`) to evaluate queries through the workspace's current relabel
  rules (`metadata` always serves live catalogue metadata).
- **Grafana Prometheus data source:** set the data source URL to
  `http://127.0.0.1:8080/api/v1/prom` locally, or
  `https://cardiscope.example.com/api/v1/prom` with a custom HTTP header
  `Authorization: Bearer <token>` when authentication is enabled.
- **Paginated series inspection** (`POST /api/v1/history/series`): returns
  canonically sorted series with latest float, native histogram, and exemplar payloads plus
  per-series rule outcomes (`X-Cardiscope-CSRF: 1` or `Authorization: Bearer` required).

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/v1/prom/api/v1/query \
  --data-urlencode 'query=up'

curl -fsS -X POST http://127.0.0.1:8080/api/v1/history/series \
  -H 'Content-Type: application/json' \
  -H 'X-Cardiscope-CSRF: 1' \
  -d '{"rule_mode":"before","limit":20}'
```

## Shared staging mode

By default `cardiscope` binds to `127.0.0.1:8080` in loopback mode with no authentication.
Each `cardiscope` process holds one workspace that shows whatever data is sent to it; run a second
instance when two groups must not see each other's data. Non-loopback listeners fail closed at
startup until you configure one shared token through exactly one of `-auth-token-file`,
`CARDISCOPE_AUTH_TOKEN_FILE`, `CARDISCOPE_AUTH_TOKEN`, or `-auth-token` (minimum 32 bytes; the
`-auth-token` value is visible to other local users through `ps`, so prefer the file or
environment forms):

```bash
cardiscope \
  -listen 0.0.0.0:8443 \
  -auth-token-file /run/secrets/cardiscope-auth-token \
  -tls-cert /etc/cardiscope/tls/tls.crt \
  -tls-key /etc/cardiscope/tls/tls.key
```

Native TLS enforces TLS 1.2 minimum with ECDHE AEAD cipher suites (plus TLS 1.3), negotiates
HTTP/2 via ALPN, and sets the `Secure` attribute on `cardiscope_sid` login cookies automatically
without needing `-cookie-secure`. Rotated certificate and private-key PEM files are polled every
`60s` and swapped in place for new handshakes without restarting `cardiscope` (preserving
the ephemeral in-memory workspace and scratch history; if a reload fails or presents an expired leaf
certificate, the active certificate remains served). Point Grafana Alloy at the HTTPS endpoint
(for example `url = "https://cardiscope.example.com:8443/api/v1/write"`).

If you prefer to terminate TLS at an external reverse proxy (for example
`https://cardiscope.example.com`), omit `-tls-cert` and `-tls-key` and pass `-cookie-secure` so the
`cardiscope_sid` login cookie still carries the `Secure` attribute.

When authentication is enabled, the one shared token carries every power, including reset, rule
edits, `enforce_forwarding`, and scrape targets:

- **Bearer** (`Authorization: Bearer <token>`): accepted on every authenticated route, including
  `POST /api/v1/write`, the `/api/v1/` workbench and `/prom/` routes, and `GET /metrics`.
- **Basic** (any username, the token as the password): accepted on `POST /api/v1/write` only, for
  senders such as Grafana Alloy `basic_auth`.
- **Login cookie** (`cardiscope_sid`, issued by `POST /api/v1/auth/login` or the UI login page):
  accepted for the UI and the `/api/v1/` workbench, never on `POST /api/v1/write` or `GET /metrics`.

`POST /api/v1/workspace/reset` clears the captured data and scratch history and keeps the rules,
settings, and interval scrape targets. It sets `enforce_forwarding` back to `false`.
Rotating the token needs a restart, which also discards the captured data and the in-memory rules,
so export your rules first.

### Self-observability

- `GET /healthz`: liveness check (exempt from `Host` guard and auth). When native TLS is enabled,
  health and readiness probes share the single HTTPS listener on `-listen`.
- `GET /readyz`: readiness check; returns `503` while draining during `-shutdown-drain-delay`.
- `GET /metrics`: Prometheus `0.0.4` self-observability (`cardiscope_*` counters, histograms, and
  gauges plus Go runtime metrics, including `cardiscope_tls_cert_expiry_timestamp_seconds` when
  native TLS is active and `cardiscope_tls_cert_reloads_total`, and the per-metric overflow
  families `cardiscope_catalogue_overflow_records_total{reason}`,
  `cardiscope_catalogue_overflow_metrics` and `cardiscope_catalogue_overflow_sketches`, with no incoming metric names,
  label values, or certificate SANs). Requires the Bearer token when authentication is
  enabled.

## Configuration

CLI flags take precedence over `CARDISCOPE_*` environment variables, which override built-in
defaults. Run `cardiscope -help` or inspect [`internal/config/config.go`](./internal/config/config.go)
for the full parser and validation rules.

| CLI flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `-listen` | `CARDISCOPE_LISTEN` | `127.0.0.1:8080` | HTTP listen address (`host:port`) |
| `-auth-token-file` | `CARDISCOPE_AUTH_TOKEN_FILE` | empty | Path to the shared token file (`>= 32` bytes; set at most one of the four token sources) |
| `-auth-token` | `CARDISCOPE_AUTH_TOKEN` | empty | Shared token string (`>= 32` bytes; the flag is visible in `ps`, prefer the file or environment form) |
| `-cookie-secure` | `CARDISCOPE_COOKIE_SECURE` | `false` | Set `Secure` attribute on login cookies (enabled automatically when `-tls-cert` and `-tls-key` are set) |
| `-tls-cert` | `CARDISCOPE_TLS_CERT` | empty | Path to PEM-encoded TLS server certificate or leaf-first chain (must be paired with `-tls-key`; polled every `60s` for rotation) |
| `-tls-key` | `CARDISCOPE_TLS_KEY` | empty | Path to unencrypted PEM-encoded TLS private key matching `-tls-cert` (must be paired with `-tls-cert`) |
| `-allow-unauthenticated` | `CARDISCOPE_ALLOW_UNAUTHENTICATED` | `false` | Allow unauthenticated non-loopback bind (conflicts with every token source) |
| `-allowed-hosts` | `CARDISCOPE_ALLOWED_HOSTS` | empty | Comma-separated extra allowed `Host` values (or `*`) when auth is disabled |
| `-max-series` | `CARDISCOPE_MAX_SERIES` | `1000000` | Maximum active series in the workspace (`100` to `1000000`) |
| `-max-series-per-metric-percent` | `CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT` | `50` | Maximum share of `-max-series` any one metric may hold, in percent (`1` to `100`; `100` turns the per-metric cap off) |
| `-active-window` | `CARDISCOPE_ACTIVE_WINDOW` | `20m` | Rolling active series window (`1m` to `2h`) |
| `-data-dir` | `CARDISCOPE_DATA_DIR` | empty | Ephemeral scratch directory for rolling sample history (empty uses a per-run directory under the OS temp dir) |
| `-history-retention` | `CARDISCOPE_HISTORY_RETENTION` | `1h` | Rolling sample history retention: `0s` (disabled, zero disk I/O) or `5m` to `24h` |
| `-history-max-disk-bytes` | `CARDISCOPE_HISTORY_MAX_DISK_BYTES` | `10737418240` (`10 GiB`) | Global scratch disk budget in bytes (`64 MiB` to `100 GiB`), auto-clamped to `80%` free space (and `min(64 MiB, 50% free)` on Linux `tmpfs` when unset) |
| `-shutdown-drain-delay` | `CARDISCOPE_SHUTDOWN_DRAIN_DELAY` | `0s` | Duration to return `503` during graceful shutdown (`0s` to `60s`) |
| `-scrape-enabled` | `CARDISCOPE_SCRAPE_ENABLED` | `false` | Enable SSRF-hardened active `/metrics` URL scraping (requires `-scrape-allow-hosts`) |
| `-scrape-allow-hosts` | `CARDISCOPE_SCRAPE_ALLOW_HOSTS` | empty | Comma-separated target allowlist (`host[:port]`, `*.suffix[:port]`, `ip[:port]`, CIDR; `1` to `256` entries when enabled) |
| `-scrape-allow-private` | `CARDISCOPE_SCRAPE_ALLOW_PRIVATE` | `false` | Allow RFC 1918 / ULA private IPs (and loopback only when an explicit literal loopback rule is in `-scrape-allow-hosts`) |
| `-log-level` | `CARDISCOPE_LOG_LEVEL` | `info` | Log level: `debug`, `info`, `warn`, or `error` |
| `-forward-url` | `CARDISCOPE_FORWARD_URL` | empty | Startup-only downstream Remote-Write URL (empty disables forwarding; non-loopback `http://` fails closed without `-forward-allow-insecure-http`) |
| `-forward-protocol` | `CARDISCOPE_FORWARD_PROTOCOL` | `auto` | Downstream wire protocol: `auto` (preserves PRW 2.0 / 1.0) or `prw1` (downgrades to PRW 1.0) |
| `-forward-ca-file` | `CARDISCOPE_FORWARD_CA_FILE` | empty | Optional PEM CA certificate bundle (`<= 1 MiB`) appended to system roots for downstream TLS 1.2+ |
| `-forward-allow-insecure-http` | `CARDISCOPE_FORWARD_ALLOW_INSECURE_HTTP` | `false` | Explicit opt-in for non-loopback plaintext `http://` downstream forwarding |
| `-forward-bearer-token-file` | `CARDISCOPE_FORWARD_BEARER_TOKEN_FILE` | empty | Path to file containing downstream Bearer token (conflicts with `CARDISCOPE_FORWARD_BEARER_TOKEN` and Basic Auth) |
| none | `CARDISCOPE_FORWARD_BEARER_TOKEN` | empty | Downstream Bearer token string (conflicts with `-forward-bearer-token-file` and Basic Auth) |
| `-forward-basic-auth-user` | `CARDISCOPE_FORWARD_BASIC_AUTH_USER` | empty | Downstream HTTP Basic Auth username (requires password file or env var; conflicts with Bearer Auth) |
| `-forward-basic-auth-password-file` | `CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD_FILE` | empty | Path to file containing downstream HTTP Basic Auth password |
| none | `CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD` | empty | Downstream HTTP Basic Auth password string |
| `-version` | none | `false` | Print version information and exit |

### In-flight rule enforcement and forwarding

When `-forward-url` is configured at startup, the workspace starts in preview-only mode
(`enforce_forwarding: false`) so exploratory traffic never leaks unfiltered metrics downstream. Any
authenticated caller (or local loopback user) can opt in to live inline rule enforcement via
`PATCH /api/v1/workspace` (`{"enforce_forwarding": true}`) or the sidebar toggle; a workspace reset
turns it off again. Surviving
series are forwarded synchronously to the downstream target before acknowledging the upstream write,
while `cardiscope` continues displaying pre-rule metrics in the workbench. Pasted and actively
scraped exposition snapshots remain preview-only and are never forwarded.

## Security, data handling, and limits

- **Ephemeral scratch-only storage:** active cardinality state lives only in memory and is
  discarded by a workspace reset or a restart. Rolling sample history (`-history-retention`, default `1h`, up to `24h`, or
  `0s` to disable scratch disk) uses local scratch files only - wiped on startup, graceful
  shutdown, workspace reset so history never survives a restart. Nothing is
  persisted across restarts unless you explicitly export rules, summaries, or a snapshot.
- **Raw visibility vs content-free telemetry:** `cardiscope` displays incoming metric names,
  labels, and values as-is in the workbench and exports so you can author exact rules. Its own
  structured logs, HTTP error responses, and `/metrics` endpoint remain free of raw label values
  and credentials.
- **Loopback `Host` header guard:** when authentication is disabled, requests carrying a `Host`
  header outside loopback (`127.0.0.1`, `::1`, `localhost`) or `-allowed-hosts` are rejected with
  `403` (except `GET /healthz` and `GET /readyz`).
- **Bounded memory:** at the default `1,000,000`-series cap `cardiscope` targets a `2 GiB` container
  with `GOMEMLIMIT=1600MiB` (`512 MiB` with `GOMEMLIMIT=400MiB` at `-max-series=250000`; see
  [`Dockerfile`](./Dockerfile)), using fixed per-request, Snappy-decompressed, symbol, and pool caps
  defined in [`internal/config/config.go`](./internal/config/config.go).
- **Per-metric series cap:** by default no one metric holds more than half of `-max-series`
  (`-max-series-per-metric-percent=50`), so a single flooding metric cannot stop the others being
  catalogued. Refused series are counted and estimated per metric; the workbench names the
  overflowing metrics and the flag to raise. Set `100` to let one metric fill the workspace.

See [`SECURITY.md`](./SECURITY.md) for vulnerability reporting and security boundaries, and
[`docs/design.md`](./docs/design.md) for the architecture, pipeline contracts, and internal limits.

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
just fuzz </dev/null             # run the three ingest fuzz targets (15s each)
```

To fail closed when emitter validator CLIs are missing locally, run:

```bash
CARDISCOPE_REQUIRE_OTELCOL=1 CARDISCOPE_REQUIRE_TERRAFORM=1 CGO_ENABLED=1 go test -race ./internal/emit/... </dev/null
```

## Licence

Licensed under the Apache License, Version 2.0 (`Apache-2.0`). See [`LICENSE`](./LICENSE).
