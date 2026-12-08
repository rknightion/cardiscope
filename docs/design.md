# cardiscope - Architectural Design

- **Status:** Proposed
- **Author:** Rob Knight (`rknightion`)
- **Date:** 2026-12-04 (amended for [#15](https://github.com/rknightion/cardiscope/issues/15): metric sample history, charts, and querying; [#49](https://github.com/rknightion/cardiscope/issues/49) / [#17](https://github.com/rknightion/cardiscope/issues/17): approved `M12` frontend redesign, metrics outcome filter API, and self-hosted fonts; [#117](https://github.com/rknightion/cardiscope/issues/117): single workspace replacing multi-session tenancy, 2026-12-07; [#19](https://github.com/rknightion/cardiscope/issues/19): per-metric overflow sampling for the single workspace, 2026-12-07; and [#18](https://github.com/rknightion/cardiscope/issues/18): offline catalogue snapshots for the single workspace, 2026-12-07)
- **Licence:** Apache-2.0
- **Target Milestone:** v1.0.0 (ephemeral preview receiver, cardinality workbench, scratch-disk metric history, PromQL querying, and rule emitter)

---

## Overview

### Problem Statement

Platform teams and service owners onboarding a new Prometheus exporter face a visibility gap before metrics reach a paid backend such as Grafana Cloud. Sending an unvetted exporter directly to production risks unexpected active-series and data points per minute (DPM) billing spikes: monthly usage billed on the 95th percentile leaves 36 hours of spike headroom in a 30-day month. Conversely, authoring `prometheus.relabel` or Grafana Cloud Adaptive Metrics drop rules blind - without observing real label distributions - frequently causes regex mismatches, misses high-cardinality labels, or drops labels in ways that collapse distinct series into duplicate-timestamp collisions.

Catalogue totals alone also leave a blind spot during onboarding reviews ([#15](https://github.com/rknightion/cardiscope/issues/15)). Without retained sample history, charts, and ad-hoc querying over a recent window (typically 1 hour, and up to 24 hours for diurnal spikes), engineers cannot inspect live series trends, check native histogram quantiles or exemplars, or verify how candidate drop and relabel rules affect real PromQL queries before routing an exporter to a paid backend.

### Proposed Solution

`cardiscope` is a single static Go binary with an embedded web UI that acts as a Prometheus Remote-Write (PRW 2.0 and 1.0) receiver, metric preview and drop-rule workbench, and bounded scratch-disk metric history store. A user points Grafana Alloy - or any Prometheus Remote-Write sender - at `cardiscope` with live exporter traffic before routing that exporter to a paid backend. `cardiscope` catalogues incoming active series, per-label cardinality, DPM, and ingestion anomalies in bounded process memory. It also retains rolling sample history (float samples, native histograms, and the latest exemplar per series) in ephemeral local scratch storage with default `1h` retention (configurable up to `24h`), supporting PromQL querying, before-and-after rule overlays, and charting. Users assemble and preview keep, drop, and relabel rules, inspect projected before-and-after active series and cost-shape impact, and export formatted Grafana Alloy `prometheus.relabel` blocks (verified in tests and CI via `alloy fmt` and `alloy validate`), Grafana Cloud Adaptive Metrics (AM) JSON rules, and Markdown change summaries.

In v1, `cardiscope` is read-only and non-forwarding by default; the opt-in forwarding ([Section 12](#12-in-flight-rule-enforcement-modeenforce-and-remote-write-forwarding-internalforward-internalrules-14), `-forward-url`) and active scraper ([Section 13](#13-ssrf-hardened-active-metrics-url-scraper-16-internalscrape), `-scrape-enabled`) were built after the non-goals below were set, are on `main`, and ship in `v1.0.0` switched off. Active catalogue state lives in ephemeral process memory. Rolling metric sample history is stored in an ephemeral local scratch directory that is wiped on startup, graceful shutdown, and workspace reset (history never survives a restart, and `-history-retention=0s` disables disk I/O). Incoming metric names, labels, values, native histograms, and exemplars are shown as-is across the web UI, JSON API, and exports so operators can inspect live data accurately. Safe deployment defaults still apply: `cardiscope` refuses non-loopback listeners without authentication unless explicitly overridden, enforces loopback `Host` header validation whenever authentication is disabled, accepts one optional shared token for ingest, UI, and API ([Single Workspace](#single-workspace-117)), and keeps its own logs, `/metrics`, and error responses free of raw label values, sample values, and query strings.

A fixed architectural constraint governs v1: a later release (v2) will evaluate the same rule set in flight to filter incoming batches and forward surviving series to a downstream Prometheus Remote-Write backend. To avoid redesigning core packages when v2 lands, v1 shares a single Rule Intermediate Representation (Rule IR) across the preview predictor, history rule overlay, and every emitter. All ingestion flows through a five-stage pipeline (`Receiver -> Decoder -> RuleEvaluator -> Forwarder -> WorkspaceRecorder`) whose evaluator runs in pass-through `ModePredictOnly`, whose forwarder is a no-op stub in v1, and whose Stage 5 `WorkspaceRecorder` feeds `Catalogue` and `history.Store` as decoupled siblings.

### Settled Scope Decisions

1. **Metric sample history promoted to v1.0.0 (`OQ1`/`OQ2` settled in [#15](https://github.com/rknightion/cardiscope/issues/15), 2026-12-04):** Earlier design questions on whether history should use an in-memory ring buffer (`OQ1`) and whether it should ship post-v1 (`OQ2`) were superseded by the 2026-12-04 owner decisions in [#15](https://github.com/rknightion/cardiscope/issues/15) (metric sample history, charts, and querying), promoting configurable scratch-disk metric history (`1h` default, up to `24h`), native histogram history, latest exemplar per series, charting, and querying into v1.0.0 before tagging release PR [#28](https://github.com/rknightion/cardiscope/pull/28). In-flight rule enforcement and downstream Remote-Write forwarding remain in the post-v1 backlog as [#14](https://github.com/rknightion/cardiscope/issues/14) (in-flight rule enforcement and Remote-Write forwarding).
2. **Kubernetes packaging deferred ([#22](https://github.com/rknightion/cardiscope/issues/22), [#13](https://github.com/rknightion/cardiscope/issues/13) Kubernetes/Helm priority question):** Per the 2026-12-06 owner decision, [#22](https://github.com/rknightion/cardiscope/issues/22) is narrowed to native TLS listener support (`-tls-cert`, `-tls-key`; [Section 11](#11-native-tls-listener-support-22-cmdcardiscope-internalconfig)). Kubernetes deployment manifests and Helm chart packaging remain deferred until real container deployments identify concrete requirements.
3. **Raw received data visibility (no runtime redaction):** `cardiscope` displays received metric names, labels, values, native histograms, and exemplars as-is across the UI, API, and explicit exports (settled in [#15](https://github.com/rknightion/cardiscope/issues/15), superseding an earlier runtime redaction draft). Redacting label values at runtime prevents operators from identifying which concrete label values drive cardinality spikes or testing exact drop regexes against live exporter traffic; instead, `cardiscope` enforces confidentiality through the optional shared token, loopback `Host` validation, ephemeral memory and scratch-disk storage wiped on shutdown, and content-free self-logs and `/metrics`.
4. **Embedded `prometheus/promql` query engine (`OQ3`, Option A settled 2026-12-04):** Embed `github.com/prometheus/prometheus/promql` (with `promql/parser`, `tsdb/chunkenc`, and `model/histogram` at `v0.316.0`, without `tsdb.DB`) behind a thin `storage.Queryable` adapter over `cardiscope`'s segmented scratch store ([Section 6](#6-metric-sample-history-scratch-storage-and-query-engine-internalhistory-internalquery)). Projected static `CGO_ENABLED=0` binary size is `~13.6-14.0 MiB` (well below the `25 MiB` cap; exact baseline, prototype delta, module count, and `govulncheck` figures are in [Research and Prototype Measurements](#research-and-prototype-measurements-measured-vs-estimated)). Delivers upstream PromQL (including binary ratios such as `rate(err[5m]) / rate(req[5m])`, native histogram `histogram_quantile`, schema reduction, resets, and staleness) without writing or maintaining an estimated 5,000-8,000 LoC of custom PromQL and native-histogram math before `v1.0.0` release (PR [#28](https://github.com/rknightion/cardiscope/pull/28)).
5. **Default global scratch disk cap `10 GiB` (`OQ4`, settled 2026-12-04):** Default `-history-max-disk-bytes` to `10 GiB` (`10,737,418,240` bytes; valid range `64 MiB..100 GiB`), automatically clamped at startup to `80%` of filesystem free space on all platforms and to `min(64 MiB, 50% of free space)` when Linux `tmpfs` is detected on an unset default cap. Justified by measured `2.77-5.12 B/sample` float rates (`1h` at `250k` series at `15s` intervals = `160-300 MiB`, `~32x` headroom; `24h` = `3.7-6.9 GiB`, so mixed `250k` at `24h` fits; `100k` series uses `~2.8 GiB/24h`, leaving `~7.2 GiB` spare inside `10 GiB` for native histograms, covering `~34-40h` of 20-bucket native histograms at `100k` series). At the `1M` default from [#117](https://github.com/rknightion/cardiscope/issues/117), the same rate gives at least `~1.1 GiB/h` *(est.)*, so `10 GiB` holds roughly `6-9h`: the `1h` default retention fits, and longer retention at `1M` needs a larger cap or is trimmed oldest-first (`truncated_by_disk_cap`). On Kubernetes, a `10 GiB` default can trip pod `ephemeral-storage` eviction because the free-space clamp inspects the node's disk, not the pod's `ephemeral-storage` limit; operators on Kubernetes should set `-history-max-disk-bytes` explicitly below the pod's limit or mount a sized volume.
6. **Unwritable unset `-data-dir` degrades to disabled history (`OQ5`, Option A settled 2026-12-04):** When `-data-dir` is explicitly configured and unwritable, fail closed at startup. When `-data-dir` is unset (zero-flag default temp directory, such as `docker run --read-only` without a scratch mount) and unwritable, degrade to `storage_mode: "disabled"` (`enabled: false`, `degraded_disk_error: "dir_unwritable"`, startup `slog.Warn` naming `-data-dir` and `-history-retention=0s`, `/readyz` `200 OK`; see [Section 6](#6-metric-sample-history-scratch-storage-and-query-engine-internalhistory-internalquery)) so existing zero-flag read-only container runs continue operating the cardinality workbench without adding an in-memory fallback store.
7. **Prometheus HTTP API v1 subset and `/prom` browser query-DoS guard (`OQ6`, Option A settled 2026-12-04):** Expose the 7-endpoint Prometheus HTTP API v1 subset (`query`, `query_range`, `series`, `labels`, `label/{name}/values`, `query_exemplars`, `metadata`) alongside `POST /history/series` ([Section 7](#7-versioned-json-api-apiv1-internalapi)) so local Grafana Prometheus datasources, `promtool`, and `curl -d` interoperate directly. Whenever authentication is enabled or a `cardiscope_sid` login cookie is present ([Section 5](#5-workspace-authentication-and-persistence-internalworkspace)), `Authorization: Bearer` or `X-Cardiscope-CSRF: 1` remains mandatory on `POST /prom/api/v1/*`. Whenever the `cardiscope_sid` login cookie is the credential (whatever the HTTP method, `GET` or `POST`), as well as whenever authentication is disabled (loopback or `-allow-unauthenticated`, still protected by `workspace.HostGuard`), reject any non-same-origin browser request (`Sec-Fetch-Site` outside `{"", "same-origin", "none"}`, `Origin: null` or malformed, or `Origin` `host:port` mismatch against `r.Host` -> `403 Forbidden`), closing browser `<form>`/`<img>` and sibling-port localhost query-DoS ([Threat T7](#security-threat-table)) without breaking non-browser CLI or Grafana clients. The embedded UI always sends `POST` with `X-Cardiscope-CSRF: 1`.
8. **Container memory ceiling (`OQ7`, Option A settled 2026-12-04; re-derived for one `1,000,000`-series workspace by [#117](https://github.com/rknightion/cardiscope/issues/117), 2026-12-07):** The original target was a `512 MiB` container (`GOMEMLIMIT=400MiB`) at `250,000` series; the 2-hour `250k` soak measured a flat `279.17 MiB` Go heap with cgroup `memory.current` peaking at `512.27 MiB`. With the default series cap raised to `1,000,000`, the target becomes a `2 GiB` container with `GOMEMLIMIT=1600MiB` and `4` vCPU. `TestBudget1M` (build plan PR 5) measured the `1M` Go heap on the synthetic standard shape at `340-346 MiB` post-GC and `643-682 MiB` at peak with the full passes running together (four runs), well inside these figures; the container size is still derived in [Unified Process-Wide Memory Budget](#unified-process-wide-memory-budget) and will be verified by cgroup v2 `memory.stat` `anon` plus `kernel` `<= 2 GiB` (page cache excluded; `memory.current` recorded for information only; owner ruling 2026-12-06) with zero OOMKills in the owner-run `1,000,000`-series container soak ([Testing Strategy #7](#testing-strategy)).
9. **Approved `M12` desktop redesign, metrics rule-outcome API, and self-hosted fonts ([#49](https://github.com/rknightion/cardiscope/issues/49), [#17](https://github.com/rknightion/cardiscope/issues/17), settled 2026-12-04):** The approved desktop workbench design (sidebar shell, full-page Metric Detail with charts and native-histogram buckets, Explore, split-pane Labels, Rules, Output, Sessions (removed by [#117](https://github.com/rknightion/cardiscope/issues/117)), and shared states/dialogs) ships in `M12` while preserving all existing workbench features. Scope is desktop-only (no mobile layout or screen-reader-specific work required; keyboard navigation and WCAG 2.1 AA contrast in both light and dark themes remain mandatory). `M12` also adds the metrics list `outcome` filter and per-metric `affecting_rules` API ([Section 7](#7-versioned-json-api-apiv1-internalapi)), bundles self-hosted Hanken Grotesk and JetBrains Mono `.woff2` fonts with SIL OFL 1.1 licences (covering [#17](https://github.com/rknightion/cardiscope/issues/17)), adds `font-src 'self'` to `Content-Security-Policy` (requiring an explicit security review verdict on that PR), and verifies zero `securitypolicyviolation` events in a real browser across both themes.

### Single Workspace (#117)

**Decision (owner ruling, 2026-12-07, [#117](https://github.com/rknightion/cardiscope/issues/117)):** each `cardiscope` process holds one workspace that shows whatever data is sent to it. Multi-session tenancy is removed in full, with no compatibility shims, because only release candidates have shipped. The reason is cost against use: `cardiscope` is a preview tool that one engineer or one review group points a pipeline at, and the session model (create/list/delete, TTLs, three token scopes, per-session caps with guaranteed floors and burst lending, a session picker) carried much of the code and review load for isolation the owner ruled unnecessary. Two groups that must not see each other's data run two instances, which isolates them more strongly than sessions did.

**Removed:**

- Session create, list, patch, delete, and purge endpoints; the loopback `default` session; session TTLs (`-default-session-ttl`) and the TTL reaper; `-max-sessions`.
- The Admin, Session Access, and Session Ingest scopes; per-session `ingest_token` and `session_token`; Basic-auth routing by session ID; per-incarnation cookie binding and reserved Admin cookie slots.
- Every per-session cap and floor: the `tieredPool` series and string floors with burst lending, `-max-series-per-session`, per-session metric and label-name caps, the per-session sub-cap on every `limit.BytePool` (ingest Pools A and B, `QueryMemPool`, forwarding verdict, inflight, and wire pools, `ScrapePoolA`), the per-session write rate limiter (`100 req/s`), the per-session scrape target cap, spool series floors, fair-share disk eviction, and seal staggering by session.
- The UI session switcher, Sessions view, create and delete dialogs, and once-only tokens modal.
- The `cardiscope_active_sessions` gauge, the `session_id` log key, and the session line in the Markdown summary.
- The soak kit's 4-session workload and the `soak-sessions` supplemental run.

**Kept:** no auth on loopback; fail-closed startup for non-loopback listeners without a token, with `-allow-unauthenticated` as the explicit override; the loopback `Host` guard; CSRF and the `/prom/` same-origin guard; `HttpOnly; SameSite=Strict` login cookies (now issued for the shared token); every former global cap, which becomes the workspace cap, except those raised below.

**Caps:** `-max-series` defaults to `1,000,000` (range `100..1,000,000`; the upper bound is the old `-max-series-global` maximum, so no configuration exceeds the size the `1M` soak checks). `max_label_pairs` scales with it at `16 * max_series` (`4M` at `250k` as before, `16M` at `1M`); `max_spool_series` and `max_segment_series` are `2 * max_series`; `max_string_bytes` is a fixed `128 MiB` (from `96 MiB`). The memory budget, container size, and release soak move to `1M` series ([Unified Process-Wide Memory Budget](#unified-process-wide-memory-budget), [Testing Strategy #7](#testing-strategy)). The build plan keeps the `250,000` default until its last pull request.

**Settled decisions (owner rulings, 2026-12-07):**

1. **Token sources:** `-auth-token <token>`, `-auth-token-file <path>`, `CARDISCOPE_AUTH_TOKEN_FILE`, and `CARDISCOPE_AUTH_TOKEN`. The value flag is readable through `ps` and `/proc/<pid>/cmdline` by other local users; the file and environment forms are preferred, and the owner accepts that exposure for the flag. Setting more than one of the four fails startup with a configuration conflict naming the sources that were set, so there is no precedence to remember.
2. **`-allow-unauthenticated` stays** as the explicit override for containers published only on host loopback (CUJ 1), although the ruling otherwise requires a token for any non-loopback listener.
3. **Removed environment variables are refused** at startup (Section 5), so an operator who set `CARDISCOPE_ADMIN_TOKEN` on loopback is told rather than silently running without auth. This is a refusal, not a compatibility shim.
4. **One token carries every power**, including reset, rule edits, `enforce_forwarding`, and scrape targets (threat T4). Accepted.
5. **`Predict` at `1M`:** build the parallel pass (build plan PR 4). The `1M` gate is `Predict` p95 `< 500 ms` (`TestPredict1M` and the soak); `100k` keeps `< 250 ms`.

**Reset turns forwarding off:** reset keeps rules and settings but sets `enforce_forwarding` to `false`, so a new exporter's traffic is never forwarded under rules written for the previous one.

**Risks:** the `1M` heap, seal, and `Predict` figures are measured on a synthetic float-only shape (`just bench-load-1m`, build plan PRs 3-5), while the container's cgroup memory and the disk rate stay estimates until the `1M` soak measures the mixed workload; one token now carries every power (threat T4); a reset leaves the previous sender and interval scrape targets running unless someone stops them; a reset during a live cutover (CUJ 4) stops forwarding while senders still get `204`, and any token holder can trigger it; two instances on one host each size their defaults as if alone; under a small disk cap (the `64 MiB` `tmpfs` clamp) a `1M` workspace rotates its spool on size every few seconds, so history degrades to short, fragmented retention rather than failing.

**Renamed or replaced published names** (flags, environment variables, API paths, JSON fields, metrics):

| Before | After |
| :--- | :--- |
| `-max-series-global` / `CARDISCOPE_MAX_SERIES_GLOBAL` (default `250000`) | `-max-series` / `CARDISCOPE_MAX_SERIES` (default `1000000`) |
| `-max-series-per-session`, `-max-sessions`, `-default-session-ttl` and their `CARDISCOPE_*` variables | Removed |
| `-admin-token-file` / `CARDISCOPE_ADMIN_TOKEN_FILE` | `-auth-token-file` / `CARDISCOPE_AUTH_TOKEN_FILE` |
| (none) | `-auth-token` (new value flag; visible in `ps`, file or environment forms preferred) |
| `CARDISCOPE_ADMIN_TOKEN` | `CARDISCOPE_AUTH_TOKEN` |
| `GET`/`POST /api/v1/sessions`, `DELETE /api/v1/sessions/{id}` | Removed |
| `PATCH /api/v1/sessions/{id}` | `PATCH /api/v1/workspace` (returns `WorkspaceSummary`) |
| `GET /api/v1/sessions/{id}` | Removed; the same fields are `workspace` in `GET /api/v1/summary` |
| `POST /api/v1/sessions/{id}/purge` -> `{"purged": true}` | `POST /api/v1/workspace/reset` -> `{"reset": true}` |
| `/api/v1/sessions/{id}/<rest>` (`summary`, `metrics`, `labels`, `rules`, `emit/*`, `history/series`, `prom/api/v1/*`, `ingest/exposition`, `scrape*`) | `/api/v1/<rest>`; a Grafana datasource URL becomes `http://<host>:8080/api/v1/prom` |
| `SessionSummary`, `SummaryResponse.session`, `PatchSessionRequest`, `CreateSessionRequest`/`Response` | `WorkspaceSummary`, `SummaryResponse.workspace`, `PatchWorkspaceRequest`, removed |
| `AuthMeResponse.scope`, `AuthMeResponse.session_id`, scrape `TargetStatus.session_id` | Removed |
| `cardiscope_active_sessions` | Removed |
| Alloy auth `basic_auth { username = "<session id>", password = "<ingest token>" }` | `bearer_token = "<token>"`, or `basic_auth` with any username and the token as `password` |
| Scratch layout `<scratch-root>/sessions/<sessionUID>/` | `<scratch-root>/workspace/` |
| Package `internal/session` | `internal/workspace`; internal identifiers named after sessions are renamed with it (for example `history.SessionStore` -> `history.Store`, `sessionRecorder` -> `workspaceRecorder`, `Pipeline.ProcessSession` -> `Pipeline.ProcessBatch`); these are not published names |

**What changes in each subsystem:**

- **Ingest ([Section 2](#2-ingest-and-protocol-negotiation-internalingest)):** one token check instead of session resolution; no per-session token bucket; Pools A and B are single caps.
- **Catalogue ([Section 3](#3-cardinality-engine-and-active-series-estimation-internalcatalogue)):** plain atomic counters replace `tieredPool` for all four pools it backed (series, string bytes, metrics, label names); caps as above.
- **Auth and rules storage ([Section 5](#5-workspace-authentication-and-persistence-internalworkspace)):** the shared token, a cookie from it for the UI, CSRF unchanged; one in-memory rule set that survives reset.
- **History scratch ([Section 6](#6-metric-sample-history-scratch-storage-and-query-engine-internalhistory-internalquery)):** one `history.Store` in `<scratch-root>/workspace/`; reset fences old files with `purgeGen` in the same directory; disk-cap eviction is oldest-first. One spool now holds every series, so spool rotation triggers and seal partitions scale with `max_series` instead of being sized for one session's share.
- **Prediction ([Section 4](#4-rule-ir-relabel-engine-predictor-and-emitters-internalrules-internalemit)):** one pass now covers all `1M` series, so it runs in parallel across the catalogue's `16` shards, and series churn alone recomputes at most every `15s`.
- **Self-telemetry ([Section 9](#9-self-observability-configuration-and-packaging-internalselfobs-internalconfig)):** `cardiscope_active_sessions` and the `session_id` log key go; every other family is unchanged and still carries no identifiers.
- **Emitters ([Section 4](#4-rule-ir-relabel-engine-predictor-and-emitters-internalrules-internalemit), [Section 10](#10-opentelemetry-collector-and-terraform-emitters-21-internalemit)):** no logic change; routes lose `/sessions/{id}` and the Markdown summary drops its session line.
- **`ModeEnforce` forwarding ([Section 12](#12-in-flight-rule-enforcement-modeenforce-and-remote-write-forwarding-internalforward-internalrules-14)):** `enforce_forwarding` is a workspace setting on `PATCH /api/v1/workspace`, `false` at every start and set back to `false` by reset, settable by any authenticated caller, which widens what a leaked token allows (threat T4 in the [Security Threat Table](#security-threat-table)); forwarding pools lose their per-session sub-caps. Destination, TLS, and credential handling are unchanged.
- **Active scraper ([Section 13](#13-ssrf-hardened-active-metrics-url-scraper-16-internalscrape)):** one target list capped at `64`; the shared token (or loopback) authorises scraping; the lifecycle hook shrinks to `CancelInflight()` on reset and `Close()` at shutdown; interval targets survive reset. The SSRF policy is unchanged.
- **Web UI ([Section 8](#8-embedded-web-ui-internalweb)):** no picker or Sessions view; a **Reset workspace** button; the forwarding toggle shows for any authenticated user.

**Designs redone for one workspace (paused during #117):**

- *Offline snapshots ([#18](https://github.com/rknightion/cardiscope/issues/18)):* redone for one workspace in [Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot): an import replaces the workspace's data (reset first) and leaves it read-only until the next reset.
- *Per-metric overflow ([#19](https://github.com/rknightion/cardiscope/issues/19)):* no longer paused; redone for one workspace in [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue). The per-metric cap is computed from `-max-series` alone, so `tieredPool` lending, per-session refusal kinds, and the per-session sketch budget are gone.

The ordered build plan is in [#117 Build Plan](#117-build-plan-single-workspace-before-v100).

---

## Goals & Non-Goals

### Goals

- **G1 - Fast time to first answer:** A developer runs a single binary on loopback with zero flags (or a container with an explicit local command), points an Alloy `prometheus.remote_write` block at `http://127.0.0.1:8080/api/v1/write`, and views incoming metrics, active series counts, and top cardinality labels after the first scrape interval (typically 15-60 seconds).
- **G2 - Spec-compliant Remote-Write 2.0 and 1.0 ingest on one endpoint:** Support both `io.prometheus.write.v2.Request` and `prometheus.WriteRequest` on `POST /api/v1/write`, negotiated by `Content-Type` per the Prometheus Remote-Write 2.0 specification (including `415 Unsupported Media Type` with `Accept` and `Accept-Encoding` headers, and the three `X-Prometheus-Remote-Write-*-Written` response headers on PRW 2.0 responses). Accept pasted or uploaded Prometheus 0.0.4 and OpenMetrics 1.0.0 exposition text through the same ingest pipeline.
- **G3 - Bounded, predictable memory under cardinality spikes:** Keep exact per-series tracking up to one configurable workspace series cap (`-max-series`, default `1,000,000`), compute per-label cardinality and top-K values lazily on read so sliding-window eviction stays exact, enforce hard bounds on label pairs, metrics, label names, strings, metadata, and in-flight bytes, and track post-cap overflow with a decaying HyperLogLog (HLL) ring. Target `< 100 MiB` post-GC `HeapInuse` at `100,000` active series (~10 labels/series) and container cgroup `anon` plus `kernel` memory `<= 2 GiB` at `1,000,000` series (estimate, verified by the release soak; see [Unified Process-Wide Memory Budget](#unified-process-wide-memory-budget)).
- **G4 - Verified rule prediction and cost-shape impact:** Evaluate the Rule IR in memory against captured active series using a pure-Go relabel engine verified differentially against upstream `prometheus/prometheus` `model/relabel`. Report exact before-and-after active series on captured series, per-rule drops, series-collapse collisions caused by label drops, and distinct cost-shape projections for Alloy `prometheus.relabel` versus Grafana Cloud Adaptive Metrics.
- **G5 - Copy-ready rule emitters with explicit gap reporting:** Emit:
  1. Formatted Grafana Alloy `prometheus.relabel` blocks (and optional Grafana Cloud Fleet Management pipeline wrappers - Fleet Management is Grafana Cloud's remote configuration service for Alloy collectors), verified in tests and CI by `alloy fmt` and `alloy validate`.
  2. Grafana Cloud Adaptive Metrics JSON rules (`[]AggregationRule`) with an `ExpressibilityReport` detailing every rule that is exact, order-dependent, requires an explicit aggregation choice, or cannot be expressed in Adaptive Metrics.
  3. A Markdown change summary for pull requests and onboarding reviews.
- **G6 - Forward-compatible pipeline seam (fixed architectural constraint):** Maintain a single Rule IR and a five-stage ingest pipeline (`Receiver -> Decoder -> RuleEvaluator -> Forwarder -> WorkspaceRecorder`) in v1 so v2 can enable in-flight enforcement (`ModeEnforce`) and downstream Remote-Write forwarding without redesigning the ingest, catalogue, history, or rule packages.
- **G7 - Scratch-disk metric sample history, native histograms, querying, and charting ([#15](https://github.com/rknightion/cardiscope/issues/15)):** Retain float samples and native histograms (exponential schemas `-4..8` and custom buckets `-53`) over a configurable rolling window (default `1h`, range `5m..24h`, or `0s` disabled) plus the latest exemplar per series on scratch-only local disk bounded by a configurable global cap (default `10 GiB`, evicting the oldest segments when the cap is reached and reporting effective retention in the UI). Provide PromQL querying (including before-and-after rule overlays) via a Prometheus-compatible HTTP API v1 subset and paginated series inspection, plus a vendored charting library and self-hosted fonts compliant with strict `script-src 'self'; style-src 'self'; font-src 'self'` CSP and no frontend build step.

### Non-Goals (v1)

- **NG1 - No remote-write forwarding or in-flight enforcement in v1:** Data is received and analysed only. Forwarding surviving series to a downstream endpoint is deferred to v2.
- **NG2 - No durable cross-restart storage, WAL replay, or retention beyond 24 hours:** Sample history lives only in local scratch files wiped on startup, graceful shutdown, and workspace reset. `cardiscope` is not a durable long-term TSDB, and does not provide recording rules, alerting rules, remote-read, or backup/restore of its own state. The one exception is operator-held: an explicit catalogue snapshot export, which the operator keeps and may import later ([Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot)); it carries no samples or history, and `cardiscope` itself never stores it.
- **NG3 - No active `/metrics` HTTP scraping in v1:** Active scraping was deferred out of v1 to avoid introducing Server-Side Request Forgery (SSRF) surface before the core Remote-Write workflow was proven; the post-v1 SSRF-hardened design is specified in [Section 13](#13-ssrf-hardened-active-metrics-url-scraper-16-internalscrape).
- **NG4 - No direct Grafana Cloud API mutations or Terraform state management:** `cardiscope` generates copy-ready Alloy configuration and Adaptive Metrics JSON; it holds no Grafana Cloud write credentials and makes no outbound API calls.
- **NG5 - No user accounts, RBAC, SSO/OIDC, or external database:** Authentication is one optional shared token held only in memory ([Section 5](#5-workspace-authentication-and-persistence-internalworkspace)).
- **NG6 - No clustering, cross-instance state replication, or multi-tenancy:** `cardiscope` runs as a single process holding one workspace that shows whatever data is sent to it ([#117](https://github.com/rknightion/cardiscope/issues/117)). Teams that need separate data run separate instances.

---

## Critical User Journeys (CUJs)

### CUJ 1 - Local Exporter Preview Before Onboarding (Single Developer, Loopback)

1. An engineer runs `./cardiscope` on a workstation (defaults to `-listen 127.0.0.1:8080`, zero flags, zero config files). With Docker, the engineer publishes only on host loopback and opts in explicitly to unauthenticated local preview:
   `docker run --rm -p 127.0.0.1:8080:8080 ghcr.io/rknightion/cardiscope:latest -listen 0.0.0.0:8080 -allow-unauthenticated`.
2. `cardiscope` writes the local UI URL (`http://127.0.0.1:8080`) and a copy-ready Alloy `prometheus.remote_write` snippet to `stdout`.
3. The engineer points a local or test Alloy instance at `http://127.0.0.1:8080/api/v1/write` (Remote-Write 2.0 or 1.0).
4. After the first scrape interval (typically 15-60 seconds), the UI stat strip refreshes automatically and displays live metric count, active series count, estimated DPM, top cardinality drivers, and effective sample history coverage (default `1h` window).
5. The engineer opens a high-cardinality metric, inspects per-label distinct counts, and charts recent series trends, native histogram quantiles/buckets, and latest exemplars (or runs an ad-hoc PromQL query). They then add a `drop_metric` rule for unused diagnostics and a `drop_metric_label` rule for an unbounded label, checking before-and-after active series, before-and-after historical query preview, projected Alloy versus Adaptive Metrics cost-shape impact, and duplicate-timestamp collision warnings.
6. The engineer switches to **Output**, copies the generated `prometheus.relabel` block or Adaptive Metrics JSON, pastes it into the pipeline repository, and stops `cardiscope`. On graceful shutdown, `cardiscope` wipes its scratch history so no telemetry remains on disk.

### CUJ 2 - Shared Staging Host Review with One Token

1. A platform engineer deploys `cardiscope` on an internal staging host behind TLS termination (or with native TLS, [Section 11](#11-native-tls-listener-support-22-cmdcardiscope-internalconfig)) with `-listen 0.0.0.0:8080 -auth-token-file /run/secrets/cardiscope-token -cookie-secure` (or container env `CARDISCOPE_AUTH_TOKEN`).
2. The engineer puts the token in the Alloy test pipeline's `prometheus.remote_write` `endpoint` block as `bearer_token` (or as the `basic_auth` `password`, with any username) and shares the same token with the reviewers who need the UI. Each reviewer logs in once in the browser, which exchanges the token for an `HttpOnly` login cookie.
3. Everyone with the token sees the same workspace: the series that pipeline sends, one shared rule set, and the generated outputs. Reviewers inspect labels, iterate on rules, and export Alloy blocks together. A client without the token, including any other host on the network, gets `401` on ingest and API and only the login page in the UI.
4. Before the next exporter, someone stops or re-points the previous sender (and removes its interval scrape targets), then clicks **Reset workspace** (`POST /api/v1/workspace/reset`). Reset clears captured series and scratch history and turns `enforce_forwarding` off, but keeps the rule set (download `cardiscope-rules.v1.json` first to keep a copy elsewhere, or use **Clear all**). Two teams that must not see each other's data run two instances, each with its own port, token, and `-data-dir`. Each instance sizes its defaults as if it were alone, so set `-max-series`, the container memory and `GOMEMLIMIT` (see [Section 9](#9-self-observability-configuration-and-packaging-internalselfobs-internalconfig) container guidance), and `-history-max-disk-bytes` so that both fit the host together.
5. Stopping the process frees all in-memory state and wipes the scratch history directory.

### CUJ 3 - Rule Export and Peer Review Across Teams

1. During an onboarding review, a platform engineer builds a candidate rule set against live staging metrics.
2. In the **Rules** and **Output** views, the engineer reviews the generated rules and downloads the Markdown change summary (`GET /api/v1/emit/summary?download=true`) and the portable rule set (`GET /api/v1/rules?download=true` as `cardiscope-rules.v1.json`).
3. The engineer attaches the Markdown summary and `cardiscope-rules.v1.json` to a pull request. A peer reviewer without access to the staging collector can inspect the summary directly, or start a local `cardiscope` instance, paste a `/metrics` sample via **Paste Exposition** (`POST /api/v1/ingest/exposition`), import `cardiscope-rules.v1.json` (`PUT /api/v1/rules`), adjust rules, and re-export the Alloy block.

---

## Primary Sources Verified

All protocol, relabel, emitter, and billing details were verified against upstream primary sources on **2026-12-03**; storage, query, and charting candidates were verified on **2026-12-04**:

| Area | Primary Source | Version / Tag Checked | Key Verified Facts |
| :--- | :--- | :--- | :--- |
| Prometheus Remote-Write 2.0 | [prometheus/docs `remote_write_spec_2_0.md`](https://github.com/prometheus/docs/blob/main/docs/specs/prw/remote_write_spec_2_0.md) | `v2.0-rc.6` (Oct 2026) | `Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request`, optional `;mode=` (`none`, `stateless`, `stateless-st`), `X-Prometheus-Remote-Write-Version: 2.0.0`, `415` response with `Accept` and `Accept-Encoding`, mandatory `X-Prometheus-Remote-Write-Samples-Written`, `-Histograms-Written`, `-Exemplars-Written` on `2xx` (except `202`) and `4xx`, Snappy compression (`Content-Encoding: snappy`), `symbols[0] == ""`, sorted UTF-8 labels, mutual exclusion of `samples` and `histograms` in one `TimeSeries`, partial writes (`400` + exact written counts). |
| Prometheus Remote-Write 1.0 | [prometheus/docs `remote_write_spec.md`](https://github.com/prometheus/docs/blob/main/docs/specs/prw/remote_write_spec.md) | `v1.0` (Apr 2023) | `Content-Type: application/x-protobuf` (optional `;proto=prometheus.WriteRequest`), `Content-Encoding: snappy`, `X-Prometheus-Remote-Write-Version: 0.1.0`, `204 No Content`, no `Written` headers. |
| PRW 2.0 and 1.0 Protobuf Wire Schemas | [prometheus/prometheus `prompb/io/prometheus/write/v2/types.proto`](https://github.com/prometheus/prometheus/blob/v3.16.0/prompb/io/prometheus/write/v2/types.proto), [`prompb/remote.proto`](https://github.com/prometheus/prometheus/blob/v3.16.0/prompb/remote.proto), [`prompb/types.proto`](https://github.com/prometheus/prometheus/blob/v3.16.0/prompb/types.proto) | `v3.16.0` (Go module `v0.316.0`) | `v2.Request`: `reserved 1..3`, `4=symbols`, `5=timeseries`. `v2.TimeSeries`: `1=labels_refs` (packed `uint32`), `2=samples`, `3=histograms`, `4=exemplars`, `5=metadata`, `reserved 6`. `v2.Sample`: `1=value`, `2=timestamp`, `3=start_timestamp`. `v2.Histogram`: `3=sum`, `15=timestamp`, `17=start_timestamp`. `v2.Metadata`: `1=type`, `3=help_ref`, `4=unit_ref`. `v1.WriteRequest`: `1=timeseries`, `reserved 2`, `3=metadata`. `v1.TimeSeries`: `1=labels`, `2=samples`, `3=exemplars`, `4=histograms`. `v1.MetricMetadata`: `1=type`, `2=metric_family_name`, `4=help`, `5=unit`. Float and histogram `StaleNaN`: `0x7ff0000000000002`. |
| Prometheus Relabel Semantics | [prometheus/prometheus `model/relabel/relabel.go`](https://github.com/prometheus/prometheus/blob/v3.16.0/model/relabel/relabel.go) and [`model/labels/labels_common.go`](https://github.com/prometheus/prometheus/blob/v3.16.0/model/labels/labels_common.go) | `v3.16.0` | Anchored dot-all Go RE2 (`^(?s:<regex>)$` via `NewRegexp`), default separator `;`, default regex `(.*)`, default replacement `$1`, `labels.Builder.Set(name, "")` deletes `name`, empty post-relabel label set drops series, UTF-8 label validation mode. |
| Grafana Alloy `prometheus.remote_write` and `prometheus.relabel` | [grafana/alloy `prometheus.remote_write.md`](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/prometheus.remote_write.md), [`prometheus.relabel.md`](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/prometheus.relabel.md), [`rule-block.md`](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/relabel-rules/rule-block.md), [`relabel.go`](https://github.com/grafana/alloy/blob/v1.22.0/internal/component/common/relabel/relabel.go) | `v1.22.0` (verified with local `alloy` `v1.22.0` `fmt` and `validate`) | `endpoint.protobuf_message` accepts `"prometheus.WriteRequest"` (default) and `"io.prometheus.write.v2.Request"`; `prometheus.relabel` accepts `forward_to` and `rule { ... }` with 11 valid actions (`replace`, `keep`, `drop`, `hashmod`, `labelmap`, `labeldrop`, `labelkeep`, `lowercase`, `uppercase`, `keepequal`, `dropequal` - no `set` action). `alloy fmt` uses tab indentation. |
| Grafana Cloud Fleet Management | [grafana/terraform-provider-grafana `resource_pipeline.go`](https://github.com/grafana/terraform-provider-grafana/blob/main/internal/resources/fleetmanagement/resource_pipeline.go) | Current `main` (2026-12-03) | Pipeline fields: `name`, `contents` (Alloy config body), `matchers` (selector expressions over collector `remotecfg.attributes`), `enabled`. |
| Grafana Cloud Adaptive Metrics | [grafana/terraform-provider-grafana-adaptive-metrics `rule.go`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/internal/client/rule.go), [`rules.go`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/internal/client/rules.go), [`docs/resources/rule.md`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/docs/resources/rule.md) | `v0.4.0` | `AggregationRule` JSON fields: `metric`, `match_type` (`""`/`"exact"`, `"prefix"`, `"suffix"`), `drop`, `drop_labels`, `keep_labels`, `aggregations` (`"sum:counter"`, `"sum"`, `"min"`, `"max"`, `"count"`), `aggregation_interval`, `aggregation_delay`. Rules are specificity-keyed by unique `(metric, match_type)` on `/aggregations/rules` (with `ETag`/`If-Match`). |
| Grafana Cloud Active Series and DPM Billing | [Grafana Cloud active series and DPM documentation](https://grafana.com/docs/grafana-cloud/cost-management-and-billing/understand-your-invoice/metrics-invoice/) | Checked 2026-12-03 | Active series are unique series updated within a rolling 15-20 minute window; billable series equals `max(active_series, dpm / included_dpm)`; monthly usage is billed on the 95th percentile (leaving roughly 36 hours of spike headroom in a 30-day month). |
| Prometheus HTTP API v1, Native Histogram JSON, TSDB & PromQL | [prometheus/prometheus `docs/querying/api.md`](https://github.com/prometheus/prometheus/blob/v3.16.0/docs/querying/api.md), [`web/api/v1/json_codec.go`](https://github.com/prometheus/prometheus/blob/v3.16.0/web/api/v1/json_codec.go), [`tsdb/db.go`](https://github.com/prometheus/prometheus/blob/v3.16.0/tsdb/db.go), [`tsdb/chunkenc`](https://github.com/prometheus/prometheus/tree/v3.16.0/tsdb/chunkenc), [`web/ui/mantine-ui/index.html`](https://github.com/prometheus/prometheus/blob/v3.16.0/web/ui/mantine-ui/index.html) | `v3.16.0` (verified 2026-12-04) | Instant vectors return `"value"` or `"histogram"`; range matrices return `"values"` and/or `"histograms"` with native histogram objects `{"count","sum","buckets":[[boundary_rule,left,right,count],...]}`. `tsdb.Options` supports `WALSegmentSize < 0`, `RetentionDuration`, `MaxBytes`, `MinBlockDuration`. `web/ui/mantine-ui/index.html` contains inline `<script>` placeholders (violating `script-src 'self'`) and uses React/Mantine/Vite + `uplot 1.6.32`. |
| VictoriaMetrics `lib/prompb` & `vmui` | [VictoriaMetrics `lib/prompb/write_request_unmarshaler.go`](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.157.0/lib/prompb/write_request_unmarshaler.go), [`app/vmselect/vmui`](https://github.com/VictoriaMetrics/VictoriaMetrics/tree/v1.157.0/app/vmselect/vmui) | `v1.157.0` (verified 2026-12-04) | Native histograms are converted on ingest into classic `vmrange` label series rather than stored as native exponential histograms. `vmui` is an `833 KiB` Preact/Vite bundle (`uplot 1.6.32`) tailored to MetricsQL. |
| Alternative Pure-Go Stores & Archived UIs | [parquet-go/parquet-go](https://github.com/parquet-go/parquet-go/releases/tag/v0.33.0) (`v0.33.0`), [nakabonne/tstorage `storage.go`](https://github.com/nakabonne/tstorage/blob/main/storage.go), [prometheus/promlens](https://github.com/prometheus/promlens), [perses/perses](https://github.com/perses/perses/releases/tag/v0.55.1) (`v0.55.1`) | Verified 2026-12-04 | `tstorage` exposes only exact `(metric, []Label)` `Select` with no label-matcher index or native histograms; `promlens` is archived (`2026-07-10`); `perses` is a full React dashboard platform. |
| Vendored Charting Libraries & W3C CSP Level 3 | [leeoniya/uPlot `dist/uPlot.iife.js`](https://github.com/leeoniya/uPlot/blob/1.6.32/dist/uPlot.iife.js) (`1.6.32`, MIT), [Chart.js](https://github.com/chartjs/Chart.js/releases/tag/v4.6.2) (`v4.6.2`), [Apache ECharts](https://github.com/apache/echarts/tree/6.1.0/dist) (`6.1.0`), [TradingView Lightweight Charts](https://github.com/tradingview/lightweight-charts/releases/tag/v5.3.0) (`v5.3.0`) | Verified 2026-12-04 | `uPlot 1.6.32` minified bundles are `51,081 B` JS (`uPlot.iife.min.js`) + `1,857 B` CSS (`uPlot.min.css`, `51.7 KiB` minified uncompressed). Source audit of unminified `dist/uPlot.iife.js` found zero `setAttribute("style", ...)`, `cssText`, `<style>`, `innerHTML`, `eval`, or `new Function` - only CSSOM property assignments (`el.style.<prop> = ...`), permitted under W3C CSP Level 3 `style-src 'self'` without `'unsafe-inline'`. `ECharts` is `488-698 KiB` minified. |
| Self-Hosted Web Fonts | [marcologous/hanken-grotesk](https://github.com/marcologous/hanken-grotesk) (`OFL-1.1`), [JetBrains/JetBrainsMono](https://github.com/JetBrains/JetBrainsMono) (`OFL-1.1`) | Verified 2026-12-04 | Both upstream repositories distribute `.woff2` webfont files (`fonts/web/` and `fonts/webfonts/`) under the SIL Open Font License 1.1 (`OFL.txt`), permitting redistribution embedded inside the `cardiscope` binary when licence texts are bundled. |

---

## Proposed Architecture & Technical Plan

The architecture below describes the complete v1.0.0 system: the already-implemented cardinality and rule workbench (`v1.0.0-rc.7` baseline on `main`) extended with metric sample history, scratch storage, PromQL querying, and vendored charting ([#15](https://github.com/rknightion/cardiscope/issues/15), incorporating the settled owner decisions [`OQ3`-`OQ7`](#settled-scope-decisions)).

### 1. System Overview and Pipeline Seam

`cardiscope` uses a single-process Go architecture. The `v1.0.0-rc.7` baseline carries two third-party runtime modules (`google.golang.org/protobuf` and `github.com/klauspost/compress`); metric history and querying adds `github.com/prometheus/prometheus v0.316.0` (solely for `model/histogram`, `tsdb/chunkenc`, `model/labels`, `storage`, `promql`, and `promql/parser` - never `tsdb.DB` or service discovery) plus `golang.org/x/sys` (already in the Prometheus module graph, used for cross-platform `flock`/`Statfs`/Windows lockfile calls); exact binary-size, module-count, and `govulncheck` measurements are in [Research and Prototype Measurements](#research-and-prototype-measurements-measured-vs-estimated):

```text
  Alloy / Prometheus Sender                 Browser UI (uPlot) / PromQL Client / Exposition
             |                                              |
             v                                              v
  +------------------------+                  +----------------------------+
  | Stage 1: Receiver      |                  | Web UI (internal/web)      |
  | (internal/ingest)      |                  | JSON & Prom API            |
  | Auth, Host, limits, CT |                  | (internal/api)             |
  +-----------+------------+                  +------+-------+------+------+
              | raw Snappy                           |       |      |
              |                                      | expos.| auth | PromQL / history
              v                                      |       v      v
  +------------------------+ <-----------------------+  +---------+ +--------------------+
  | Stage 2: Decoder       |                            | Work-   | | Query Engine       |
  | PRW 2.0/1.0 protowire  |                            | space & | | (internal/query)   |
  | or Exposition parser   |                            | Auth    | | promql + RuleMode  |
  +-----------+------------+                            +----+----+ +----+----------+----+
              | immutable pipeline.Batch                     |           |          |
              | (Pool B permit shrunk & held through Stg 5)  |           |          |
              v                                              |           |          |
  +------------------------+                                 |           |          |
  | Stage 3: RuleEvaluator |  v1: NopEvaluator               |           |          |
  | (internal/pipeline)    |  v2: ModeEnforce                |           |          |
  +-----------+------------+                                 |           |          |
              | pipeline.EvaluatedBatch                      |           |          |
              v                                              |           |          |
  +------------------------+                                 |           |          |
  | Stage 4: Forwarder     |  v1: NopForwarder               |           |          |
  | (internal/pipeline)    |  v2: RemoteWriteForwarder       |           |          |
  +-----------+------------+                                 |           |          |
              | pipeline.ForwardResult                       |           |          |
              v                                              |           |          |
  +-----------------------------------------+                |           |          |
  | Stage 5: WorkspaceRecorder              | <--------------+           |          |
  | (internal/workspace, recordMu.RLock)    |                            |          |
  |   1. Catalogue (internal/catalogue)     |                            |          |
  |   2. history.Store (internal/history)   | <--------------------------+          |
  +----+------------------------------------+                                       |
       |                                                                            |
       +---> internal/rules (predict + overlay) <-----------------------------------+
       +---> internal/emit (Alloy, Adaptive Metrics, Markdown)
```

Unidirectional package DAG (no circular imports; `internal/catalogue` and `internal/history` never import each other):

- `internal/config`, `internal/limit`, `internal/selfobs`, `internal/version` (stdlib only)
- `internal/pipeline` -> `prometheus/model/histogram` (narrow leaf type for validated native histograms)
- `internal/ingest` -> `internal/pipeline`, `internal/limit`, `internal/config`, `internal/selfobs` (+ `protobuf/encoding/protowire`, `klauspost/compress/snappy`, `prometheus/model/histogram`)
- `internal/catalogue` -> `internal/pipeline`, `internal/config`
- `internal/history` -> `internal/pipeline`, `internal/config`, `internal/selfobs` (+ `klauspost/compress/{s2,zstd}`, `prometheus` `tsdb/chunkenc`, `model/histogram`, `golang.org/x/sys/{unix,windows}`)
- `internal/rules` -> `internal/catalogue`, `internal/pipeline`, `internal/config`, `internal/selfobs`
- `internal/query` -> `internal/history`, `internal/rules`, `internal/limit`, `internal/pipeline`, `internal/config`, `internal/selfobs` (+ `prometheus` `promql`, `promql/parser`, `storage`, `model/labels`, `model/histogram`, `tsdb/chunkenc`)
- `internal/emit` -> `internal/rules`, `internal/catalogue`, `internal/pipeline`, `internal/config`
- `internal/workspace` -> `internal/catalogue`, `internal/history`, `internal/rules`, `internal/emit`, `internal/ingest`, `internal/pipeline`, `internal/config`, `internal/selfobs`
- `internal/web` -> `internal/config` (stdlib `html/template`, `go:embed`)
- `internal/api` -> `internal/workspace`, `internal/query`, `internal/history`, `internal/emit`, `internal/rules`, `internal/catalogue`, `internal/ingest`, `internal/limit`, `internal/pipeline`, `internal/config`, `internal/selfobs` (zero direct `prometheus/*` imports)

#### Pipeline Contracts (`internal/pipeline`)

To satisfy Goal G6 without adding v2 forwarding logic to v1, `internal/pipeline` defines the shared transfer structs and stage interfaces:

```go
package pipeline

type Protocol uint8

const (
    ProtocolPRW2 Protocol = iota + 1
    ProtocolPRW1
    ProtocolExposition
)

type MetricType uint8

const (
    MetricTypeUnknown MetricType = iota // canonical wire string: "unknown"
    MetricTypeCounter                   // "counter"
    MetricTypeGauge                     // "gauge"
    MetricTypeHistogram                 // "histogram"
    MetricTypeGaugeHistogram            // "gauge_histogram"
    MetricTypeSummary                   // "summary"
    MetricTypeInfo                      // "info"
    MetricTypeStateset                  // "stateset"
)

type LabelPair struct {
    Name  string
    Value string
}

type MetricMetadata struct {
    FamilyName string // PRW 1.0 family name, or PRW 2.0 / exposition metric name
    Type       MetricType
    Help       string // UTF-8-safely truncated to 1024 bytes
    Unit       string // UTF-8-safely truncated to 128 bytes
}

// Retained sample, histogram, and exemplar payloads (populated only when
// DecodeOptions.RetainSamples is true; zero slice allocation when disabled).
type FloatSample struct {
    TimestampMs      int64
    StartTimestampMs int64 // 0 when unset (PRW 1.0 / exposition / PRW 2.0 omitted)
    Value            float64
}

type HistogramSample struct {
    TimestampMs      int64
    StartTimestampMs int64
    Int              *histogram.Histogram      // non-nil for integer native histograms
    Float            *histogram.FloatHistogram // non-nil for float native histograms
}

type Exemplar struct {
    TimestampMs int64
    Value       float64
    LabelsOff   uint32 // offset and length into Batch.ExemplarLabels
    LabelsLen   uint32
}

// SeriesRecord carries compact summary fields plus payload references
// populated only when DecodeOptions.RetainSamples is true.
type SeriesRecord struct {
    Labels                  []LabelPair
    Metadata                *MetricMetadata // non-nil for PRW 2.0 per-series metadata
    SampleCount             uint32
    HistogramCount          uint32
    ExemplarCount           uint32
    MinTimestampMs          int64
    MaxTimestampMs          int64
    HasTimestamp            bool
    HasNonStale             bool   // false if batch carries only StaleNaN for this series
    LastIsStale             bool   // true if final observation in this batch is StaleNaN
    OutOfOrderCount         uint32 // intra-batch out-of-order observations
    DuplicateTimestampCount uint32 // intra-batch duplicate-timestamp observations
    // Payload slice references into Batch (all zero when RetainSamples == false):
    SamplesOff, SamplesLen       uint32
    HistogramsOff, HistogramsLen uint32
    ExemplarsOff, ExemplarsLen   uint32
}

// Batch is immutable after Stage 2 (Decoder) produces it.
type Batch struct {
    Protocol       Protocol
    ReceivedAt     time.Time // server wall-clock ingest timestamp
    Series         []SeriesRecord
    Metadata       []MetricMetadata // PRW 1.0 WriteRequest.metadata and exposition # TYPE/# HELP/# UNIT
    // Retained sample payloads (nil when history is disabled):
    FloatSamples   []FloatSample
    Histograms     []HistogramSample
    Exemplars      []Exemplar
    ExemplarLabels []LabelPair
}

type EvalMode uint8

const (
    ModePredictOnly EvalMode = iota // v1 default: pass-through, zero mutation
    ModeEnforce                     // v2: evaluate rules into verdict envelope
)

type SeriesVerdict struct {
    Dropped   bool
    Mutated   bool
    OutLabels []LabelPair // populated only when Mutated == true
}

type EvalStats struct {
    InputSeries   int
    DroppedSeries int
    MutatedSeries int
}

type EvaluatedBatch struct {
    Input    *Batch          // immutable pre-rule ingress batch
    Verdicts []SeriesVerdict // nil in ModePredictOnly
    Stats    EvalStats
}

type ForwardResult struct {
    Accepted  bool // true in v1 NopForwarder
    Retryable bool // true for v2 downstream 429/5xx; false for non-retryable 400
}

type RecordResult struct {
    SamplesRecorded                  uint64
    HistogramsRecorded               uint64
    ExemplarsRecorded                uint64
    SeriesOverflowed                 uint64
    HistorySamplesDroppedOutOfWindow uint64
}

type Evaluator interface {
    Evaluate(ctx context.Context, mode EvalMode, batch *Batch) (EvaluatedBatch, error)
}

type Forwarder interface {
    Forward(ctx context.Context, eval EvaluatedBatch) (ForwardResult, error)
}

type Recorder interface {
    Record(ctx context.Context, eval EvaluatedBatch, fwd ForwardResult) (RecordResult, error)
}
```

Key architectural invariants of this seam:

1. **Unidirectional leaf boundary:** `internal/pipeline` does not import `internal/rules`, `internal/catalogue`, or `internal/history`. It provides `NopEvaluator`, `NopForwarder`, and `NopRecorder` for pass-through v1 operation and isolated unit tests.
2. **Preview integrity in v2 `ModeEnforce`:** `Batch` is immutable after Stage 2. In v2, `RuleEvaluator` produces a non-destructive `EvaluatedBatch` verdict envelope rather than mutating `Batch` in place. `WorkspaceRecorder` always indexes pre-rule ingress series identity in `Catalogue` alongside post-rule counts, so interactive A/B rule toggling and `internal/rules.Predict` never double-apply non-idempotent rules or lose visibility of dropped metrics.
3. **Retry-safe, diagnostically visible v2 ordering:** `Pipeline.Process` invokes `Stage 3: Evaluator -> Stage 4: Forwarder -> Stage 5: Recorder` (in v1 `NopForwarder` returns immediately with no I/O or allocation). Passing `ForwardResult` into `Recorder.Record` handles all v2 outcomes without hiding failures from operators:
   - `fwd.Accepted == true`: `Catalogue` indexes series identity and commits sample, DPM, and anomaly counters; `history.Store` appends samples, histograms, and latest exemplars for admitted series.
   - `!fwd.Accepted && fwd.Retryable` (downstream `429`/`5xx`): `Catalogue` indexes unseen series identities and increments `downstream_rejected_batches`, while both `Catalogue` (DPM/anomalies) and `history.Store` (samples) skip writes so Alloy Write-Ahead Log (WAL) retries do not duplicate history or double-count DPM.
   - `!fwd.Accepted && !fwd.Retryable` (downstream `400`): `Catalogue` indexes series identities and anomaly counters and `history.Store` records samples so operators can inspect rejected metrics.
4. **PRW 2.0 `Written` semantics in v2:** In v2 `ModeEnforce`, series dropped by local policy count as accepted in PRW 2.0 `X-Prometheus-Remote-Write-*-Written` headers so upstream senders do not fail the batch as a partial write. The retained sample, native histogram, and exemplar fields on `pipeline.Batch` and `SeriesRecord` preserve full payloads for lossless v2 re-encoding; choosing synchronous versus queued v2 forwarding remains deferred to [#14](https://github.com/rknightion/cardiscope/issues/14) (in-flight rule enforcement and Remote-Write forwarding).

### 2. Ingest and Protocol Negotiation (`internal/ingest`)

#### Streaming `protowire` Decoding and Runtime Dependencies

`internal/ingest` uses incremental `google.golang.org/protobuf/encoding/protowire` (`v1.36.12`) and `github.com/klauspost/compress/snappy` (`v1.20.5`) to decode PRW payloads directly into `pipeline.Batch`, reusing `github.com/prometheus/prometheus/model/histogram` solely for native histogram validation and representation (avoiding duplicate custom histogram validators while keeping `internal/ingest` free of `prompb` `proto.Unmarshal` and `tsdb`):

- **Prevents protobuf memory-amplification DoS:** Standard `proto.Unmarshal` imposes no per-field element caps during decoding; a ~160 KiB Snappy payload expanding to `32 MiB` of 2-byte empty repeated messages or packed varint histogram buckets can allocate hundreds of MiB of slices before post-unmarshal `len(...)` checks run. Incremental `protowire` decoding enforces every structural count, aggregate bucket/span/exemplar cap (`max_histogram_buckets_per_request = 200,000`, `max_histogram_spans_per_request = 50,000`, `max_custom_values_per_request = 50,000`, `max_exemplar_bytes_per_request = 1 MiB`), and byte cap as each wire tag is read. Retained float samples pack into one flat `[]FloatSample` arena, native histograms decode directly into `*histogram.Histogram` / `*histogram.FloatHistogram` validated via upstream `Validate()`, and payload allocation is skipped when `-history-retention=0s` (while structural validation still runs unconditionally so HTTP `400` behaviour never depends on retention settings).
- **Removes codegen tooling drift:** No vendored `.proto` files, `gogoproto` stripping scripts, or `protoc` / `protoc-gen-go` binary pinning are needed to build `cardiscope`.

Wire equivalence across all decoded fields (labels, float samples, native histogram schemas/spans/deltas/counts/custom values/reset hints, exemplars, stale markers, metadata, and start timestamps) will be verified by `tools/relabeldiff`, which imports upstream `github.com/prometheus/prometheus v0.316.0` and marshals real `prompb.WriteRequest` and `writev2.Request` messages into the `protowire` decoder.

#### HTTP Content Negotiation and Processing Order (`POST /api/v1/write`)

Error responses on `/api/v1/write` use concise `text/plain; charset=utf-8` matching standard Prometheus remote-write receivers and never echo raw label values. Requests execute in this exact order:

1. **Outer middleware (root mux, before routing):** `web.SecurityHeaders` wraps `workspace.HostGuard` around the root `http.ServeMux`. Whenever authentication is disabled (loopback or `-allow-unauthenticated`), `workspace.HostGuard` checks the `Host` header against `localhost`, `127.0.0.1`, `::1`, or `-allowed-hosts` on every route except `GET /healthz` and `GET /readyz`; mismatches return `403 Forbidden` with security headers applied.
2. **Drain check:** If the server readiness gate is draining (shutdown in progress), return `503 Service Unavailable` with `Retry-After: 5`.
3. **Method check:** Non-`POST` requests return `405 Method Not Allowed` with `Allow: POST`.
4. **Authentication** (see [Section 5](#5-workspace-authentication-and-persistence-internalworkspace)):
   - When a token is configured (any of the four sources in [Section 5](#5-workspace-authentication-and-persistence-internalworkspace)), the request must carry the shared token as `Authorization: Bearer <token>` or as the HTTP Basic password (`Authorization: Basic <base64(<any username>:<token>)>`), compared in constant time over SHA-256 digests. Login cookies are not accepted on this route.
   - When authentication is disabled (loopback or `-allow-unauthenticated`), requests need no credential and still pass `workspace.HostGuard`.
   - A missing or wrong token consumes one token from the write-auth failure limiter (global `20 req/s`, burst `40`, returning `429 Too Many Requests` when exhausted; otherwise `401 Unauthorized`).
5. **Count concurrency admission:** Acquire one permit from the count semaphore (`max_inflight_writes = 64`, via `internal/limit.CountSemaphore`). On exhaustion, return `429 Too Many Requests` with `Retry-After: 1`. The former per-session token bucket (`100 req/s`) is removed with sessions: it only shared capacity between tenants, and the semaphore and byte pools already bound resource use.
6. **Content-Type and protocol negotiation:**
   - Parse `Content-Type` with `mime.ParseMediaType`.
   - `application/x-protobuf` with `proto=io.prometheus.write.v2.Request` -> **PRW 2.0**. Validate optional `mode`: omitted, `mode=none`, `mode=stateless`, and `mode=stateless-st` are accepted; any other `mode` value returns `415 Unsupported Media Type`.
   - `application/x-protobuf` with absent `proto` or `proto=prometheus.WriteRequest` -> **PRW 1.0**.
   - Any other `Content-Type` or `proto` returns `415 Unsupported Media Type` with headers:
     - `Accept: application/x-protobuf;proto=io.prometheus.write.v2.Request, application/x-protobuf;proto=prometheus.WriteRequest`
     - `Accept-Encoding: snappy`
   - **PRW 2.0 header rule:** Once PRW 2.0 is negotiated at Step 6, every subsequent `2xx` (except `202`) and `4xx` response includes all three integer headers `X-Prometheus-Remote-Write-Samples-Written`, `X-Prometheus-Remote-Write-Histograms-Written`, and `X-Prometheus-Remote-Write-Exemplars-Written` (`0` on full rejection; exact accepted counts on partial write or success). PRW 1.0 responses omit these headers. Requests rejected before Step 6 (`401`, `403`, `405`, pre-negotiation `429`, `503`) or on Step 6 negotiation failure (`415`) omit `Written` headers.
7. **Content-Encoding check:** Require `Content-Encoding: snappy` (case-insensitive). Missing or unsupported encodings return `415 Unsupported Media Type` with `Accept` and `Accept-Encoding: snappy` (and `Written: 0` headers if PRW 2.0 was negotiated).
8. **Two-pool byte-weighted ingress admission and decompression (`64 MiB` total global budget, lock order `Pool A -> Pool B`, zero hold-and-wait deadlock):**
   - **Pool A - Compressed/raw body pool (`16 MiB` via `limit.BytePool`):** Reject immediately with `413 Content Too Large` if `r.ContentLength > max_request_bytes` (`8 MiB`). Stream `r.Body` in `64 KiB` chunks up to `max_request_bytes+1`, acquiring byte permits incrementally from Pool A (`100ms` wait timeout -> `429 Too Many Requests` with `Retry-After: 1`). Exceeding `8 MiB` returns `413 Content Too Large`.
   - Call `snappy.DecodedLen(compressed)`. On error return `400 Bad Request`. If `decodedLen > max_decoded_bytes` (`32 MiB`), fail fast with `413 Content Too Large`.
   - **Pool B - Decompressed buffer and Go-arena pool (`48 MiB` via `limit.BytePool`):** Acquire `decodedLen` permits from Pool B (`100ms` timeout -> `429`) before allocating the decompression buffer, then run `snappy.Decode` (corruption -> `400 Bad Request`). Release the compressed buffer and Pool A permits immediately after `snappy.Decode` succeeds. During Stage 2 `protowire` decode, pure `DecodeOptions{RetainSamples bool, MaxBatchBytes int64, ReserveExtra func(delta int64) error}` tracks estimated Go-heap bytes retained on `pipeline.Batch` (label pair headers, copied UTF-8 strings, `SeriesRecord`, `FloatSample`, `HistogramSample` buckets/spans, and `Exemplar`). If a single batch's estimated Go-heap exceeds `MaxBatchBytes` (`32 MiB`), reject non-retryably with `413 Content Too Large` (never infinite retryable `429`). If packed PRW 2.0 expansion exceeds `decodedLen` while still `<= 32 MiB`, `ReserveExtra` calls non-blocking `PoolB.TryAcquire(delta)` (`429` with `Retry-After: 1` on saturation; zero hold-and-wait deadlock). Once Stage 2 returns, drop `decoded = nil` immediately, shrink Pool B permits down to `estBatchBytes`, and hold that permit through Stage 5 `Pipeline.Process` (releasing via `defer` when `WorkspaceRecorder` finishes).
9. **Incremental `protowire` decode and structural validation:**
   - **Two-pass PRW 2.0 scan over in-memory `decoded []byte`:** Because protobuf wire order permits `Request.timeseries` (field 5) before `Request.symbols` (field 4) and `TimeSeries.samples`/`histograms` (fields 2-3) before `TimeSeries.metadata` (field 5), the PRW 2.0 decoder performs a first pass reading `symbols` (field 4) and enforcing `max_symbols` / `max_symbol_bytes` / `symbols[0] == ""`, followed by a second pass decoding each `TimeSeries` (field 5) while tracking per-series observation booleans on the stack and validating `stateless` / `stateless-st` constraints once field 5 (`metadata`) is read.
   - **Whole-batch rejections (`400 Bad Request`, zero items written):** malformed protobuf wire data, `timeseries > max_timeseries_per_request` (`20,000`), total decoded label pairs `> max_label_pairs_per_request` (`320,000`), `symbols > max_symbols` (`200,000`), any symbol `> max_symbol_bytes` (`4 KiB`), `samples > max_samples_per_request` (`100,000`), `histograms > max_histograms_per_request` (`20,000`), total decoded histogram buckets `> max_histogram_buckets_per_request` (`200,000`), total histogram spans `> max_histogram_spans_per_request` (`50,000`), total custom bucket bounds `> max_custom_values_per_request` (`50,000`), `exemplars > max_exemplars_per_request` (`20,000`), total exemplar label bytes `> max_exemplar_bytes_per_request` (`1 MiB`), `metadata > max_metadata_per_request` (`20,000`), PRW 1.0 `metric_family_name > max_label_value_bytes` (`4 KiB`), PRW 2.0 `len(symbols) > 0 && symbols[0] != ""`, `len(labels_refs)` (on `TimeSeries` or `Exemplar`) odd, or out-of-range symbol index.
   - **Per-series validation (partial-write semantics):** For each `TimeSeries`, enforce `len(labels) <= max_labels_per_series` (`128`), `len(name) <= max_label_name_bytes` (`1 KiB`), `len(value) <= max_label_value_bytes` (`4 KiB`), valid UTF-8 on names and values, non-empty label names and values, presence of `__name__`, strictly increasing lexicographical order of label names (no duplicates), native histogram structural rules (reject invalid or oversized series; never silently truncate buckets), exemplar bounds, and PRW 2.0 structural rules. If a `TimeSeries` fails validation after partially appending to `Batch` payload slices, roll back those slice lengths to the pre-series offsets while keeping whole-request aggregate counters monotonic:
     - **Native histogram validation (PRW 2.0 field 3 and PRW 1.0 field 4):** Enforce per-histogram caps (`len(positive_spans) <= 256`, `len(negative_spans) <= 256`, total positive plus negative buckets `<= 1,024` per histogram sample, `len(custom_values) <= 1,024`, no integer vs float wire-field mixing - float mode determined only from observed float protobuf field numbers, not `CountFloat != 0`), then call upstream `(*histogram.Histogram).Validate()` or `(*histogram.FloatHistogram).Validate()` (covering schema `-4..8` / `-53`, finite non-negative `zero_threshold`, non-negative finite float counts, non-negative accumulated integer deltas, span offset ordering, and custom-bucket bounds). Validation runs even when `-history-retention=0s` (discarding the validated struct afterwards). Invalid or oversized histograms mark that `TimeSeries` invalid in partial-write (`400` + exact PRW 2.0 `Written` headers).
     - **Exemplar validation (PRW 2.0 field 4 `labels_refs` and PRW 1.0 field 3 inline `labels`):** valid UTF-8, `len(labels) <= 32`, total exemplar label bytes `<= 512` (covering OpenMetrics' 128-rune limit with multi-byte UTF-8 headroom). Oversized or malformed exemplars mark that `TimeSeries` invalid in partial-write (`400`).
     - Must contain at least one of `samples`, `histograms`, or `exemplars`; `samples` and `histograms` are mutually exclusive in one `TimeSeries`.
     - In `mode=stateless` and `mode=stateless-st`: must contain at least one `samples` or `histograms` (no exemplar-only series), `Metadata.type` must be non-zero (`!= METRIC_TYPE_UNSPECIFIED`), and `METRIC_TYPE_HISTOGRAM` / `METRIC_TYPE_GAUGEHISTOGRAM` must be transmitted using `histograms` rather than classic float `samples`.
     - In `mode=stateless-st`: every non-stale `Sample` or `Histogram` belonging to `METRIC_TYPE_COUNTER`, `METRIC_TYPE_HISTOGRAM`, or `METRIC_TYPE_SUMMARY` (`_sum` and `_count` series identified by `__name__` suffix) must carry non-zero `Sample.start_timestamp` (field 3) or `Histogram.start_timestamp` (field 17); `StaleNaN` markers, `METRIC_TYPE_GAUGE`, `METRIC_TYPE_GAUGEHISTOGRAM`, `METRIC_TYPE_INFO`, `METRIC_TYPE_STATESET`, and `METRIC_TYPE_SUMMARY` quantile series are exempt.
   - **Deterministic partial-invalid handling (both PRW 2.0 and PRW 1.0):** Valid series in the batch are recorded; invalid individual series are skipped and increment `invalidCount`. If `invalidCount > 0`, return `400 Bad Request` with a concise, content-free summary (count and validation class only) plus exact `Written` headers for PRW 2.0 (omitted for PRW 1.0).
   - **Empty and metadata-only requests:** Empty PRW 2.0/1.0 requests (`len(timeseries) == 0 && len(metadata) == 0`) return `204 No Content` (with `0` `Written` headers for PRW 2.0). PRW 1.0 metadata-only requests (`len(timeseries) == 0 && len(metadata) > 0`) pass `Batch.Metadata` through the pipeline to `WorkspaceRecorder` and return `204 No Content`.
10. **Sample, histogram, exemplar, stale, and metadata handling:**
    - **Stale markers (`StaleNaN`):** Float samples with `math.Float64bits(v) == 0x7ff0000000000002` and histograms with `math.Float64bits(h.Sum) == 0x7ff0000000000002` set `LastIsStale = true` when they are the final observation for that series in the batch; `HasNonStale` is set `true` if any observation in the batch is non-stale.
    - **Intra-batch and cross-batch timestamps:** During Stage 2 decode, each `SeriesRecord` tracks `MinTimestampMs`, `MaxTimestampMs`, and intra-batch `OutOfOrderCount` / `DuplicateTimestampCount`. In Stage 5, `Catalogue` checks `rec.MinTimestampMs` against the series' stored `lastSampleTimestampMs` (adding 1 OOO if `<` or 1 duplicate if `==`), adds Stage 2's intra-batch counts, and updates `lastSampleTimestampMs = max(lastSampleTimestampMs, rec.MaxTimestampMs)` without double-counting multi-sample batches.
    - **Histograms and exemplars:** Counted in `HistogramsWritten` and `ExemplarsWritten`. Each native histogram observation counts as 1 data point in the DPM ring and sets `has_native_histogram = true` on the metric. Exemplar-only PRW 2.0 `TimeSeries` (allowed in `none` mode) update `lastSeenAt` on the series and count in `ExemplarsWritten`, adding `0` to the DPM ring. When `DecodeOptions.RetainSamples == true`, float sample values, validated native histograms, and exemplar payloads are retained on `Batch` for `history.Store`; when `-history-retention=0s` (or scratch disk is degraded to disabled mode), decoding skips payload retention and preserves the zero-slice fast path while keeping structural validation identical.
    - **Metadata resolution:** PRW 2.0 attaches `Metadata` (`type`, `help_ref`, `unit_ref`) per `TimeSeries`. PRW 1.0 sends `WriteRequest.metadata` keyed by `metric_family_name`; `Catalogue` stores family metadata in a bounded `familyMetadata` map (capped at `max_family_metadata = 25,000`, bytes charged to the unified string budget, unused entries reaped after `activeWindow`), retroactively updating existing metrics and hydrating future metrics by exact match on `__name__` first, then stripping canonical Prometheus suffixes (`_total`, `_bucket`, `_sum`, `_count`, `_created`, `_info`). `help` and `unit` strings are UTF-8-safely truncated to `1024` and `128` bytes respectively.
11. **Response:** On success (including when series, label-pair, label-name, string, or metric caps route excess series to HLL overflow), return `204 No Content` with exact PRW 2.0 `Written` headers (`RecordResult` includes accepted overflowed items) so upstream Alloy senders do not enter retry loops.

#### Secondary Ingest: Exposition Text (`POST /api/v1/ingest/exposition`)

Exposition text ingest supports CUJ 3 and offline testing without running Alloy. Active `/metrics` scraping is deferred to [Future Improvements](#future-improvements) (NG3).

- **Auth and limits:** Shares `max_inflight_writes`, Pool A (`16 MiB`, released immediately after Stage 2 parsing), Pool B (`48 MiB`, acquired for `rawLen`, extended via `ReserveExtra` if Go-heap exceeds `rawLen`, capped at `MaxBatchBytes = 32 MiB` -> `413`, and held through Stage 5), `max_request_bytes` (`8 MiB`), `max_timeseries_per_request` (`20,000`), `max_label_pairs_per_request` (`320,000`), and all per-series label count/byte limits. In auth mode accepts the shared token as `Authorization: Bearer` or a login cookie with `X-Cardiscope-CSRF: 1`. Produces a `pipeline.Batch` (`ProtocolExposition`, with `# TYPE`/`# HELP`/`# UNIT` in `Batch.Metadata`) routed through the same Stages 2-5 pipeline via `Workspace.Recorder()`.
- **Accepted `Content-Type`:** Parsed via `mime.ParseMediaType`; accepts media type `text/plain` (Prometheus text exposition 0.0.4, ignoring standard parameters such as `charset=utf-8` or `version=0.0.4`) or `application/openmetrics-text` (OpenMetrics 1.0.0).
- **Parser grammar (`internal/ingest/exposition.go`, pure Go, zero extra dependencies):**
  - Parses `# TYPE <metric> <type>`, `# HELP <metric> <text>`, `# UNIT <metric> <unit>`, and optional `# EOF`.
  - Parses metric lines: unquoted ASCII or Prometheus 3.x / OpenMetrics UTF-8 double-quoted metric and label names (`{"http.requests", "a/b"="c"}`), escaped characters (`\\`, `\"`, `\n`), float values (`NaN`, `+Inf`, `-Inf`), optional timestamps, and OpenMetrics trailing `# {exemplar} val [ts]` annotations (validated unconditionally against `max_exemplar_labels = 32` and `max_exemplar_label_bytes = 512`, retained in `Batch.Exemplars` when `RetainSamples == true`; trailing `#` exemplars on Prometheus `0.0.4` `text/plain` sample lines fail parsing with `400`, matching upstream `expfmt`).
  - Timestamp units: under `application/openmetrics-text`, float-second timestamps convert via `int64(math.Round(ts * 1000))`; under `text/plain`, integer timestamps are milliseconds (if a decimal point is present, `int64(math.Round(ts * 1000))`). Omitted timestamps default to `batch.ReceivedAt.UnixMilli()`.
  - Syntax errors return `400 Bad Request` JSON (`invalid_request`) naming the line number and parse error class only; payloads over `8 MiB` return `413 Content Too Large` (`payload_too_large`).
  - Differential tests in `tools/relabeldiff` verify `internal/ingest/exposition.go` against upstream `github.com/prometheus/common/expfmt` across Prometheus 0.0.4, OpenMetrics 1.0.0, and UTF-8 fixtures (extended in M9 to cover OpenMetrics exemplars).

### 3. Cardinality Engine and Active-Series Estimation (`internal/catalogue`)

`internal/catalogue` stores only the bounded active series index, live monotonic-ID structural maps, a 16-shard reference-counted label-value interner, per-metric metadata and DPM counters, and a decaying HLL overflow ring. Per-label distinct value counts and top-K values are computed lazily on read over active series (see [Alternative B](#alternative-b-cardinality-tracking-eager-per-label-maps-sketches-vs-lazy-exact-aggregation-decaying-overflow-hll)). Lazy aggregation uses zero steady-state per-label RAM and remains exact after active-window evictions and `StaleNaN` removals.

#### Core Structures, Concurrency Barriers, Stable IDs, and Adversarial Memory Bounds

1. **Catalogue lifecycle barrier (`purgeMu` + `closed`) and acyclic leaf-lock discipline:**
   - Each `Catalogue` owns a `purgeMu sync.RWMutex` and `closed bool`. `Record`, `Sweep`, and read queries hold `purgeMu.RLock()` (checking `closed` immediately); `Purge()` (workspace reset) and `Close()` (shutdown) acquire exclusive `purgeMu.Lock()` to drain all in-flight writers before clearing tables or returning exact global atomic counters. This prevents dangling IDs on `Purge()` and counter leaks after reset.
   - **Acyclic leaf-lock hierarchy (`purgeMu -> seriesShard -> valueShard`):** Per-shard `valueShard` locks inside `valueTable` are leaf locks. Readers (`Predict`, `MetricDetail`, `LabelList`, `LabelDetail`, `HasSeries`) hold `seriesShard.RLock()` and check or copy immutable Go `string` values via `valueTable`'s sharded read locks (followed sequentially by `metaMu.RLock()` for label-name verification where needed), eliminating ABA slot-reuse races.
   - **Read-first fast path on `Record()`:** Hash incoming raw `(name, value)` bytes with `hash/maphash` and probe `seriesShard.RLock()` and `valueTable` first. An exact match on the fast path updates timestamps and DPM without acquiring any `valueTable` write lock (estimated >99% of typical steady-state traffic). Only misses (new series or `StaleNaN`) take the slow path: check series, label-pair, metric, and label-name caps **before** interning unseen strings (routing straight to HLL overflow without mutating `valueTable` if capped).
2. **Sharded series index (`16` shards):**
   - Each series is fingerprinted over sorted UTF-8 `(name, value)` string bytes (never internal table IDs) using Go standard-library `hash/maphash` seeded once per process via `maphash.MakeSeed()` (hardware-accelerated, keyed against hash-flooding DoS, no custom hash implementation).
   - Shard index = top 4 bits of the 64-bit hash (`hash >> 60`). Each shard has its own `sync.RWMutex` and `map[uint64][]*seriesEntry` storing compact `[]labelPairID` (`struct { labelID uint32; valueID uint32 }`, `8 bytes/pair`).
3. **Never-reused monotonic structural IDs (`metric_id`, `label_id`) with eviction and caps:**
   - Metric names and label names use strictly monotonic, never-reused `uint32` internal ID counters (`nextMetricID`, `nextLabelID`; serialised as `uint64` in JSON API responses).
   - Unlike append-only tables, drained `metricEntry` records (once `activeSeriesCount == 0` and all 30 DPM buckets reach `0`) and zero-`refCount` `labelEntry` records are deleted during `StaleNaN` and 30-second reaping, releasing their slots and string bytes while never reusing old IDs (a browser tab referencing an evicted ID receives `404`, never silent aliasing to a different metric or label).
   - Capped at `max_metrics = 25,000` and `max_label_names = 25,000` (the former global caps; the former per-session caps and floors are removed by [#117](https://github.com/rknightion/cardiscope/issues/117)).
4. **16-shard reference-counted label-value interner (`valueTable`):**
   - High-churn label values are partitioned across 16 independent string shards (hashed by UTF-8 value bytes so shared values deduplicate across series shards).
   - Each interned entry tracks `refCount uint32` and a per-shard free list of `uint32` slot IDs.
   - When `refCount` reaches `0` (on synchronous `StaleNaN` deletion or 30-second eviction), delete the entry immediately and decrement the string-byte counter in O(1). Memory reclaims on deletion rather than waiting for periodic compaction, avoiding compaction-driven 2x transient heap spikes and cross-shard ID remapping.
5. **Unified string-byte budget and workspace hard caps:**
   - **Series budget:** one cap, `-max-series` (default `1,000,000`, range `100..1,000,000`), checked with an atomic counter before a new series is admitted. No one metric holds more than `-max-series-per-metric-percent` of it (default `50`, so `500,000` at the defaults; `100` turns the per-metric cap off), so one flooding metric cannot starve the rest ([Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue)). The former two-tier `tieredPool` (per-session cap, guaranteed floors, burst lending, and spare floor) is removed by [#117](https://github.com/rknightion/cardiscope/issues/117): with one workspace there is nothing to share between, so a floor or a lending rule can only strand capacity.
   - **Label-pair budget:** Internal cap `max_label_pairs = 16 * max_series` (`atomic.Int64`; `16,000,000` at the default, `~128 MiB` at `8 bytes/pair`; `4,000,000` at `250,000` as before) so normal workloads (`<= 16` labels per series) stay within it and a smaller `-max-series` lowers the wide-label worst case with it; adversarial `128`-label series cap at `125,000` captured series and route excess series to HLL overflow rather than allocating `~1 GiB`.
   - **Unified string-byte budget (covers label values, label names, metric names, `help`, `unit`, and `familyMetadata`):** `max_string_bytes = 128 MiB` (from the `96 MiB` global cap; at `1,000,000` series one unique `~40`-byte value per series is `~40 MiB`, which leaves room for shared values, names, and metadata; `TestBudget1M`'s `1M` standard shape stays inside it, the need of wider real label sets is unmeasured, and reaching it reports `cap_reason: "string_memory"`). Enforced on actual allocated live bytes across every string category.
   - **Cap-reached behaviour:** When any series, label-pair, label-name, string-byte, or metric cap is hit, unseen series route to the workspace's HLL overflow ring, HTTP returns `204 No Content`, and `cap_reached` flips `true` with `cap_reason` (`"series_limit"`, `"label_pair_limit"`, `"label_name_limit"`, `"string_memory"`, or `"metric_limit"`). When `series_limit` is hit, unseen `metricEntry` names still register up to `max_metrics` and increment `metricEntry.overflow_samples_total` so operators can identify overflowing metrics even during a single-metric flood. A series refused by its metric's cap (`-max-series-per-metric-percent`) routes to the same ring with reason `"metric_series_limit"` but does not set `cap_reached`, and every overflowing metric gets an estimate of the series it lost; see [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue) ([#19](https://github.com/rknightion/cardiscope/issues/19)).
6. **Decaying HLL overflow ring (`16 KiB`):**
   - Pure-Go dense 12-bit HyperLogLog with linear counting (`m = 4096` `uint8` registers = `4 KiB` per bucket, ~100 LoC, zero dependencies).
   - Four rotating buckets (`4 * 4 KiB = 16 KiB`), each spanning `activeWindow / 4` (`5m` at the default `20m` `-active-window`), rotate and clear expired buckets on the 30-second reaper. Register-wise maximum merges active buckets on read to report `overflow_estimated_series` (estimated relative standard error ~1.6%).
7. **Memoised `LabelList` summary:**
   - `Catalogue.LabelList()` caches its compact aggregate result (`[]LabelSummary{labelID, name, distinctValues, metricCount}` - up to `~1 MiB` at `max_label_names = 25,000`, discarding temporary distinct-value sets immediately) keyed by `seriesSetGeneration` behind a single-flight mutex; as for `Predict`, a change in `seriesSetGeneration` alone recomputes only when the cached result is older than `prediction_churn_interval = 15s`, and reset always invalidates it ([#117](https://github.com/rknightion/cardiscope/issues/117): at `1M` series with churn the generation moves on almost every poll). Pagination, filtering, sorting, and 5-second UI polling of `/labels` read the cached slice without rescanning all active series.
8. **Memory budget (Catalogue baseline measured in `v1.0.0-rc.7`; combined process budget in [Section 6](#unified-process-wide-memory-budget)):**
   - `Catalogue` baseline (`100,000` series, ~10 labels/series, ~200 metrics): measured **`25.28 MiB`** post-GC `HeapInuse` (`24.18 MiB` `HeapAlloc`) in `TestBudget100k` (below the `< 100 MiB` gate).
   - Combined `Catalogue + history.Store + Query + Ingest` memory budget at `100,000`, `250,000` (measured), and `1,000,000` (estimated) series is detailed in [Unified Process-Wide Memory Budget](#unified-process-wide-memory-budget).
9. **Decoupled admission and lookup seams for `history.Store` and `internal/api`:**
   - `Catalogue` never imports `internal/history`, holds no callbacks into `history.Store`, and keeps its acyclic lock hierarchy (`purgeMu -> seriesShard -> valueShard`) untouched.
   - `Catalogue.RecordWithAdmissions(ctx, eval, fwd)` executes the exact `Record` path and returns an additional `admitted []bool` slice parallel to `eval.Input.Series`: `true` for every series captured in `Catalogue` (including updates/deletions of an existing series and short-lived `[sample, StaleNaN]` batches when `Catalogue` is not at `cap_reached` and the series' metric is under its per-metric cap, [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue)); `false` whenever label normalisation fails, the series routes to HLL overflow (including a mixed unseen `[sample, StaleNaN]` series of a metric at its per-metric cap, refused with `metric_series_limit`), or an unseen stale-only (`!HasNonStale && LastIsStale`) series arrives (never admitting unseen stale-only series into `ActiveSpool`). `WorkspaceRecorder` passes `admitted` to `history.Store.Record` only after `Catalogue` has released all locks.
   - `Catalogue.HasSeries(labels []pipeline.LabelPair) bool` normalises the input labels, hashes with `hashLabels`, and performs an O(1) sharded lookup under `purgeMu.RLock() -> seriesShard.RLock() -> valueShard.mu.RLock()` (via `values.lookupEqual`, then sequential `metaMu.RLock()` for label-name comparison) so `POST /history/series` can populate `active_in_catalogue` lazily for the returned page without scanning all active series.

#### Time Basis, Eviction, Stale Handling, and DPM Calculation

- **Time basis separation:**
  - **Server ingest time (`batch.ReceivedAt`)** governs `firstSeenAt`, `lastSeenAt`, `Catalogue.firstIngestAt`, `Catalogue.lastIngestAt`, the trailing active window (`-active-window`, default `20m`), and the 5-minute DPM ring buckets (`10s` per bucket).
  - **Sample event time (`lastSampleTimestampMs int64`, `hasTimestamp bool`)** tracks millisecond-precision Prometheus timestamps for out-of-order and duplicate-timestamp anomaly counts.
- **Synchronous `StaleNaN` deletion:** When `SeriesRecord.LastIsStale == true`, `Catalogue` deletes any existing `seriesEntry` synchronously (decrementing `metricEntry.activeSeriesCount`, label-pair count, label/value `refCount`s, and the series counter immediately, and incrementing `seriesSetGeneration`). If `!HasNonStale && LastIsStale` arrives for an unseen series, no new `seriesEntry` is inserted. A subsequent non-stale sample re-inserts the series without double-decrementing counters or leaving stale tombstones.
- **30-second reaper (`Catalogue.Sweep(now)`):** Started by `internal/workspace/workspace.go` (`Start(ctx)`/`Close()`). Evicts any `seriesEntry` where `now.Sub(lastSeenAt) > activeWindow`, decrements counters and `refCount`s, increments `seriesSetGeneration`, rotates expired HLL buckets, evicts drained zero-series `metricEntry` records, and reaps stale unmatched `familyMetadata` entries.
- **DPM warm-up and exposition handling:**
  - For streaming ingest (`PRW 2.0` / `PRW 1.0`), per-metric `estimated_dpm = sum(ringBuckets) / elapsedMinutes`, where `elapsedMinutes = clamp(now.Sub(Catalogue.firstIngestAt), 10*time.Second, 5*time.Minute).Minutes()`.
  - For a workspace fed by one exposition upload (`Catalogue.firstIngestAt == Catalogue.lastIngestAt`, zero elapsed window), `estimated_dpm` is returned as JSON `null` (rendered in UI as `N/A - single scrape; paste another scrape or stream for DPM`).
  - Native histograms count as 1 data point per observation; exemplar-only PRW 2.0 `TimeSeries` add `0` data points.

#### Cost-Shape Projections (Alloy versus Adaptive Metrics)

`cardiscope` computes neutral cost-shape metrics without vendor pricing tables:

- **Baseline billable series equivalent:** `max(captured_series, estimated_dpm / included_dpm)` (`included_dpm` defaults to `1.0`, configurable on the workspace; equals `captured_series` when `estimated_dpm` is `null`).
- **Alloy `prometheus.relabel` projection:**
  - Because the 5-minute DPM ring lives on `metricEntry` (per metric), dropped DPM for each metric is calculated proportionally: `surviving_metric_dpm = metric_dpm * (surviving_pre_collapse_series / active_series)`.
  - `dropped_series` reduce both `after_series` and `alloy_projected_dpm`.
  - `collapsed_series` (caused by `drop_metric_label`, `drop_label`, `keep_labels`, or `replace` collapsing distinct label sets onto one identity) are part of `surviving_pre_collapse_series`: they reduce `after_series` **only** and do **not** reduce `alloy_projected_dpm`, because upstream scrapes continue emitting the same samples and trigger duplicate-timestamp rejections at the receiver.
  - `alloy_billable_series_equiv = max(after_series, alloy_projected_dpm / included_dpm)` (or `after_series` when `estimated_dpm` is `null`).
- **Adaptive Metrics projection:**
  - Computed alongside `internal/emit/adaptive.go` and cached inside the workspace's `(rulesRevision, seriesSetGeneration)` cache so one rule-resolution engine drives both JSON emission and steady-state `O(metrics)` `/summary` polling.
  - Evaluates emitted Adaptive Metrics rules using Grafana Cloud specificity precedence: an `exact` rule takes highest precedence; otherwise the first matching `prefix` or `suffix` rule wins (at most one AM rule applies per metric).
  - Unsupported IR rules (`keep_metrics`, `drop_label`, `keep_labels`, `drop_series`, `keep_series`, `replace`, `regex` `drop_metric`) and `needs_aggregation_choice` rules do **not** reduce Adaptive Metrics counts.
  - Per metric:
    - If matched by AM `drop: true`: `stored_series = 0`, `stored_dpm = 0.0`.
    - If matched by AM `drop_labels` + `aggregations`: `stored_series = collapsed_groups * len(aggregations)`, and `stored_dpm = float64(stored_series) * 1.0` (reflecting Grafana Cloud's default 60-second aggregation cadence producing `1.0` DPM per aggregated series).
    - If unchanged: `stored_series = active_series`, `stored_dpm = metric_dpm`.
  - Totals: `am_projected_series = sum(stored_series)`. When baseline `estimated_dpm` is `null`, `am_projected_dpm` is `null` and `am_billable_series_equiv = float64(am_projected_series)`; otherwise `am_projected_dpm = sum(stored_dpm)` and `am_billable_series_equiv = max(float64(am_projected_series), am_projected_dpm / included_dpm)`.

### 4. Rule IR, Relabel Engine, Predictor, and Emitters (`internal/rules`, `internal/emit`)

#### Rule Intermediate Representation (`internal/rules`)

One ordered JSON Rule IR (`schema_version: 1`) drives the predictor, the Alloy emitter, the Adaptive Metrics emitter, and rule export/import. `rules.Compile(ruleset)` is a pure function with zero dependency on live catalogue state.

```go
type RuleSet struct {
    SchemaVersion int        `json:"schema_version"` // must be 1
    ExportedAt    *time.Time `json:"exported_at,omitempty"`
    Rules         []Rule     `json:"rules"`
}

type Rule struct {
    ID           string   `json:"id"`                      // RFC 9562 UUIDv4 (auto-generated if empty on PUT)
    Kind         string   `json:"kind"`                    // one of 8 kinds below
    Enabled      bool     `json:"enabled"`
    Comment      string   `json:"comment,omitempty"`
    Metric       string   `json:"metric,omitempty"`        // drop_metric, drop_metric_label
    MatchType    string   `json:"match_type,omitempty"`    // exact | prefix | suffix | regex
    Metrics      []string `json:"metrics,omitempty"`       // keep_metrics (exact metric names)
    Label        string   `json:"label,omitempty"`         // drop_metric_label, drop_series, keep_series
    Regex        string   `json:"regex,omitempty"`         // drop_label, keep_labels, drop_series, keep_series, replace
    SourceLabels []string `json:"source_labels,omitempty"` // replace (max 16)
    Separator    *string  `json:"separator,omitempty"`     // replace (nil defaults to ";", "" is explicit empty)
    TargetLabel  string   `json:"target_label,omitempty"`  // replace
    Replacement  *string  `json:"replacement,omitempty"`   // replace (nil defaults to "$1", "" deletes target_label)
    Aggregations []string `json:"aggregations,omitempty"`  // optional AM override on drop_metric_label only
}
```

| IR `kind` | Required Fields | Compiles to Prometheus Relabel Action | Adaptive Metrics Mapping |
| :--- | :--- | :--- | :--- |
| `drop_metric` | `metric`, `match_type` (`exact`\|`prefix`\|`suffix`\|`regex`) | `action: drop`, `source_labels: ["__name__"]`, `regex` (dot-all anchored internally; unanchored in Alloy) | `exact`/`prefix`/`suffix`: `drop: true`. `regex`: unsupported. |
| `keep_metrics` | `metrics` (`[]string`, `1..500` exact names) | Single `action: keep`, `source_labels: ["__name__"]`, `regex`: `<esc1>\|<esc2>...` (OR allowlist) | Unsupported (allowlist semantics). |
| `drop_metric_label` | `metric`, `match_type` (`exact`\|`prefix`\|`suffix`), `label` | `action: replace`, `source_labels: ["__name__"]`, `regex` (metric match), `target_label: <escaped_label>`, `replacement: ""` | `drop_labels: [<label>]` + inferred or explicit `aggregations`. |
| `drop_label` | `regex` | `action: labeldrop`, `regex` | Unsupported (global label regex). |
| `keep_labels` | `regex` | `action: labelkeep`, `regex` | Unsupported (global label regex). |
| `drop_series` | `label`, `regex` | `action: drop`, `source_labels: [<label>]`, `regex` | Unsupported (label-value predicate). |
| `keep_series` | `label`, `regex` | `action: keep`, `source_labels: [<label>]`, `regex` | Unsupported (label-value predicate). |
| `replace` | `source_labels`, `regex`, `target_label` (optional `separator`, `replacement`) | `action: replace` | Unsupported. |

Validation and compilation invariants (enforced before save and compile; JSON decoding uses `DisallowUnknownFields()`):

- **Rule, string, and regex caps:** `len(rules) <= max_rules` (`200`). User-authored regex fields (`drop_metric` regex, `drop_label`, `keep_labels`, `drop_series`, `keep_series`, `replace`) must be `<= max_regex_length` (`1,024` bytes) and compile under Go RE2. Every non-regex string field (`Comment`, `Metric`, each `Metrics[i]`, `Label`, each `SourceLabels[i]`, `Separator`, `TargetLabel`, `Replacement`) is capped at `<= 4 KiB`, and `len(SourceLabels) <= 16`. `keep_metrics` uses a dedicated cap of `max_keep_metrics_entries = 500` exact metric names (deduplicated and sorted when compiled) rather than the 1,024-byte user regex cap.
- **Explicit AM `Aggregations` validation:** `Rule.Aggregations` is permitted only on `drop_metric_label` rules; every element must be one of the five verified Adaptive Metrics aggregation functions (`"sum:counter"`, `"sum"`, `"min"`, `"max"`, `"count"`). If two enabled `drop_metric_label` rules share `(metric, match_type)` and specify differing non-empty `Aggregations`, `Validate` rejects the ruleset with `422` (`validation_failed`).
- **ID rules:** On `PUT /api/v1/rules`, an empty `Rule.ID` auto-generates an RFC 9562 UUIDv4 via `crypto/rand`; duplicate non-empty IDs fail validation with `422 Unprocessable Entity`.
- **Single enabled `keep_metrics` rule and UI "Keep" action:** `Validate` rejects a `RuleSet` containing more than one enabled `keep_metrics` rule (`422`) so sequential `keep` rules never intersect to drop 100% of series. In the UI Catalogue Table, there is no separate hidden mode flag: clicking **Keep** on a currently dropped metric removes or disables the `drop_metric` rule targeting it; clicking **Keep** on a non-dropped metric creates (or appends to) the workspace's single `keep_metrics` rule (OR semantics) and displays an allowlist-mode banner.
- **No catalogue-coupled `keep_metric_labels` in IR:** Metric Detail provides a UI helper **"Keep only selected labels"** that expands into explicit `drop_metric_label` rules for every currently observed unselected label (excluding `__name__`) and informs the user that labels added by future exporter releases will not be dropped automatically.
- **Dot-all regex anchoring (`^(?s:<regex>)$`):** `internal/rules/relabel.go` compiles every relabel regex as `regexp.Compile("^(?s:" + expr + ")$")`, matching upstream `prometheus/prometheus` `model/relabel/relabel.go` (`NewRegexp`) so `.` matches newlines in multiline label values. Alloy `prometheus.relabel` adds anchoring automatically, so emitted Alloy regexes are unanchored.
- **`__name__` safety:** `drop_metric_label` rejects `label == "__name__"`; `drop_label` rejects any regex matching `"__name__"`; `keep_labels` rejects any regex that does **not** match `"__name__"`; `replace` rejects `target_label == "__name__"` when `Replacement != nil && *Replacement == ""`. If a dynamic `replace` capture clears `__name__` at prediction time, `Predict` treats the series as dropped and records a warning.
- **`$` escaping scope:** When compiling `drop_metric_label`, any `$` in `Rule.Label` is escaped to `$$` in `target_label` so UTF-8 label names containing `$` do not trigger regex capture expansion. User-authored `replace.TargetLabel` and `replace.Replacement` are **not** auto-escaped so capture references (`$1`) work per Prometheus semantics.
- **UTF-8 label validation:** Label names are validated in Prometheus 3.x UTF-8 mode (non-empty valid UTF-8 with no ASCII control characters). Rules referencing non-ASCII/punctuation label names show a compatibility badge in the UI noting pre-3.0 Prometheus targets require `[a-zA-Z_][a-zA-Z0-9_]*`.
- **Relabel engine scope:** `internal/rules/relabel.go` implements strictly the 5 Prometheus relabel actions emitted by the IR (`drop`, `keep`, `replace`, `labeldrop`, `labelkeep`), verified differentially against upstream `model/relabel` in `tools/relabeldiff`.

#### Predictor and Memoised Cache (`internal/rules/predict.go`)

- `Predict(cat *catalogue.Catalogue, rs RuleSet, includedDPM float64) Prediction`:
  - Runs across `cat`'s 16 shards (copying immutable series label strings under `seriesShard.RLock() -> valueTable.RLock()`, a chunk of `1,024` series per lock hold after snapshotting the shard's entry pointers, so ingest waits for one chunk and the copy buffers stay chunk-sized; [#110](https://github.com/rknightion/cardiscope/issues/110)) in two phases ([#117](https://github.com/rknightion/cardiscope/issues/117); one goroutine before). Phase 1 runs the per-series relabel evaluation, the expensive part, on up to `predict_max_workers = 4` workers (bounded by `GOMAXPROCS`), one shard per task, each with its own pass memo and eval workspace. For this `internal/rules` defines `ShardedCatalogueReader` (`CatalogueReader` plus `NumShards()` and `VisitShards(next, fn)`), which `*catalogue.Catalogue` implements: each worker calls `VisitShards` once and takes shard indexes from a shared counter, so one set of chunk buffers is reused across the shards it takes. A reader without shards is evaluated as one task over `VisitSeries`. Each task writes one compact pointer-free record per series (metric ID, post-rule fingerprint, keep, dropping or last mutating step, and shard-local IDs for the dropped-label set, mutated-step bitset, and post-rule `__name__`, `32 B`) into an array for its shard, with its own ID tables. Phase 2 folds the `16` arrays in shard order on the calling goroutine through the existing serial accounting unchanged, so the result equals the serial pass by construction (tested against the pre-#117 serial pass on randomised catalogues); it takes each shard as soon as its worker has finished it, overlapping phase 1, and hands the folded array back for a later shard. The fold's seen table is far larger than cache at `1M`, so it touches the slots of the next `64` records before looking them up, letting the misses overlap. Measured by `TestPredict1M` (#110, `linux/arm64`, 8 cores, `GOMAXPROCS=4`): p50 `~0.16 s` and p95 `~0.25 s`, against `~0.28 s` and `~0.34 s` with whole-shard copies and a fold after phase 1. A pass's transient heap at `1M` grows by `~52 MiB`, mostly the seen table (`32 MiB`) and record arrays (`~168 MiB` with whole-shard copy buffers per worker, which the collector had to scan under load).
  - **Per-pass interned-ID predicate memoisation:** Within a single `Predict` pass, caches regex results per `(stepIdx, labelID)` for `labeldrop`/`labelkeep` rules and per `(stepIdx, metricID)` for `__name__`-only rules prior to any `__name__`-mutating `replace`, avoiding up to 16 million redundant RE2 calls per `labeldrop`/`labelkeep` rule at `max_label_pairs` while preserving exact semantic equivalence with upstream `model/relabel`.
  - Evaluates each active series through the compiled chain once: records per-metric `{active, dropped, survivingPreCollapse, survivingPostCollapse}` counts, records `dropped_by_rule[ruleID]` on the first dropping rule, tracks `lastMutatingRuleID`, and re-fingerprints surviving sorted label pairs with `hash/maphash` into a post-rule identity map. When two or more surviving series share a post-rule fingerprint, increments `collapsed_series`, attributes collapse to `collapsed_by_rule[ruleID]` (using the colliding series' `lastMutatingRuleID`, falling back to the existing map entry's `lastMutatingRuleID` if the second series was unmutated), and collects up to 20 content-free collision examples (metric name, dropped label names, and count only; no label values).
  - **Per-metric rule outcome and affecting-rule attribution (O(1) per series, zero per-series heap allocations):** Each `CompiledStep` records its 1-based `RuleOrder` (position in `RuleSet.Rules`, matching the UI Rules table even when earlier rules are disabled). Because `len(steps) <= max_rules = 200 <= 256`, `evalOutcome` tracks `droppedStep uint16` (`stepIdx + 1`) and a fixed stack bitset `mutatedSteps [4]uint64` (`32 B`), while each per-metric accumulator holds three `[4]uint64` bitsets (`droppedSteps`, `collapsedSteps`, `mutatedSteps` = `96 B`/metric; `~19 KiB` across 200 metrics, `<= 2.4 MiB` at `max_metrics = 25,000`). On a dropped series (`!outcome.keep`), only the dropping step's bit is set in `droppedSteps` (prior mutations on discarded series are not recorded); on a surviving series (`outcome.keep`), `outcome.mutatedSteps` is bitwise-ORed into `mutatedSteps` and any attributed collapse step (`attrStep - 1`) sets its bit in `collapsedSteps`. After the single series pass completes, `PredictCompiled` materialises each metric's deterministic `RuleOutcome` (`"dropped"` if `ActiveSeries > 0 && AfterSeries == 0`, `"collapsed"` if `ActiveSeries > 0 && AfterSeries > 0 && AfterSeries < ActiveSeries`, else `"kept"`) and ordered `AffectingRules []AffectingRuleRef` by scanning the union of set bits in ascending `stepIdx` (= ascending `RuleOrder`) with per-rule action precedence `"dropped" > "collapsed" > "mutated"`. Bitset updates add ~1-2 ns/series (`< 0.2 ms` across `100,000` series), preserving the `< 250 ms` p95 `Predict` budget. `clonePrediction` deep-copies `AffectingRules`.
  - **Memoisation:** The workspace caches `Prediction` (and `AMProjection`) keyed by `(rulesRevision, seriesSetGeneration)` behind a single-flight mutex. A new `rulesRevision` (`PUT /rules`) always recomputes, so rule edits return fresh results; an `included_dpm` change recomputes DPM figures in `O(metrics)` as before, and reset always invalidates the cache. A change in `seriesSetGeneration` alone recomputes only when the cached prediction is older than `prediction_churn_interval = 15s` ([#117](https://github.com/rknightion/cardiscope/issues/117)): at `1M` series with `1%`/min churn the generation moves on almost every `5s` poll, and without this each poll would pay a full pass. Within that window the cached topology is served with live DPM, so a metric created or evicted in the last `15s` shows its pre-change `after_series`, `rule_outcome`, and `affecting_rules` (or is absent) until the next recompute. `AMProjection` follows the same rule, except that a change in the set of metrics or in a metric's type still recomputes at once. Steady-state sample updates that do not change `seriesSetGeneration` reuse the cached per-metric topology and recompute DPM and billable equivalents in `O(metrics)`.
  - **Static provenance helpers:** `CompiledRuleSet` exposes `MutatesAllLabels() bool`, `MayMutateMetricName() bool`, `MutatesLabel(name string) bool`, and `DropsMetricByNameOnly(name string) bool`. These helpers distinguish literal `$`-bearing target labels (such as `$$`-escaped names in `drop_metric_label`) from dynamic `$`-capture targets, while any dynamic `replace.TargetLabel` sets `MutatesAllLabels() == true`.
  - **Reusable query-overlay workspace:** `CompiledRuleSet.NewEvalWorkspace()` returns a per-query `*EvalWorkspace` (wrapping the existing internal relabel scratch workspace) exposing `EvalLabels(in []pipeline.LabelPair) (out []pipeline.LabelPair, keep bool, mutated bool)`. The returned `out` slice aliases workspace scratch memory until the next call (callers copy if retained), letting `internal/query` evaluate `rule_mode=after` with the same differentially verified relabel engine without recompiling regexes or duplicating relabel logic.

#### Emitters (`internal/emit`)

Package dependencies remain strictly unidirectional (`internal/api -> internal/emit -> internal/rules -> internal/catalogue`; `internal/emit` never imports `internal/api`):

1. **Alloy `prometheus.relabel` emitter (`internal/emit/alloy.go`):**
   - Accepts `AlloyOptions`:
     - `ComponentLabel string` (default `"cardiscope_drop"`, validated against `^[a-zA-Z_][a-zA-Z0-9_]*$`).
     - `ForwardTo string` (default `"prometheus.remote_write.default.receiver"`, strictly validated against `^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*\.[a-zA-Z_][a-zA-Z0-9_]*\.receiver$` to prevent Alloy configuration injection).
     - `FleetPipeline bool`, `PipelineName string` (default `"cardiscope-onboarding"`), `Matchers []string` (default `["collector.os=\"linux\""]`).
   - Deterministic control-character handling: `PipelineName` and `Matchers` **reject** (`400`) any `\r`, `\n`, ASCII control characters, or unclosed quotes in `Matchers`; `Rule.Comment` **strips** `\r`, `\n`, and ASCII control characters before rendering as a single `// <comment>` line immediately above its `rule { ... }` block.
   - Formats enabled IR rules in order in Alloy syntax (River format) with tab indentation matching `alloy fmt` byte-for-byte. When zero enabled rules exist, emits a valid empty `prometheus.relabel "<label>" { forward_to = [<forward_to>] }` block.
   - When `FleetPipeline == true`, prepends a Fleet Management header comment naming `PipelineName` and `Matchers`.
2. **Grafana Cloud Adaptive Metrics emitter (`internal/emit/adaptive.go`):**
   - Owns `AggregationRule`, `RuleExpressibility`, `ExpressibilityReport`, and `AMProjection`.
   - `EmitAdaptiveMetrics(rs rules.RuleSet, cat rules.CatalogueReader, includedDPM float64, now time.Time) ([]AggregationRule, ExpressibilityReport, AMProjection)` computes JSON rules, expressibility diagnostics, and AM cost-shape projections in one pass.
   - **Rule merging and shadowing:** Multiple `drop_metric_label` rules targeting the same `(metric, match_type)` merge into one `AggregationRule` with sorted, deduplicated `drop_labels`. If a `drop_metric` also targets the same `(metric, match_type)`, `drop: true` takes precedence and the shadowed label drop is recorded in `ExpressibilityReport`.
   - **Pipeline order and cross-specificity overlap safety:** Adaptive Metrics evaluates rules by specificity (`exact` > first matching `prefix`/`suffix`), not top-to-bottom order. If an AM-compatible rule is preceded in the Rule IR by `keep_metrics`, `keep_series`, or a `__name__`-mutating `replace`, its status is downgraded from `exact` to `warning` (`order_dependent`). If two emitted AM rules with different `(metric, match_type)` keys match the same observed metric in `cat`, both receive a `warning` (`specificity_overlap`) explaining that Alloy applies both rules sequentially whereas Grafana Cloud applies only the highest-specificity rule.
   - **Default `aggregations` by observed metric type:**
     - `counter` -> `["sum:counter"]`.
     - `gauge` -> `["sum", "count"]`.
     - `histogram` -> `["sum:counter"]` (applies to classic `_bucket` float series and PRW 2.0 native histograms; emits a `warning` if `drop_labels` includes `"le"`, which breaks `histogram_quantile()`).
     - `gauge_histogram` -> `["sum"]`.
     - `summary` -> `["sum:counter"]` on `_sum`/`_count` series (monotonic cumulative counters); quantile series (`quantile` label present) are omitted from `[]AggregationRule` and reported as `needs_aggregation_choice` until the user selects explicit `aggregations` in the UI.
     - `info`, `stateset`, `unknown` (or `prefix`/`suffix` rules matching mixed metric types) -> omitted from emitted `[]AggregationRule` and reported as `needs_aggregation_choice` until the user selects explicit `aggregations` on that rule.
   - `aggregation_interval` and `aggregation_delay` are omitted in v1 (Grafana Cloud server defaults apply).
3. **Markdown Change Summary emitter (`internal/emit/summary.go`):**
   - Owns decoupled `SummaryInput` and `SummaryMetricRow` structs (populated by `internal/api` from workspace summary and top-20 metric data) and exposes:
     `EmitSummary(in SummaryInput, rs rules.RuleSet, alloy string, am []AggregationRule) string`.

### 5. Workspace, Authentication, and Persistence (`internal/workspace`)

[#117](https://github.com/rknightion/cardiscope/issues/117) replaced the multi-session model (named sessions, TTLs, three token scopes, per-session caps) with one workspace per process. `internal/session` becomes `internal/workspace`.

#### Workspace Model

`workspace.New(opts)` creates the one `workspace.Workspace` at startup; `main.go` closes it at shutdown. It has no ID, slug, UID, TTL, or tokens. It holds:

- `StartedAt time.Time` and `LastResetAt *time.Time`.
- `IncludedDPM float64` (default `1.0`, valid range `0.01-1000.0`) and `enforceForwarding atomic.Bool` (default `false`; [Section 12](#12-in-flight-rule-enforcement-modeenforce-and-remote-write-forwarding-internalforward-internalrules-14)).
- `recordMu sync.RWMutex`: lifecycle barrier acquired `RLock` by `WorkspaceRecorder.Record` and `Lock` by `Workspace.Reset` and `Workspace.Close`, so `Catalogue` and `history.Store` drain in-flight writers without holding locks across each other.
- `Catalogue *catalogue.Catalogue` and `History *history.Store` (`nil` when `-history-retention=0s`, degraded to `storage_mode: "disabled"`, or the store failed to open; a failed open increments `cardiscope_history_disk_errors_total{op="init"}`, logs a content-free `slog.Warn`, and reports `degraded_disk_error`).
- `Rules rules.RuleSet` + `compiled *rules.CompiledRuleSet` (read via `CompiledRules() (*rules.CompiledRuleSet, uint64)`) + `RulesRevision uint64` + memoised `Prediction` and `AMProjection` cache.

A 30-second loop runs `Catalogue.Sweep` and reaps expired login cookies; background sealing and coalescing stay on `history.Manager`'s worker pool so disk I/O never stalls the sweep. Both `POST /api/v1/write` and `POST /api/v1/ingest/exposition` route Stage 5 through `Workspace.Recorder()`.

**Reset (`POST /api/v1/workspace/reset`, replaces session purge):** cancels in-flight queries and one-shot scrapes, then under `recordMu.Lock()` clears the `Catalogue` (series, value table, HLL overflow, DPM rings, downstream rejection counters) and the `history.Store` (spools and segments, `diskEvictedUntilMs`, `degradedUntil`), and sets `LastResetAt`. It keeps the rule set, `included_dpm`, interval scrape targets, and login cookies, because those are the user's work and settings, not captured data. It sets `enforce_forwarding` to `false`, because the next sender has not been reviewed against the kept rules, and it invalidates the prediction and `LabelList` caches. There is no delete; stopping the process is the only full teardown.

**Rules storage:** The rule set lives in memory on the workspace. `GET /api/v1/rules?download=true` exports `cardiscope-rules.v1.json` and `PUT /api/v1/rules` imports it; rules survive reset and are lost on restart. `max_rules = 200`.

#### Shared-Token Authentication

Authentication is off unless a token is configured through exactly one of `-auth-token <token>`, `-auth-token-file <path>`, `CARDISCOPE_AUTH_TOKEN_FILE`, or `CARDISCOPE_AUTH_TOKEN`. The token must be at least `32` bytes after trimming trailing `\r\n` (from a file) or as given (flag and environment). Setting more than one source, or a token together with `-allow-unauthenticated`, fails startup with a configuration conflict that names the sources found; there is no precedence order. The `-auth-token` value is readable by other local users through `ps` and `/proc/<pid>/cmdline`, so the file and environment forms are preferred; the owner accepts that exposure for the flag ([Single Workspace (#117)](#single-workspace-117), settled decision 1). The process keeps only the SHA-256 digest and compares digests with `subtle.ConstantTimeCompare`.

| Credential | Accepted on | Not accepted on |
| :--- | :--- | :--- |
| `Authorization: Bearer <token>` | Every route that needs auth: `POST /api/v1/write`, all `/api/v1/` workbench, `/prom/`, and scrape routes, `GET /metrics` | - |
| HTTP Basic, password = token, username ignored (for Alloy `basic_auth`) | `POST /api/v1/write` only | Every other route, so cached browser Basic credentials can never bypass CSRF |
| `cardiscope_sid` login cookie | The UI and all `/api/v1/` workbench, `/prom/`, and scrape routes | `POST /api/v1/write` and `GET /metrics` |

There is one principal: a request is either authenticated (or auth is disabled, in which case `workspace.HostGuard` still applies) or it is rejected with `401` (the UI serves only its login page). Every authenticated caller can do everything the API offers, including reset, `enforce_forwarding`, and scrape targets.

#### Fail-Closed Startup, Host Guard, Browser Login, Cookies, and CSRF

- **Fail-closed startup:**
  - Loopback hosts are `127.0.0.1`, `::1`, or `localhost` (empty host `:8080` and `0.0.0.0:8080` are non-loopback).
  - Binding any non-loopback address without a token or `-allow-unauthenticated` aborts startup with an error naming `-auth-token-file`, `-auth-token`, `-e CARDISCOPE_AUTH_TOKEN=...`, and `-allow-unauthenticated`.
  - Startup also fails when any environment variable removed by #117 is set (`CARDISCOPE_ADMIN_TOKEN`, `CARDISCOPE_ADMIN_TOKEN_FILE`, `CARDISCOPE_MAX_SERIES_GLOBAL`, `CARDISCOPE_MAX_SERIES_PER_SESSION`, `CARDISCOPE_MAX_SESSIONS`, `CARDISCOPE_DEFAULT_SESSION_TTL`), naming its replacement. Removed flags already fail as unknown flags; without this an operator who set `CARDISCOPE_ADMIN_TOKEN` on loopback would silently run without auth. `-allow-unauthenticated` stays as the explicit override for container runs published only on host loopback (CUJ 1).
- **Loopback DNS-rebinding `Host` guard (always active when auth is disabled):**
  - Whenever authentication is disabled (both loopback mode and `-allow-unauthenticated`, protecting local Docker `-p 127.0.0.1:8080:8080` runs), `workspace.HostGuard` requires every HTTP request except `GET /healthz` and `GET /readyz` to carry a `Host` header whose hostname is `localhost`, `127.0.0.1`, `::1`, or matches `-allowed-hosts` (explicit `-allowed-hosts "*"` is required to accept arbitrary hostnames without auth). Mismatches return `403 Forbidden`.
- **Browser UI login (cookie from the token):**
  - Unauthenticated `GET /` in auth mode serves the static login view (`internal/web/login.html.tmpl`) with zero workspace data; `GET /assets/*` is served unauthenticated (zero workspace data; obeys `Host` guard when auth is disabled) so the login view loads CSS and JavaScript under the strict Content Security Policy (CSP).
  - `POST /api/v1/auth/login` accepts `{"token": "..."}` (capped at `4 KiB`), returns `400` (`invalid_request`) if auth is disabled, verifies the token in constant time, creates a 32-byte random opaque cookie ID mapped in memory to its `expiresAt`, and sets `Set-Cookie: cardiscope_sid=<opaque>; HttpOnly; SameSite=Strict; Path=/` (adding `; Secure` when `-cookie-secure` is set or native TLS is active; never trusting `X-Forwarded-Proto`).
  - The cookie is an opaque ID rather than the token or a signed token-derived value, so the browser never stores the token and logout revokes one browser without touching the others. Cookie TTL is `8h`; the store is capped at `max_auth_cookies = 1,024` (oldest evicted on overflow) and swept by the 30-second loop. File-backed tokens (`-auth-token-file` and `CARDISCOPE_AUTH_TOKEN_FILE`) are polled every 30 seconds and swapped atomically without a restart (#147), revoking existing login cookies while preserving captured data and in-memory rules; an empty, unreadable, too-short, or otherwise invalid replacement file keeps the current token active and logs a warning naming `-auth-token-file` without logging token bytes. Static tokens (`-auth-token` and `CARDISCOPE_AUTH_TOKEN`) stay fixed until restart, which drops every cookie and discards all captured data and the in-memory rule set (export rules first).
  - `POST /api/v1/auth/login` uses a dedicated global token bucket (`20 req/s`, burst `40`), separate from the failed-auth limiter on `POST /api/v1/write` (`20 req/s`, burst `40`), so an Alloy fleet retrying with a stale token never locks out UI logins.
  - `GET /api/v1/auth/me` returns `401` (`code: "unauthenticated"`) when unauthenticated in auth mode, and `200` `AuthMeResponse` otherwise. `POST /api/v1/auth/logout` deletes the cookie entry and clears the cookie (`Max-Age=0`).
- **CSRF (`workspace.CSRF`) and Prometheus route browser query-DoS guard (`internal/api/prom_api.go`):** unchanged by [#117](https://github.com/rknightion/cardiscope/issues/117).
  - **Base rule (`workspace.CSRF`):** Every mutating `/api/v1/` endpoint (`POST`, `PUT`, `PATCH`, `DELETE`) except `POST /api/v1/write` and the `/api/v1/prom/` sub-tree requires either an `Authorization: Bearer <token>` header or `X-Cardiscope-CSRF: 1` (exact string `"1"`). JSON-body endpoints additionally require `Content-Type: application/json` (parsed via `mime.ParseMediaType`); `POST /api/v1/ingest/exposition` accepts `text/plain` or `application/openmetrics-text`. `SameSite=Strict` alone is not relied on, because a sibling port on the same host is same-site.
  - **Read-only Prometheus `/prom/api/v1/*` guard ([OQ6](#settled-scope-decisions)):** `POST` requires `Content-Type: application/x-www-form-urlencoded`; whenever authentication is enabled or a `cardiscope_sid` cookie is present, `Authorization: Bearer` or `X-Cardiscope-CSRF: 1` is mandatory on `POST` (`403` otherwise); whenever the cookie is the credential (`GET` or `POST`) or auth is disabled, non-same-origin browser requests are rejected (`Sec-Fetch-Site` outside `{"", "same-origin", "none"}`, `Origin: null` or malformed, or `Origin` `host:port` mismatch against `r.Host` -> `403`). All rejections use the Prometheus JSON error envelope. The embedded UI always sends `POST` with `X-Cardiscope-CSRF: 1`.
- **Probe and `/metrics` auth:** `GET /healthz` and `GET /readyz` are always unauthenticated. `GET /metrics` is unauthenticated when auth is disabled and requires the token as a **Bearer header** (never a cookie) when auth is enabled.
- **Persistence:** No durable cross-restart persistence. Active cardinality state stays in memory; rolling metric sample history (`-history-retention`, default `1h`, `0s` to disable) uses local scratch files wiped on startup, graceful shutdown, and workspace reset (see [Section 6](#6-metric-sample-history-scratch-storage-and-query-engine-internalhistory-internalquery)).
- **Content-free self-logs:** Structured `slog` JSON logs and HTTP error responses record matched route templates (never raw `r.URL.Path` or `r.URL.RawQuery`), counts, HTTP status codes, error classes, and timings only - never raw label values, sample values, raw PromQL expressions or matchers, scratch paths, or credentials.

### 6. Metric Sample History, Scratch Storage, and Query Engine (`internal/history`, `internal/query`)

This section defines the data model first, then details how it drives the spool-backed segmented scratch storage engine, PromQL query engine and rule overlay, prototype measurements, and unified process memory budget.

#### Data Model: Entities, Keys, Relationships, and Lifecycles

The data model is shaped by two constraints: (1) history retention (default `1h`, maximum `24h`) outlives `Catalogue`'s active cardinality window (`-active-window`, default `20m`) and synchronous `StaleNaN` deletions; and (2) `1,000,000` series (including 20% native histograms) in one workspace must fit inside `GOMEMLIMIT=1600MiB` and a `2 GiB` container without duplicating `Catalogue`'s in-memory string tables or stalling live ingestion.

```text
workspace.Workspace (internal/workspace; one per process, created at startup, closed at shutdown)
  |-- 1:1 --> history.Manager (scratch root, HistoryDiskBudget, seal/coalesce workers)
  |-- recordMu: RWMutex (RLock: WorkspaceRecorder.Record; Lock: Reset, Close)
  |-- 1:1 --> Catalogue (in-memory active cardinality + live metric metadata)
  |-- 1:1 --> history.Store (scratch dir: <scratch-root>/workspace/)
  |             |-- ActiveSpool (1 s2-framed sequential spool, rotated every 2m; ref-counted)
  |             |     +-- RAM: seen map[[2]uint64]uint32 + 64 KiB write buffer + block index
  |             |-- pendingSpools (<= 2 closed spools awaiting background seal; seen=nil, block index kept)
  |             +-- []SealedSegment (immutable L0/L1 .csg files, O(1) RAM envelope)
  |                   +-- canonical UTF-8 sorted sub-blocks (<= 512 series OR <= 128 KiB)
  |                   +-- chunkenc payloads + latest exemplar + Tier-1 segment postings
  +-- 1:1 --> RuleSet (ordered IR, CompiledRuleSet, rulesRevision uint64)
```

**Entities, keys, and types:**

1. **Workspace:** One per process, with no ID, slug, or UID. It owns `<scratch-root>/workspace/`. Reset keeps the directory and fences old files with `purgeGen` (files from before the reset are marked deleted and unlinked when their last reader releases them), so no reset can alias earlier scratch files.
2. **Metric (`__name__`) and Metric Metadata Ownership:** Within history, metrics are keyed by canonical UTF-8 `__name__` string (not `Catalogue`'s ephemeral `metric_id uint32`). **`Catalogue` remains the single source of truth for metric metadata (`Type`, `Help`, `Unit`)**, matching upstream Prometheus where `/api/v1/metadata` serves live scrape-pool metadata from RAM rather than persisting `Help`/`Unit` text into immutable storage blocks. Omitting `Help`/`Unit`/`Type` from `.csg` eliminates PRW 1.0 metadata duplication across decoupled packages and prevents `1.15 KiB * 96` segment bloat.
3. **Series Identity (Canonical `[]LabelPair` and `SeriesKey`):** Logical series identity is the exact sorted UTF-8 `[]pipeline.LabelPair` (always including `__name__`). Inside `.csg` files, metrics are grouped and sorted lexicographically by `__name__`, and series within each metric are ordered by canonical UTF-8 `labels.Compare` (giving `(__name__ asc, labels.Compare asc)` across metrics). Inside the hot `2m` `ActiveSpool` (which holds no label strings in RAM), series deduplication uses a deterministic **process-seeded 128-bit `SeriesKey` (`[2]uint64`)** computed from two independent `hash/maphash` seeds over length-prefixed `(len(name), name, len(value), value)` bytes (eliminating NUL-byte delimiter ambiguity on valid UTF-8, with `~10^-27` collision probability at `1M` series). During sealing, `L0 -> L1` coalescing, and cross-segment query merge (where full canonical labels are present), series identity is verified by exact canonical `[]LabelPair` comparison. Because identity is a pure function of canonical labels, a series that leaves `Catalogue` (`StaleNaN` or `20m` `Sweep`) and returns later within `24h` joins its prior history automatically with zero unbounded 24-hour dead-series map in RAM.
4. **Float Sample (`FloatSample`):** `TimestampMs int64`, `StartTimestampMs int64` (`0` when absent), and `Value float64`. Encoded bit-exact in Prometheus `chunkenc.EncXOR` (or `chunkenc.EncXOR2` when any sample in the chunk carries non-zero `StartTimestampMs`). Special IEEE-754 values (`StaleNaN` `0x7ff0000000000002`, ordinary `NaN`, `+Inf`, `-Inf`, `-0.0`) are preserved losslessly.
5. **Native Histogram (`HistogramSample`):** Retained over the full history window alongside float samples. Supports integer (`chunkenc.EncHistogram`, and `chunkenc.EncHistogramST` when any sample carries non-zero `StartTimestampMs`) and float (`chunkenc.EncFloatHistogram`, and `chunkenc.EncFloatHistogramST` when `StartTimestampMs != 0`) Prometheus native histograms, exponential schemas `-4..8`, custom explicit-bucket schema `-53` (`CustomValues`), `ZeroThreshold`, `ZeroCount`, `Count`, `Sum` (including `StaleNaN` in `Sum`), `ResetHint` (`unknown`, `yes`, `no`, `gauge`), `PositiveSpans`/`NegativeSpans`, and `StartTimestampMs`.
6. **Exemplar (Latest One per Series):** `TimestampMs int64`, `Value float64`, `Labels []LabelPair` (`<= 32` labels, `<= 512` total UTF-8 bytes). When `TimestampMs == 0`, `history.Store` substitutes `batch.ReceivedAt.UnixMilli()`; all exemplar timestamps are then validated against the same `[oooFloor, now + history_max_future_skew]` window as samples so a single future-dated exemplar cannot permanently pin the latest-1 slot (validated exemplar timestamps also contribute to segment `[minTS, maxTS]` so exemplar-only PRW 2.0 batches do not produce zero-timestamp segments). Stored per series inside `ActiveSpool` and each sealed `.csg` segment, replacing the slot when `new.TimestampMs >= cur.TimestampMs`. Across segments on query, `history.Store` keeps the single record with the highest `TimestampMs` inside `[start, end]` and `>= effective_retention_start_ms`, requiring zero separate global exemplar RAM LRU and expiring automatically with segment retention, disk eviction, and reset.

**Relationship to `Catalogue`:**

- **Package and lock decoupling:** `internal/catalogue` and `internal/history` never import each other and share zero locks or pointers. Stage 5 `WorkspaceRecorder` acquires `Workspace.recordMu.RLock()`, invokes `Catalogue.RecordWithAdmissions(ctx, eval, fwd)` (which releases all `Catalogue` locks before returning `admitted []bool`), and then invokes `history.Store.Record(ctx, eval, fwd, admitted)`.
- **Active vs expired series:** Every `ActiveSpool` and sealed `.csg` segment carries its own self-contained label definitions. When a series leaves `Catalogue` via `StaleNaN` or `20m` `activeWindow` expiry, `history.Store` requires no eviction callback and holds no dangling references. Historical queries read `ActiveSpool`, any `pendingSpools`, and overlapping sealed `.csg` segments; `POST /history/series` sets `active_in_catalogue` via O(1) `Catalogue.HasSeries` lookup for the returned page.
- **Caps and overflow (including `[sample, StaleNaN]` flood protection):** Series routed to `Catalogue`'s HLL overflow ring (`admitted[i] == false`, including unseen stale-only series) are skipped by `history.Store` (incrementing `cardiscope_history_samples_dropped_total{reason="overflow"}`). To block synthetic `[sample, StaleNaN]` floods that synchronously delete from `Catalogue` so `Catalogue.captured_series` stays `0`, `history.Manager` enforces an atomic `max_spool_series = 2 * max_series` (`2,000,000` default) on the active spool. Excess unseen series in a spool drop immediately (`cardiscope_history_samples_dropped_total{reason="series_cap"}`) rather than triggering early spool rotation.
- **Fast reset:** `Workspace.Reset()` and `Workspace.Close()` acquire `Workspace.recordMu.Lock()` and hold it only for an in-memory swap (zero disk I/O under the lock): bump `purgeGen`, cancel the store context (aborting in-flight queries, seals, and coalesces), swap `ActiveSpool`, `pendingSpools`, and `SealedSegments` to empty, release the active spool's series count, and mark every detached ref-counted file `deleted`. Each file unlinks and deducts `HistoryDiskBudget` via `Release()` once its `refCount` reaches `0`. `Workspace.Close()` (shutdown only) then waits for `liveRefs` to reach `0` before the manager wipes `<scratch-root>/workspace/`.

**Edge-case semantics:**

| Edge Case | Required Behaviour |
| :--- | :--- |
| **Late and out-of-order (OOO) samples** | Accept samples and exemplars with `ts >= max(now - min(historyRetention, 30m), diskEvictedUntilMs)` and `ts <= now + history_max_future_skew` (`10m`). Samples and exemplars outside bounds are dropped from history (incrementing `cardiscope_history_samples_dropped_total{reason="out_of_window"\|"future_skew"}` and returning total out-of-window and future-skew drop count in `ExpositionIngestResponse.history_samples_dropped_out_of_window`) while still returning `204` and exact PRW `Written` headers. Because `ActiveSpool` appends sequentially and sorts per-series observations during range-partitioned sealing (and on live spool scan), OOO samples require no separate in-RAM OOO slices. |
| **Duplicate timestamps (`ts == lastTS`) and mixed float/histogram ties** | Still counted in `Catalogue`'s `duplicate_timestamp_samples`. Within an `ActiveSpool` (and during live spool scan and sealing), observations carry an ephemeral monotonic `intraSegmentAppendOrder` so identical timestamps (including same-timestamp float-vs-histogram collisions) resolve deterministically via **last-write-wins** before writing `.csg` chunks (no single sealed `.csg` ever retains duplicate timestamps for one series). Across sealed segments (during `L0 -> L1` coalescing and cross-segment query merge), identical timestamps resolve deterministically via **last-write-wins** ordered by `segmentSeq` (with `ActiveSpool` carrying the highest sequence). Identical-value retries are idempotent; a later `StaleNaN` overwrites a prior non-stale value. |
| **Missing / zero timestamps** | Exposition text substitutes `batch.ReceivedAt.UnixMilli()` for omitted timestamps. In PRW 1.0/2.0, `TimestampMs == 0` on samples, histograms, or exemplars is replaced with `batch.ReceivedAt.UnixMilli()` inside `history.Store` (leaving `Catalogue` anomaly counters unchanged); multiple `ts == 0` samples in one batch collapse via last-write-wins. |
| **Staleness markers (`StaleNaN`)** | Stored explicitly in float (`0x7ff0000000000002`) and native histogram (`Sum == StaleNaN`) chunks. `promql.Engine` honours Prometheus staleness natively: if the latest sample within `lookbackDelta` (`5m`) is `StaleNaN`, that step emits no point, producing a gap on charts instead of flatlining. |
| **`NaN`, `+Inf`, `-Inf`** | Stored bit-exact in `chunkenc` chunks. Serialised as `"NaN"`, `"+Inf"`, `"-Inf"` in Prometheus HTTP API v1 JSON and via `JSONFloat` on `/history/series` (preventing Go `encoding/json` HTTP 500s). PromQL handles `NaN` vs `StaleNaN` and aggregation `NaN` rules natively. |
| **Counter resets** | Handled natively by `promql.Engine` (`UseStartTimestamps: true`) across float counters (`cur < prev` and `StartTimestampMs` via `EncXOR2`) and native histograms (`ResetHint` `YES`/`NO`/`GAUGE`, `StartTimestampMs` via `EncHistogramST`/`EncFloatHistogramST`, and per-bucket decrease detection for `UNKNOWN`). Gauge histograms (`RESET_HINT_GAUGE`) never trigger counter-reset adjustment. |
| **Histogram schema or bucket changes** | `chunkenc` native-histogram chunks detect schema changes, `ZeroThreshold` changes, `CustomValues` changes, or non-appendable bucket shrinks (`!appended`), starting a new sub-chunk for that series within the same segment (and splitting any chunk at `120` samples so `uint16` sample counts never overflow). On query (`rate`, `sum`, `histogram_quantile`, `histogram_fraction`), `promql` + `model/histogram` reduces exponential schemas `-4..8` to the coarser common schema and widens `ZeroThreshold` automatically. |
| **Mixed float and native histogram series** | A series may carry both float chunks and native histogram chunks inside the same segment (e.g. when an exporter enables native histograms mid-stream). The `storage.Queryable` iterator merges float and histogram sub-chunks in strictly increasing timestamp order per series (deduplicated at identical timestamps by `segmentSeq`, and `intraSegmentAppendOrder` inside the live spool), allowing Prometheus matrix responses to carry both `"values"` and `"histograms"` while a float `StaleNaN` terminates histogram lookback and vice versa. |
| **Metric type changes** | PromQL evaluates dynamically regardless of declared type; `/prom/api/v1/metadata` serves latest live metadata from `Catalogue`. |
| **High series churn** | Bounded by `Catalogue`'s series cap (`-max-series`, default `1M`) and `history.Manager`'s `max_spool_series = 2 * max_series` spool cap. Sealing partitions large spools across `min(64, ceil(series / 8,192))` contiguous metric-range buckets (`< 8 MiB` peak RAM measured at `~8k` series per bucket; `20.7-21.8 MiB` *(measured, `TestHistory1M`)* at `1M`) and caps each `L1` segment at `max_segment_series = 2 * max_series` (spilling to a second `L1` file rather than overflowing RAM), while the `10 GiB` disk cap unlinks oldest segments in O(1). |

#### Segmented Scratch Storage Engine (`internal/history`)

**Spool-backed `ActiveSpool` and single-pass `L0 -> L1` epoch coalescing:**

Prototype benchmarking (detailed in [Research and Prototype Measurements](#research-and-prototype-measurements-measured-vs-estimated)) showed that holding `250,000` mixed series (80% float + 20% 20-bucket native histograms) simultaneously in an in-RAM per-series write head consumes `158-178 MiB` `HeapInuse` even with pointer-free string slabs and a 2-minute flush window, leaving insufficient margin inside a `512 MiB` container alongside `Catalogue` and query/ingest pools. `internal/history` therefore uses a sequential scratch spool on disk for the hot write tail:

- **One ref-counted `ActiveSpool`:** The workspace writes admitted observations sequentially into a single `s2`-framed (`klauspost/compress/s2`, `64 KiB` block size, `WriterConcurrency(1)`) scratch file backed by a ref-counted `fileRef` and accounted inside `HistoryDiskBudget`. In RAM, `ActiveSpool` holds **only** `seen map[[2]uint64]uint32` (`SeriesKey -> localSeriesID` for the current `2m` spool), `metricCounts map[string]uint32` (for range-partitioned sealing; `<= 10,000` entries), a `64 KiB` write buffer, and a block index (next item) - zero duplicated string tables and zero per-series chunks in RAM (measured **`5.45 MiB`** at `100k` floats on 8 vCPU, **`14.94 MiB`** at `250k` mixed across 4 prototype sessions on 2 vCPU). On the first observation of a `SeriesKey` in the current spool, `ActiveSpool` writes one `SERIES_DEF` frame (`localID` + metric name + canonical labels); every observation writes a `FLOAT` (`21 B`), `FLOAT_ST` (`29 B`, when `StartTimestampMs != 0`), `HIST`, or `EXEMPLAR` frame. Each `Record` call flushes a self-contained `s2` frame boundary under `metaMu.Lock()`, updates an `atomic.Int64` `publishedOffset` so concurrent queries read up to `publishedOffset` lock-free via `ReadAt` without touching the writer's buffers, and updates `HistoryDiskBudget` byte reservations via **atomic counters only** (never acquiring `HistoryDiskBudget`'s mutex while holding `store.metaMu`).
- **Per-spool block index ([#110](https://github.com/rknightion/cardiscope/issues/110)):** A selector over a spool used to decode the whole spool: at `1M` series about `0.77 s` a selector, and enough CPU under the soak's query mix to push `Predict` p95 past `500 ms`. Each spool, active or pending, now keeps a block index in RAM that its writer builds, so a query decodes only the parts of the spool that hold its metrics.
  - *Writer:* `appendBatch` writes each batch grouped by metric name (a stable sort, so every series keeps its observation order; the only other visible change is which new series the `max_spool_series` cap admits first when it fills mid-batch), so one metric's frames from a batch form one contiguous *run* of the decoded stream. Before a frame would carry the open `s2` chunk past `64 KiB`, the writer flushes the chunk, so every chunk starts on a frame boundary; a frame larger than a block spans several chunks inside one run. After each flushed batch it publishes, under the index's own `RWMutex`: per metric, its runs (`8 B` each; a run that continues the previous batch's last run is merged into it) and a `256`-bit, two-probe bloom filter (64-bit FNV-1a, so it does not depend on a process seed) over the label names its series carry; per spool, the compressed and decoded offsets of each chunk start (`16 B` each). A decoded offset advances with `publishedOffset`, and `Store.Snapshot` pins it and the index with the spool.
  - *Reader:* `scanSpoolFiltered` asks the index for a plan: the runs, cut at the snapshot's decoded offset, of every metric that passes the `__name__` matchers and whose bloom filter holds every label name a positive non-name matcher needs (so `{soak_leak_canary="..."}` reads only the metrics that may carry that label). The plan's copy of the runs is charged to `QueryMemPool`. A run reader seeks to the chunk that holds each run (`s2.ReaderIgnoreStreamIdentifier`, skipping forward within the stream for gaps up to `64 KiB`) and feeds the same frame loop as the full scan. A run holds whole frames, and each series' `SERIES_DEF` sits in the same or an earlier run of its metric, so the loop's corruption checks still hold. A query whose matchers do not narrow the metrics (no `__name__` matcher and no positive non-name matcher), a plan that would read more than half the spool, and a spool whose index was dropped use the full sequential scan. The scan allocates its localID slot pages sparsely, so an indexed scan pays only for the pages of the series it reads.
  - *Memory:* The index counts in the spool's RAM estimate (`cardiscope_history_active_buffer_bytes`) and is capped at `max(1 MiB, 8 B * max_series)` a spool (`8 MiB` at `1M`). Past the cap the writer drops it, and queries over that spool scan it whole. With the active spool and up to `2` pending spools, the indexes hold at most `24 MiB` at `1M`; `TestHistory1MQuery` (`980,140` series and `8` scrapes in one spool, each batch interleaving `300` metrics series by series) measured `3.7 MiB` for one spool.
  - *Unchanged:* the spool file format (still `s2` framing with `64 KiB` blocks; chunks are a little smaller and more numerous) and the seal output: the seal decodes the whole stream as before, and `TestSealOutputIndependentOfBatchOrder` seals the same `9,200` series, written in two orders through the range-partitioned path with a skewed metric, to identical bytes.
  - *Measured* (`TestHistory1MQuery`, `just bench-load-1m`, 2026-12-07, a shared 8 vCPU arm64 Linux host, `GOMAXPROCS=4`): one selector `769 ms` before and `0.14 ms` after; `16` queries of the soak's mix from `4` workers p95 `1.596 s` before and `17.8 ms` after; `QueryMemPool` peak `16.0 MiB` before and `3.8 MiB` after.
- **Non-blocking rotation, scaled disk-budgeted spools, and backpressure:** `ActiveSpool` rotates immediately under brief `metaMu.Lock()` (swapping in a fresh empty spool, nilling `closedSpool.seen` immediately so `pendingSpools` hold zero series-map RAM, releasing its `max_spool_series` reservation, and enqueueing the ref-counted closed spool into `pendingSpools`) when any of:
  1. Spool age reaches `history_spool_interval` (`2m`), OR
  2. Compressed spool bytes reach `effectiveSpoolMaxBytes = clamp(effectiveDiskCap / 4, 1 MiB, max(16 MiB, 256 B * max_series))` (`16 MiB` up to `65,536` series; `~244 MiB` at `1M` when the disk cap allows), OR
  3. Uncompressed spool bytes reach `4 * effectiveSpoolMaxBytes` (`<= 64 MiB` up to `65,536` series, `~977 MiB` at `1M`; bounding `s2` decompression blowup during sealing when repetitive labels compress `10x-50x`).

  *Sizing one spool for `1M` series ([#117](https://github.com/rknightion/cardiscope/issues/117), est.):* every spool writes one `SERIES_DEF` frame (`~300 B`) per series it sees plus `~8` sample frames (`21 B` each) per series per `2m`, so a `1M`-series spool reaches `~450 MiB` uncompressed and `~100 MiB` compressed by age. The former fixed `16 MiB` / `64 MiB` triggers were sized for `<= 62,500` series per session spool; at `1M` in one spool they would rotate every few seconds, rewrite every series' labels into each `L0`, and break the `<= 96` `L1` bound. Scaling the triggers with `max_series` keeps rotation on age, one `L0` per spool, and `<= 8` `L0` per `15m` epoch. The active spool plus `history_max_pending_spools` stays within `3/4` of the disk cap by the `effectiveDiskCap / 4` term. `TestHistory1M` (build plan PR 3) checks rotation reason `age`, `L0` count per epoch, and peak seal RAM.

  `history.Store.Record` **never sleeps waiting on disk seals or eviction** while holding ingest permits, `recordMu.RLock()`, or `metaMu`. The store allows at most `history_max_pending_spools` (`2` when `effectiveDiskCap > 128 MiB`, `1` when `<= 128 MiB`) pending closed spools awaiting seal; if sustained disk stalls fill all pending slots, new history observations drop immediately (`cardiscope_history_samples_dropped_total{reason="seal_backpressure"}`) while `POST /api/v1/write` continues returning `204`.
- **Contiguous metric-range streaming seal (`history_max_concurrent_seals = 2`):** A 2-goroutine background `history.Manager` worker pool seals each closed `ActiveSpool` into an immutable `L0` `.csg` segment (`~228 ms` for `62.5k` mixed series on `GOMAXPROCS=2`).
  - If the spool holds `<= 8,192` series, the sealer sorts and encodes in memory directly in one pass.
  - Above `8,192` series, the sealer sorts `metricCounts` lexicographically by `__name__`, computes `min(64, ceil(series / 8,192))` **contiguous ascending output-order range partitions** (`8` at `62.5k` series as measured, `64` of `~15,600` series at `1M`; splitting any skewed metric exceeding `8,192` series by sorted canonical label prefix), routes spool frames into those pre-ordered temporary partition files (accounted in `HistoryDiskBudget`) in one streaming pass, and processes partitions `0, 1, ...` strictly one at a time (`< 8 MiB` peak transient RAM measured at `~8k` series per partition; `20.7-21.8 MiB` *(measured whole-seal `HeapInuse` growth, `TestHistory1M`)* at `~15,600`, and `<= 32 MiB` *(est.; not measured)* at `~31k` when churn fills `max_spool_series = 2M`). A metric with more than `8,192` series in the spool is split at label-set quantiles taken from a `4,096`-entry reservoir sample of that metric's canonical label sets, gathered in the routing pass (`<= ~2 MiB`), so a `1M`-series metric never holds all its label sets in RAM; sub-ranges are therefore near-equal rather than exact. A seal with more than `8` partitions holds both `history_max_concurrent_seals` slots, so at most one runs at a time (`~15 s` *(measured on 8 vCPU)* at `1M`, inside the `2m` spool interval). No single scan decodes more than `8 MiB`, as the scan accounts its own allocations: a partition (or a spool at or under `8,192` series) that needs more, such as one dense with native histograms, is first split again by its estimated decoded bytes into smaller temp files (at most `4` levels deep; one series larger than the budget is decoded whole), which changes neither series order nor segment bytes. `TestHistory1M` measured `18-25 MiB` seal `HeapInuse` growth with the budget against `~50 MiB` without it, and the extra passes over the split partitions took one `1M` seal from `~9 s` to `~15 s` on 8 vCPU.
  - Within each partition, metrics are grouped in ascending `__name__` order and series within each metric are sorted in canonical UTF-8 `labels.Compare` order (yielding `(__name__ asc, labels.Compare asc)`), deduplicated at identical timestamps by `intraSegmentAppendOrder`, split into `<= 120`-sample `chunkenc` chunks (`EncXOR`, `EncXOR2`, `EncHistogram`, `EncHistogramST`, `EncFloatHistogram`, `EncFloatHistogramST`), and streamed directly into `seg-<seq>.csg.tmp` (`fsync`-free `Close` -> `os.Rename`). Under `metaMu.Lock()`, the sealer checks `purgeGen`; if unchanged, it appends the new `L0` `.csg` (carrying the spool's monotonic `segmentSeq`) into `SealedSegments`, removes the closed spool from `pendingSpools`, and marks the spool `deleted` so `Release()` unlinks it and deducts `HistoryDiskBudget`. If `purgeGen` changed during seal, the sealer unlinks `.tmp` and discards it.
- **Wall-clock epoch single-pass `L0 -> L1` coalescing:** To prevent unbounded `2m` segment fan-in over `24h` without cascading `O(N^2)` re-merges or broken last-write-wins order under clock skew, every `L0` segment is tagged with its **server wall-clock ingest epoch** (`ingestEpochID = floor(spoolCreatedAt / 15m)`). Once an ingest epoch closes (`now >= (ingestEpochID + 1) * 15m + 30s` and all spools opened in that epoch have sealed), a background worker coalesces contiguous `segmentSeq` runs of `<= 8` `L0` `.csg` files in that epoch via **one streaming k-way merge** (ordered by `(__name__ asc, labels.Compare asc)`, deduplicating overlapping timestamps by `segmentSeq`), assigning `L1.segmentSeq = max(input.segmentSeq)` and writing one immutable `L1` `.csg` block (`<= 8 MiB` scratch RAM; if an epoch exceeds `max_segment_series = 2 * max_series`, it spills to a second `L1` file). `L1` blocks are **never re-merged**, preserving exact cross-segment `segmentSeq` last-write-wins order across arbitrary OOO or `+10m` skewed samples, bounding write amplification to `2x`, and keeping steady-state sealed history at `<= 96` `L1` blocks across `24h` (`4` across `1h`).

**On-disk `.csg` v1 format, `O(1)` RAM envelopes, and safe I/O:**

Every `.csg` file is immutable, mode `0600`, little-endian, and read exclusively via `io.ReaderAt` (`pread`) with **no `mmap`** (avoiding Linux cgroup mmap RSS inflation, `vm.max_map_count` limits, `SIGBUS` on `ENOSPC`, and Windows open-file deletion failures). Core format and I/O invariants:

- **Canonical metric/series order and `128 KiB` sub-blocks (`<= 512` series OR `<= 128 KiB` uncompressed):** Inside each `.csg` file, metrics are grouped and sorted lexicographically by `__name__`, and series within each metric (where `__name__` is identical for every series) are sorted in canonical UTF-8 `labels.Compare` order, giving `(__name__ asc, labels.Compare asc)` across the file. Because `labels.Compare` compares label pairs lexicographically by label name and treats `__name__` like any other label, label names sorting before `_` (ASCII `95`, such as `0`, `A`, or `Zone`) can cause `(__name__ asc, labels.Compare asc)` to disagree with pure `labels.Compare` across distinct metrics. Consequently: (1) single-metric scans (one `__name__`) are already in strict `labels.Compare` order directly from sub-blocks with zero re-sorting; (2) cross-metric `POST /history/series` pagination uses `(__name__ asc, labels.Compare asc)` directly, streaming metric-by-metric in `O(limit)` memory; and (3) multi-metric PromQL `Select(sortSeries=true, ...)` merges/sorts matched metrics into strict `labels.Compare` order inside `internal/query` (see [Query Engine and Rule Overlay](#query-engine-and-rule-overlay-internalquery)). Any metric exceeding `512` series or `128 KiB` uncompressed sub-index bytes (matching Zstd's `128 KiB` window; a single wide series exceeding `128 KiB` occupies its own sub-block) splits into sequential range-aligned sub-blocks. A `ScanSeries` k-way merge pins at most `4 MiB` of decoded sub-index bytes across all of its segment cursors whatever the segment count (`QueryMemPoolSessionBytes / 6` today, split equally per cursor; build plan PR 1 makes `4 MiB` a fixed constant before it raises the per-session query sub-cap to the global value): a sub-index larger than its cursor's share is held as a compact window of consecutive series (only the symbols they reference, charged exactly) and refilled from disk as the merge advances, so a `96`-segment `24h` merge of wide metrics no longer pins `~96 x 128 KiB` ([#99](https://github.com/rknightion/cardiscope/issues/99)). Each sub-block carries raw `chunkenc` payloads (no per-chunk CRC32C overhead on self-written scratch files) and a Zstd sub-index containing a sorted local symbol table and fixed-width series descriptors (label `symID` slice ref, `lastTimestampMs int64`, chunk descriptor slice with relative `uint32` offset, and optional latest exemplar). No per-sub-block inverted postings are stored (linearly scanning `<= 512` integer-ID descriptors already in RAM completes in microseconds and saves ~12% disk).
- **Tier-1 cardinality-bounded cross-metric postings:** Each `.csg` carries a Zstd segment postings block (`<= 2 MiB` uncompressed write cap, `<= 4 MiB` read cap) mapping `labelName -> []metricOrd` for all labels, plus exact `(labelName, labelValue) -> []metricOrd` only for labels with `<= 256` distinct values in the segment (avoiding duplicating `100k` high-cardinality values outside metric sub-indexes while pruning cross-metric filters such as `{job="api", env="prod"}` without scanning sub-indexes). If a segment's TOC approaches `3.5 MiB` uncompressed (`4 MiB` read cap), the writer spills to the next segment so writes never trip read caps.
- **`O(1)` resident RAM envelopes and query-scoped `SegmentReader`:** In RAM, each sealed segment keeps only a fixed `~128 B` envelope (`id, segmentSeq, path, level, minTS, maxTS, wallSealedAtMs, tocOff, tocLen, tocCRC, postOff, postLen, postCRC, fileSize, metricCount, refCount, deleted` - measured **`1.61 MiB` HeapInuse** for `3,072` segments covering `25,000` metrics). Rather than a process-wide FD cache (which adds shared locks and pins deleted inodes) or re-opening a file on every chunk read, each active query `Snapshot` owns a **query-scoped `SegmentReader`** holding at most `8` open `.csg` file descriptors at a time (`<= 32` query FDs across `max_concurrent_queries = 4`), closing files as the merge cursor advances and closing all remaining handles deterministically in `Snapshot.Release()`. Because `ReadChunks` is series-major (one call per series, each touching every segment), each pinned segment also keeps one read-ahead window over its current sub-block's chunk section (`<= 2 MiB` per snapshot in total, `<= 64 KiB` per segment, charged to `QueryMemPool`, dropped under pool pressure and at the start of every `ScanSeries`), so consecutive series are served from memory instead of reopening each of `96` segments through the `8`-FD cap for every series. Combined with one active spool and `<= 2` pending spools, `<= 18` concurrent seal/coalesce FDs (`history_max_concurrent_seals = 2`; `<= 66` while one seal of more than `8` partitions holds both slots), and `<= 64` ingest HTTP sockets, total process FDs stay bounded under `<= 256`. Every scratch file (`ActiveSpool`, `pendingSpools`, seal temp files, `SealedSegments`) uses one ref-counted `fileRef` where `Release()` is the sole `os.Remove` and `HistoryDiskBudget` deduction owner (once `refCount == 0 && deleted`), and a store-level `liveRefs` counter ensures `<scratch-root>/workspace/` is removed at shutdown only after all detached files have closed.
- **Shared low-memory `zstd` codec pool and per-section integrity:** `history.Manager` owns a process-wide `sync.Pool` of `klauspost/compress/zstd` encoders/decoders configured with `WithEncoderConcurrency(1)`, `WithWindowSize(128<<10)`, `WithDecoderConcurrency(1)`, `WithDecoderMaxWindow(128<<10)`, and `WithDecoderMaxMemory(32<<20)` (keeping total process-wide `zstd` RAM under `1 MiB` instead of default `~64 MiB` per instance). Three coarse Castagnoli CRC32C checksums per `.csg` (TOC, Tier-1 postings, and each Zstd sub-index) plus per-section uncompressed byte caps (`4 MiB` TOC, `4 MiB` postings, `4 MiB` sub-index) validate scratch reads and prevent Zstd memory bombs. Corrupt scratch segments are skipped, increment `cardiscope_history_disk_errors_total{op="read"}`, log a content-free `slog.Warn`, and attach a Prometheus warning.
- **Atomic lock-free query `Snapshot(mint, maxt)`:** Under brief `metaMu.RLock()`, `history.Store` acquires ref-counts on all overlapping sealed `.csg` segments, `pendingSpools`, **and** the current `ActiveSpool` (reading its `publishedOffset.Load()` atomically with zero disk I/O or buffer mutation under `RLock`), guaranteeing queries never race with `Record()`, never hit `ENOENT` during rotation or purge, and never miss observations across `ActiveSpool -> pendingSpools -> SealedSegments` transitions.

**Retention, disk cap (`10 GiB` default), and eviction:**

- **Time-window retention (`-history-retention`, default `1h`, valid `0s` or `5m..24h`):** Every `30s`, `history.Manager` marks any sealed segment with `seg.maxTS < now - historyRetention` for deletion. Query storage reads clip `mint = max(mint, effective_retention_start_ms)` while preserving the caller's range step grid (returning an empty `200` if `end < effective_retention_start_ms`).
- **Disk cap (`-history-max-disk-bytes`, default `10 GiB` = `10,737,418,240 B`, valid `64 MiB..100 GiB`):**
  - *Justification from measured prototype figures:* At `250,000` global series at `15s` intervals (`16,667 samples/s`, `60M samples/hr`, `1.44B samples/24h`): monotonic counter workloads (`2.77 B/sample`) use `~160 MiB/hr` (`~3.7 GiB/24h`), and mixed 50% irregular-counter + 50% noisy 3-decimal gauge workloads (`5.12 B/sample`) use `~300 MiB/hr` (`~6.9 GiB/24h` at 250k, which fits inside `10 GiB`, and `~2.8 GiB/24h` at 100k, leaving `~7.2 GiB` spare for native histograms). Native histograms with 20 buckets (`13.02 B/hist` at `5m`, `10.76 B/hist` at `15m`) at `100k` series at `15s` intervals use `~250-300 MiB/hr` (`~34-40h` inside `10 GiB`). `10 GiB` covers the `1h` default with `~32x` headroom and full `24h` for mixed `100k-250k` workloads; at `1M` series (`66,667 samples/s`) the float rate gives `~1.1 GiB/h`, a lower bound *(est.)* because `20%` native histograms and the per-`L0` label rewrite of `1M` series add more, so `10 GiB` covers roughly `6-9h`. **Kubernetes `ephemeral-storage` caveat:** on Kubernetes, a `10 GiB` default can trip pod `ephemeral-storage` eviction because the `80%` free-space clamp sees the node's disk, not the pod's `ephemeral-storage` limit; set `-history-max-disk-bytes` explicitly below the pod's limit or mount a sized volume.
- **Unified oldest-first `HistoryDiskBudget` (lock-free atomic accounting on `Record`; strict lock order `HistoryDiskBudget.mu -> store.metaMu` for eviction):**
  - **Every scratch file** - `ActiveSpool` writes (reconciled per `64 KiB` flush block), `pendingSpools`, seal range-partition temp files, and `.csg.tmp` outputs - reserves bytes in `HistoryDiskBudget` (rounded up to `4 KiB` blocks) and reconciles actual stat size on rename/close. `Record`'s disk-budget reservation (and `fileRef.Release()`'s post-unlink deduction) uses **atomic accounting only** (`atomic.Int64` used/reserved byte counters) and takes **no** `HistoryDiskBudget` mutex while holding `store.metaMu`. The workspace may use up to `100%` of `effectiveDiskCap`.
  - **Acyclic background eviction:** All eviction executes exclusively on `history.Manager`'s background worker, which serialises eviction under `HistoryDiskBudget.mu` and then inspects/marks candidate segments under `store.metaMu` (`HistoryDiskBudget.mu -> store.metaMu`). Because `history.Store.Record()` never acquires `HistoryDiskBudget.mu` under `store.metaMu`, AB-BA deadlocks are structurally impossible. Whenever `diskUsed + pendingReserved > effectiveDiskCap` (triggered on segment seal/coalesce or asynchronously when spool growth crosses `90%` of `effectiveDiskCap`), the worker acquires `HistoryDiskBudget.mu` and marks the oldest non-deleted sealed segment (oldest `maxTS`, excluding source segments pinned by an active coalescing pass), repeating until under cap or no evictable segments remain. The former fair-share rule across sessions is removed by [#117](https://github.com/rknightion/cardiscope/issues/117). File bytes are deducted from the atomic counters exclusively when `fileRef.Release()`'s `os.Remove` succeeds.
  - **`effective_retention_start_ms` and `effective_retention_seconds` calculation:** The store maintains a monotonic `diskEvictedUntilMs` watermark updated on disk-cap eviction to `max(diskEvictedUntilMs, min(evictedSeg.maxTS, evictedSeg.wallSealedAtMs, nowMs))` (bounding by both `wallSealedAtMs` and `nowMs` so sender-supplied `+10m` future-skewed timestamps inside an evicted segment can never eclipse still-retained newer segments or poison real-time ingest).
    - `effective_retention_start_ms` is `null` if the workspace has zero retained samples; otherwise `min(nowMs, max(nowMs - historyRetentionMs, diskEvictedUntilMs, oldestRetainedSampleMs))`.
    - `effective_retention_seconds` is `0` when `effective_retention_start_ms` is `null`; otherwise `max(0, int((nowMs - *effective_retention_start_ms) / 1000))`.
    - `truncated_by_disk_cap` is `true` whenever `diskEvictedUntilMs > nowMs - historyRetentionMs` (clearing once the watermark falls behind the time window or on reset). Note that `diskEvictedUntilMs` is monotonic; before eviction occurs, `oldestRetainedSampleMs` may move earlier if late OOO samples (`<= 30m` old) arrive.

**Unified scratch-directory safety, wipe-on-start/shutdown, containers, and `ENOSPC`:**

1. **Unified lockfile + sentinel + verified leaf `O_NOFOLLOW` + `os.OpenRoot` model:**
   - **OS primitives (`golang.org/x/sys`):** Reuse `golang.org/x/sys/unix` (`Flock`, `Statfs`, `O_NOFOLLOW`) and `golang.org/x/sys/windows` (`LockFileEx`, `UnlockFileEx`, `GetDiskFreeSpaceExW`) already present in `prometheus/prometheus`'s module graph instead of hand-rolled DLL wrappers or raw syscall aliases (supporting the released platforms: Linux, macOS/`darwin`, and Windows). Because Go's `os.OpenRoot(dir)` follows symlinks in `dir` itself (only confining traversals *below* the opened root), startup opens the leaf directory explicitly with `O_RDONLY|O_DIRECTORY|O_NOFOLLOW` and verifies `fstat` (non-symlink leaf, not rejecting OS parent symlinks such as macOS `/tmp -> /private/tmp`) before handing the verified path to `os.OpenRoot`.
   - **Default (`-data-dir == ""`):** Uses `<os.TempDir()>/cardiscope-uid-<euid>/run-<uuid>/` on Unix (`<os.UserCacheDir()>/cardiscope/run-<uuid>/` on Windows), verifying that `<temp>/cardiscope-uid-<euid>` itself is non-symlink, owned by `os.Geteuid()`, and mode `0700` (`mode & 0077 == 0`) before: (1) creating `run-<uuid>/` (`0700`), (2) opening and acquiring the exclusive non-blocking `.cardiscope.lock` (`flock`/`LockFileEx`) inside it **first**, and (3) **then** writing the `.cardiscope-scratch` sentinel (`{"magic":"cardiscope-scratch-v1","pid":...}`). Acquiring `.cardiscope.lock` before writing `.cardiscope-scratch` guarantees that another concurrently starting instance scanning sibling `run-*` directories can never see a valid sentinel before the lock is held and sweep a directory that is still being set up. After locking and writing its own sentinel, `history.Manager` scans sibling `run-*` directories owned by `euid`: any sibling whose `.cardiscope.lock` can be acquired non-blockingly and whose `.cardiscope-scratch` sentinel matches is wiped via `os.OpenRoot` (closing `.cardiscope.lock` strictly before removing `run-<uuid>/` so Windows never fails with `ERROR_SHARING_VIOLATION`), reclaiming crashed or `SIGKILL`/OOMKilled leftovers while leaving parallel live `cardiscope` instances and tests untouched. Graceful shutdown awaits the workspace store's workers (`liveRefs == 0`), unlocks and closes `.cardiscope.lock`, and removes `run-<uuid>/`.
   - **Explicit `-data-dir <path>`:** Creates missing leaf directories with `0700`, verifies the leaf path via `O_NOFOLLOW` + `fstat` (rejecting a symlink `-data-dir`), and opens via `os.OpenRoot`. Opens and acquires the exclusive non-blocking `.cardiscope.lock` **first** (failing fast if another live process holds it), and **only then** inspects `<data-dir>` and checks or writes the `.cardiscope-scratch` sentinel: startup proceeds **only** if `<data-dir>` is empty (at most `.cardiscope.lock`) or holds a valid `.cardiscope-scratch` sentinel; if foreign files exist without a valid sentinel, startup aborts fail-closed without deleting any foreign files (removing a newly created `.cardiscope.lock` only). Once verified, startup writes/refreshes `.cardiscope-scratch`, wipes every entry of `<data-dir>` other than `.cardiscope.lock` and `.cardiscope-scratch` via `os.OpenRoot` (so a `sessions/` tree left by a crashed pre-#117 build is removed too), and creates/enforces `0700` on `<data-dir>/workspace/` (allowing Docker named volumes or Kubernetes `emptyDir` mountpoints created `0755`/`0775` with `fsGroup` ownership as long as `cardiscope` can write its lockfile, sentinel, and `0700` `workspace/` child). Graceful shutdown wipes `<data-dir>/workspace/` via `os.OpenRoot` and closes `.cardiscope.lock` (leaving `<data-dir>` itself intact).
2. **Read-only containers (`distroless:nonroot`) and cross-platform free-space / Linux `tmpfs` clamping:**
   - `Dockerfile` pre-creates `/var/lib/cardiscope` (`0700`, owned by `65532:65532`) in the `build` stage and copies it into `distroless:nonroot` via `COPY --from=build --chown=65532:65532` so named volumes mounted there start writable by `nonroot`.
   - Explicit `-data-dir` unwritable (or `< 64 MiB` free space on the target filesystem) -> **fail closed** at startup with an error naming the cause (`unwritable` or `< 64 MiB` free) and `-history-retention=0s`.
   - Unset `-data-dir` unwritable (`EROFS`/`EACCES`, e.g. `docker run --read-only` without a scratch mount, or `< 16 MiB` free space; [OQ5](#settled-scope-decisions)) -> degrade to `storage_mode: "disabled"` (`enabled: false`, `Workspace.History == nil`), log a startup `slog.Warn` naming `-data-dir` and `-history-retention=0s`, report `degraded_disk_error: "dir_unwritable"` via `(*history.Manager).Status(now)`, and keep `/readyz` `200 OK`.
   - On startup, free-space detection runs across Linux, macOS (`darwin`), and Windows:
     - On Linux, if `TMPFS_MAGIC` (`0x01021994`) is detected and `-history-max-disk-bytes` was not explicitly set by flag or env (`!cfg.HistoryMaxDiskSet`), log a `slog.Warn` warning that RAM-backed `tmpfs` counts against container cgroup memory and clamp `effectiveDiskCap = min(64 MiB, 50% of free space)`.
     - On all non-`tmpfs` filesystems (and on `tmpfs` when `-history-max-disk-bytes` was set explicitly), clamp `effectiveDiskCap = min(configuredCap, 80% of free space)` (logging `slog.Warn` if clamped; if `< 64 MiB` free on explicit `-data-dir`, fail closed). Note that on Kubernetes, `statfs` observes the node's filesystem free space rather than the pod's `ephemeral-storage` limit, so the `10 GiB` default can trip pod `ephemeral-storage` eviction unless `-history-max-disk-bytes` is set explicitly below the pod limit.
3. **Minimal runtime `ENOSPC` / `EDQUOT` / `ERROR_DISK_FULL` / `EIO` degradation and recovery:**
   - **Sealing `ENOSPC`/`EDQUOT`/`ERROR_DISK_FULL` (`112`):** Unlink any `.tmp`/partition temp files, invoke `HistoryDiskBudget` eviction on the background worker to reclaim `2x` needed bytes, and retry the seal once. On coalescing `ENOSPC`, unlink `.tmp` and preserve the existing `L0` segments intact.
   - **Spool-write `ENOSPC` (non-blocking, deadlock-free):** Release `store.metaMu` without running eviction inside `Record`, signal the background worker to run eviction, drop the batch's history samples (`reason="disk_degraded"`), and keep `POST /api/v1/write` returning `204`.
   - **Immediate `EIO` or exhausted `ENOSPC` retry:** `EIO` does not retry; both failed `ENOSPC` retry and `EIO` discard any unsealable closed spool, set global `degradedReason` (`"disk_full"` or `"io_error"` - fixed enum, never raw `os.PathError` paths) and `degradedUntil = now + 30s` (`history_enospc_backoff`), increment `cardiscope_history_disk_errors_total{op="seal"}`, log a rate-limited content-free `slog.Warn`, keep `POST /api/v1/write` returning `204` and `/readyz` `200 OK`, and fast-path drop incoming history samples (`reason="disk_degraded"`) until `now >= degradedUntil` (or `Workspace.Reset()` resets `degradedUntil` to `0`).
   - **Recovery probe (`probing atomic.Bool`):** Once `now >= degradedUntil`, one writer/worker claims `probing.CompareAndSwap(false, true)`, checks `statfs` `freeBytes >= 2 * effectiveSpoolMaxBytes`, and attempts a normal spool write/seal; on success it clears `degradedReason`, and on failure it advances `degradedUntil = now + 30s`.

#### Query Engine and Rule Overlay (`internal/query`)

**Embedded `prometheus/promql` over memory-bounded `storage.Queryable`:**

Under [OQ3](#settled-scope-decisions), `internal/query` embeds `github.com/prometheus/prometheus/promql.Engine` (`v0.316.0`) over a `storage.Queryable` adapter backed by `history.Store` (and wraps `promql/parser.NewParser(parser.Options{}).ParseExpr` + `parser.ExtractSelectors` so `internal/api` carries zero direct `prometheus/*` imports):

- **Upstream PromQL with zero TSDB Head RAM:** Supports instant queries, range queries, binary arithmetic (`rate(errors[5m]) / rate(requests[5m])`), vector matching, `rate`/`irate`/`increase`/`delta`/`*_over_time`, aggregations (`sum`/`avg`/`min`/`max`/`count`/`topk`/`bottomk`/`quantile` with `by`/`without`), Prometheus 3.x UTF-8 quoted selectors (`{"http.req", "a/b"="c"}`), and native histogram PromQL (`histogram_quantile`, `histogram_count`, `histogram_sum`, `histogram_avg`, `histogram_fraction`, schema reduction, `ZeroThreshold` widening, custom `-53` bounds).
- **Series ordering for `storage.Querier.Select(sortSeries=true, ...)`:** `history.ReadSnapshot.ScanSeries` streams metric-by-metric in `.csg` order `(__name__ asc, labels.Compare asc)`. When a PromQL selector matches a single `__name__` (and `rule_mode=before`, or `rule_mode=after` without label mutation), `ScanSeries` is already in strict `labels.Compare` order directly from sub-blocks with zero re-sorting. When `Select(sortSeries=true, ...)` matches multiple metrics (where label names sorting before `_`, ASCII `95`, such as `0`, `A`, or `Zone`, make `(__name__ asc, labels.Compare asc)` differ from pure `labels.Compare`) or when `rule_mode=after` mutates labels, `internal/query` (`Queryable` / `RuleOverlayQueryable`) merges/sorts the matched series into strict `labels.Compare` order as upstream `promql.Engine` expects (charging merge/sort label headers to `QueryMemPool`).
- **Single target:** Every query constructs a `Queryable` bound to `Workspace.History` (with snapshotted `(compiledRuleSet, rulesRevision)` passed in by `internal/api` from `Workspace.CompiledRules()` when `rule_mode=after`, keeping the package DAG unidirectional).
- **Query execution bounds and resident memory safety (bounded by fixed caps that do not grow with series):**
  - `promql.EngineOpts`: `MaxSamples = 1_000_000` (reconciling `query_max_series_limit (500) * query_max_steps (1,200) = 600,000` and routine multi-thousand-series range aggregations while bounding `promql` eval float scratch to `~16-24 MiB`), `Timeout = 15s` (`15s` below `http.Server.WriteTimeout: 30s`), `LookbackDelta = 5m`, `EnableAtModifier = true`, `EnableNegativeOffset = true`, `UseStartTimestamps = true`.
  - **Concurrency, resident scratch pool, and native-histogram bucket guard (reusing `internal/limit`):** `max_concurrent_queries = 4` (`limit.CountSemaphore`) plus `query_mem_pool_bytes = 32 MiB` (`limit.BytePool`). `QueryMemPool` charges **strictly resident buffers we own and release deterministically** (`.csg` TOC, postings, sub-index, and chunk scratch released as each sub-block cursor advances, `ActiveSpool` live-scan buffers, `RuleOverlay` collapse buffers, and matched-series label headers - zero cumulative per-sample charging). In addition, the `chunkenc.Iterator` wrapper enforces a per-query native-histogram bucket counter (`query_max_histogram_buckets = 2,000,000`, `~16 MiB` of decoded histogram buckets) so wide 1,024-bucket native histograms cannot bypass `MaxSamples`. Exhausting `QueryMemPool` or `query_max_histogram_buckets` aborts immediately (`422` `execution` on `/prom/api/v1/*`, `422` `query_limit_exceeded` on `/history/series`). All 8 query endpoints (`/prom/api/v1/*` and `POST /history/series`) share `max_concurrent_queries`, `QueryMemPool`, and `query_timeout`, checking `context.Context` cancellation inside every decode loop.
  - **Step, series, and raw native-histogram output caps:**
    - `query_max_steps = 1,200`: range queries where `(end - start)/step + 1 > 1,200` return `400` (`bad_data`).
    - Output series `limit` parameter (`0` treated as omitted/default for Prometheus client compatibility; `< 0` or `> 500` -> `400` `bad_data`): defaults are `50` on `/query` and `/query_range` (`query_default_series_limit = 50`), `100` on `/query_exemplars`, and `500` on `/series`, `/labels`, `/label/{name}/values`, and `/metadata` (max `500` everywhere). On `/query` and `/query_range`, `limit` applies **post-evaluation** (preserving exact `sum`/`avg`/`topk` aggregates), sorting output series deterministically by canonical `labels.Compare` order (unless the query uses `topk`/`bottomk`/`sort`/`sort_desc`), truncating to `limit`, and annotating with Prometheus `warnings: ["result truncated to limit; total matched series: N"]`.
    - **Raw native histogram response guardrail (both `/query` and `/query_range`):** When an instant or range query returns raw native histogram bucket arrays (rather than scalar `histogram_quantile`/`histogram_sum`/`histogram_count`), apply an explicit caller `limit <= 10` first (so `limit=5` succeeds), then enforce `query_max_histogram_series = 10`, `query_max_histogram_steps = 120` (on `/query_range` only), and a streaming `8 MiB` JSON response cap (`query_max_histogram_response_bytes = 8 MiB`). Exceeding any cap aborts with `422` (`execution` on `/prom/api/v1/*`, with guidance to use `histogram_quantile()` or narrower label filters) so raw multi-series histograms cannot allocate an unbounded JSON payload.
- **Content-free query errors and logs:** All `promql` parse and execution errors (including upstream runtime errors such as duplicate labelset, many-to-many vector matching, and invalid selector regex, which otherwise interpolate raw `{label="value"}` pairs in `err.Error()`) are mapped solely by Go error type / sentinel to static content-free strings - never forwarding `err.Error()` to HTTP responses or `slog`.

**Before and after rule overlay (`rule_mode=before|after`):**

Because `history.Store` records raw pre-rule ingress data, operators can toggle `rule_mode=before` (default) and `rule_mode=after` on Prometheus query, series, labels, label-values, and exemplars endpoints as well as `POST /history/series` (`/prom/api/v1/metadata` ignores `rule_mode` and returns live pre-rule `Catalogue` metadata):

1. **Atomic rule snapshot:** At query start, `internal/api` snapshots `(compiledRuleSet, rulesRevision)` via `Workspace.CompiledRules()` and passes it into `internal/query`. Edits mid-query never mix rule revisions.
2. **Sound static positive-matcher pushdown:** Using `CompiledRuleSet.MutatesAllLabels()`, `MayMutateMetricName()`, `MutatesLabel(name)`, and `DropsMetricByNameOnly(name)`:
   - If `MutatesAllLabels() == true` (any enabled `replace` has a dynamic `$` `TargetLabel`), push down no label matchers and scan segment metric headers directly.
   - Otherwise, skip metrics dropped by leading `__name__`-only rules, and push down only **positive** matchers (`=` with non-empty value, or `=~` where `!re.MatchString("")`) on unmutated labels (`!MutatesLabel(name)`) to `.csg` metric directories and Tier-1 segment postings. Negative (`!=`, `!~`) and empty-matching matchers are always evaluated per series after reading the sub-index. When `MayMutateMetricName() == true`, skip `__name__` pushdown and evaluate candidate series headers directly (avoiding unsound metric-name-only inversion on multi-label `replace` rules). On `/labels` and `/label/{name}/values` under `rule_mode=after`, evaluate per-series headers via `compiledRuleSet` whenever `MutatesLabel(name)` or `MutatesAllLabels()` is true.
3. **Pre-chunk drop skipping:** `compiledRuleSet` evaluates each candidate series's label header (using `EvalWorkspace`) **before** reading chunk payloads from disk. Dropped series incur zero chunk I/O or decompression. `rule_mode=after` relabels `seriesLabels` only; exemplar labels (`trace_id`, `span_id`, etc.) are never modified by relabel rules.
4. **Scoped post-rule collapse semantics (Alloy `prometheus.relabel` fidelity):** When `drop_metric_label`, `drop_label`, `keep_labels`, or `replace` collapses two or more surviving pre-rule series onto one post-rule label set:
   - **Sample merges (`/query` and `/query_range` only):** `RuleOverlayQueryable` enforces `query_max_collapse_fan_in = 1,000` pre-rule series per post-rule series (returning `422` `execution` if exceeded, preventing OOM from k-way merging `100,000` chunk iterators in RAM). Within that bound, it merges samples deterministically (lexicographically smallest pre-rule canonical label string wins on identical timestamps) and attaches a content-free warning (`"N surviving series collapsed after relabelling; counter rates may show collision artefacts"`).
   - **Metadata, discovery, and series listing (`POST /history/series`, `/series`, `/labels`, `/label/{name}/values`, `/query_exemplars`):** **Exempt** from `query_max_collapse_fan_in` (bounded solely by `QueryMemPool`). Streaming label deduplication handles arbitrary `100k -> 1` label-drop previews cleanly; on `/query_exemplars`, highest exemplar `TimestampMs` wins across collapsed series.

#### Research and Prototype Measurements (Measured vs Estimated)

Storage, query, and charting candidates were verified from upstream primary sources and benchmarked in isolated-process pre-implementation Go prototypes on `linux/arm64` (8 vCPU Neoverse-N2 and `GOMAXPROCS=2` 2-vCPU runs, Go `1.27.4`, `GOMEMLIMIT=400MiB`, 50% irregular counters + 50% noisy 3-decimal gauges, 10 labels/series, 200 metrics unless stated).

**Measured static binary sizes (`CGO_ENABLED=0 -trimpath -ldflags '-s -w'`):**

Baseline `cardiscope` `v1.0.0-rc.7` (`just build`) measures **`9.31 MiB`** (`9,765,024 B`, `2` external Go modules). Incremental deltas were measured over a prototype baseline (`6.75 MiB`) that already compiled `net/http`, `html/template`, `regexp`, `slog`, `snappy`, `zstd`, and `protowire`. Projected totals therefore add the measured delta plus `~0.3-0.4 MiB` estimated for `zstd`/`s2` (already in `klauspost/compress` in `go.mod`, newly compiled), vendored `uPlot` (`+0.05 MiB` in M12), and new `internal/{history,query}` code:

| Candidate Stack | Compiled / `go list -m all` Modules | Measured Delta (MiB) | Projected Total Binary (MiB) | `<= 25 MiB` Gate | `govulncheck` (2026-12-04) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Custom segmented store + structured query + `uPlot` (`51.7 KiB`) | 2 (`+0`) / 2 | `+0.05` *(uPlot; `+~0.25` est. `zstd`/store)* | **~9.6 MiB** *(est.)* | Pass | 0 vulns |
| **Chosen ([OQ3](#settled-scope-decisions)):** Custom `ActiveSpool`/`.csg` + `prometheus/promql` + `promql/parser` + `tsdb/chunkenc` + `model/histogram` + `uPlot` | **24** (`+22`) / **259** transitive (`22` indirect in `go.mod`) | **`+4.25`** *(measured)* | **~13.6-14.0 MiB** *(est.)* | **Pass (`~11 MiB` margin)** | **0 vulns** *(measured)* |
| `parquet-go v0.33.0` segments (storage only) | 10 (`+8`) / 53 transitive | `+6.69` *(measured)* | ~16.3 MiB *(est.)* | Pass | Not run |
| Embedded `prometheus/tsdb v0.316.0` (storage only) | 80 (`+78`) / 305 transitive | `+10.25` *(measured)* | ~19.9 MiB *(est.)* | Pass | Not run |
| Embedded `prometheus/tsdb` + `prometheus/promql` | 82 (`+80`) / 305 transitive | `+11.31` *(measured)* | ~20.9 MiB *(est.)* | Pass | Not run |

**Measured storage and query prototype benchmarks (`100,000` and `250,000` series, isolated processes, `GOMEMLIMIT=400MiB`):**

All numeric cells below are directly measured from isolated storage-layer prototype runs (before adding `Catalogue`'s `25.28 MiB` baseline at `100k` series), except where explicitly labelled *est.*:

| Scenario / Metric | vCPU | Chosen Design Prototypes (`ActiveSpool` + `.csg` `chunkenc`/`promql`/low-mem `zstd`) | In-RAM `ActiveHead` Prototype *(rejected)* | Embedded `prometheus/tsdb` (`WALSegmentSize=-1`, 15m blocks) | `parquet-go` (`v0.33.0`, Zstd) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **100k float ingest throughput** | 8 | **`1,751,423 samples/s`** *(s2 `ActiveSpool`)* | `1,477,130 samples/s` | `4,486,823 samples/s` | `10,012,001 samples/s` *(batch, no index)* |
| **250k mixed (80% float / 20% 20-bkt hist, 4 sess)** | 2 | **`1,714,138 samples/s`** *(s2 `ActiveSpool`)* | `1,310,255 samples/s` *(8 vCPU)* | `2,324,668 samples/s` *(float only, 8 vCPU)* | N/A *(no native hist)* |
| **100k float active `HeapInuse` / `VmRSS`** | 8 | **`5.45 MiB` / `15.83 MiB`** *(`2m` spool)* | `51.45 MiB` / `95.52 MiB` | `139.77 MiB` Heap *(compacted)* | `60.33 MiB` Heap |
| **100k native histograms (20 bkt) `HeapInuse` / `VmRSS`** | 8 | *(covered in 250k 80/20 row)* | *(covered in 250k row)* | **`247.80 MiB` / `391.99 MiB`** *(FAIL)* | N/A |
| **250k mixed (80/20, 4 sess) active `HeapInuse` / `VmRSS`** | 2 | **`14.94 MiB` / `39.05 MiB`** *(`2m` spool, `24.93 MiB` disk)* | **`177.70 MiB` / `263.01 MiB`** *(8 vCPU, FAIL)* | **`360.16 MiB` / `401.48 MiB`** *(float only, 8 vCPU, FAIL)* | N/A |
| **32-session fixed overhead (3,200 series)** | 8 | **`7.05 MiB` Heap / `13.98 MiB` RSS** *(`ActiveSpool`)* | `2.59 MiB` Heap *(no labels)* | **`137.95 MiB` Heap / `131.94 MiB` RSS** *(FAIL)* | Not measured |
| **3,072 sealed envelopes (`32 sess x 96 segs`, `25k` metrics)** | 8 | **`1.61 MiB` Heap / `9.62 MiB` RSS** *(`O(1)` envelope)* | `~300 MiB-3.1 GiB` *(est. resident TOC)* | Not measured | Not measured |
| **1-session (`62.5k` mixed) live spool query / 8-bucket seal** | 2 | **`30.96 ms`** live query / **`228 ms`** seal | N/A | N/A | N/A |
| **Disk bytes / float sample (noisy mix, 15m)** | 8 | **`5.12 B/sample`** *(`2.77 B` counters)* | `4.80 B/sample` | `6.48 B/sample` *(aligned blocks)* | `0.24-0.31 B` *(linear synthetic)* |
| **Disk bytes / native histogram (20 buckets)** | 8 | **`13.02 B/hist`** *(`5m`)* / **`10.76 B/hist`** *(`15m`)* | `10.76 B/hist` | `12.41 B/hist` *(`15m`)* | N/A |
| **100k / 250k PromQL `sum by (status) (rate([5m]))`** | 8 | **`12.53 ms`** / **`18.81 ms`** | N/A | `12.12 ms` / `46.63 ms` | `2,027 ms` / `5,129 ms` *(FAIL)* |
| **250k PromQL ratio (`rate(500)/rate(all)`) & non-`__name__`** | 8 | **`26.99 ms`** ratio / **`58.48 ms`** non-`__name__` | N/A | Not measured | N/A |
| **100k PromQL `histogram_quantile(0.95, ...)`** | 8 | **`11.64 ms`** | N/A | Not measured | N/A |
| **10,000 metrics x 10 series (`rate` / non-`__name__`)** | 8 | **`0.16 ms` / `28.82 ms`** (`8.66 B/sample`) | Not measured | Not measured | Not measured |
| **24h 96-segment fan-in (`200` metrics, `57.6M` samples, `287 MiB`)** | 8 | **`42.26 ms`** `rate`, **`74.32 ms`** ratio, **`182.16 ms`** non-`__name__` (`11.59 MiB` Heap, `44.52 MiB` RSS) | Not measured | Not measured | Not measured |
| **Single `100k`-series skewed metric (`96` segs)** | 2 | **`52.79 ms`** selective `1h`, **`95.72 ms`** `25k`-series agg, **`1,209 ms`** full `24h` (`4.30 MiB` Heap, `27.09 MiB` RSS) | N/A | Not measured | Not measured |
| **Oldest-segment eviction latency** | 8 | **`0.78-3.52 ms`** *(`os.Remove`, measured)* | `0.78-3.52 ms` | Compaction/tombstone lag | `O(1)` file unlink |

*Why the spool-backed design was chosen over in-RAM `ActiveHead`:* An initial `chunkenc` open-head prototype measured `162.69 MiB` HeapInuse at `250k` floats because `chunkenc.NewXORChunk()` pre-allocates `128 B` plus 3 heap objects per series; even a lean pointer-free in-RAM `ActiveHead` prototype still measured `177.70 MiB` HeapInuse on the `250k` mixed (80/20 float + native histogram) workload (`158.52 MiB` even at a `2m` window). Moving the hot `2m` tail into an `s2`-framed sequential scratch spool (`ActiveSpool`) cut measured `250k` mixed active heap by **`12x`** (to **`14.94 MiB`** on `GOMAXPROCS=2`) while raising ingest throughput to `1.71M samples/s` and eliminating 16-shard file fragmentation.

#### Unified Process-Wide Memory Budget

The budget combines measured baseline `Catalogue` figures (`TestBudget100k`: `25.28 MiB` at `100k` series), measured `ActiveSpool` and `O(1)` envelope figures, hard pool caps, and the 2-hour `250k` container soak (flat `279.17 MiB` Go heap, cgroup `memory.current` peak `512.27 MiB`, zero OOMKills; run on `main` before [#117](https://github.com/rknightion/cardiscope/issues/117)). Rows marked *measured* come from `just bench-load`, prototype runs, or that soak. In the `1,000,000` column, figures marked *measured* come from `just bench-load-1m` (build plan PR 5, 2026-12-07, 8 vCPU arm64 Linux) on the synthetic float-only standard shape (`200` metrics, `~10` short labels per series); every other `1,000,000` figure is an *estimate* that the owner-run `1M` container soak ([Testing Strategy #7](#testing-strategy)) verifies on the mixed workload:

| Subsystem | `100,000` Series | `250,000` Mixed Series | `1,000,000` Series | Enforcement Mechanism |
| :--- | :---: | :---: | :---: | :--- |
| `Catalogue` (active series, strings, metrics, HLL) | `25.28 MiB` *(measured)* | `~65-75 MiB` *(est.)* | `~255-300 MiB` *(est.)* (linear from `100k`); `~560 MiB` *(est.)* wide adversarial | `-max-series` (`1M`), `16 * max_series` label pairs (`128 MiB`), `128 MiB` strings |
| `history.Store` `ActiveSpool` (`s2`-framed `2m` tail) | `5.45 MiB` *(measured)* | `14.94 MiB` *(measured)* | `~60 MiB` *(est.)* (linear), plus block indexes `<= 24 MiB` (`3.7 MiB` a spool *measured*, `TestHistory1MQuery`) | Sequential `s2` spool (`64 KiB` buffer) + `max_spool_series = 2 * max_series` + block index cap `max(1 MiB, 8 B * max_series)` a spool |
| `history.Store` sealed `O(1)` envelopes (`<= 96` L1 blocks) | `< 0.5 MiB` *(measured)* | `1.61 MiB` *(measured, `3,072` segs)* | `< 2 MiB` *(est.)* | Fixed `~128 B` envelope in RAM; TOCs read lazily via `ReadAt` |
| Shared `zstd` pool + seal/coalesce workers (`history_max_concurrent_seals = 2`) | `<= 16 MiB` | `<= 16 MiB` | `20.7-21.8 MiB` *(measured seal growth, `TestHistory1M`; `<= 32 MiB` est. when churn fills `max_spool_series`)* | `WithEncoderConcurrency(1), WithWindowSize(128<<10)` + range-partitioned streaming seal |
| Ingest Pools A (`16 MiB`) + B (`48 MiB`) | `~4-8 MiB` typical | `~8-16 MiB` typical | `64 MiB` hard cap | Disjoint `limit.BytePool` caps; single batch `<= 32 MiB` |
| Query (`max_concurrent_queries = 4`, `QueryMemPool = 32 MiB`, `promql` `MaxSamples = 1M`) | `~4-12 MiB` typical | `~10-20 MiB` typical | `~56 MiB` hard cap | `limit.CountSemaphore(4)` + `limit.BytePool(32 MiB)` + `MaxSamples` + `2M` hist-bucket guard |
| Full passes: `Predict` (per-shard record arrays, chunk-sized copy buffers, fold table; `~52 MiB` measured per pass at `1M`, #110), `POST /rules/validate` dry runs, `LabelList` recompute | `< 10 MiB` | `~20-30 MiB` *(est.)* | `~111 MiB` *(measured transient, `TestBudget1M`: one `Predict`, one dry run, and one `LabelList` together; `304-336 MiB` before #110)* | `Predict` and `LabelList` are single-flight; dry runs limited by `max_concurrent_dry_runs = 2` (workspace slots; a waiting request gives up with `503` when its context ends) |
| **Go heap** | **`~32-68 MiB`** *(est.; `< 100 MiB` gate)* | **`279.17 MiB`** *(measured soak, flat)* | **`340-346 MiB`** post-GC; **`643-682 MiB`** peak *(measured, `TestBudget1M`, four runs; estimated `~1.0-1.1 GiB` and `~1.5 GiB`)* | **`GOMEMLIMIT=1600MiB`** |

*Deriving the `1M` heap:* the fixed pools do not grow with series; at `250k` they held about `8-16 MiB` (ingest) and `10-20 MiB` (query) plus `<= 16 MiB` (seal), `~43 MiB` together. Treating the rest of the measured `250k` heap (`279 - 43 = ~236 MiB`) as per-series cost and multiplying by 4 gives `~43 + 944 = ~990 MiB`; scaling the whole `279 MiB` by 4 gives `~1,117 MiB`. That is the post-GC range `~1.0-1.1 GiB`. The `250k` soak ran as 4 sessions of `62.5k`, so full passes over every series were 16 times smaller than at `1M`; their transients (`~250 MiB`, row above) plus the seal (`32 MiB`), forwarding (`<= 88 MiB`), and scraping (`<= 8 MiB`) bring the worst-case peak to `~1.5 GiB`, under `GOMEMLIMIT=1600MiB`. The container size keeps the ratios the `250k` soak passed with (`GOMEMLIMIT` at `78%` of the limit, post-GC heap gate at `62.5%`): a `2 GiB` limit, `GOMEMLIMIT=1600MiB`, and a post-GC `HeapInuse` gate of `< 1,280 MiB`. The `250k` soak spent `~233 MiB` above the heap on runtime, kernel, and page cache; at `1M` the headroom for those is not measured. *Rule if the measurement is higher:* if `TestBudget1M` measures post-GC `HeapInuse` at or above `1,280 MiB`, build plan PR 5 does not merge as written; it raises the limit to the measured heap divided by `0.625`, rounded up to the next `512 MiB`, sets `GOMEMLIMIT` to `78%` of that, moves the heap gate to `62.5%` of it, and updates this section, Testing Strategy #7, `README.md`, `Dockerfile`, and the `GOMEMLIMIT` startup warning in `cmd/cardiscope/main.go` together. The ratios never loosen.

*Measured (build plan PR 5, `just bench-load-1m`, 2026-12-07, 8 vCPU arm64 Linux):* `TestBudget1M` ingested `1,000,000` standard-shape series through `20` scrapes, a forced seal, and one more scrape (so the active spool again holds every series) and, over four runs, measured post-GC `HeapInuse` at `339.7-345.9 MiB` (the same within `0.5 MiB` after the passes). With `GOGC=1` so `HeapInuse` follows the live working set, one `Predict`, one `POST /api/v1/rules/validate` dry run, and one `LabelList` recompute running together peaked at `643.3-681.9 MiB` (`+303.6` to `+336.0 MiB`). Both are under the gates (`1,280 MiB` and `1,536 MiB`), so the rule above does not apply and the `2 GiB` / `GOMEMLIMIT=1600MiB` container stands. The measurement is about a third of the estimate because the estimate scaled the `250k` soak's sampled `HeapInuse` (which includes uncollected garbage at `GOGC=100`) and the synthetic shape is float-only with `~10` short labels per series. Native histograms, exemplars, wider labels, churn, and forwarding are not in it, so the container size is not lowered on this measurement alone: the `1M` soak's cgroup `anon` plus `kernel` figure decides that. `TestPredict1M` measured `Predict` p95 `318.0-326.6 ms` (p50 `273.1-296.4 ms`) at `GOMAXPROCS=4` over two runs, and `TestHistory1M` measured seal `HeapInuse` growth of `20.7-21.8 MiB` per `1M` seal with both spools rotating on `age` into one `L0` each.

*Post-v1 forwarding impact ([#14](https://github.com/rknightion/cardiscope/issues/14)):* `0 B` when `-forward-url` is unset. When active, forwarding adds `~2-4 MiB` *(est.)* typical steady-state and `<= 88 MiB` *(hard cap)* burst independent of `Pool B` and post-rule label expansion (`72 MiB` upfront `ForwardEncodePool` covering post-rule protobuf + `snappy.MaxEncodedLen` across `MaxConcurrentForwardEncodes = 4`, plus `16 MiB` `ForwardWirePool`), staying within `GOMEMLIMIT=1600MiB` and the `2 GiB` container target (details in [Section 12](#12-in-flight-rule-enforcement-modeenforce-and-remote-write-forwarding-internalforward-internalrules-14)).

*Post-v1 active scraper impact ([#16](https://github.com/rknightion/cardiscope/issues/16)):* `0 B` when `-scrape-enabled=false` (default). When enabled, active scraping adds a disjoint `8 MiB` `ScrapePoolA` (`~1-2 MiB` *(est.)* typical, `<= 8 MiB` *(hard cap)* burst) independent of `ingest.Limiter.PoolA` so slow scrapes never starve `POST /api/v1/write`, while sharing `Pool B` only during in-memory parsing and Stage 5, staying within `GOMEMLIMIT=1600MiB` and the `2 GiB` container target (details in [Section 13](#13-ssrf-hardened-active-metrics-url-scraper-16-internalscrape)).

### 7. Versioned JSON API (`/api/v1/`) (`internal/api`)

All `/api/v1/` responses use `application/json; charset=utf-8` except `204 No Content`, `POST /api/v1/write` (`text/plain; charset=utf-8` on errors), `?download=true` downloads, and the snapshot export (each download response uses a fixed static filename):

- `GET /api/v1/rules?download=true`: `application/json; charset=utf-8`, `Content-Disposition: attachment; filename="cardiscope-rules.v1.json"`, returns **unwrapped** `RuleSet` JSON (round-tripping directly into `PUT /api/v1/rules`).
- `GET /api/v1/emit/alloy?download=true`: `text/plain; charset=utf-8`, `Content-Disposition: attachment; filename="relabel.alloy"`, returns raw Alloy configuration text.
- `GET /api/v1/emit/adaptive-metrics?download=true`: `application/json; charset=utf-8`, `Content-Disposition: attachment; filename="adaptive-metrics-rules.json"`, returns **unwrapped** `[]emit.AggregationRule` JSON ready for Grafana Cloud.
- `GET /api/v1/emit/summary?download=true`: `text/markdown; charset=utf-8`, `Content-Disposition: attachment; filename="cardiscope-summary.md"`, returns raw Markdown text.
- `GET /api/v1/workspace/snapshot`: `application/gzip`, `Content-Disposition: attachment; filename="cardiscope-snapshot.v1.ndjson.gz"`, streams the catalogue snapshot ([Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot)).

#### Request Body and Query Parameter Limits on Management and Query Endpoints

Every JSON-body and query `POST` endpoint wraps `r.Body` in `http.MaxBytesReader` (returning `413` `payload_too_large` on `cardiscope` routes, or Prometheus error envelope `413` `bad_data` on `/prom/api/v1/*`):

- `POST /api/v1/auth/login`: `4 KiB`
- `PATCH /api/v1/workspace`: `64 KiB`
- `POST /api/v1/history/series`, `POST /api/v1/prom/api/v1/*`: `64 KiB`
- `GET /api/v1/prom/api/v1/*`: `query` / total `match[]` query-parameter bytes capped at `16 KiB` (`400` `bad_data` on overflow)
- `PUT /api/v1/rules`, `POST /api/v1/rules/validate`: `1 MiB`
- `POST /api/v1/workspace/import`: `256 MiB` compressed and `2 GiB` decompressed by default (`-snapshot-max-bytes`, `1 MiB` to `16 GiB`), each answering `413` `payload_too_large` (a declared `Content-Length` over the compressed cap is refused before the body is read); the export's sizing pass answers `413` past the same configured decompressed cap before any byte is sent ([Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot))

#### Standard Error Envelope and Error Code Taxonomy

Every non-`2xx` `/api/v1/` JSON response (except `/api/v1/write` and the Prometheus-compatible `/prom/api/v1/*` adapter below) returns `ErrorResponse` (or `ValidationErrorResponse` on `422`):

```json
{"error": {"code": "<error_code>", "message": "<concise content-free message>"}}
```

Fixed `error.code` values: `invalid_request` (`400`), `unauthenticated` (`401`), `forbidden` (`403`), `not_found` (`404`), `method_not_allowed` (`405`), `conflict` (`409`), `precondition_failed` (`412`), `payload_too_large` (`413`), `unsupported_media_type` (`415`), `validation_failed` (`422`), `query_limit_exceeded` (`422` - on `POST /history/series` when `QueryMemPool` is exhausted), `precondition_required` (`428`), `rate_limited` (`429` - login or failed-auth limiter), `limit_exceeded` (`429` - `max_concurrent_queries` saturation with `Retry-After: 1`, a fixed cap such as the scrape target cap, or the one snapshot export or import a process runs at a time, with `Retry-After: 1`), `query_canceled` (`499` on client disconnect, `503` on server-initiated workspace reset or shutdown), `snapshot_canceled` (`499` - a snapshot export or import whose client disconnected or stalled), `draining` (`503`), `history_disabled` (`503` - `POST /history/series` when history is disabled), `query_timeout` (`504` - `POST /history/series` exceeding `query_timeout`), `internal_error` (`500`). On catalogue endpoints (`GET /metrics`, `/labels`) and `POST /history/series`, invalid pagination or filter parameters (`page < 1`, unknown `sort`, `limit < 1` or `> 200`, `top_k < 1` or `> 100`) return `400` (`invalid_request`).

**Prometheus HTTP API v1 Envelope Carve-Out (`/api/v1/prom/api/v1/*`):** Routes under `/prom/` (including unmatched `/prom/` subpaths and auth/CSRF/origin rejections on `/prom/` routes) return the Prometheus HTTP API v1 JSON envelope so external tools (Grafana Prometheus datasource, `promtool`, `curl`) interoperate directly:

```json
{"status": "error", "errorType": "bad_data|timeout|canceled|execution|unavailable|unauthorized|forbidden|not_found", "error": "<concise content-free message>"}
```

Exact 1:1 status and `errorType` mapping on `/prom/api/v1/*`:

| HTTP Status | `errorType` | Condition |
| :---: | :--- | :--- |
| `400` | `"bad_data"` | Invalid PromQL syntax, invalid `time`/`start`/`end` (RFC3339 or Unix float seconds), invalid `step`/`timeout` (Prometheus/Go duration e.g. `15s`, `1m`, `500ms` or float seconds), `step <= 0`, `end < start`, `steps > 1,200`, `limit < 0` or `> 500`, missing required `match[]` on `/series`, invalid `rule_mode`, or `GET` query length `> 16 KiB`. |
| `401` | `"unauthorized"` | Missing or invalid authentication credential in auth mode. |
| `403` | `"forbidden"` | Missing CSRF header on `POST` when auth or cookie is active, or non-same-origin `Sec-Fetch-Site`/`Origin` rejection when the `cardiscope_sid` login cookie is the credential (`GET` or `POST`) or when auth is disabled. |
| `404` | `"not_found"` | Unknown `/prom/` subpath (evaluated after authentication). |
| `405` | `"bad_data"` | Unsupported HTTP method (e.g. `POST` on `GET`-only `/label/{name}/values` or `/metadata`). |
| `413` | `"bad_data"` | `POST` query body exceeds `64 KiB` (`MaxBytesReader`). |
| `415` | `"bad_data"` | `POST` request with `Content-Type` other than `application/x-www-form-urlencoded` (checked via `mime.ParseMediaType`). |
| `422` | `"execution"` | `promql.Engine` runtime error, `MaxSamples` (`1,000,000`) exceeded, `query_max_histogram_buckets` (`2,000,000`) exceeded, `QueryMemPool` (`32 MiB`) exhausted, `query_max_collapse_fan_in` (`1,000` on `/query` and `/query_range`) exceeded, or raw native-histogram guardrail (`10` series, `120` steps on `/query_range`, `8 MiB` JSON) exceeded. |
| `429` | `"unavailable"` | `max_concurrent_queries` (`4`) semaphore saturated (with `Retry-After: 1`). |
| `499` | `"canceled"` | Client disconnected before query completion (`r.Context()` cancelled). |
| `503` | `"canceled"` \| `"unavailable"` | `"canceled"` when server-initiated workspace reset or shutdown cancels an in-flight query; `"unavailable"` when history is disabled (`-history-retention=0s` or `storage_mode: "disabled"`) or server is draining. |
| `504` | `"timeout"` | Query exceeded `query_timeout` (`15s`, or caller-supplied `timeout` clamped to `<= 15s`). |

Error text never echoes raw PromQL query strings, label names, label values, or filesystem paths.

#### Endpoint Map

Metric and label detail routes use opaque never-reused `uint64` JSON IDs (`metric_id`, `label_id`) so Prometheus 3.x / PRW 2.0 UTF-8 names containing `/`, `?`, `#`, or `%` route reliably and never appear in reverse-proxy access logs. `__name__` is excluded from `GET /labels` and `MetricDetailResponse.labels`. All endpoints below operate without auth whenever authentication is disabled (loopback or `-allow-unauthenticated`), subject to `workspace.HostGuard`, `workspace.CSRF`, and the `/prom/` origin/CSRF guard in `internal/api/prom_api.go` (which also applies same-origin `Sec-Fetch-Site`/`Origin` checks on `GET` and `POST /prom/api/v1/*` whenever the `cardiscope_sid` login cookie is the credential). **[Threat T3](#security-threat-table) note for `/prom/api/v1/*`:** external Prometheus clients calling `GET /prom/api/v1/label/{name}/values` percent-encode `{name}` in the path (Go `http.ServeMux` path unescaping handles percent-encoded characters; `slog` middleware logs only the matched route pattern `/api/v1/prom/api/v1/label/{name}/values`, never `r.URL.Path` or `r.URL.RawQuery`). The embedded UI always uses `POST` requests (with `X-Cardiscope-CSRF: 1`) and uses `/api/v1/labels/{label_id}` instead of `GET /prom/api/v1/label/{name}/values` so raw names and matchers never appear in browser URLs or proxy logs. On `/series`, `/labels`, `/label/{name}/values`, and `/query_exemplars`, omitted `start`/`end` default to `[max(effective_retention_start_ms, now - 1h), now]`.

| Method and Path | Credential (Auth Mode) | Status and Contract |
| :--- | :--- | :--- |
| `POST /api/v1/write` | Token as Bearer or Basic password | PRW 2.0/1.0 ingest; returns `204` (`Written` headers on PRW 2.0), `400`, `401`, `403`, `405`, `413`, `415`, `429`, `503`. |
| `POST /api/v1/ingest/exposition` | Token (Bearer or cookie) | Accepts `text/plain` or `application/openmetrics-text` (`<= 8 MiB`). Returns `200` `ExpositionIngestResponse` (`history_samples_dropped_out_of_window` is `0` when history is disabled), or `409` `conflict` while the workspace is importing or holds an imported snapshot. |
| `GET /api/v1/auth/me` | Public (`401` `unauthenticated` if no valid cookie/token in auth mode) | Returns `200` `AuthMeResponse` (or `401` `ErrorResponse` in auth mode). |
| `POST /api/v1/auth/login` | Public (CSRF header) | Body `{"token": "..."}` (`<= 4 KiB`). Returns `200` `AuthMeResponse` + `Set-Cookie` (`400` `invalid_request` when auth is disabled, `401` on invalid token, `429` on pre-auth limit). |
| `POST /api/v1/auth/logout` | Any authenticated (CSRF) | Revokes and clears login cookie. Returns `204`. |
| `PATCH /api/v1/workspace` | Token (Bearer or cookie) | Body `PatchWorkspaceRequest` (pointer fields `included_dpm`, `enforce_forwarding`). Returns `200` `WorkspaceSummary` (`422` `ValidationErrorResponse`; `422` when `enforce_forwarding` is set without `-forward-url`; `409` `conflict`, changing nothing, when `enforce_forwarding: true` is sent while the workspace is importing or holds an imported snapshot). |
| `POST /api/v1/workspace/reset` | Token (Bearer or cookie) | Clears catalogue, value table, HLL overflow, scratch history spools/segments, downstream rejection counters, and `diskEvictedUntilMs`; cancels in-flight queries and one-shot scrapes. Keeps rules, `included_dpm`, interval scrape targets, and login cookies; sets `enforce_forwarding` to `false`. Returns `200` `{"reset": true}`, and returns a workspace holding an imported snapshot to live; `409` `conflict` while a snapshot import runs. |
| `GET /api/v1/workspace/snapshot` | Token (Bearer or cookie) | Streams `200` `application/gzip` (`cardiscope-snapshot.v1.ndjson.gz`, [Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot)), moving the write deadline `30s` ahead after each flushed `1 MiB` (ceiling `10m`). `403` `forbidden` from the same-origin guard when the login cookie or no auth is the credential; `409` `conflict` while an import runs; `413` `payload_too_large` when the sizing pass exceeds `2 GiB`; `429` `limit_exceeded` while another snapshot operation runs. A transfer that fails after the first byte aborts the connection. Works on an imported snapshot and keeps its `captured_at`. |
| `POST /api/v1/workspace/import` | Token (Bearer or cookie), CSRF header | Body: the snapshot file, `Content-Type: application/gzip` (`415` `unsupported_media_type` otherwise). Query: `rules=keep\|replace` (required) and optional `included_dpm` (`0.01..1000.0`; default the file's); `400` `invalid_request` otherwise. Moves the read deadline `30s` ahead after each `1 MiB` read (ceiling `10m`). Returns `200` `ImportResponse`; `409` `conflict` while interval scrape targets exist; `413` `payload_too_large` for either size cap; `422` `ValidationErrorResponse` for a malformed file or one over a catalogue cap; `429` `limit_exceeded` while another snapshot operation runs. Every error message says whether the workspace was left unchanged or reset and empty. |
| `GET /api/v1/summary` | Token (Bearer or cookie) | Returns `200` `SummaryResponse` (including `history: HistoryStatus`). |
| `GET /api/v1/metrics` | Token (Bearer or cookie) | Query: `?q=<substr>&type=<canonical_metric_type>&outcome=all\|kept\|collapsed\|dropped&overflow=all\|only&sort=series_desc\|series_asc\|name_asc\|dpm_desc\|overflow_desc&page=1&limit=50` (`outcome` and `overflow` default to `all` when omitted; any other value of either returns `400` `invalid_request`; `overflow` and `overflow_desc` are defined in [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue)). Returns `200` `{"total": int, "page": int, "limit": int, "items": [MetricRow]}`. |
| `GET /api/v1/metrics/{metric_id}` | Token (Bearer or cookie) | Query: `?top_k=20` (`1..100`). Returns `200` `MetricDetailResponse`. |
| `GET /api/v1/labels` | Token (Bearer or cookie) | Query: `?q=<substr>&sort=values_desc\|metrics_desc\|name_asc&page=1&limit=50`. Returns `200` `{"total": int, "page": int, "limit": int, "items": [LabelRow]}`. |
| `GET /api/v1/labels/{label_id}` | Token (Bearer or cookie) | Query: `?top_k=20` (`1..100`). Returns `200` `LabelDetailResponse`. |
| `GET /api/v1/rules` | Token (Bearer or cookie) | Returns `200` `RulesResponse` (or unwrapped `RuleSet` JSON on `?download=true`) with the current rules revision in `ETag`. |
| `PUT /api/v1/rules` | Token (Bearer or cookie) | Requires `If-Match` matching the current strong revision `ETag` (missing/blank returns `428` `precondition_required`; stale, malformed, weak, or `*` returns `412` `precondition_failed`). Body: `RuleSet` (`<= 1 MiB`). Atomically checks revision and updates rules, returning `200` `RulesPutResponse` with the new `ETag`, or `422` `ValidationErrorResponse`. |
| `POST /api/v1/rules/validate` | Token (Bearer or cookie) | Dry-run validation and prediction without mutating rules (`<= 1 MiB`). Returns `200` `RulesValidateResponse`. |
| `GET /api/v1/emit/alloy` | Token (Bearer or cookie) | Query: `?component_label=...&forward_to=...&fleet_pipeline=true&pipeline_name=...&matcher=...&download=true` (`matcher` repeatable). Returns `200` `{"content": string}` (or raw Alloy `text/plain` on `?download=true`). |
| `GET /api/v1/emit/adaptive-metrics` | Token (Bearer or cookie) | Query: `?download=true`. Returns `200` `{"rules": [emit.AggregationRule], "expressibility": emit.ExpressibilityReport}` (or unwrapped `[]emit.AggregationRule` JSON on `?download=true`). |
| `GET /api/v1/emit/summary` | Token (Bearer or cookie) | Query: `?download=true`. Returns `200` `{"markdown": string}` (or raw `text/markdown` on `?download=true`). |
| `POST /api/v1/history/series` | Token (Bearer or cookie) | Body `HistorySeriesRequest` (`<= 64 KiB`, CSRF required). Gated by `max_concurrent_queries`, `QueryMemPool`, and `query_timeout`. Returns `200` `HistorySeriesResponse`, `400` `invalid_request`, `413` `payload_too_large`, `422` `query_limit_exceeded`, `429` `limit_exceeded`, `499`/`503` `query_canceled`, `503` `history_disabled`\|`draining`, `504` `query_timeout`. |
| `GET\|POST /api/v1/prom/api/v1/query` | Token (Bearer or cookie) | Prometheus instant query (`query`, optional `time`, `timeout`, `limit` `0\|1..500` default `50`, `rule_mode=before\|after`). Returns Prometheus JSON `vector`/`scalar` (`"value"` or `"histogram"`) + `warnings`. |
| `GET\|POST /api/v1/prom/api/v1/query_range` | Token (Bearer or cookie) | Prometheus range query (`query`, `start`, `end`, `step`, optional `timeout`, `limit` `0\|1..500` default `50`, `rule_mode=before\|after`; max `1,200` steps). Returns Prometheus JSON `matrix` (`"values"` and/or `"histograms"`) + `warnings`. |
| `GET\|POST /api/v1/prom/api/v1/series` | Token (Bearer or cookie) | Prometheus series discovery (`match[]` repeatable, `>= 1` required, optional `start`, `end`, `limit` `0\|1..500` default `500`, `rule_mode=before\|after`). Returns Prometheus JSON array of label maps. |
| `GET\|POST /api/v1/prom/api/v1/labels` | Token (Bearer or cookie) | Prometheus label-name discovery (optional `match[]`, `start`, `end`, `limit` `0\|1..500` default `500`, `rule_mode=before\|after`). Returns sorted label names. |
| `GET /api/v1/prom/api/v1/label/{name}/values` | Token (Bearer or cookie) | Prometheus label-value discovery (optional `match[]`, `start`, `end`, `limit` `0\|1..500` default `500`, `rule_mode=before\|after`). Returns sorted label values. |
| `GET\|POST /api/v1/prom/api/v1/query_exemplars` | Token (Bearer or cookie) | Prometheus latest-exemplar query (`query` parsed via `internal/query` using `promql/parser.NewParser(parser.Options{}).ParseExpr` + `parser.ExtractSelectors` for Grafana compatibility, optional `start`, `end`, `limit` `0\|1..500` default `100`, `rule_mode=before\|after`). Returns Prometheus JSON `[{seriesLabels, exemplars: [{labels, value, timestamp}]}]`. |
| `GET /api/v1/prom/api/v1/metadata` | Token (Bearer or cookie) | Prometheus metric metadata (`metric`, optional `limit` `0\|1..500` default `500`; ignores `rule_mode`). Returns Prometheus JSON `map[metricName][]{type, help, unit}` from live `Catalogue` metadata. |

#### Core Go/JSON API v1 Schemas

`internal/api` references `emit.AggregationRule`, `emit.ExpressibilityReport`, and `emit.RuleExpressibility` directly (single-package ownership; inline single-field wrappers such as `{"reset": true}`, `{"content": ...}`, `{"markdown": ...}`, and paginated `{"total","page","limit","items"}` envelopes are noted in the Endpoint Map above):

```go
type ErrorBody struct {
    Code    string `json:"code"`
    Message string `json:"message"`
}

type ErrorResponse struct {
    Error ErrorBody `json:"error"`
}

type FieldError struct {
    RuleID  string `json:"rule_id,omitempty"`
    Field   string `json:"field"`
    Message string `json:"message"`
}

type ValidationErrorResponse struct {
    Error       ErrorBody    `json:"error"` // code: "validation_failed"
    FieldErrors []FieldError `json:"field_errors"`
}

type AuthMeResponse struct {
    AuthEnabled   bool `json:"auth_enabled"`   // false on loopback or -allow-unauthenticated
    ScrapeEnabled bool `json:"scrape_enabled"`
}

type WorkspaceSummary struct {
    IncludedDPM       float64       `json:"included_dpm"`
    EnforceForwarding bool          `json:"enforce_forwarding"`
    StartedAt         time.Time     `json:"started_at"`          // process start
    LastResetAt       *time.Time    `json:"last_reset_at"`       // null until the first reset
    Importing         bool          `json:"importing,omitempty"` // #18: a snapshot import is loading
    Snapshot          *SnapshotInfo `json:"snapshot,omitempty"`  // #18: present while read-only
}

// #18, Section 15. Omitted while the workspace is live.
type SnapshotInfo struct {
    CapturedAt    time.Time `json:"captured_at"`
    ExportedAt    time.Time `json:"exported_at"`
    ImportedAt    time.Time `json:"imported_at"`
    SourceVersion string    `json:"source_version"` // <= 64 bytes of printable ASCII
    FormatVersion int       `json:"format_version"`
}

type ImportResponse struct {
    Workspace WorkspaceSummary `json:"workspace"`
    Series    int64            `json:"series"`
    Metrics   int              `json:"metrics"`
}

type PatchWorkspaceRequest struct {
    IncludedDPM       *float64 `json:"included_dpm,omitempty"`
    EnforceForwarding *bool    `json:"enforce_forwarding,omitempty"`
}

type IngestSummary struct {
    ActiveWindowSeconds       int      `json:"active_window_seconds"`
    CapReached                bool     `json:"cap_reached"`
    CapReason                 string   `json:"cap_reason"`
    CapturedSeries            int64    `json:"captured_series"`
    OverflowEstimatedSeries   int64    `json:"overflow_estimated_series"`
    MetricCount               int      `json:"metric_count"`
    EstimatedDPM              *float64 `json:"estimated_dpm"` // null on single exposition scrape
    OutOfOrderSamples         uint64   `json:"out_of_order_samples"`
    DuplicateTimestampSamples uint64   `json:"duplicate_timestamp_samples"`
    DownstreamRejectedBatches uint64   `json:"downstream_rejected_batches"`
    Overflow                  OverflowSummary `json:"overflow"` // #19, schema in Section 14
}

type HistoryStatus struct {
    Enabled                    bool   `json:"enabled"`
    StorageMode                string `json:"storage_mode"` // "disk" | "disabled"
    ConfiguredRetentionSeconds int    `json:"configured_retention_seconds"`
    EffectiveRetentionStartMs  *int64 `json:"effective_retention_start_ms"` // null when disabled or zero retained samples
    EffectiveRetentionSeconds  int    `json:"effective_retention_seconds"`  // 0 when EffectiveRetentionStartMs is null
    DiskUsedBytes              int64  `json:"disk_used_bytes"`
    DiskCapBytes               int64  `json:"disk_cap_bytes"`               // effective global disk cap (0 when disabled)
    DiskCapEvictionsTotal      uint64 `json:"disk_cap_evictions_total"`
    TruncatedByDiskCap         bool   `json:"truncated_by_disk_cap"`
    DegradedDiskError          string `json:"degraded_disk_error"` // "" | "disk_full" | "dir_unwritable" | "io_error"
    SegmentCount               int    `json:"segment_count"`       // sealed L0+L1 segments
}

type SummaryResponse struct {
    Workspace  WorkspaceSummary  `json:"workspace"`
    Ingest     IngestSummary     `json:"ingest"`
    Prediction PredictionSummary `json:"prediction"`
    History    HistoryStatus     `json:"history"`
}

type ExpositionIngestResponse struct {
    SeriesIngested                   int    `json:"series_ingested"`
    MetricsUpdated                   int    `json:"metrics_updated"`
    HistorySamplesDroppedOutOfWindow uint64 `json:"history_samples_dropped_out_of_window"`
}

// JSONFloat marshals finite float64 as a JSON string ("12.34") and NaN/+Inf/-Inf
// as "NaN", "+Inf", "-Inf" (matching Prometheus API conventions and preventing
// encoding/json HTTP 500s on non-finite floats).
type JSONFloat float64

type HistorySeriesRequest struct {
    Metric   string   `json:"metric,omitempty"`    // optional exact __name__ filter (ANDed with Matchers)
    Matchers []string `json:"matchers,omitempty"`  // PromQL label matcher strings e.g. `status=~"5.."`
    StartMs  *int64   `json:"start_ms,omitempty"`  // defaults to effective_retention_start_ms
    EndMs    *int64   `json:"end_ms,omitempty"`    // defaults to now
    RuleMode string   `json:"rule_mode,omitempty"` // "before" (default) | "after"
    Page     *int     `json:"page,omitempty"`      // nil -> default 1; explicit < 1 -> 400 invalid_request
    Limit    *int     `json:"limit,omitempty"`     // nil -> default 50; explicit < 1 or > 200 -> 400 invalid_request
}

type ExemplarView struct {
    Labels      map[string]string `json:"labels"`
    Value       JSONFloat         `json:"value"`
    TimestampMs int64             `json:"timestamp_ms"`
}

type HistogramSummaryView struct {
    TimestampMs int64     `json:"timestamp_ms"`
    Schema      int32     `json:"schema"`
    Count       JSONFloat `json:"count"`
    Sum         JSONFloat `json:"sum"`
    // Each bucket tuple is [boundaryRule int32, left string, right string, count string],
    // matching Prometheus HTTP API v1 native-histogram bucket encoding.
    Buckets     [][4]any  `json:"buckets,omitempty"`
}

type HistorySeriesItem struct {
    Labels            map[string]string     `json:"labels"`
    ActiveInCatalogue bool                  `json:"active_in_catalogue"` // true if pre-rule series (or any contributing pre-rule series in rule_mode=after) is active in Catalogue
    RuleOutcome       string                `json:"rule_outcome"`        // "kept" | "dropped" | "mutated"
    LastTimestampMs   int64                 `json:"last_timestamp_ms"`
    LatestValue       *JSONFloat            `json:"latest_value,omitempty"`
    LatestHistogram   *HistogramSummaryView `json:"latest_histogram,omitempty"`
    BucketsTruncated  bool                  `json:"buckets_truncated,omitempty"`
    LatestExemplar    *ExemplarView         `json:"latest_exemplar,omitempty"`
}

type HistorySeriesResponse struct {
    Total                   int                 `json:"total"`
    Page                    int                 `json:"page"`
    Limit                   int                 `json:"limit"`
    RulesRevision           uint64              `json:"rules_revision"`
    CollapsedSeriesCount    int                 `json:"collapsed_series_count,omitempty"` // pre_surviving - post_unique (matches PredictionSummary.CollapsedSeries)
    CapReached              bool                `json:"cap_reached"`
    OverflowEstimatedSeries int64               `json:"overflow_estimated_series"`
    MetricsOverflowing      int                 `json:"metrics_overflowing"` // #19: metrics with a series refused within 3 * (active window / 4)
    History                 HistoryStatus       `json:"history"`
    Items                   []HistorySeriesItem `json:"items"`
}

type AffectingRuleRef struct {
    ID     string `json:"id"`     // Rule.ID (UUID)
    Order  int    `json:"order"`  // 1-based position in RuleSet.Rules (matching the Rules table even when earlier rules are disabled)
    Kind   string `json:"kind"`   // Rule IR kind ("drop_metric", "keep_metrics", "drop_metric_label", "drop_label", "keep_labels", "drop_series", "keep_series", "replace")
    Action string `json:"action"` // observed effect on this metric: "dropped" | "collapsed" | "mutated"
}

type MetricRow struct {
    MetricID                  uint64             `json:"metric_id"`
    Name                      string             `json:"name"`
    Type                      string             `json:"type"` // "unknown"|"counter"|"gauge"|"histogram"|"gauge_histogram"|"summary"|"info"|"stateset"
    Help                      string             `json:"help"`
    Unit                      string             `json:"unit"`
    ActiveSeries              int64              `json:"active_series"`
    PercentOfTotal            float64            `json:"percent_of_total"`
    EstimatedDPM              *float64           `json:"estimated_dpm"` // null on single exposition scrape
    AfterSeries               int64              `json:"after_series"`
    RuleOutcome               string             `json:"rule_outcome"`    // "kept" | "collapsed" | "dropped"
    AffectingRules            []AffectingRuleRef `json:"affecting_rules"` // ordered by RuleOrder asc; always non-nil JSON array []
    HasNativeHistogram        bool               `json:"has_native_histogram"`
    OutOfOrderSamples         uint64             `json:"out_of_order_samples"`
    DuplicateTimestampSamples uint64             `json:"duplicate_timestamp_samples"`
    OverflowSamples           uint64             `json:"overflow_samples"`
    Overflowing               bool               `json:"overflowing"`               // #19: a series refused within 3 * (active window / 4)
    OverflowEstimatedSeries   *int64             `json:"overflow_estimated_series"` // #19: null when the metric holds no sketch slot
    OverflowEstimatePartial   bool               `json:"overflow_estimate_partial"`
    OverflowReason            string             `json:"overflow_reason"`           // #19: "" when not overflowing
}

type TopValue struct {
    Value       string `json:"value"`
    SeriesCount int64  `json:"series_count"`
}

type MetricLabelStat struct {
    LabelID        uint64     `json:"label_id"`
    Name           string     `json:"name"`
    DistinctValues int        `json:"distinct_values"`
    TopValues      []TopValue `json:"top_values"`
}

type MetricDetailResponse struct {
    Metric MetricRow         `json:"metric"` // includes RuleOutcome and AffectingRules from MetricRow
    Labels []MetricLabelStat `json:"labels"` // excludes __name__
}

type LabelRow struct {
    LabelID        uint64 `json:"label_id"`
    Name           string `json:"name"`
    DistinctValues int    `json:"distinct_values"`
    MetricCount    int    `json:"metric_count"`
}

type LabelDetailResponse struct {
    Label     LabelRow   `json:"label"`
    TopValues []TopValue `json:"top_values"`
    Metrics   []string   `json:"metrics"` // up to 100 affected metric names
}

type CollisionWarning struct {
    Metric        string   `json:"metric"`
    DroppedLabels []string `json:"dropped_labels"`
    SeriesCount   int64    `json:"series_count"`
}

type PredictionSummary struct {
    RulesRevision       uint64             `json:"rules_revision"`
    BeforeSeries        int64              `json:"before_series"`
    DroppedSeries       int64              `json:"dropped_series"`
    CollapsedSeries     int64              `json:"collapsed_series"`
    AfterSeries         int64              `json:"after_series"`
    ReductionPercent    float64            `json:"reduction_percent"`
    BeforeBillableEquiv float64            `json:"before_billable_series_equiv"`
    AlloyProjectedDPM   *float64           `json:"alloy_projected_dpm"`
    AlloyBillableEquiv  float64            `json:"alloy_billable_series_equiv"`
    AMProjectedSeries   *int64             `json:"am_projected_series"`
    AMProjectedDPM      *float64           `json:"am_projected_dpm"` // null on single exposition scrape
    AMBillableEquiv     *float64           `json:"am_billable_series_equiv"`
    DroppedByRule       map[string]int64   `json:"dropped_by_rule"`
    CollapsedByRule     map[string]int64   `json:"collapsed_by_rule"`
    CollisionWarnings   []CollisionWarning `json:"collision_warnings"`
}

type RulesResponse struct {
    RuleSet  rules.RuleSet `json:"ruleset"`
    Revision uint64        `json:"revision"`
}

type RulesPutResponse struct {
    RuleSet    rules.RuleSet     `json:"ruleset"`
    Revision   uint64            `json:"revision"`
    Prediction PredictionSummary `json:"prediction"`
}

type RulesValidateResponse struct {
    Valid       bool               `json:"valid"`
    FieldErrors []FieldError       `json:"field_errors"`
    Prediction  *PredictionSummary `json:"prediction,omitempty"`
}
```

Shared types owned by `internal/emit`:

```go
// Owned by internal/emit:
type AggregationRule struct {
    Metric       string   `json:"metric"`
    MatchType    string   `json:"match_type,omitempty"` // omitted for exact; "prefix" | "suffix"
    Drop         bool     `json:"drop,omitempty"`
    DropLabels   []string `json:"drop_labels,omitempty"`
    Aggregations []string `json:"aggregations,omitempty"`
}

type RuleExpressibility struct {
    RuleID   string `json:"rule_id"`
    Status   string `json:"status"` // exact | warning | needs_aggregation_choice | unsupported
    Reason   string `json:"reason"`
    Guidance string `json:"guidance,omitempty"`
}

type ExpressibilityReport struct {
    Items []RuleExpressibility `json:"items"`
}
```

**Metrics list `outcome` filter and `affecting_rules` contract (`GET /api/v1/metrics` and `GET /api/v1/metrics/{metric_id}`):**

- **Exact 3-way `rule_outcome` partition:** Every metric carries exactly one `rule_outcome` in `{"kept", "collapsed", "dropped"}` derived from `Predict`'s per-metric active series counts (`0 <= AfterSeries <= ActiveSeries`), guaranteeing `count(kept) + count(collapsed) + count(dropped) == total`:
  - `"dropped"`: `ActiveSeries > 0 && AfterSeries == 0` (every active series of the metric is dropped by rules, or reduced to zero surviving series attributed to the metric).
  - `"collapsed"`: `ActiveSeries > 0 && AfterSeries > 0 && AfterSeries < ActiveSeries` (the metric survives with strictly fewer series after rules, whether through label-drop or `replace` series collapse, partial `drop_series` / `keep_series` removal, or both; `affecting_rules` distinguishes which rules dropped versus collapsed/mutated series).
  - `"kept"`: `ActiveSeries == 0 || AfterSeries == ActiveSeries` (no series lost; every active series survives. If a metric had a 1-to-1 label mutation such as dropping a single-value label without reducing series count, `rule_outcome` remains `"kept"` while `affecting_rules` still lists the mutating rule with `action: "mutated"`).
  - If a metric present in `Catalogue.Metrics` expired before `Predict` ran (absent from `pred.Metrics`), `buildMetricRow` defaults `rule_outcome` to `"kept"` and `affecting_rules` to `[]` rather than falsely classifying it as `"dropped"`.
- **Query filter validation:** `outcome` accepts omitted/`""`/`"all"` (no outcome filter), `"kept"`, `"collapsed"`, or `"dropped"`; any other value returns `400 Bad Request` (`invalid_request`). `percent_of_total` is always computed against total active series across all metrics in the workspace (independent of `q`, `type`, or `outcome` filters), while `MetricsResponse.total` counts the metrics matching all active filters before pagination.
- **`affecting_rules` semantics:** Lists only enabled rules that actually dropped, collapsed, or mutated at least one active series of this metric, ordered by ascending `order` (1-based position in `RuleSet.Rules`). Rules that merely let a metric pass untouched (for example a `keep_metrics` allowlist containing this metric) are omitted. When a single rule has multiple effects across different series of the same metric, `action` uses precedence `"dropped" > "collapsed" > "mutated"`. Because `MetricDetailResponse` embeds `Metric MetricRow`, both endpoints expose identical `rule_outcome` and `affecting_rules` fields.

**`POST /history/series` validation, sorting, lazy page evaluation, and `rule_mode` semantics:**

- **Request validation:** Invalid `Matchers` syntax, unknown `RuleMode` (must be `""`, `"before"`, or `"after"`), explicit `StartMs > EndMs`, or explicit `Page < 1` / `Limit < 1` / `Limit > 200` return `400` (`invalid_request`). When `StartMs == nil` and `effective_retention_start_ms == null` (zero retained samples), return `200` with `total: 0` and `items: []`.
- **Canonical streaming pagination (`(__name__ asc, labels.Compare asc)`):** `Metric` (if non-empty) is ANDed as an exact `__name__="<Metric>"` matcher with `Matchers`; empty `Metric` and empty `Matchers` matches all series retained in `[start_ms, end_ms]`. Because `.csg` segments group metrics lexicographically by `__name__` and sort series within each metric by canonical UTF-8 `labels.Compare`, matching series stream metric-by-metric in ascending `(__name__ asc, labels.Compare asc)` order to compute `total` and slice `[page, limit]` in `O(limit)` memory without materialising all series in RAM. (Under `rule_mode="after"`, deduplicated post-rule series are ordered in the same `(__name__ asc, labels.Compare asc)` order.)
- **Rule mode semantics:**
  - `rule_mode="before"` (default): lists pre-rule series identities, evaluates each returned page item against the snapshotted `CompiledRuleSet` to populate `rule_outcome` (`"kept"`, `"dropped"`, or `"mutated"`), checks `Catalogue.HasSeries` on the pre-rule labels, and includes `"dropped"` rows so operators see what rules remove.
  - `rule_mode="after"`: omits `"dropped"` series, deduplicates collapsing pre-rule series onto their post-rule label set with **no `query_max_collapse_fan_in` cap** (bounded only by `QueryMemPool`), sets `collapsed_series_count = pre_surviving - post_unique` (matching `PredictionSummary.CollapsedSeries`), sets `rule_outcome` to `"mutated"` if any contributing pre-rule series was mutated (else `"kept"`), and sets `active_in_catalogue = true` if **any** contributing pre-rule series is active in `Catalogue` (`Catalogue.HasSeries(preRuleLabels)`).
- **Lazy per-page latest payload:** Using `lastTimestampMs` stored on `.csg` series descriptors, `last_timestamp_ms`, `latest_value`, `latest_histogram`, and `latest_exemplar` are fetched lazily from the single newest contributing segment/spool inside `[start_ms, end_ms]` **only for the `<= 200` items on the requested page** (never decoding chunks for non-page series or older segments). On mixed float+histogram series, only the newest payload (`LatestValue` or `LatestHistogram`, resolved by `segmentSeq` on equal timestamps) is populated. Across a page, items populate `LatestHistogram.Buckets` in page order until adding an item's buckets would exceed `2,048` cumulative tuples on the page; that item and any subsequent histogram items on the page omit `Buckets` and set `buckets_truncated: true`.

Example `SummaryResponse` (`GET /api/v1/summary`, captured at `2026-12-03T21:00:00Z` on a process started at `2026-12-03T20:00:00Z`, illustrating 38 metrics where all 4,200 series emit 4 DPM/series: a 2,000-series counter drops `pod` to 500 series, a 1,800-series debug metric is dropped, and 36 metrics with 400 series remain unchanged):

```json
{
  "workspace": {"included_dpm": 1.0, "enforce_forwarding": false, "started_at": "2026-12-03T20:00:00Z", "last_reset_at": null},
  "ingest": {"active_window_seconds": 1200, "cap_reached": false, "cap_reason": "", "captured_series": 4200, "overflow_estimated_series": 0, "metric_count": 38, "estimated_dpm": 16800.0, "out_of_order_samples": 0, "duplicate_timestamp_samples": 0},
  "prediction": {
    "rules_revision": 4,
    "before_series": 4200,
    "dropped_series": 1800,
    "collapsed_series": 1500,
    "after_series": 900,
    "reduction_percent": 78.6,
    "before_billable_series_equiv": 16800.0,
    "alloy_projected_dpm": 9600.0,
    "alloy_billable_series_equiv": 9600.0,
    "am_projected_series": 900,
    "am_projected_dpm": 2100.0,
    "am_billable_series_equiv": 2100.0,
    "dropped_by_rule": {"00000000-0000-4000-8000-000000000001": 1800},
    "collapsed_by_rule": {"00000000-0000-4000-8000-000000000002": 1500},
    "collision_warnings": [{"metric": "app_http_requests_total", "dropped_labels": ["pod"], "series_count": 1500}]
  },
  "history": {
    "enabled": true,
    "storage_mode": "disk",
    "configured_retention_seconds": 3600,
    "effective_retention_start_ms": 1796328000000,
    "effective_retention_seconds": 3600,
    "disk_used_bytes": 12451840,
    "disk_cap_bytes": 10737418240,
    "disk_cap_evictions_total": 0,
    "truncated_by_disk_cap": false,
    "degraded_disk_error": "",
    "segment_count": 4
  }
}
```

### 8. Embedded Web UI (`internal/web`)

#### Design System, Static Embedded Assets, Self-Hosted Fonts, and Strict CSP

`internal/web` serves a server-rendered Go `html/template` desktop workbench shell with static assets embedded via `go:embed` and zero Node runtime or frontend build step (no `package.json`, npm dependencies, or bundler; `internal/web/web_test.go` uses a `node` `vm` harness to unit-test JS behaviour locally when `node` is on `PATH` and in CI):

- **Static embedded assets (no `'unsafe-inline'`):** Styles, scripts, vendored charting assets, and self-hosted fonts live under `internal/web/assets/` (`app.css`, `app.js`, `charts.js`, `vendor/uplot.min.css`, `vendor/uplot.iife.min.js`, and `fonts/*.woff2`), served unauthenticated under explicit routes in `internal/web/web.go`. `web.go` computes an 8-character hex SHA-256 hash across every routed embedded asset at package init (`computeAssetHash`) and appends `?v=<8-hex-sha256>` (`Cache-Control: public, max-age=31536000, immutable`) on CSS/JS links so local rebuilds never serve stale assets. Templates contain no inline `<style>`, `<script>`, or `on*` attributes; interactions bind via `data-*` attributes and `addEventListener`. All untrusted metric names, label keys/values, help strings, and exemplars render via `textContent` only.
- **Self-hosted fonts (`internal/web/assets/fonts/`):** Bundles **Hanken Grotesk** (weights `400`, `500`, `600`, or variable `.woff2`, SIL OFL 1.1) and **JetBrains Mono** (weights `400`, `600`, or static/variable `.woff2`, SIL OFL 1.1) directly via `go:embed` from pinned upstream sources (`marcologous/hanken-grotesk` and `JetBrains/JetBrainsMono`) with verified SHA-256 checksums, covering [#17](https://github.com/rknightion/cardiscope/issues/17) inside `M12`. Each `.woff2` file is explicitly routed in `web.go` (`Content-Type: font/woff2`, immutable cache) and included in `computeAssetHash`, referenced from `app.css` via `@font-face` (`font-display: swap`). Licence files (`vendor/uPlot.LICENSE`, `fonts/HankenGrotesk.OFL.txt`, `fonts/JetBrainsMono.OFL.txt`) are never routed over HTTP; they are packaged into release archives and container `/licenses/`. `login.html.tmpl` loads `app.css` (including fonts) and `app.js`, and never loads `uPlot` or `charts.js`.
- **Strict CSP (exported `web.SecurityHeaders` wrapping the root mux):**
  `Content-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'`.
  Zero `'unsafe-inline'` and zero external CDN requests (no Google Fonts `<link>`). Applied across all UI, probe, and API responses alongside `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`. Changing `ContentSecurityPolicy` to add `font-src 'self'` is a security header change requiring a Codex or owner review verdict.
- **Visual design system and desktop-only scope:**
  - Implements the m7kni Design System v2 console palette (`--t2o-*` tokens in `app.css`): light default (`#eef3f6` / `#f6fafb` / `#ffffff`, `#192124` fg, `#59666b` muted, `#1d6a8a` petrol accent) honouring `prefers-color-scheme: dark` (`#101618` / `#161d20` / `#1e2529`, `#e1e5e8` fg, `#95a1a6` muted, `#66aecb` petrol accent) with a `[data-theme]` toggle persisted in `localStorage`.
  - Semantic status badges (`--t2o-ok`, `--t2o-warn`, `--t2o-fail`) always pair colour with a distinct geometric shape (`■ OK`/`■ KEPT`, `◆ WARN`/`◆ COLLAPSED`, `● FAIL`/`● DROPPED`) and status word, meeting WCAG 2.1 AA contrast in both light and dark themes. Numeric tables and stat readouts use `JetBrains Mono` with `font-variant-numeric: tabular-nums`.
  - **Desktop-only scope (owner ruling, 2026-12-04):** Targets desktop viewports (`1440px` reference width and standard desktop screens); no responsive mobile layouts and no screen-reader-specific work are required. Full keyboard usability (tab focus order, `:focus-visible`, `/` search focus, `Ctrl+Enter` query run, `Esc` modal close with dialog focus containment) and WCAG 2.1 AA contrast in both themes remain mandatory.
- **Routing and live-refresh architecture:**
  - `web.NewHandler(opts web.Options)` accepts `ListenAddr` and `AuthChecker func(*http.Request) (authenticated bool)`.
  - `GET /` serves `index.html.tmpl` when authenticated or in unauthenticated mode, or `login.html.tmpl` when unauthenticated in auth mode.
  - On load, `app.js` calls `GET /api/v1/auth/me` to learn whether auth is enabled, routes active views (`#overview`, `#metric/<metric_id>`, `#explore`, `#labels`, `#rules`, `#output`) via URL hash state, sends `X-Cardiscope-CSRF: 1` on mutating API calls and all browser `POST /prom/api/v1/*` and `POST /history/series` calls, and polls `/summary` and the active table every `5s` via `setInterval` (paused automatically when `document.hidden` is true or when the user clicks **Pause**, alongside a manual **Refresh** action). Polling avoids long-lived SSE streams conflicting with `http.Server.WriteTimeout: 30s`.

#### Approved Desktop Workbench Shell and Views

The approved desktop redesign (9 design screens covering the 6 primary views, counter and native-histogram Metric Detail variants, and shared states/dialogs) uses a persistent `200px` left sidebar shell paired with a full-width main workspace. **All existing v1 workbench features remain intact** alongside the new views:

- **Persistent Sidebar Shell (`200px`):**
  - Brand header (`cardiscope`, version, listen address).
  - **Included DPM per series** input with explicit **Apply** (`PATCH /api/v1/workspace`). The session switcher is removed by [#117](https://github.com/rknightion/cardiscope/issues/117).
  - Primary navigation (`Overview` with metric count, `Explore`, `Labels` with label count, `Rules` with rule count, and `Output`; the states/dialogs sheet is a design reference only, not a navigation tab).
  - Footer pinned to bottom: live polling status (`■ OK Live` / paused / error, `Refreshes every 5s`), **Pause** toggle and manual **Refresh** control, compact **one-line history status** (`■ OK History 1h` + disk usage vs cap, or `◆ WARN`/`● FAIL` when truncated, degraded, or disabled), a one-line overflow status linked to the overflowing metrics (`● FAIL Series cap`, `◆ WARN Overflow: 3 metrics`, or `◆ WARN Limit reached earlier`, [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue)), **Theme** toggle, and **Log out** button (shown when `auth_enabled == true`).
  - Full inline banners render at the top of the main workspace whenever real `SummaryResponse` fields report problem states (the overflow banner with its live `● FAIL`, per-metric `◆ WARN`, and historical `◆ WARN` states of [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue), allowlist-mode banner, refresh-failed banner with **Try again**, history shortened by disk cap, history disk full, or history off).

1. **Overview (Metric Catalogue):**
   - Header: metric count, **Paste metrics** modal trigger, **Reset workspace** confirmation trigger (`POST /api/v1/workspace/reset`; the dialog says forwarding turns off and the sender keeps sending), and **Copy Alloy rules** primary action.
   - 4-column stat strip: `Active series now`, `Series after rules` (`% fewer · N dropped, M collapsed`), `Billable series, Alloy rules` (showing `N/A` when `estimated_dpm` is `null`), and `Billable, Adaptive Metrics` (noting rules that still need an aggregation choice).
   - **"Where series come from"** proportional bar + legend (top 3 metrics and remaining `N others`).
   - Filter/toolbar strip: search input (`/` shortcut), segmented **Rule outcome** filter (`All | Kept | Collapsed | Dropped` -> `GET /metrics?outcome=...`), **Metric type** filter (`all` + all 8 canonical types), **Overflowing only (N)** toggle (`GET /metrics?overflow=only`, shown while metrics overflow), and **Sort** control (`series_desc`, `series_asc`, `dpm_desc`, `name_asc`, `overflow_desc`).
   - Metrics table: row checkboxes drive a sticky bottom **Selection bar** (`N metric(s) selected`, **Drop selected**, **Keep only selected**); clicking a metric row/link opens **Full-page Metric Detail** (replacing the slide-over drawer). Shows metric name + help preview + anomaly badges (`OOO`, `duplicates`, and `◆ OVERFLOW ~48k` while the metric is overflowing, or `OVF:<samples>` for earlier overflow), `Type` (noting `histogram · native` when `has_native_histogram == true`), `Series`, `Share` bar + `%`, `Samples/min` (`N/A` when `estimated_dpm` is `null`), `After rules`, and `Rules` (`■ KEPT` / `◆ COLLAPSED` / `● DROPPED` + affecting rule reference(s) from `MetricRow.affecting_rules`, plus per-metric **Keep** / remove-drop-rule action). Includes **Pagination** (`Previous` / `Next`) and the **"Waiting for samples"** empty state with copyable Alloy `prometheus.remote_write` snippet.
2. **Full-Page Metric Detail (`#metric/<metric_id>` - Counter/Gauge and Native Histogram views):**
   - Header: metric name, breadcrumb `Overview / <type> · <help>`, **Open in Explore** (pre-fills Explore with the metric's default PromQL query), **Drop metric** (or **Keep metric** if dropped), and quick action for the top-cardinality label (e.g. **Drop `<label>` label**).
   - 4-column stat strip: `Active series` (`% of all series`, plus `◆ WARN about N more not captured` and the flag to raise while the metric is overflowing), `After rules` (summarising `affecting_rules`, e.g. `Rule 2 drops request_id`, or `No rule touches this metric`), `Samples per minute` (`N/A` when `null`), and `Labels` count (or `Bucket schema` on native histograms from `LatestHistogram.Schema`).
   - **Time-series chart (`uPlot`):** Metric-type default PromQL query (`sum by (<label>) (rate(<m>[5m]))` for counters, `histogram_quantile(0.95, sum by (<label>) (rate(<m>[5m])))` for native histograms, selector for gauges/others), `Before rules | After rules` segmented toggle (`rule_mode=before|after`), range selector (`15m | 1h` bounded by effective retention), brush zoom with **Reset zoom**, inline `◆ WARN` collapse caveat when `rule_mode=after` collapses series, and a keyboard-navigable series legend/stats table (`Series`, `Min`, `Average`, `Max`, `Latest`, click row to isolate).
   - **Latest Bucket Distribution (native histograms only):** Single-series selector dropdown, metadata (`count`, `sum`, `schema`, latest timestamp from `POST /history/series`), and horizontal bar + count table from `LatestHistogram.Buckets` (noting truncation when `buckets_truncated == true`).
   - **Latest Exemplar:** Shown when exemplars exist (`value`, age, exemplar labels rendered via `textContent`).
   - **Labels section:** **Keep only ticked labels** (expanding into explicit `drop_metric_label` rules for unchecked observed labels, with future-exporter caveat), **Dry run** (`POST /rules/validate`), label table with `Keep` checkboxes, distinct value counts, top-K values (hiding high-cardinality 1:1 values behind an explicit "show 20" toggle), **Drop label on this metric**, and preserved **Drop series matching value** action on top-K values (`drop_series` rule).
   - **Series table (`POST /api/v1/history/series`):** Paginated (`Previous` / `Next`), filterable by PromQL label matchers, showing `Labels`, `State` (`Active` from `active_in_catalogue` vs `History only`), `Rules` (`■ KEPT` / `◆ COLLAPSED` / `● DROPPED` / mutated), `Latest` value, and `Last sample` (strictly from `HistorySeriesItem.last_timestamp_ms`; omitted/empty when history is disabled).
3. **Explore (`#explore`):**
   - Dedicated PromQL workbench backed by `POST /prom/api/v1/query_range`, `/query`, and `/query_exemplars` (`X-Cardiscope-CSRF: 1`).
   - Controls: PromQL textarea (`Ctrl+Enter` runs), **Run query**, dynamic **Examples** picker (derived from live workspace metrics), **Range**, **Step** (`Auto` or explicit), `Before rules | After rules` toggle, and `Auto-refresh every 15s (pauses when zoomed)` checkbox.
   - Displays inline `◆ WARN` / `● FAIL` notices for `rule_mode=after` collapses, query series limits (`warnings`), raw histogram guardrail rejections (`422`), and disabled history.
   - Renders `uPlot` range charts with brush zoom + **Reset zoom**, step/duration readout, keyboard-navigable series stats table (click row to isolate), native-histogram bucket view where applicable, and **Latest Exemplars** table.
4. **Labels (`#labels`):**
   - Split master-detail workspace (table on left, inline Label Detail panel on right replacing the slide-over drawer) with search (`/`), preserved **Sort** (`values_desc`, `metrics_desc`, `name_asc`), and **Pagination**.
   - Highlights 1:1 cardinality labels (`◆ WARN one series per value`); inline detail panel (`GET /labels/{label_id}`) provides **Drop everywhere** (`drop_label`), top-20 values table, and affected metrics list with per-metric **Drop on this metric** (`drop_metric_label`).
5. **Rules (`#rules`):**
   - Header with revision number, **Import JSON**, **Export JSON**, **Clear all**, and **Copy Alloy rules**; 4-column impact strip (`Before`, `Dropped`, `Collapsed`, `After`); inline **Collisions** warning banner.
   - Ordered rules table (`1..N` with `↑` / `↓` reorder, `Kind`, `Matches`, `Comment`, `Effect` badge, `On` toggle, **Edit**, **Delete**), conditional **Add / Edit rule** form covering all 8 IR kinds with **Dry run** preview and inline `FieldError` list, and **Import rules** (`.json` file upload or paste + **Dry run** + **Replace rules with import**).
6. **Output (`#output`):**
   - Three v1 subtabs driven verbatim by the Go backend emitters: **Alloy `prometheus.relabel`** (options form + Fleet Management pipeline wrapper + preserved **Regenerate**, **Copy**, **Download `relabel.alloy`**), **Adaptive Metrics JSON** (inline `needs_aggregation_choice` banner, expressibility table with inline aggregation picker + **Apply**, preserved **Refresh**, **Copy**, **Download JSON**), and **Markdown summary** (preserved **Refresh**, **Copy**, **Download `.md`**). Post-v1 [#21](#10-opentelemetry-collector-and-terraform-emitters-21-internalemit) expands this bar to five subtabs by adding **OpenTelemetry Collector** and **Terraform HCL**.
7. **Empty-state Alloy snippet:** `#empty-alloy-snippet` adds a `bearer_token` placeholder line in auth mode; the UI never holds the token.
8. **Shared States and Dialogs:**
   - Deferred loading skeletons (`after 200ms`), **Reset workspace** confirmation dialog, **Paste metrics** modal (`Esc` closes, focus starts in textarea and stays inside dialog), and **Log in** screen (`login.html.tmpl`).
   - **Real-data grounding:** Every health/status badge derives strictly from real `SummaryResponse` (`ingest`, `prediction`, `history`) and HTTP response state. No fabricated `first seen` or `last sample` columns appear where the API has no such field, and all Alloy/AM/Markdown code blocks come directly from Go emitters.

#### Vendored Charting Library and Frontend Data/CSP Contract

- **Vendored library (`uPlot 1.6.32`, MIT):** Vendored in `M12-B` under `internal/web/assets/vendor/` (`uplot.iife.min.js` `51,081 B`, `uplot.min.css` `1,857 B`, `uPlot.LICENSE` `1,078 B`) and embedded via `go:embed` with `?v=<8-hex-sha256>`.
- **Strict CSP preserved (`style-src 'self'; font-src 'self'` without `'unsafe-inline'`):** `uPlot 1.6.32` uses CSSOM property assignments only (`el.style.<prop> = ...`), permitted under W3C CSP Level 3 without `'unsafe-inline'`. `M12-B` adds a static regression test in `internal/web/web_test.go` inspecting the vendored minified `uplot.iife.min.js` bundle to block unsafe upgrades, and `M12-C` verifies zero `securitypolicyviolation` events in a real headless Chromium (or Orca) browser across render, resize, hover, brush zoom, and light/dark theme toggle.
- **Modular static JS:** Charting utilities live in `internal/web/assets/charts.js` alongside `app.js`.
- **Behavioural contracts:**
  1. **Query transport:** Browser chart and Explore queries always use `POST` (`/prom/api/v1/query_range`, `/query`, `/query_exemplars`, `/history/series`) with `X-Cardiscope-CSRF: 1` (and `/labels/{label_id}` instead of `GET /prom/api/v1/label/{name}/values`) so raw label matchers stay out of URL history and proxy access logs.
  2. **Effective retention status:** Sidebar shows compact one-line history status (`SummaryResponse.history`) while full inline notices surface `truncated_by_disk_cap`, `degraded_disk_error`, and disabled history (`-history-retention=0s`).
  3. **Theme and keyboard parity:** `uPlot` instances subscribe to `[data-theme]` toggle events, re-read computed `--t2o-*` CSS custom properties, and redraw with WCAG 2.1 AA series palettes and distinct line dash styles in both themes. Every chart pairs with a keyboard-navigable series stats table.
  4. **Zoom-aware refresh:** Decouple chart refresh from the 5-second `/summary` poll; pause chart auto-refresh (`>= 15s` when opted in on live tail) automatically whenever the user brushes/zooms to a historical range or `document.hidden` is true.
  5. **v1 native histogram scope:** Render native histogram trends in `uPlot` via scalar PromQL (`histogram_quantile`, `histogram_sum`, `histogram_count`, `histogram_avg`) and inspect latest bucket distributions per series via the horizontal bucket bar/table view (deferring logarithmic 2D Canvas heatmaps to [Future Improvements](#future-improvements)).

### 9. Self-Observability, Configuration, and Packaging (`internal/selfobs`, `internal/config`)

#### Health Probes, Readiness Draining, and `/metrics`

- `GET /healthz`: returns `200 OK` `{"status":"ok","version":"<v>"}` unconditionally.
- `GET /readyz`: backed by an `atomic.Bool` readiness gate in `internal/selfobs`. Returns `200 OK` `{"status":"ready"}` while serving and `503 Service Unavailable` `{"status":"draining"}` once `SIGINT`/`SIGTERM` triggers shutdown.
- **Graceful shutdown drain and query cancellation:** On `SIGINT`/`SIGTERM`, `cmd/cardiscope/main.go` flips the readiness gate to draining (`POST /api/v1/write` and `GET /readyz` immediately return `503`), sleeps for `-shutdown-drain-delay` (default `0s` for instant local Ctrl-C exit; `5s` recommended behind load balancers) while keeping the listener open, then cancels `http.Server.BaseContext` immediately before `srv.Shutdown` (`5s` timeout) so in-flight `15s` PromQL queries target prompt cancellation within the `5s` shutdown window (verified in Fault-injection check #5). Only **after** `srv.Shutdown` returns does `main.go` close the `workspace.Workspace` and then `history.Manager` (LIFO `defer` order, draining background workers and wiping scratch data before exit).
- **Narrow observer interfaces (`internal/selfobs`):** Live gauges (`cardiscope_active_series`, the three `cardiscope_catalogue_overflow_*` families, `cardiscope_history_disk_used_bytes`, `cardiscope_history_disk_cap_bytes`, `cardiscope_history_active_buffer_bytes`, `cardiscope_history_queries_inflight`) are registered as pull callbacks on `selfobs.MetricsOptions`. Event counters and histograms use narrow consumer-side interfaces satisfied by `*selfobs.Metrics` (`Observer` for `internal/ingest` and `internal/rules`, `HistoryObserver` for `internal/history`'s 4 counter families, `QueryObserver` for `internal/query`'s counter and histogram), avoiding wide shared interface coupling across unrelated packages.
- **`GET /metrics`:** Standard-library Prometheus text exposition formatter in `internal/selfobs/metrics.go` emitting Go runtime gauges (`go_memstats_heap_inuse_bytes`, `go_memstats_alloc_bytes`, `go_gc_heap_live_bytes` from the runtime metric `/gc/heap/live:bytes`, `go_goroutines`) and fixed low-cardinality `cardiscope_*` metrics (never carrying identifiers, metric names, label values, or query strings):
  - `cardiscope_ingest_requests_total{protocol,status}` (`protocol` in `{"prw2","prw1","exposition","unknown"}` where `"unknown"` counts pre-negotiation rejections; `status` = HTTP status code string e.g. `"204"`, `"400"`)
  - `cardiscope_ingest_samples_total{protocol}`
  - `cardiscope_ingest_histograms_total{protocol}`
  - `cardiscope_ingest_duration_seconds` (buckets `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]`)
  - `cardiscope_active_series` (gauge)
  - `cardiscope_catalogue_overflow_records_total{reason}` (series records refused by the catalogue since start, kept across reset; `reason` in `{"series_limit","metric_series_limit","label_pair_limit","label_name_limit","string_memory","metric_limit"}`; [#19](https://github.com/rknightion/cardiscope/issues/19))
  - `cardiscope_catalogue_overflow_metrics` (gauge: metrics with a refused series within `3 * (activeWindow / 4)`, refreshed on each `Sweep`)
  - `cardiscope_catalogue_overflow_sketches` (gauge: per-metric overflow sketch slots in use, at most `64`)
  - `cardiscope_predict_duration_seconds` (buckets `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]`)
  - `cardiscope_history_disk_used_bytes` (gauge)
  - `cardiscope_history_disk_cap_bytes` (gauge: effective global cap after `tmpfs`/free-space clamping; `0` when disabled)
  - `cardiscope_history_active_buffer_bytes` (gauge: estimated RAM of the active history spool)
  - `cardiscope_history_segments_sealed_total{reason}` (`reason` in `{"age","spool_size","coalesce"}`)
  - `cardiscope_history_evictions_total{reason}` (`reason` in `{"disk_cap","retention"}`)
  - `cardiscope_history_disk_errors_total{op}` (`op` in `{"init","seal","read","evict"}`)
  - `cardiscope_history_samples_dropped_total{reason}` (counts dropped float samples, native histograms, and exemplars; `reason` in `{"out_of_window","future_skew","disk_degraded","seal_backpressure","overflow","series_cap"}`)
  - `cardiscope_history_queries_total{endpoint,outcome}` (`endpoint` in `{"query","query_range","series","labels","label_values","exemplars","metadata","history_series"}`, `outcome` in `{"ok","bad_data","limit","timeout","canceled","error"}`)
  - `cardiscope_history_query_duration_seconds` (histogram, buckets `[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15]`)
  - `cardiscope_history_queries_inflight` (gauge)
- **Readiness under scratch-disk degradation:** `GET /readyz` remains `200 OK` if scratch disk degrades (`dir_unwritable`, `disk_full`, `io_error`) so live remote-write ingest and the cardinality workbench stay up; operators alert on `cardiscope_history_disk_errors_total` and see `degraded_disk_error` in the UI.
- **Native TLS self-telemetry ([#22](https://github.com/rknightion/cardiscope/issues/22)):** Native TLS adds `+2` metric families (`cardiscope_tls_cert_expiry_timestamp_seconds` and `cardiscope_tls_cert_reloads_total{result}`); see [Section 11](#11-native-tls-listener-support-22-cmdcardiscope-internalconfig).

#### Authoritative Configuration Surface (`internal/config`)

Precedence (highest to lowest): **CLI flags > flat `CARDISCOPE_*` environment variables > built-in defaults**. Using standard-library `flag.FlagSet` plus flat environment variables avoids storing secrets in a general-purpose configuration file and keeps `go.mod` free of a YAML dependency. The baseline CLI flags (after the [#117](https://github.com/rknightion/cardiscope/issues/117) removals and renames) plus the environment-only `CARDISCOPE_AUTH_TOKEN` setting are extended with 3 history CLI flags (`-data-dir`, `-history-retention`, `-history-max-disk-bytes`), tracking whether `-history-max-disk-bytes` (or `CARDISCOPE_HISTORY_MAX_DISK_BYTES`) was set so unset default caps detect Linux `tmpfs` while `-history-retention=0s` disables history cleanly. Durations use `time.ParseDuration`.

| CLI Flag | Environment Variable | Go Type | Default | Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `-version` | - | `bool` | `false` | Print version and exit. |
| `-listen` | `CARDISCOPE_LISTEN` | `string` | `127.0.0.1:8080` | `host:port`; non-loopback fails closed without an auth token or `-allow-unauthenticated`. |
| `-allow-unauthenticated` | `CARDISCOPE_ALLOW_UNAUTHENTICATED` | `bool` | `false` | Explicit opt-in for unauthenticated non-loopback bind; conflicts with an auth token. |
| `-allowed-hosts` | `CARDISCOPE_ALLOWED_HOSTS` | `string` | `""` | Comma-separated extra allowed `Host` values (or `*`) when auth is disabled. |
| `-shutdown-drain-delay` | `CARDISCOPE_SHUTDOWN_DRAIN_DELAY` | `time.Duration` | `0s` | `0s..60s`; delay returning `503` before `srv.Shutdown`. |
| `-log-level` | `CARDISCOPE_LOG_LEVEL` | `string` | `info` | `debug` \| `info` \| `warn` \| `error`. |
| `-max-series` | `CARDISCOPE_MAX_SERIES` | `int` | `1000000` | `100..1000000` (`250000` until the last #117 build-plan pull request); replaces `-max-series-per-session` and `-max-series-global` ([#117](https://github.com/rknightion/cardiscope/issues/117)). |
| `-max-series-per-metric-percent` | `CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT` | `int` | `50` | `1..100`; no metric holds more than `max(1, floor(max_series * pct / 100))` series; `100` turns the per-metric cap off ([#19](https://github.com/rknightion/cardiscope/issues/19), [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue)). |
| `-active-window` | `CARDISCOPE_ACTIVE_WINDOW` | `time.Duration` | `20m` | `1m..2h`. |
| `-auth-token-file` | `CARDISCOPE_AUTH_TOKEN_FILE` | `string` | `""` | File path holding the shared token (`>= 32` bytes after trimming trailing `\r\n`); polled every 30s for rotation without restart; preferred form. Replaces `-admin-token-file`. |
| - | `CARDISCOPE_AUTH_TOKEN` | `string` | `""` | The shared token itself (`>= 32` bytes), for containers. Replaces `CARDISCOPE_ADMIN_TOKEN`. |
| `-auth-token` | - | `string` | `""` | The shared token itself (`>= 32` bytes). Visible in `ps` and `/proc/<pid>/cmdline`; prefer the file or environment forms. New in #117. |

The four token sources are mutually exclusive: setting more than one, or any of them with `-allow-unauthenticated`, fails startup with a configuration conflict.
| `-cookie-secure` | `CARDISCOPE_COOKIE_SECURE` | `bool` | `false` | Set `Secure` attribute on login cookies. |
| `-data-dir` | `CARDISCOPE_DATA_DIR` | `string` | `""` | Scratch history directory; empty uses `<temp>/cardiscope-uid-<euid>/run-<uuid>/` (verified `0700` owner parent) with startup dead-run sweep and graceful exit wipe; explicit path enforces leaf `O_NOFOLLOW` + `fstat`, `os.OpenRoot`, lockfile, sentinel wipe, and `0700` `workspace/`. |
| `-history-retention` | `CARDISCOPE_HISTORY_RETENTION` | `time.Duration` | `1h` | `0s` (disabled, zero disk I/O) or `5m..24h` (rejects `< 0s`, `> 0s and < 5m`, and `> 24h`); may be shorter or longer than `-active-window`. |
| `-history-max-disk-bytes` | `CARDISCOPE_HISTORY_MAX_DISK_BYTES` | `int64` | `10737418240` (`10 GiB`) | `64 MiB` (`67108864`) to `100 GiB` (`107374182400`); auto-clamped at startup to `80%` free space on all platforms and `min(64 MiB, 50% free)` on Linux `tmpfs` when not explicitly set. On Kubernetes, set explicitly below the pod's `ephemeral-storage` limit because the free-space clamp inspects the node's disk, not the pod's limit. |

Post-v1 native TLS adds `+2` CLI flags (`-tls-cert`, `-tls-key`) and matching environment variables; see [Section 11](#11-native-tls-listener-support-22-cmdcardiscope-internalconfig).

Fixed internal safety constants (compiled constants in `internal/config`, not CLI flags in v1):

- **Ingest byte and wire caps:** `max_request_bytes = 8 MiB`, `max_decoded_bytes = 32 MiB`, `max_batch_bytes = 32 MiB`, `max_inflight_writes = 64`, `compressed_pool = 16 MiB`, `decoded_pool = 48 MiB`, `max_timeseries_per_request = 20,000`, `max_label_pairs_per_request = 320,000`, `max_labels_per_series = 128`, `max_symbols = 200,000`, `max_symbol_bytes = 4 KiB`, `max_samples_per_request = 100,000`, `max_histograms_per_request = 20,000`, `max_histogram_buckets_per_request = 200,000`, `max_histogram_spans_per_request = 50,000`, `max_custom_values_per_request = 50,000`, `max_histogram_buckets_per_sample = 1,024`, `max_histogram_spans_per_side = 256`, `max_custom_values_per_sample = 1,024`, `max_exemplars_per_request = 20,000`, `max_exemplar_labels = 32`, `max_exemplar_label_bytes = 512`, `max_exemplar_bytes_per_request = 1 MiB`, `max_metadata_per_request = 20,000`, `max_label_name_bytes = 1 KiB`, `max_label_value_bytes = 4 KiB`, `max_help_bytes = 1,024`, `max_unit_bytes = 128`.
- **Catalogue memory caps:** `max_metrics = 25,000`, `max_label_names = 25,000`, `max_family_metadata = 25,000`, `max_label_pairs = 16 * max_series` (`16,000,000` at the default), `max_string_bytes = 128 MiB` (the series cap is the `-max-series` flag).
- **History and query caps:** `history_spool_interval = 2m`, `history_spool_max_bytes = clamp(effectiveDiskCap / 4, 1 MiB, max(16 MiB, 256 B * max_series))` (`4x` uncompressed), `history_seal_max_partitions = 64`, `history_max_pending_spools = 2` (`1` when `effectiveDiskCap <= 128 MiB`), `history_coalesce_span = 15m`, `history_subblock_max_series = 512`, `history_subblock_max_bytes = 128 KiB`, `history_chunk_max_samples = 120`, `history_tier1_max_label_values = 256`, `history_max_spool_series = 2 * max_series`, `history_max_segment_series = 2 * max_series`, `history_tmpfs_default_cap = 64 MiB`, `history_max_concurrent_seals = 2`, `history_max_ooo_window = 30m`, `history_max_future_skew = 10m`, `history_enospc_backoff = 30s`, `max_query_body_bytes = 64 KiB`, `max_query_get_bytes = 16 KiB`, `max_concurrent_queries = 4`, `query_mem_pool_bytes = 32 MiB`, `query_max_open_fds = 8` (per active `Querier`), `query_timeout = 15s`, `query_lookback_delta = 5m`, `query_max_samples = 1,000,000`, `query_max_histogram_buckets = 2,000,000`, `query_max_steps = 1,200`, `query_default_series_limit = 50` (`/query` and `/query_range`; `100` on `/query_exemplars`; `500` on discovery/metadata), `query_max_series_limit = 500`, `query_max_collapse_fan_in = 1,000` (`/query` and `/query_range` only), `query_max_histogram_series = 10`, `query_max_histogram_steps = 120` (`/query_range` only), `query_max_histogram_response_bytes = 8 MiB`.
- **Rule and API caps:** `max_rules = 200`, `prediction_churn_interval = 15s`, `max_concurrent_dry_runs = 2`, `predict_max_workers = 4`, `max_regex_length = 1,024`, `max_rule_field_bytes = 4 KiB`, `max_rule_source_labels = 16`, `max_keep_metrics_entries = 500`, `max_login_body_bytes = 4 KiB`, `max_workspace_body_bytes = 64 KiB`, `max_rules_body_bytes = 1 MiB`, `default_included_dpm = 1.0`.
- **Auth and rate-limit caps:** `max_auth_cookies = 1,024` (oldest evicted on overflow), `auth_cookie_ttl = 8h`, `login_rate_limit = 20 req/s` (burst `40`), `write_auth_fail_rate_limit = 20 req/s` (burst `40`).

#### Packaging and Release

- Single static `CGO_ENABLED=0` binary (`<= 25 MiB` budget enforced by `just build`; bundling vendored `uPlot 1.6.32` and self-hosted `.woff2` fonts adds ~200-350 KiB on top of the ~15.25 MiB `M11` binary) for `linux/{amd64,arm64}`, `darwin/{amd64,arm64}`, and `windows/amd64` built by GoReleaser (`.goreleaser.yaml`). In `M12-B`, `archives[].files` explicitly bundles `LICENSE`, `README.md`, `internal/web/assets/vendor/uPlot.LICENSE`, `internal/web/assets/fonts/HankenGrotesk.OFL.txt`, and `internal/web/assets/fonts/JetBrainsMono.OFL.txt`.
- Multi-arch `gcr.io/distroless/static-debian13:nonroot` container image (`Dockerfile`): pre-creates `/var/lib/cardiscope` (`0700`, `65532:65532`) in the build stage and copies `/licenses/LICENSE`, plus in `M12-B` `/licenses/uPlot.LICENSE`, `/licenses/HankenGrotesk.OFL.txt`, and `/licenses/JetBrainsMono.OFL.txt`, updating OCI `org.opencontainers.image.licenses` to `"Apache-2.0 AND MIT AND OFL-1.1"`.
- Container deployment guidance (`README.md` and `Dockerfile` comments): set `GOMEMLIMIT=1600MiB` with a `2 GiB` memory limit and `4` vCPU at the default `1,000,000`-series cap; for a smaller `-max-series`, size the limit at about `2 GiB * max_series / 1,000,000` with a `512 MiB` floor (the `250,000` point is the measured `512 MiB` soak) and set `GOMEMLIMIT` to `78%` of it; at startup, when `GOMEMLIMIT` is set below `1600 MiB * max_series / 1,000,000`, `cardiscope` logs one `WARN` naming both values (it does not read cgroup limits), mount a disk-backed writable scratch volume (e.g. `-v cardiscope-scratch:/var/lib/cardiscope` + `-data-dir /var/lib/cardiscope`), avoid RAM-backed `tmpfs` `/tmp` for multi-GiB disk caps, set `-history-max-disk-bytes` explicitly below the pod's `ephemeral-storage` limit on Kubernetes (where the `80%` free-space clamp sees the node's disk, not the pod's limit), and pass `-history-retention=0s` for diskless `--read-only` deployments.
- Automated releases use `release-please` and `publish.yml` via the maintainer's OpenBao (secrets broker) `broker-token` GitHub App token service.

### 10. OpenTelemetry Collector and Terraform Emitters (#21) (`internal/emit`)

This post-v1 addition ([#21](https://github.com/rknightion/cardiscope/issues/21); implementation details in [Post-v1 Plan: #21](#post-v1-plan-21-opentelemetry-collector-and-terraform-emitters)) adds two emitters to `internal/emit` over the shared Rule Intermediate Representation (`rules.RuleSet`, `schema_version: 1`): an OpenTelemetry Collector (`otelcol-contrib`) `filter`/`transform` processor YAML emitter and a Terraform HashiCorp Configuration Language (HCL) emitter for Grafana Cloud Adaptive Metrics. Both emitters are verified in tests and CI against pinned upstream CLIs (`otelcol-contrib validate` and offline `terraform fmt -check` + `terraform validate`).

#### Problem Statement

Teams adopting OpenTelemetry Collector pipelines or managing Grafana Cloud Adaptive Metrics through Terraform cannot paste Alloy `prometheus.relabel` River blocks or raw Adaptive Metrics JSON directly into their infrastructure repositories. Translating Prometheus relabel rules to OpenTelemetry Transformation Language (OTTL) or Terraform HCL by hand introduces silent semantic bugs (unanchored OTTL regexes, missing-attribute `nil` mismatches, `confmap` `${...}` interpolation, and mismatched Terraform provider resource types) unless the tool emits canonical syntax and validates it automatically against the upstream CLIs.

#### Goals, Non-Goals, and Compatibility

- **Goals:**
  - Emit copy-ready OpenTelemetry Collector `filter` and `transform` processor YAML (`processors:` fragment) using modern non-deprecated OTTL syntax (`metric_conditions` and `metric_statements`), with explicit per-rule expressibility diagnostics.
  - Emit copy-ready, `terraform fmt`-canonical `grafana-adaptive-metrics_rule` HCL blocks from the existing `EmitAdaptiveMetrics` output so JSON and HCL stay consistent.
  - Expose both emitters through additive `/api/v1/emit/*` endpoints and two new subtabs inside the existing embedded Web UI Output view (`#output`), preserving strict Content Security Policy (CSP) and zero frontend build steps.
  - Validate emitted fixtures against pinned `otelcol-contrib` and offline `terraform` (with a local SHA-256-verified provider filesystem mirror) locally via `just setup` and fail-closed in CI.
- **Non-Goals:**
  - Zero new runtime Go module dependencies in `go.mod` (YAML and HCL are rendered with standard-library `strings.Builder` and dedicated escaping helpers, staying within the `25 MiB` static binary budget enforced by `just build`).
  - No changes to the `schema_version: 1` Rule IR schema, `EmitAlloy`, `EmitAdaptiveMetrics`, `EmitSummary`, `alloy fmt` + `alloy validate`, or `tools/relabeldiff`.
  - No outbound Grafana Cloud API calls, no Terraform state management, no `grafana-adaptive-metrics_ruleset` emission (avoiding destructive segment-wide overwrites), and no live OpenTelemetry Collector end-to-end ingestion test in this milestone.
  - No new relabel actions outside the 8 existing Rule IR kinds (`internal/rules/ir.go` defines `drop_metric`, `keep_metrics`, `drop_metric_label`, `drop_label`, `keep_labels`, `drop_series`, `keep_series`, and `replace`, compiling to the 5 Prometheus relabel actions `drop`, `keep`, `replace`, `labeldrop`, and `labelkeep`; actions outside the IR such as `hashmod`, `labelmap`, `lowercase`, `uppercase`, `keepequal`, and `dropequal` remain out of scope).
- **Shared Seams and Package DAG:**
  - Package DAG stays strictly unidirectional (`internal/api -> internal/emit -> internal/rules -> internal/catalogue`; `internal/emit` never imports `internal/api` or `internal/workspace`).
  - `internal/rules/ir.go` exports three read-only value-receiver methods on `CompiledStep`: `StaticTarget() (string, bool)`, `StaticReplacement() (string, bool)`, and `MutatesLabel(name string) bool` (wrapping `stepMutatesLabel`), so `internal/emit` reuses existing template parsing and label-mutation provenance instead of duplicating them.
  - `internal/emit` generalises its existing `ErrInvalidOptions` sentinel to `errors.New("invalid emit options")` and reuses `ExpressibilityReport`, `RuleExpressibility`, and internal header/comment validation across Alloy, Adaptive Metrics JSON, OpenTelemetry Collector, and Terraform emitters.

#### Alternatives Considered

1. **Standard-library rendering vs third-party YAML/HCL libraries (`gopkg.in/yaml.v3`, `hashicorp/hcl/v2`):** Emitted YAML and HCL have fixed, shallow schemas. Rendering with `strings.Builder` and explicit escaping helpers adds zero runtime modules to `go.mod`, avoids transitive vulnerability surface in `govulncheck`, and controls exact formatting (`terraform fmt` alignment and YAML single-quoted OTTL readability).
2. **OTTL `filter`/`transform` (`metric_conditions`/`metric_statements`) vs legacy `filter.metrics` or `metricstransformprocessor`:** Legacy `filter.metrics` is deprecated in `v0.166.0`, and `metricstransformprocessor` uses a narrower custom DSL with weaker regex and label-keep primitives. Modern OTTL `filter` and `transform` are the upstream standard and validate every expression during `otelcol-contrib validate`.
3. **Read/write filter hoisting + staged processors vs flat single pair or rejecting interleaved rules:** A flat `[filter, transform]` pair silently reorders a filter that depends on an earlier `replace`, while rejecting interleaved rules breaks valid rule sets. Hoisting independent filters ahead of non-conflicting transforms collapses typical rule sets to one `filter` + one `transform`, while numbered stages preserve exact top-to-bottom semantics when dependencies genuinely interleave.
4. **Individual `grafana-adaptive-metrics_rule` vs `grafana-adaptive-metrics_ruleset`, `jsondecode`, or `grafana/grafana`:** `grafana/terraform-provider-grafana` defines no Adaptive Metrics resource. `grafana-adaptive-metrics_ruleset` replaces every rule in a segment on apply, making copy-paste hazardous alongside existing rules or recommendations. Emitting individual `grafana-adaptive-metrics_rule` blocks is additive and safe to review per onboarding PR (operators who manage a segment-wide `ruleset` can already feed `adaptive-metrics-rules.json` into `jsondecode(file(...))`).
5. **Pinned CLI validators vs Go-only syntax checks:** Go unit tests alone cannot catch OTTL parser drift, deprecated processor keys, or Terraform provider schema mismatches. Pinned `otelcol-contrib` and offline `terraform` catch contract regressions automatically.

#### Primary Sources Verified for #21 (2026-12-06)

| Area | Primary Source | Version / Tag Checked | Key Verified Facts |
| :--- | :--- | :--- | :--- |
| OTel Collector `filter` & `transform` Processors | [opentelemetry-collector-contrib `processor/filterprocessor/`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.166.0/processor/filterprocessor), [`processor/transformprocessor/`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.166.0/processor/transformprocessor), [`transformprocessor/internal/common/metrics.go`](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.166.0/processor/transformprocessor/internal/common/metrics.go) | `v0.166.0` | Legacy `filter.metrics` is deprecated in favour of `filter.metric_conditions`. Advanced Config groups (`- conditions: [...]` and `- statements: [...]`) without explicit `context:` trigger per-group context inference (`metric` vs `datapoint`) while uniformly accepting explicit `metric.name` and `datapoint.attributes[...]` prefixes. Default `error_mode` is `ignore`. |
| OTTL Grammar, Contexts, & Built-in Functions | [opentelemetry-collector-contrib `pkg/ottl/`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.166.0/pkg/ottl), [`pkg/ottl/contexts/ottldatapoint/README.md`](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.166.0/pkg/ottl/contexts/ottldatapoint/README.md), [`pkg/ottl/contexts/ottlmetric/README.md`](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.166.0/pkg/ottl/contexts/ottlmetric/README.md), [`pkg/ottl/ottlfuncs/`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.166.0/pkg/ottl/ottlfuncs) | `v0.166.0` | `participle.Unquote("String")` parses Go-escaped double-quoted strings. `ottldatapoint` exposes `datapoint.attributes[""]` and parent `metric.name` (non-nullable `string` in `ottlmetric`). `IsMatch`, `delete_matching_keys`, `keep_matching_keys`, and `replace_pattern` compile **unanchored** Go RE2 (`regexp.Compile`). `IsMatch` returns `false` when target is missing (`nil`). `Concat` formats missing (`!ok`) elements as literal `"<nil>"`. `replace_pattern` is a no-op on `nil` and calls `Regexp.ReplaceAllString` (same `$1`/`${1}`/`$$` capture syntax as Go `regexp.Expand`). |
| OTel Collector `confmap` Expansion | [opentelemetry-collector `confmap/resolver.go`](https://github.com/open-telemetry/opentelemetry-collector/blob/main/confmap/resolver.go) | `main` (checked `2026-12-06`) | `Resolver` expands `${...}` embedded URIs/env vars and then runs `strings.ReplaceAll(v, "$$", "$")` on every resolved string value. Doubling `$` -> `$$` prevents `${env:...}`/`${file:...}` expansion and preserves literal `$` (including regex `$` anchors and `$1` replacements). |
| Grafana Adaptive Metrics Terraform Provider | [grafana/terraform-provider-grafana-adaptive-metrics `docs/resources/rule.md`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/docs/resources/rule.md), [`internal/provider/rule_resource.go`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/internal/provider/rule_resource.go), [`internal/provider/rules_schema.go`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/internal/provider/rules_schema.go), [`internal/provider/provider.go`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/internal/provider/provider.go); checked `grafana/terraform-provider-grafana` `docs/resources` | `v0.4.0` | `grafana/terraform-provider-grafana` defines **no** Adaptive Metrics resources. The official provider is `grafana/grafana-adaptive-metrics` (type name `grafana-adaptive-metrics`), defining `grafana-adaptive-metrics_rule` and `grafana-adaptive-metrics_ruleset`. Verified `rule` attributes: required `metric`; optional `match_type`, `drop`, `drop_labels`, `keep_labels`, `aggregations`, `aggregation_interval`, `aggregation_delay`, `auto_import`, `segment` (no `policy_id`). Individual `_rule` resources conflict with `_ruleset` on the same segment. `provider.Configure` is not invoked during `terraform validate`. |
| Offline Terraform Validation | [HashiCorp Terraform `v1.17.3`](https://releases.hashicorp.com/terraform/1.17.3/terraform_1.17.3_SHA256SUMS), Terraform CLI `filesystem_mirror` unpacked layout | `v1.17.3` | Unpacked mirror layout is `<mirror>/registry.terraform.io/<namespace>/<type>/<version>/<os>_<arch>/`. Combining `TF_CLI_CONFIG_FILE` (`filesystem_mirror` + `direct { exclude = ["*/*"] }`), `CHECKPOINT_DISABLE=1`, `terraform init -backend=false`, `terraform fmt -check`, and `terraform validate -json` validates against provider schemas offline with zero credentials. |

#### OpenTelemetry Collector Emitter (`internal/emit/otel.go`)

`EmitOTel` is a pure function over `rules.RuleSet` (zero catalogue dependency, matching `EmitAlloy`):

```go
const DefaultOTelProcessorName = "cardiscope"

type OTelOptions struct {
	ProcessorName string // default "cardiscope"; validated against ^[a-zA-Z][a-zA-Z0-9_-]{0,63}$
}

type OTelResult struct {
	Content        string
	ProcessorNames []string             // ordered processor keys for service.pipelines.metrics.processors
	Expressibility ExpressibilityReport // one item per enabled IR rule
}

func ValidateOTelOptions(opts OTelOptions) (OTelOptions, error)
func EmitOTel(rs rules.RuleSet, opts OTelOptions) (OTelResult, error)
```

`error_mode` is fixed to `ignore` (OTel's recommended default). Standalone collector pipeline wrapping (`receivers`/`exporters`/`service`) is constructed strictly inside `internal/emit/otel_test.go`, matching `internal/emit/alloy_test.go`.

**RE2 anchoring, predicate definitions, and Prometheus-to-OTel naming:**

1. **RE2 dot-all anchoring (`^(?s:<raw>)$`):** Because `internal/rules` compiles every relabel regex as `^(?s:<raw>)$` while OTTL compiles unanchored Go RE2, every regex emitted into `IsMatch`, `delete_matching_keys`, `keep_matching_keys`, and `replace_pattern` is wrapped as `^(?s:` + rawRegex + `)$`. Exact metric matches simplify to `metric.name == "<metric>"` (and single-entry `keep_metrics` to `metric.name != "<metric>"`).
2. **Canonical predicates and `nil` restriction:**
   - `metric.name` is a non-nullable scalar string in `ottlmetric`; the emitter **never** emits `metric.name == nil` or `metric.name != nil`. Nil checks apply strictly to `datapoint.attributes["..."]`.
   - **`<metricPredicate>`** (used by `drop_metric_label`): `exact` -> `metric.name == "<m>"`; `prefix` -> `IsMatch(metric.name, "^(?s:<esc>.*)$")`; `suffix` -> `IsMatch(metric.name, "^(?s:.*<esc>)$")`.
   - **`<matchCond(src)>`** (used by `drop_series` and `replace` sub-cases D/E):
     - If `src == "__name__"`: `IsMatch(metric.name, "^(?s:<re>)$")`.
     - Else if `!step.Regex.MatchString("")`: `IsMatch(datapoint.attributes["<src>"], "^(?s:<re>)$")`.
     - Else (`step.Regex.MatchString("")`, matching absent Prometheus labels): `datapoint.attributes["<src>"] == nil or IsMatch(datapoint.attributes["<src>"], "^(?s:<re>)$")`.
   - **Negated match for `keep_series` (drops non-matches):**
     - If `label == "__name__"`: `not IsMatch(metric.name, "^(?s:<re>)$")`.
     - Else if `!step.Regex.MatchString("")`: `datapoint.attributes["<label>"] == nil or not IsMatch(datapoint.attributes["<label>"], "^(?s:<re>)$")`.
     - Else (`step.Regex.MatchString("")`, keeping absent labels): `datapoint.attributes["<label>"] != nil and not IsMatch(datapoint.attributes["<label>"], "^(?s:<re>)$")`.
3. **Prometheus metric and resource-label conventions:**
   - `__name__` always maps to `metric.name`.
   - `drop_metric_label` reads the unescaped literal label name from `r.Label` (or `step.StaticTarget()`), never the `$$`-escaped Prometheus `step.TargetLabel`.
   - Prometheus metric names are emitted verbatim; the header comment notes that when `prometheusreceiver` normalises metric names, operators should place the processor before translation or adjust `metric.name`.
   - Whenever an enabled translatable rule references `"job"` or `"instance"` (or `drop_label` matches `"job"`/`"instance"`, or `keep_labels` excludes `"job"`/`"instance"`), the emitter emits `datapoint.attributes[...]` and downgrades an `"exact"` rule to `"warning"` (`reason: "prometheus_resource_label"`), explaining that `prometheusreceiver` promotes `job` and `instance` to `resource.attributes["service.name"]` and `resource.attributes["service.instance.id"]`. This warning never overrides an `"unsupported"` status.

**Complete 8-kind Rule IR mapping:**

| IR `Kind` | OTel Processor & Inferred Context | Emitted OTTL | Expressibility Status & Rules |
| :--- | :--- | :--- | :--- |
| `drop_metric` | `filter` (`metric`) | `<metricPredicate>` (with `regex` -> `IsMatch(metric.name, "^(?s:<re>)$")`) | `exact` (drops at the metric level before iterating datapoints). |
| `keep_metrics` | `filter` (`metric`) | 1 metric: `metric.name != "<m>"`<br>2+ metrics (sorted, deduped): `not IsMatch(metric.name, "^(?s:<esc1>\|<esc2>...)$")` | `exact`. |
| `drop_series` | `filter` (`datapoint`, or `metric` if `label == "__name__"`) | `<matchCond(label)>` | `exact` (`warning` `prometheus_resource_label` if `label` is `job` or `instance`). Parent metric drops automatically if all datapoints drop. |
| `keep_series` | `filter` (`datapoint`, or `metric` if `label == "__name__"`) | Negated match with `datapoint.attributes[...]` `nil` guard above. | `exact` (`warning` `prometheus_resource_label` if `label` is `job` or `instance`). |
| `drop_metric_label` | `transform` (`datapoint`) | `delete_key(datapoint.attributes, "<label>") where <metricPredicate>` | `exact` (`warning` `prometheus_resource_label` if `label` is `job` or `instance`). |
| `drop_label` | `transform` (`datapoint`) | `delete_matching_keys(datapoint.attributes, "^(?s:<re>)$")` | `exact` (`warning` `prometheus_resource_label` if regex matches `job` or `instance`). `metric.name` is separate from `datapoint.attributes` and guarded by `rules.Validate`. |
| `keep_labels` | `transform` (`datapoint`) | `keep_matching_keys(datapoint.attributes, "^(?s:<re>)$")` | `exact` (`warning` `prometheus_resource_label` if regex does not match `job` or `instance`, since `resource.attributes` are unaffected). |
| `replace` - Sub-case A: dynamic `target_label` (`!step.StaticTarget()`) | Omitted | None | `unsupported` (`dynamic_target_label`): OTTL cannot expand regex captures into dynamic attribute keys. |
| `replace` - Sub-case B: `target_label == "__name__"` with `source_labels != ["__name__"]` | Omitted | None | `unsupported` (`datapoint_to_metric_name_replace`): `metric.name` is shared across all datapoints of a `pmetric.Metric` and cannot be renamed safely per datapoint. |
| `replace` - Sub-case C: `len(source_labels) > 1` | Omitted | None | `unsupported` (`multi_source_replace`): OTTL `Concat` formats missing attributes as `"<nil>"` instead of `""`; omit rather than emit wrong semantics. |
| `replace` - Sub-case D: single source `src`, static target `dst`, static `replacement == ""` | `transform` (`datapoint`) | `delete_key(datapoint.attributes, "<dst>") where <matchCond(src)>` (`rules.Compile` rejects `dst == "__name__"` with empty replacement) | `exact` (plus `prometheus_resource_label` if `src` or `dst` is `job`/`instance`). |
| `replace` - Sub-case E: single source `src`, static target `dst`, static non-empty `replacement` | `transform` (`metric` if `src == dst == "__name__"`, else `datapoint`) | `set(<dstPath>, "<val>") where <matchCond(src)>` | `exact` (plus `prometheus_resource_label` if `src` or `dst` is `job`/`instance`). |
| `replace` - Sub-case F: single source `src`, static target `dst`, capture `replacement` | `transform` (`metric` if `src == dst == "__name__"`, else `datapoint`) | - `src == dst == "__name__"`: `replace_pattern(metric.name, "<pat>", "<repl>")`.<br>- `src == "__name__"`, `dst != "__name__"`: 3-statement `datapoint` sequence (`set(dst, metric.name) where IsMatch(metric.name, "<pat>")`, `replace_pattern(dst, "<pat>", "<repl>") where IsMatch(metric.name, "<pat>")`, `delete_key(datapoint.attributes, "<dst>") where IsMatch(metric.name, "<pat>") and dst == ""`).<br>- `src == dst` (attribute): `replace_pattern(dst, "<pat>", "<repl>")` followed by `delete_key(datapoint.attributes, "<dst>") where dst == ""`.<br>- `src != dst` (both attributes): 3-statement `datapoint` sequence (`set(dst, src) where IsMatch(src, "<pat>")`, `replace_pattern(dst, "<pat>", "<repl>") where IsMatch(src, "<pat>")`, `delete_key(datapoint.attributes, "<dst>") where IsMatch(src, "<pat>") and dst == ""`). | - `src == dst == "__name__"`: `warning` (`replace_empty_value_semantics`: empty expansion cannot delete a metric in OTTL).<br>- `src == "__name__"`, `dst != "__name__"`: `exact` (`metric.name` is always present).<br>- Attribute `src`: `exact` if `!step.Regex.MatchString("")`, else `warning` (`missing_attribute_replace`: `replace_pattern` / `IsMatch` does not synthesise an attribute when `src` is `nil`).<br>Adds `prometheus_resource_label` if `src` or `dst` is `job`/`instance`. |

**Read/write filter hoisting, staged processors, omitted-rule barriers, and YAML formatting:**

- **Filter hoisting:** A `filter` rule (`drop_metric`, `keep_metrics`, `drop_series`, `keep_series`) reads a single label (`"__name__"` for `drop_metric`/`keep_metrics`, or `r.Label` for `drop_series`/`keep_series`). Before assigning stages, the emitter scans enabled rules in order and hoists a `filter` rule ahead of immediately preceding `transform` rules whenever **none** of those preceding `transform` rules (and **none** of any intervening omitted `unsupported` rules) can mutate its read label (`!prev.MutatesLabel(readLabel)`). This collapses typical mixed rule sets into a single `filter/<name>` followed by `transform/<name>` without changing semantics.
- **Omitted-rule dependency warnings:** Whenever an enabled rule is omitted as `unsupported` (Sub-cases A, B, or C), its compiled step is recorded in an `omitted` list. Any subsequent translatable rule whose read label (`__name__`, `r.Label`, or `src`) or target label matches `omitted.MutatesLabel(...)` is downgraded to `warning` (`reason: "depends_on_omitted_rule"`, guidance naming the upstream omitted rule's order), receives an inline `# WARNING: depends on omitted rule <order>` comment immediately above its first emitted YAML item, and cannot be hoisted across the omitted rule.
- **Staged processor keys:** Contiguous `filter` runs emit one processor (metric-context `- conditions:` group before datapoint-context `- conditions:` group); contiguous `transform` runs preserve IR order, splitting `- statements:` groups only on `metric`/`datapoint` context transitions. If at most one `filter` stage and one `transform` stage result, keys are `filter/<name>` and `transform/<name>`; if stages interleave, keys are numbered in execution order (`transform/<name>_1`, `filter/<name>_2`, `transform/<name>_3`). When zero rules translate, `EmitOTel` emits a valid no-op `filter/<name>` (`error_mode: ignore`, `metric_conditions: []`).
- **YAML layout and diagnostics convention:** Fixed 2-space indentation. Header comments appear in fixed order: (1) `# Add to service.pipelines.metrics.processors in this order:` listing `ProcessorNames`, then (2) `# Note: metric.name matches Prometheus names verbatim; adjust if prometheusreceiver normalises names.` Each rule's sanitised `# <comment>` (if non-empty) and optional `# WARNING:` line appear immediately above that rule's first YAML list item (`- '...'`). `ExpressibilityReport` follows the same convention as `internal/emit/adaptive.go`: clean rules emit `Status: "exact"`, `Reason: "exact"`; multiple reasons on one rule join deterministically with `","` and guidance strings join with `" "`.

#### Terraform Adaptive Metrics HCL Emitter (`internal/emit/terraform.go`)

**Verified provider and resource decision:** Issue [#21](https://github.com/rknightion/cardiscope/issues/21) referred to `grafana_adaptive_metrics_rule`, which does not exist in `grafana/terraform-provider-grafana`. Grafana's official Adaptive Metrics provider is `grafana/grafana-adaptive-metrics` (verified at `v0.4.0`), whose individual rule resource is `grafana-adaptive-metrics_rule`. Emitting this resource type is required for `terraform validate` to pass against the provider schema.

**Decoupled signature (matching `EmitSummary`):**

```go
const TerraformProviderMinVersion = ">= 0.4.0"

type TerraformOptions struct {
	Segment         string // optional segment name (trimmed non-empty UTF-8, no control chars, <= 256 B)
	IncludeProvider bool   // when true, prepends terraform { required_providers { ... } }
}

func ValidateTerraformOptions(opts TerraformOptions) (TerraformOptions, error)
func EmitTerraform(amRules []AggregationRule, opts TerraformOptions) (string, error)
```

`EmitTerraform` consumes the `[]AggregationRule` slice already computed and memoised by `EmitAdaptiveMetrics` (`Workspace.AdaptiveMetrics(now)` in `internal/api`), keeping JSON and HCL outputs consistent with zero duplicate catalogue scans. `ValidateTerraformOptions` rejects whitespace-only `Segment` values (when `Segment != ""` and `strings.TrimSpace(Segment) == ""`), control characters or invalid UTF-8 (via the existing package helper), and lengths `> 256` bytes. `EmitTerraform` also defensively validates each `AggregationRule` (`Metric != ""` and `MatchType` in `{"", "exact", "prefix", "suffix"}`), returning `ErrInvalidOptions` on malformed caller input.

**Resource schema mapping and block layout:**

- Verified `grafana-adaptive-metrics_rule` attributes emitted in fixed order:
  1. `metric` (always emitted, HCL-quoted string).
  2. `match_type` (omitted when `""` or `"exact"`, matching the provider default; `"prefix"` or `"suffix"` when set).
  3. `drop = true` (emitted only when `AggregationRule.Drop == true`; `drop_labels` and `aggregations` are omitted when `drop = true`).
  4. `drop_labels = [...]` (emitted only when `!Drop && len(DropLabels) > 0`; `EmitAdaptiveMetrics` never emits `keep_labels` alongside `drop_labels`, guaranteeing mutual exclusivity).
  5. `aggregations = [...]` (emitted only when `!Drop && len(Aggregations) > 0`).
  6. `segment = "<segment>"` (emitted only when `TerraformOptions.Segment != ""`).
- `aggregation_interval`, `aggregation_delay`, and `auto_import` are omitted so Grafana Cloud server defaults and explicit import semantics apply; `policy_id` does not exist on the `v0.4.0` schema.
- **Top-to-bottom file order:** (1) `#` header comments noting that individual `grafana-adaptive-metrics_rule` blocks conflict with `grafana-adaptive-metrics_ruleset` on the same segment; (2) optional `terraform { required_providers { ... } }` block when `IncludeProvider == true`; (3) `resource "grafana-adaptive-metrics_rule"` blocks separated by one blank line (comment-only valid HCL file when `len(amRules) == 0`). Canonical formatting uses 2-space indentation, `=` aligned to the longest attribute key per block, and trailing `\n` (matching `terraform fmt -check -diff` byte-for-byte):

```hcl
terraform {
  required_version = ">= 1.0"

  required_providers {
    grafana-adaptive-metrics = {
      source  = "grafana/grafana-adaptive-metrics"
      version = ">= 0.4.0"
    }
  }
}
```

**Order-invariant two-pass resource identifier sanitisation:**

1. **Pass 1 (base derivation and frequency count):** For each rule, build seed from `metric` plus `"_prefix"` or `"_suffix"` when `match_type` is `"prefix"` or `"suffix"`. Lowercase ASCII, map bytes outside `[a-z0-9_]` to `_`, collapse consecutive `_`, and trim leading/trailing `_`. If the result is empty, set base to `"rule"`; else if its first byte is `[0-9]`, prepend `"rule_"`. Count occurrences of each base across all rules in the slice.
2. **Pass 2 (collision-free emission):** If `baseCount[base] == 1`, truncate `base` to `<= 64` ASCII bytes (trimming trailing `_`, falling back to `"rule"`). If `baseCount[base] > 1` (for example `http.requests` and `http_requests`, or distinct non-ASCII UTF-8 metric names), truncate `base` to `<= 55` ASCII bytes (trimming trailing `_`, falling back to `"rule"`) and append `_<8-hex-sha256>` computed over `match_type + "\x00" + metric`, staying `<= 64` bytes total and independent of rule ordering. A `seen` map appends `_2`, `_3`, ... only if a second-order collision still occurs.

#### API Contract (`internal/api`)

Two additive `GET` endpoints (the shared token in auth mode), reusing `parseOptionalBool` for boolean query flags and `http.ServeContent` for downloads:

| Method and Path | Query Parameters | JSON Response (`download=false`) | Download Response (`download=true`) |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/emit/otel` | `processor_name`, `download` | `200` `OTelEmitResponse`: `{"content": string, "processor_names": [string], "expressibility": emit.ExpressibilityReport}` | `200` `application/yaml; charset=utf-8`, `Content-Disposition: attachment; filename="otel-collector-processors.yaml"`, `X-Content-Type-Options: nosniff`, raw YAML body. |
| `GET /api/v1/emit/terraform` | `segment`, `include_provider`, `download` | `200` `TerraformEmitResponse`: `{"content": string, "expressibility": emit.ExpressibilityReport}` | `200` `text/plain; charset=utf-8`, `Content-Disposition: attachment; filename="adaptive-metrics.tf"`, `X-Content-Type-Options: nosniff`, raw HCL body. |

`routeEmitTerraform` calls `emit.ValidateTerraformOptions` **before** `ws.AdaptiveMetrics(h.now())` so invalid options fail fast without triggering a catalogue scan. Invalid query booleans or `errors.Is(err, emit.ErrInvalidOptions)` return `400 Bad Request` with static content-free `ErrorResponse` (`"invalid otel emit options"` / `"invalid terraform emit options"`). `ProcessorNames` and `Expressibility.Items` are always marshalled as non-nil JSON arrays (`[]`).

#### Embedded Web UI (`internal/web`)

- Expand `.subtab-bar` in `#view-output` (`internal/web/index.html.tmpl`) from 3 to 5 subtabs:
  `Alloy prometheus.relabel` (`alloy`) | `OpenTelemetry Collector` (`otel`) | `Adaptive Metrics JSON` (`adaptive`) | `Terraform HCL` (`terraform`) | `Markdown summary` (`summary`).
- **DOM contracts (reusing `.alloy-split` and `copyElementText`, with zero `app.css` or `web.go` changes):**
  - `#output-panel-otel` (`subtab-otel`): `#otel-options-form` (`#otel-processor-name`, `#btn-regenerate-otel`), code pane (`#btn-copy-otel`, `#btn-download-otel`, `#otel-output`), `#otel-warn-banner` / `#otel-warn-banner-text` (`◆ WARN` whenever any rule is `warning` or `unsupported`, since OTel has no `needs_aggregation_choice`), and `#otel-expressibility-tbody` (`Rule`, `Status`, `Details`).
  - `#output-panel-terraform` (`subtab-terraform`): `#tf-choice-banner` / `#tf-choice-banner-text` (mirroring `#am-choice-banner` for `needs_aggregation_choice` rules), `#tf-options-form` (`#tf-segment`, `#tf-include-provider`, `#btn-regenerate-tf`), `#tf-expressibility-tbody` (reusing the shared expressibility renderer and inline `AM_AGGREGATION_CHOICES` picker), and code pane (`#btn-copy-tf`, `#btn-download-tf`, `#tf-output`).
- **Multi-tab state isolation (`internal/web/assets/app.js`):**
  - Replace scalar `state.lastAMExpressibilityKey` with a per-tbody map `state.lastExpressibilityKeys = Object.create(null)` keyed by `tbodyId` so Adaptive Metrics JSON, Terraform HCL, and OTel Collector tables do not clobber each other's skip-rerender cache; clear the map on workspace reset and in `applyRuleAggregations()` `onSuccess`.
  - Extend the view-clearing helper (`clearWorkspaceViews()`) to clear `otel-expressibility-tbody`, `tf-expressibility-tbody`, `otel-output`, and `tf-output`, and hide `#otel-warn-banner`, `#tf-choice-banner`, and `#am-choice-banner`.
  - Store last-applied option snapshots (`state.otelOptions`, `state.tfOptions`) updated on form submit / checkbox change so 5-second background polling never sends dirty in-progress text inputs. Wire all new controls in `bindEvents()` and sync download `href` attributes in `updateExportLinks()`.
- **CSP invariants:** Zero changes to `ContentSecurityPolicy`, zero inline scripts/styles/`on*` handlers, `textContent`-only rendering.

#### Security, Privacy, and Escaping

- **YAML, OTTL, and `confmap` escaping:**
  1. Each metric name, label name, regex, and replacement is encoded as a Go-escaped OTTL double-quoted string (`strconv.Quote`), converting control characters (`\r`, `\n`, `\x00`..`\x1f`, `\x7f`) and escaping `\` and `"`.
  2. Before YAML wrapping, every `$` in the finished OTTL expression is doubled (`$` -> `$$`) so `confmap` does not treat incoming names like `${file:/etc/passwd}` or `${env:SECRET}` as URI/environment expansions, and restores literal `$` anchors and `$1` captures.
  3. Each OTTL condition/statement is emitted as a YAML single-quoted scalar (`'...'`, doubling internal `'` -> `''`), preventing YAML structural breaks while keeping regex backslashes and OTTL double quotes readable.
  4. `OTelOptions.ProcessorName` is restricted to `^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`. Comments strip control characters and render as `# <comment>`.
- **HCL2 escaping:**
  1. Every HCL string wraps in `"..."`, escapes `\`, `"`, `\n`, `\r`, `\t`, and other control characters (`\u00XX`), and escapes `${` -> `$${` and `%{` -> `%%{` so untrusted UTF-8 metric or label names remain literal strings rather than HCL template interpolations or directives.
  2. `TerraformOptions.Segment` rejects control characters, invalid UTF-8, whitespace-only strings, and lengths `> 256` bytes.
- **Content-free logs and errors:** Emit handlers log only the route template on `500` errors and never echo raw metric names, label names, regexes, segment strings, or query strings in HTTP error responses, `slog` records, or `/metrics`.

#### Validation Strategy (Pinned Tools, Offline-Safe)

Emitted configs are validated against pinned upstream CLIs locally and in CI while keeping `alloy fmt`, `alloy validate`, and `tools/relabeldiff` intact:

1. **Decoupled validator installation (`justfile` and `.github/workflows/ci.yml`):**
   - `_tools` remains strictly for fast Go gate tools (`golangci-lint`, `govulncheck`) so `just fmt`, `just fmt-check`, `just lint`, `just audit`, and pre-push `just check-fast` never download validator binaries.
   - A dedicated `setup-validators` recipe (backed by `_emit_tools`, invoked by `just setup` and reused by `.github/workflows/ci.yml` with `actions/cache` keyed on pinned versions, OS, and arch) installs pinned **`otelcol-contrib` `v0.166.0`**, **`terraform` `v1.17.3`**, and the unpacked **`terraform-provider-grafana-adaptive-metrics` `v0.4.0`** mirror under `.tools/tf-mirror/registry.terraform.io/grafana/grafana-adaptive-metrics/0.4.0/<os>_<arch>/` using `.tools/.<tool>-version` stamp files and portable `sha256sum` / `shasum -a 256` verification against per-platform SHA-256 checksums pinned in `justfile` (for `linux`/`darwin` x `amd64`/`arm64`). Checksum-pinned variables omit `# renovate:` annotations so automated bumps cannot desync versions from checksums. On unsupported local platforms (such as Windows), `setup-validators` logs a clear notice and tests skip unless `CARDISCOPE_REQUIRE_*=1`.
2. **Test binary & mirror discovery (`internal/emit/{otel,terraform}_test.go`):**
   - Tests resolve `CARDISCOPE_OTELCOL_BIN` -> `filepath.Join("..", "..", ".tools", "otelcol-contrib")` -> `exec.LookPath("otelcol-contrib")`, and `CARDISCOPE_TERRAFORM_BIN` -> `filepath.Join("..", "..", ".tools", "terraform")` -> `exec.LookPath("terraform")` paired with `CARDISCOPE_TF_MIRROR_DIR` -> `filepath.Join("..", "..", ".tools", "tf-mirror")`.
   - Mirroring `requireAlloyBinary`, when `CI=true` or `CARDISCOPE_REQUIRE_OTELCOL=1` / `CARDISCOPE_REQUIRE_TERRAFORM=1`, a missing binary or mirror fails (`t.Fatalf`) rather than skipping.
3. **`otelcol-contrib validate` execution:**
   - Tests wrap emitted `processors:` fragments in a synthetic `receivers`/`exporters`/`service.pipelines.metrics` harness wired to `res.ProcessorNames` and run `otelcol-contrib validate --config=file:<cfgPath>`.
   - `otelcol-contrib validate` parses YAML, runs `confmap` expansion (catching unescaped `${env:UNSET}` leaks), and runs `filterprocessor.Config.Validate()` / `transformprocessor.Config.Validate()` to verify OTTL grammar, context inference, function signatures, and RE2 compilation (it does not execute runtime metric traffic).
4. **Deterministic offline `terraform fmt` + `terraform validate` execution:**
   - Tests write an isolated `cli.tfrc` in `t.TempDir()` with `filesystem_mirror { path = "<mirror>" include = ["registry.terraform.io/grafana/grafana-adaptive-metrics"] }` and `direct { exclude = ["*/*"] }` (blocking `registry.terraform.io` access) plus `CHECKPOINT_DISABLE=1`.
   - Every fixture is checked with `terraform fmt -check -diff -no-color` (zero-diff formatting parity).
   - A shared `terraform init -backend=false -input=false -no-color` workspace is initialised once per test run (plus once for standalone `IncludeProvider: true` fixtures), and each subtest swaps `rules.tf` and runs `terraform -chdir=<dir> validate -json -no-color`, asserting `valid == true` and `error_count == 0` with zero credentials or network access.

#### Risks & Mitigations (#21)

- **Upstream OTel / provider schema drift (`v0.166.0` / `v0.4.0`):** Pinned CLI validation in CI catches breaking schema changes whenever versions are bumped intentionally alongside their checksums.
- **Large `keep_metrics` (500-entry) OTTL regex compile cost:** `rules.Compile` caps `keep_metrics` at 500 deduplicated exact names; `otelcol-contrib validate` verifies compilation of the 500-entry alternation regex, and `filterprocessor` compiles literal OTTL regexes once at startup rather than per metric.
- **`prometheusreceiver` `job`/`instance` divergence:** Surfacing `prometheus_resource_label` warnings on every rule touching `job` or `instance` prevents silent misconfiguration when collectors promote those labels to `resource.attributes`.
- **CI validator binary supply-chain or download failure:** All three binaries are pinned by exact version and SHA-256 checksum inside `justfile`, cached in GitHub Actions by version/OS/arch, and verified in PR 1 with an explicit version/mirror smoke step before PR 2 lands.


### 11. Native TLS Listener Support (#22) (`cmd/cardiscope`, `internal/config`)

#### Problem Statement & Goals

In v1, `cardiscope` speaks plaintext HTTP only and relies on an external reverse proxy for Transport Layer Security (TLS). That adds an extra proxy component on shared staging hosts and internal VMs where operators only want to mount a certificate and private key directly onto the binary or container, and requires remembering `-cookie-secure` alongside external TLS termination.

Goals for [#22](https://github.com/rknightion/cardiscope/issues/22):

- **Direct TLS termination with zero new dependencies:** Terminate HTTPS directly on `cardiscope`'s single listener using Go standard-library packages only (`crypto/tls`, `crypto/x509`, `crypto/sha256`, `net/http`), leaving the unidirectional `internal/` package DAG unchanged.
- **Fail-closed startup and modern TLS defaults:** Validate flag pairing and certificate/key files before touching `-data-dir` or binding a socket, enforce TLS 1.2 minimum with explicit AEAD cipher suites (plus TLS 1.3), and enable HTTP/2 via Application-Layer Protocol Negotiation (ALPN).
- **Zero-restart certificate rotation:** Reload rotated Privacy-Enhanced Mail (PEM) files in place without restarting `cardiscope` (avoiding loss of ephemeral in-memory catalogue, rules, and scratch history during CUJ 2) and retain the active certificate if a reload fails.
- **Secure transport-aware defaults:** Set `Secure` automatically on `cardiscope_sid` cookies when native TLS is enabled, reject cross-scheme `http://` browser `Origin` headers on `/prom/api/v1/*` when `r.TLS != nil`, and emit `https://` URLs in banners and UI snippets.

#### Scope and Explicit Non-Goals

Per the 2026-12-06 owner scope decision on [#22](https://github.com/rknightion/cardiscope/issues/22) and [#13](https://github.com/rknightion/cardiscope/issues/13) (Kubernetes/Helm priority question), this feature covers native TLS termination via `-tls-cert` and `-tls-key` (and `CARDISCOPE_TLS_CERT` / `CARDISCOPE_TLS_KEY`).

Explicit non-goals:

- **No Kubernetes manifests or Helm chart:** Deferred until real container deployments identify concrete requirements; tracked separately from [#22](https://github.com/rknightion/cardiscope/issues/22).
- **No built-in ACME / Let's Encrypt client:** Operators provision and renew PEM files externally (for example cert-manager, step-ca, OpenBao/Vault PKI, or `certbot`) and mount or write them on disk.
- **No encrypted (passphrase-protected) PEM private keys:** Private keys must be unencrypted PEM (PKCS#1, PKCS#8, or SEC1/EC); passphrase-protected keys are rejected at load time.
- **No mutual TLS (mTLS) client-certificate authentication:** Authentication remains the shared token ([Section 5](#5-workspace-authentication-and-persistence-internalworkspace)).
- **No dual HTTP+HTTPS listener or HTTP-to-HTTPS redirect server:** `cardiscope` keeps one listener bound to `-listen`. When native TLS is enabled, every route on that listener (`/`, `/assets/*`, `/api/v1/write`, `/api/v1/ingest/exposition`, `/api/v1/prom/api/v1/*`, remaining `/api/v1/*` management routes, `GET /healthz`, `GET /readyz`, and `GET /metrics`) is served over HTTPS only. Plaintext HTTP requests sent to the TLS port receive Go `net/http`'s built-in `400 Bad Request` response.
- **No cipher-suite or TLS-version CLI flags:** A fixed baseline (`tls.VersionTLS12` minimum with explicit ECDHE AEAD suites) avoids weak-cipher misconfiguration.
- **No `-trust-proxy` flag and no automatic `Strict-Transport-Security` (HSTS) header:** Rationale detailed under Cookie, Origin, and Header Semantics below.

#### Configuration Contract (`internal/config`)

Precedence remains **CLI flags > `CARDISCOPE_*` environment variables > built-in defaults**, adding `+2` CLI flags (and `+2` matching environment variables) to the configuration surface:

| CLI Flag | Environment Variable | Go Type | Default | Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `-tls-cert` | `CARDISCOPE_TLS_CERT` | `string` | `""` | Path to PEM-encoded server certificate (or leaf-first full certificate chain); must be paired with `-tls-key`. |
| `-tls-key` | `CARDISCOPE_TLS_KEY` | `string` | `""` | Path to unencrypted PEM-encoded private key matching `-tls-cert`; must be paired with `-tls-cert`. |

Compiled safety constants added to `internal/config`:

- `MaxTLSPEMBytes = 1 << 20` (`1 MiB` per-file read cap for `-tls-cert` and `-tls-key`, mirroring `maxAuthTokenFileBytes = 64 KiB` (formerly `maxAdminTokenFileBytes`, which also caps `-auth-token-file`) to prevent startup or reload OOM on oversized files).
- `TLSReloadInterval = 60 * time.Second` (background certificate-rotation poll interval on all platforms).

Validation and interaction rules:

1. **Fail-closed partial configuration (`internal/config`):** In `Config.validateAndResolve()`, setting only one of `TLSCertFile` or `TLSKeyFile` fails startup with a configuration conflict error naming both `-tls-cert` (`CARDISCOPE_TLS_CERT`) and `-tls-key` (`CARDISCOPE_TLS_KEY`). Setting both to the same path is permitted for combined single-file PEM bundles. `Config.Parse` performs structural validation only (no filesystem I/O, matching `-data-dir`).
2. **Fail-closed PEM loading before storage or socket binding (`cmd/cardiscope`):** When `cfg.TLSEnabled()` (`cfg.TLSCertFile != "" && cfg.TLSKeyFile != ""`) is true, `runServerWithOptions` constructs `tlsReloader` **before** `history.NewManager` and **before** `lc.Listen`. Before calling `os.Open`, the loader runs `os.Stat(path)` and verifies `Mode().IsRegular()` so opening a FIFO or named pipe cannot block startup or reload (while still following symlinks such as container Secret mounts and `certbot/live/` symlinks). After `os.Open`, it checks `f.Stat().Mode().IsRegular()` (closing the TOCTOU window) and reads via `io.LimitReader(f, config.MaxTLSPEMBytes+1)`. Missing, unreadable, non-regular, oversized (`> 1 MiB`), malformed, passphrase-protected, or mismatched files abort startup before touching `-data-dir` or opening a listening socket.
3. **Orthogonality with `-listen` and non-loopback auth guards:** Enabling native TLS never relaxes the non-loopback authentication guard (`0.0.0.0:8443` without a token (`-auth-token`, `-auth-token-file`, `CARDISCOPE_AUTH_TOKEN_FILE`, or `CARDISCOPE_AUTH_TOKEN`) or `-allow-unauthenticated` still fails closed) and never disables `workspace.HostGuard` when authentication is disabled. The default `-listen` address remains `127.0.0.1:8080`. Loopback with native TLS (`-listen 127.0.0.1:8443 -tls-cert ... -tls-key ...`) is valid for local HTTPS testing.

#### TLS Posture, HTTP/2, and Runtime Certificate Rotation (`cmd/cardiscope`)

- **Protocol version, explicit TLS 1.2 AEAD cipher suites, and ALPN:** `srv.TLSConfig` sets `MinVersion: tls.VersionTLS12` (rejecting TLS 1.0 and TLS 1.1 and satisfying `gosec G402`) and explicitly restricts `CipherSuites` to the 6 TLS 1.2 ECDHE AEAD suites:
  - `tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256`
  - `tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256`
  - `tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384`
  - `tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384`
  - `tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256`
  - `tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256`

  Setting `CipherSuites` explicitly excludes the 4 ECDHE-CBC-SHA1 suites that Go's standard library still enables when `CipherSuites` is `nil` under `MinVersion: tls.VersionTLS12`. Go ignores `CipherSuites` for TLS 1.3 and always negotiates TLS 1.3 AEAD suites (with post-quantum hybrid X25519MLKEM768 key exchange), keeping Prometheus, Grafana Alloy, `curl`, and browsers compatible. Leaving `Certificates` empty while setting `GetCertificate: certReloader.GetCertificate` ensures `GetCertificate` runs on every handshake, including non-Server Name Indication (SNI) IP-literal clients such as `https://127.0.0.1:8443/api/v1/write`. Starting the server with `srv.ServeTLS(ln, "", "")` (leaving `srv.HTTP2` on Go stdlib defaults) negotiates HTTP/2 (`h2`) and `http/1.1` automatically via ALPN.
- **Handshake timeout:** With `cardiscope`'s existing `http.Server` timeouts (`ReadHeaderTimeout: 10s`, `ReadTimeout: 30s`, `WriteTimeout: 30s`), Go `net/http` bounds every TLS handshake to the minimum positive timeout (`10s`), closing stalled ClientHello connections promptly.
- **Lock-free hot-path certificate delivery:** `tlsReloader` (implemented in one portable file `cmd/cardiscope/tls.go` with no production build tags) holds the active `*tls.Certificate` in an `atomic.Pointer[tls.Certificate]` and the leaf `NotAfter` Unix timestamp in an `atomic.Int64`. `GetCertificate(*tls.ClientHelloInfo)` performs a single lock-free `atomic.Pointer.Load()` with zero disk I/O and zero mutex contention.
- **Portable 60-second SHA-256 certificate rotation:** `tlsReloader.Start(ctx)` runs one background goroutine polling `Reload()` every `TLSReloadInterval` (`60s`) on all platforms (including container Secret symlink swaps and Windows, without `SIGHUP` plumbing). On each tick, `Reload()` reads both files (using the `os.Stat` pre-check, `f.Stat` check, and `1 MiB` `LimitReader`) and computes SHA-256 digests of the raw PEM bytes. If both digests match the currently active pair, `Reload()` returns `nil` with no parse, no log, no permission re-warning, and no metric increment. Hashing raw bytes avoids 1-second `mtime` granularity blind spots and detects atomic symlink swaps (`..data` in container Secret mounts) reliably.
- **Fail-safe reload behaviour and expiry validation:** `Reload()` is serialised under `reloadMu` (never held during `GetCertificate`). When hashes differ, it parses `tls.X509KeyPair(certPEM, keyPEM)` and resolves `cert.Leaf` (falling back to `x509.ParseCertificate(cert.Certificate[0])` if nil):
  - **Already-expired leaf rejected on reload:** If `now.After(leaf.NotAfter)`, `Reload()` rejects the swap (`reason="expired_leaf"`) so a broken rotator cannot replace a valid active certificate with an expired one. (On startup, an already-expired leaf logs `slog.Warn` rather than aborting startup so clock-skewed environments can still boot and rotate.)
  - **Not-yet-valid leaf warns:** If `now.Before(leaf.NotBefore)`, startup and reload log `slog.Warn` (with `not_before` timestamp only) to tolerate minor clock skew.
  - **Failure retention:** On any read, non-regular file, size-cap, keypair, leaf-parse, or `expired_leaf` error, `Reload()` leaves `atomic.Pointer[tls.Certificate]` and the stored SHA-256 digests unchanged, calls `metrics.ObserveTLSCertReload("error")`, and logs `slog.Warn` with a fixed `reason`. Existing TLS/HTTP2 connections continue uninterrupted, new handshakes keep using the last valid certificate, and the next `60s` poll self-heals once both files match (no extra retry loop).
  - **Success swap:** On success, `Reload()` atomically updates `atomic.Pointer[tls.Certificate]` and `expiryUnix`, updates the stored digests, runs the Unix world-permission check once for the rotated key file, calls `metrics.ObserveTLSCertReload("ok")`, and logs `slog.Info` with `not_after` only.
- **Lifecycle synchronisation:** `tlsReloader` guards `Start(ctx)` and `Close()` with a lifecycle mutex (`lifeMu sync.Mutex`, `started`, `closed`, `cancel`, `wg sync.WaitGroup`, mirroring `internal/workspace/store.go`'s `Start`/`Close` pattern). `runServerWithOptions` registers `defer certReloader.Close()` immediately after `certReloader.Start(ctx)` and before launching the `ServeTLS` goroutine so LIFO teardown stops the reloader first, with zero leaked goroutines on shutdown or early exit.

#### Cookie, Origin, Header, and UI Scheme Semantics

- **Automatic `Secure` cookies on native TLS (zero trust in `X-Forwarded-Proto`):** `Config.EffectiveCookieSecure() bool` returns `c.CookieSecure || c.TLSEnabled()`. Both the login and logout cookie writers (`internal/workspace/auth.go`) set `http.Cookie.Secure` from `s.cfg.EffectiveCookieSecure()`. Native TLS automatically sets `HttpOnly; SameSite=Strict; Secure` on `cardiscope_sid` cookies without requiring `-cookie-secure`, while reverse-proxy deployments keep explicit `-cookie-secure`. `cardiscope` has no `-trust-proxy` flag and never inspects `X-Forwarded-Proto`.
- **Cross-scheme `Origin` enforcement when `r.TLS != nil`:** `checkPromSameOrigin(r)` (`internal/api/prom_api.go`) passes `r.TLS != nil` into `isSameOriginHeader(originHeader, reqHost string, isTLS bool) bool`. When `isTLS` is true, `Origin` must have scheme `"https"` (default port `"443"`), rejecting cross-scheme `http://` browser requests with Prometheus envelope `403` (`"forbidden"`). When `isTLS` is false, existing behaviour (`"http"` or `"https"` accepted for reverse-proxy TLS compatibility) is unchanged. Management routes protected by `workspace.CSRF` already block cross-scheme browser requests without an `Origin` check because their required custom headers (`X-Cardiscope-CSRF: 1` or `Authorization: Bearer`) trigger CORS preflight requests that `cardiscope` does not allow. `workspace.HostGuard` operates identically over HTTP/1.1 and HTTP/2 (`net/http` populates `r.Host` from HTTP/2 `:authority`).
- **Why `Strict-Transport-Security` (HSTS) is intentionally not emitted:** Per RFC 6797 Section 8.3, HSTS applies to an entire hostname across all ports. Because `cardiscope` is an ephemeral workbench often run on `127.0.0.1`, `localhost`, or staging hosts with self-signed or short-lived certificates, emitting HSTS automatically would poison browser caches for plaintext HTTP tools on sibling ports and prevent click-through overrides for self-signed development certificates. Deployments that want HSTS should set it at their outer ingress or reverse proxy, which owns domain-wide policy.
- **Consistent `https://` scheme in banner, logs, and UI snippets:**
  - `printLoopbackBanner` (`cmd/cardiscope/main.go`) prints `https://<boundAddr>` and `url = "https://<boundAddr>/api/v1/write"` when `cfg.TLSEnabled()` is true.
  - `internal/web/web.go` keeps `web.Options` unchanged (no `TLSEnabled` field and no `<body data-scheme>` attribute): `handleIndex` derives `pageData.Scheme` directly from `r.TLS != nil` (`"https"` if non-nil, else `"http"`), rendering `url = "{{.Scheme}}://{{.ListenAddr}}/api/v1/write"` in `#empty-alloy-snippet` (`internal/web/index.html.tmpl`). On load, `internal/web/assets/app.js` updates `#empty-alloy-snippet` to use `window.location.origin` when available so wildcard binds such as `0.0.0.0:8443` display the browser's reachable HTTPS origin.

#### Logging, Self-Telemetry, and Operational Hygiene

- **Structured JSON server error logging:** `http.Server.ErrorLog` is wired to `slog.NewLogLogger(logger.Handler(), slog.LevelWarn)` so handler panics, listener accept errors, and TLS handshake failures emit valid JSON on `stderr` at the default `info` log level without fragile error-string filtering.
- **Content-free startup and reload logging:** Startup `slog.Info("cardiscope listening", ...)` adds `"scheme"` (`"http"` or `"https"`) and `"tls_enabled"` (`bool`). Startup failure messages are static sanitised strings naming the flag (`invalid -tls-cert`, `invalid -tls-key`, or `invalid TLS keypair`) and failure class without `%w`-wrapping raw `tls.X509KeyPair` or `x509.ParseCertificate` errors; neither startup errors nor runtime logs ever emit PEM, private-key, or SAN data.
- **Fixed runtime reload `reason` vocabulary:** Every reload failure logs `slog.Warn("tls certificate reload failed; keeping active certificate", "reason", reason)` using one of 9 static strings: `"read_cert"`, `"read_key"`, `"non_regular_cert"`, `"non_regular_key"`, `"cert_too_large"`, `"key_too_large"`, `"invalid_keypair"`, `"invalid_leaf"`, or `"expired_leaf"`. Reload success logs `slog.Info("tls certificate reloaded", "not_after", leaf.NotAfter.UTC().Format(time.RFC3339))` (no PEM, private-key, or SAN data).
- **Advisory private-key permission check (non-Windows):** When `runtime.GOOS != "windows"`, startup and hash-changed reloads inspect `keyInfo.Mode()` from the opened key file descriptor (`f.Stat()`, following symlinks with no second `stat` TOCTOU) and log a non-fatal `slog.Warn` if world permissions are set (`mode.Perm()&0o007 != 0`, recommending `0600` or `0400`). Group-readable modes (`0440`/`0640`) do not warn or fail closed because `distroless:nonroot` (`65532:65532`) container secret mounts and `ssl-cert` groups rely on group read access.
- **Self-telemetry (`internal/selfobs`):** No new observer interface is added; `tlsReloader` calls `(*selfobs.Metrics).ObserveTLSCertReload(result string)` directly (nil-receiver safe, or via a `func(string)` callback) and `MetricsOptions` adds `TLSCertExpiryUnixSeconds func() int64`. Adds `+2` low-cardinality metric families (`snapshotCounterMap` and `sortLabelSamples` reused, `normaliseTLSReloadResult` mapping `case "ok", "error": return r; default: return "unknown"` matching all 7 sibling normalisers):
  - `cardiscope_tls_cert_expiry_timestamp_seconds` (gauge): emits `# HELP` and `# TYPE` headers always, and emits the Unix `NotAfter` sample line **only when native TLS is enabled (`expiry > 0`)**. Omitting the sample line on plaintext instances avoids false alerts on PromQL rules such as `cardiscope_tls_cert_expiry_timestamp_seconds - time() < 86400`.
  - `cardiscope_tls_cert_reloads_total{result}` (counter, pre-seeded at `0` for `result` in `{"ok","error"}`): counts runtime rotation attempts only; startup loading does not increment this counter.
- **Probes and graceful shutdown:** `GET /healthz` and `GET /readyz` share the TLS listener when native TLS is enabled; container and load-balancer probes must use HTTPS. On `SIGINT`/`SIGTERM`, `GET /readyz` and `POST /api/v1/write` return `503` over HTTPS during `-shutdown-drain-delay`, active query contexts cancel immediately before `srv.Shutdown` (`5s` timeout), and `certReloader.Close()` stops the background poller before closing `queryEngine`, `store`, and `histMgr`.

#### Alternatives Considered

- **Certificate reload (`60s` SHA-256 poll vs `fsnotify` vs `SIGHUP` vs restart-only):**
  - *Restart-only:* Simple, but rotating short-lived 24-hour PKI certificates wipes ephemeral in-memory catalogue, rules, and scratch history during active onboarding reviews (CUJ 2).
  - *`fsnotify`:* Pulls a third-party dependency and struggles with container Secret symlink swaps (`..data` directory renames).
  - *`SIGHUP` + build-tagged Unix/Windows files:* Adds cross-platform signal-handling surface and still cannot rotate container Secret mounts where no process sends `SIGHUP`.
  - *Chosen - portable `60s` SHA-256 poll in one `cmd/cardiscope/tls.go`:* Zero new dependencies, zero production build tags, detects symlink swaps and `cp -p` mtime preservation alike, and caps rotation latency at `<= 60s`.
- **Single HTTPS listener vs dual HTTP+HTTPS listener:**
  - *Dual listener (separate plaintext port for `GET /healthz` and `GET /readyz`, or redirect):* Adds a second `-tls-listen` or `-probe-listen` flag, complicates container `EXPOSE` and non-loopback auth guards, and risks accidental plaintext metric ingest.
  - *Chosen - single listener:* Matches Prometheus and Grafana Alloy conventions; `/healthz` and `/readyz` serve over HTTPS on `-listen`.
- **Stdlib flags vs `prometheus/exporter-toolkit` or embedded ACME:**
  - *`exporter-toolkit` / `autocert`:* Imports YAML web-config parsers or external ACME network egress, conflicting with `cardiscope`'s zero-config-file, zero-outbound-egress posture.
  - *Chosen - `-tls-cert` and `-tls-key` on Go stdlib `crypto/tls`:* Minimal surface, zero new modules, zero outbound calls.
- **Explicit TLS 1.2 AEAD suites vs Go `CipherSuites: nil` vs TLS 1.3-only:**
  - *`CipherSuites: nil` with `MinVersion: tls.VersionTLS12`:* Leaves 4 ECDHE-CBC-SHA1 suites enabled in Go's stdlib defaults.
  - *`MinVersion: tls.VersionTLS13`:* Breaks older enterprise Prometheus/Alloy proxies or middleboxes still negotiating TLS 1.2.
  - *Chosen - `MinVersion: tls.VersionTLS12` + 6 explicit TLS 1.2 ECDHE AEAD suites (with TLS 1.3 automatically enabled):* Eliminates CBC-SHA1 while retaining broad TLS 1.2 and TLS 1.3 client compatibility.

#### Risks & Limits

- **New handshakes only:** Rotated certificates apply to new TLS handshakes; existing established TLS/HTTP2 connections keep their negotiated session until closed or idle-timed out (`IdleTimeout: 60s`).
- **Up to `60s` rotation propagation lag:** Because rotation is polled on `TLSReloadInterval` (`60s`), a newly written certificate takes up to `60s` to take effect. Operators should rotate certificates with at least several minutes of overlap before expiry.
- **Single certificate chain (no multi-SNI):** `cardiscope` serves one leaf-first certificate chain per instance. Multi-hostname staging setups must use a multi-SAN certificate or terminate per-host certificates at an ingress proxy.
- **HTTPS-only health probes:** When native TLS is enabled, `GET /healthz` and `GET /readyz` require HTTPS (not plaintext HTTP); container health checks and load-balancer target groups must switch to HTTPS probes.
- **Connection and handshake concurrency:** Go's `net/http` spawns one goroutine per accepted TCP connection; `ReadHeaderTimeout: 10s` bounds stalled handshakes, and `MaxInflightWrites` / `MaxConcurrentQueries` / rate limiters bound application-level work, but `cardiscope` does not enforce an OS-level concurrent TLS handshake cap (network firewalls or load balancers own L4 connection-flood throttling).

See [Security Threat Table (`T11`-`T13`)](#security-threat-table) for native TLS security threats and mitigations.

### 12. In-Flight Rule Enforcement (`ModeEnforce`) and Remote-Write Forwarding (`internal/forward`, `internal/rules`) (#14)

#### Problem Statement

During exporter onboarding, teams preview cardinality and author `prometheus.relabel` rules in `cardiscope`, then cut live traffic over to a downstream Prometheus, Mimir, or Grafana Cloud endpoint. Today, `cardiscope` is preview-only (`ModePredictOnly` with `NopForwarder`): teams cannot validate rule enforcement against live downstream acceptance (such as duplicate-timestamp collisions or ingestion limits) until they edit production collector pipelines.

Issue [#14](https://github.com/rknightion/cardiscope/issues/14) activates Stages 3 and 4 of the five-stage ingest pipeline (`Receiver -> Decoder -> RuleEvaluator -> Forwarder -> WorkspaceRecorder`) so operators can opt the workspace into live inline rule enforcement and downstream Remote-Write forwarding during cutover windows.

#### CUJ 4 - Live Onboarding Cutover with Inline Rule Enforcement

1. A platform engineer starts `cardiscope` with `-forward-url https://prom.example.com/api/v1/write` and operator credentials (`-forward-basic-auth-user` plus `-forward-basic-auth-password-file` or env var).
2. A team sends live exporter traffic into the workspace (`enforce_forwarding` defaults to `false`). No samples leave `cardiscope` while the team inspects metrics, builds drop/relabel rules, and checks predicted active series and data points per minute (DPM).
3. Once rules are verified, a token holder (or local developer in loopback mode) enables `enforce_forwarding: true` on the workspace via `PATCH /api/v1/workspace` (or the workbench toggle). A **Reset workspace** during the cutover turns forwarding off again while senders still get `204`, so nobody resets until the cutover ends.
4. Incoming Remote-Write batches are evaluated in flight against the workspace's compiled rules and surviving series are forwarded synchronously to the downstream target. The workbench continues showing pre-rule incoming metrics alongside post-rule effects so dropped metrics remain inspectable and toggleable.
5. After confirming clean downstream ingestion and zero collision rejections, the team copies the Alloy `prometheus.relabel` block into its durable collector repository and stops routing through `cardiscope`.

#### Goals, Non-Goals, and Workspace Opt-In Behaviour

- **Goals:**
  1. **Zero-overhead unconfigured default:** When `-forward-url` is unset, `cardiscope` runs in `ModePredictOnly` with `NopEvaluator` and `NopForwarder`, allocates zero forwarding pools or transports, and behaves identically to v1.
  2. **Workspace opt-in enforcement:** Even when `-forward-url` is set, the workspace starts with `enforce_forwarding: false` at every process start, so exploratory traffic never leaks unfiltered metrics downstream. Workspace reset sets it back to `false`, so the next sender is never forwarded under rules written for the previous one.
  3. **Upstream relabel parity in flight:** Enforce all 8 Rule IR kinds using the same pure-Go relabel engine in `internal/rules` differentially verified against upstream `prometheus/prometheus` `model/relabel`.
  4. **Same-protocol lossless re-encoding:** Reuse the float sample, native histogram, exemplar, and metadata payloads already retained on `pipeline.Batch` since M9 (`#15`), encoding directly via `google.golang.org/protobuf/encoding/protowire` and `klauspost/compress/snappy` with zero new external Go modules.
  5. **At-least-once delivery and bounded RAM:** Never acknowledge (`204 No Content`) a forwarded batch before downstream confirmation, delegating retries to Alloy's WAL-backed queue while staying within `GOMEMLIMIT=1600MiB` and the `2 GiB` container target.
  6. **No user-controlled SSRF surface:** Downstream destination URL, protocol, CA bundle, and credentials are startup-only operator configuration, never editable via API or UI.
- **Non-Goals (#14):**
  - API-editable destinations or multi-tenant `X-Scope-OrgID` routing headers.
  - Durable disk WAL, startup rule persistence, or an armed/unarmed `503` boot state machine.
  - Forwarding manually pasted exposition snapshots (`POST /api/v1/ingest/exposition`): exposition remains preview-only and is never forwarded.
  - PRW 1.0 -> PRW 2.0 protocol upgrade (`-forward-protocol=prw2`), new Rule IR kinds outside `schema_version: 1` (such as `hashmod`), or live credential file hot-reload without restart.

#### In-Flight Rule Enforcement (`ModeEnforce` in `internal/rules` and `internal/pipeline`)

- **Workspace opt-in boundary:**
  - `workspace.Workspace` holds `enforceForwarding` (default `false`), exposed via `EnforceForwarding() bool` and `SetEnforceForwarding(bool)`.
  - `PATCH /api/v1/workspace` takes optional `enforce_forwarding *bool` on `PatchWorkspaceRequest`. Any authenticated principal (the shared token, or loopback when auth is disabled) may set it; the former Admin-only rule is removed with the other scopes by [#117](https://github.com/rknightion/cardiscope/issues/117). Setting `enforce_forwarding: true` when `-forward-url` is unset returns `422 Unprocessable Entity` (`validation_failed` on field `"enforce_forwarding"`).
  - While `enforce_forwarding == false` the workspace runs `ModePredictOnly` and `NopForwarder` with zero outbound I/O.
- **Evaluator design (`internal/rules/enforce.go`):**
  - `Evaluator` implements `pipeline.Evaluator` over a `RuleSource func() *CompiledRuleSet`. `(*workspace.Workspace).Evaluator()` snapshots `Workspace.CompiledRules()` once per batch so concurrent `PUT /rules` updates never split a batch across rule revisions.
  - When `mode == ModePredictOnly` or the snapshot has `StepCount() == 0`, `Evaluate` returns `EvaluatedBatch{Input: batch, Stats: EvalStats{InputSeries: len(batch.Series)}}` with `Verdicts == nil` (zero allocation).
  - In `ModeEnforce`, `Evaluate` pools the package-internal `*evalWorkspace` inside `internal/rules` rather than calling `EvalWorkspace.EvalLabels` (avoiding copying labels for unmutated series): dropped series set `SeriesVerdict{Dropped: true}`; unmutated surviving series leave `SeriesVerdict{}` zero-valued so Stage 4 reads `batch.Series[i].Labels` directly; mutated surviving series allocate an exact-sized `OutLabels` slice from `ws.work`. Before returning `*evalWorkspace` to `sync.Pool`, `clear(ws.work[:cap(ws.work)])` drops string references immediately so GC reclaims `Batch` strings.
  - Covers all 8 Rule IR kinds (`drop`, `keep`, `replace`, `labeldrop`, `labelkeep`), including `__name__` rewrites, label deletion/mutation, anchored dot-all RE2 (`^(?s:...)$`), and empty-`__name__`/empty-label-set drops. Exemplar labels are never mutated.
- **Stage 3 expansion DoS bounds and verdict heap release ([#98](https://github.com/rknightion/cardiscope/issues/98)):**
  - Inside `Evaluate`, if any mutated series exceeds `MaxLabelsPerSeries` (`128`), any mutated label exceeds `MaxLabelNameBytes` (`1 KiB`) or `MaxLabelValueBytes` (`4 KiB`), or cumulative verdict Go-heap exceeds `MaxBatchBytes` (`32 MiB`), evaluation aborts with `rules.ErrEnforceLimitExceeded`. `Pipeline` maps this to a non-retryable `ForwardResult{Accepted: false, Retryable: false, StatusCode: 413, Outcome: "downstream_4xx"}` so Stage 5 still records pre-rule ingress for diagnosis without forwarding or exhausting RAM.
  - **Process-wide verdict-memory pool (`ForwardVerdictPool`):** To prevent many concurrent small incoming batches from expanding via `replace` rules up to `32 MiB` each while queued before Stage 4 (`#98`), the workspace holds a process-wide `ForwardVerdictPool = limit.NewBytePool(48<<20)` (`48 MiB`, allocated lazily on first `ModeEnforce` evaluation so unconfigured instances allocate zero forwarding pools). `rules.Evaluator.Evaluate` charges verdict slice and mutated `OutLabels` bytes via non-blocking `TryAcquire` (matching Stage 2 `Pool B` expansion), releasing partial reservations on any error and attaching an idempotent cleanup hook to `EvaluatedBatch.ReleaseVerdicts()`. Exhaustion fails closed with `rules.ErrVerdictPoolExhausted` -> retryable HTTP `429` (`Retry-After: 1`, PRW 2.0 `Written: 0, 0, 0`, skipping Stage 5).
  - **Verdict ownership and pre-I/O release (`Forward(ctx, eval *EvaluatedBatch)`):** Evolve `pipeline.Forwarder` from value parameter `EvaluatedBatch` to pointer `Forward(ctx context.Context, eval *EvaluatedBatch) (ForwardResult, error)` (updating `NopForwarder` and `internal/pipeline/pipeline_test.go`), explicitly transferring ownership of `eval.Verdicts` to Stage 4. `Pipeline.ProcessBatch` keeps `eval` in a single local variable with no separate alias to `eval.Verdicts`, registers `defer eval.ReleaseVerdicts()` immediately after Stage 3, invokes `fwdStage.Forward(ctx, &eval)`, and then passes `eval` to `recStage.Record(ctx, eval, fwd)`. Because Stage 5 (`Catalogue.RecordWithAdmissions`, `history.Store.Record`, and `NopRecorder.Record`) reads only `eval.Input` and `fwd` (never `eval.Verdicts`), `RemoteWriteForwarder.Forward` registers `defer eval.ReleaseVerdicts()` at entry (covering early returns) and calls `eval.ReleaseVerdicts()` immediately after protobuf encoding completes and before calling `http.Client.Do`, clearing `eval.Verdicts = nil` and returning the `ForwardVerdictPool` reservation before waiting on downstream network I/O while leaving `eval.Input` and `eval.Stats` intact for Stage 5.
- **Metadata and post-rule collisions:**
  - PRW 2.0 per-series `Metadata` (`Type`, `Help`, `Unit`) is preserved verbatim on surviving series (including after `__name__` rewrites). PRW 1.0 `batch.Metadata` is forwarded verbatim without per-family filtering.
  - When label drops or `replace` rules collapse distinct incoming series onto one post-rule label set, `RemoteWriteForwarder` emits each surviving `TimeSeries` faithfully (never silently merging or dropping samples). Downstream receivers handle timestamp collisions identically to Alloy, while `Predict` ([Section 4](#4-rule-ir-relabel-engine-predictor-and-emitters-internalrules-internalemit)) collision warnings and `downstream_rejected_batches` alert the operator.
- **Pre-rule workbench recording and single pipeline seam:**
  - `ingest.NewHandler` sets `RetainSamples: histMgr.Enabled() || cfg.ForwardEnabled()` so diskless forwarding (`-history-retention=0s`) retains payloads; `api.NewHandler` keeps `RetainSamples: histMgr.Enabled()` because exposition paste is never forwarded.
  - `Catalogue` and `history.Store` always record pre-rule ingress from immutable `eval.Input`, keeping dropped metrics visible in Overview and Explore and preserving Stage 5 retry-safety (`fwd.Accepted` commits DPM and history; `!fwd.Accepted && fwd.Retryable` indexes unseen series and increments `downstream_rejected_batches` while skipping DPM, anomalies, and history; `!fwd.Accepted && !fwd.Retryable` records series, anomalies, and history for debugging).
  - `Pipeline` exposes one canonical method `ProcessBatch(ctx context.Context, batch *Batch, enforce bool, eval Evaluator, recorder Recorder) (ProcessResult, error)` returning `ProcessResult{EvalStats, Forward, Record}` (`Process` and `ProcessWithRecorder` delegate to it for test compatibility); `ProcessBatch` invokes `fwdStage.Forward(ctx, &eval)` without retaining a separate `Verdicts` alias so Stage 4 can clear `eval.Verdicts = nil` before network I/O. The ingest handler's workspace target (formerly `ingest.SessionTarget`, resolved per session until [#117](https://github.com/rknightion/cardiscope/issues/117)) carries `Enforce bool` and `Evaluator pipeline.Evaluator`. `cmd/cardiscope/main.go` wires separate `ingestPipeline` (with `RemoteWriteForwarder`) and `previewPipeline` (`ModePredictOnly` / `NopForwarder` for `api.Handler`); `RemoteWriteForwarder` also ignores `ProtocolExposition` as defence in depth.

#### Forwarding Semantics, Back-Pressure, Transport, and Memory Budget

- **Synchronous inline forwarding (settled choice):** `RemoteWriteForwarder` performs one bounded synchronous HTTP `POST` per incoming write inside `POST /api/v1/write`, bounded by compiled constant `config.ForwardTimeout = 10s` clamped to `min(ForwardTimeout, remainingWriteHeadroom)` (leaving `2s` headroom before `http.Server.WriteTimeout = 30s`). There is no internal retry loop, no fail-open drop mode, and no stateful circuit breaker: Alloy's WAL owns retries, and recovery begins on the next incoming batch once the downstream target responds again.
- **Outbound `http.Transport` contract:**
  - Hardened shared `*http.Transport` (unless overridden via `Options.Transport` in tests): `DialContext` (`5s` dial timeout, `30s` keep-alive), `ForceAttemptHTTP2: true`, `MaxIdleConns: 64`, `MaxIdleConnsPerHost: 32`, `MaxConnsPerHost: 32`, `IdleConnTimeout: 90s`, `TLSHandshakeTimeout: 5s`, `ResponseHeaderTimeout: config.ForwardTimeout`, `ExpectContinueTimeout: 1s`, `DisableCompression: true` (payloads are already Snappy-compressed), `TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: rootCAs}`, and `Proxy: http.ProxyFromEnvironment`.
  - **Proxy egress implication:** `Proxy: http.ProxyFromEnvironment` supports operator-configured `HTTPS_PROXY`/`HTTP_PROXY`/`NO_PROXY` environments; because proxy variables come solely from process startup environment alongside `-forward-url`, they remain strictly operator-controlled.
  - `http.Client.CheckRedirect` always returns `http.ErrUseLastResponse` (blocking `3xx` redirects so credentials cannot leak to another host). `Close()` invokes `CloseIdleConnections()` on shutdown.
  - Every downstream response drains at most `4 KiB` (`io.CopyN(io.Discard, resp.Body, 4096)`) before closing `resp.Body` to recycle connections without buffering unbounded bodies or exposing raw response text.
- **Memory and concurrency bounds (`internal/limit`, unified with [Section 6](#unified-process-wide-memory-budget)):**
  - **Forwarding concurrency:** `ForwardInflightPool` admits at most `32` concurrent forwards (`100ms` wait timeout -> `503` with `Retry-After: 1`). The former per-session sub-cap (`16`) is removed by [#117](https://github.com/rknightion/cardiscope/issues/117).
  - **Encode concurrency and upfront post-rule byte budget (`ForwardEncodeSem` + `ForwardEncodePool`):** `ForwardEncodeSem = limit.NewCountSemaphore(4)` (sized for the original 2 vCPU target and kept at 4 vCPU) caps concurrent encodes, and **`ForwardEncodePool = limit.NewBytePool(72<<20)`** (`72 MiB`; `100ms` wait -> `503` with `Retry-After: 1`) bounds aggregate post-rule protobuf plus Snappy allocations independently of pre-rule `Pool B`. Before allocating any encode buffer, `RemoteWriteForwarder` computes a single-pass conservative upper bound `estProtoBytes` over the surviving post-rule series (effective labels, samples, histograms, exemplars, and metadata), clamps `upper = min(estProtoBytes, MaxForwardDecodedBytes)` (`<= 32 MiB`), and acquires one upfront permit of `upper + snappy.MaxEncodedLen(upper)` (`<= 69.33 MiB < 72 MiB`) from `ForwardEncodePool` with zero incremental callbacks inside the encoders. Inside `encode_prw2.go` / `encode_prw1.go`, exceeding `MaxForwardDecodedBytes` (`32 MiB`) aborts with non-retryable `413` before Snappy allocation; in PRW 2.0 two-pass encoding, the Pass 1 `TimeSeries` buffer is dropped (`tsBuf = nil`) before `snappy.Encode` so peak RAM stays `<= proto + snappy.MaxEncodedLen(proto)` (`~2.17x` > Pass 2's `2x`). Both `ForwardEncodeSem` and `ForwardEncodePool` are held **only** across protobuf encoding, Snappy compression, tight slice copy, and `eval.Verdicts = nil` release (never across network I/O); compressed output exceeding `MaxForwardBodyBytes` (`8 MiB`) returns non-retryable `413`.
  - **Snappy slice-pinning guard:** Whenever `cap(compressed) - len(compressed) > 64<<10`, copy `compressed` into an exact-length `make([]byte, len(compressed))` slice and drop `protoBuf = nil` and the oversized `snappy` buffer before releasing `ForwardEncodePool`/`ForwardEncodeSem` and calling `http.Client.Do`.
  - **Wire body pool:** `ForwardWirePool = limit.NewBytePool(16<<20)` (`16 MiB`), acquiring `int64(len(compressed))` after tight copy and holding it solely across `http.Client.Do`.
  - **Strict acyclic admission order (zero deadlock):** `Inflight (64)` -> `Pool A (16 MiB)` [released post-Snappy, see [Section 2](#2-ingest-and-protocol-negotiation-internalingest)] -> `Pool B (48 MiB)` [shrunk to `EstBatchBytes`] -> `ForwardVerdictPool (48 MiB)` [non-blocking `TryAcquire` during Stage 3 `ModeEnforce`, `#98`] -> `ForwardInflightPool (32)` -> `ForwardEncodeSem (4)` -> `ForwardEncodePool (72 MiB)` -> [encode, drop `tsBuf`, Snappy, tight copy, `eval.ReleaseVerdicts()` (`eval.Verdicts = nil` + release `ForwardVerdictPool`)] -> `ForwardWirePool (16 MiB)` -> [drop `protoBuf`, release `ForwardEncodePool` and `ForwardEncodeSem` before network I/O].
  - **Peak heap bound:** Even if many small incoming batches expand via `replace` rules toward `32 MiB` each, `ForwardVerdictPool` (`48 MiB`) bounds aggregate live Stage 3 verdicts across all concurrent requests and fails closed with `429` when saturated, `ForwardEncodePool` (`72 MiB`) serialises max-size encodes cleanly (`<= 69.33 MiB` per max batch), and `ForwardWirePool` caps live wire bodies at `16 MiB`, keeping steady-state forwarding overhead `~2-4 MiB` *(est.)* and forwarding pools bounded at `<= 88 MiB` on top of the workspace budget, inside `GOMEMLIMIT=1600MiB`.
- **`forward.Options` contract:**
  ```go
  type Options struct {
      TargetURL     string            // validated operator URL
      Protocol      string            // "auto" | "prw1"
      Timeout       time.Duration     // defaults to config.ForwardTimeout (10s)
      BearerToken   string            // mutually exclusive with BasicAuthUser/Pass
      BasicAuthUser string
      BasicAuthPass string
      CAPEM         []byte            // optional pre-validated PEM CA bundle
      UserAgent     string            // defaults to "cardiscope/" + version.Version
      Observer      selfobs.ForwardObserver
      Logger        *slog.Logger
      Transport     http.RoundTripper // optional test override; nil builds hardened *http.Transport
      Now           func() time.Time  // optional test clock
  }
  ```
- **PRW 2.0 `Written*` calculation, cancellation, and unified status/outcome mapping:**
  - `pipeline.ForwardResult` holds `Accepted`, `Retryable`, `StatusCode`, `RetryAfter`, `Outcome` (the exact low-cardinality metric outcome string), `WrittenSamples`, `WrittenHistograms`, `WrittenExemplars`, and `HasWrittenCounts` (`false` in `NopForwarder`, `true` when `RemoteWriteForwarder` computes final upstream-reportable counts).
  - **All-or-nothing downstream header parsing:** On PRW 2.0 downstream responses (`2xx` except `202`, or `400`/`422`), parse all three `X-Prometheus-Remote-Write-*-Written` headers as base-10 `uint64`. Use downstream counts only when **all three** parse cleanly (`upstreamWritten = dropped + min(ds, kept)`); otherwise fall back consistently (`dropped + kept` on `2xx`, `dropped` on `400`/`422`).
  - **`Retry-After` parsing:** Parse positive integer delta-seconds only (`strconv.Atoi` after `strings.TrimSpace`), clamped to `[1s, 60s]`. On `429`, default to `1s` when absent/invalid. On downstream `503`, forward clamped value if valid and omit otherwise; on local pool saturation `503`, emit `Retry-After: 1`.
  - **Parent cancellation vs derived timeout:** When derived `fwdCtx` expires while parent `ctx.Err() == nil`, Stage 4 returns `StatusCode: 504, Outcome: "timeout"` and Stage 5 runs normally. When parent `ctx.Err() != nil` after Stage 3 or Stage 4, `ProcessBatch` skips Stage 5 cleanly and returns `Outcome: "canceled"` with `err == nil` (never `500`); `ingest.Handler` returns `503` (`Retry-After: 5`) if `readiness.IsDraining()`, else observes `499`.
  - **Ingest counter double-count guard:** `ingest.Handler` calls `h.observer.ObserveIngestCounts(...)` only when `procRes.Forward.Accepted || !procRes.Forward.Retryable` so WAL retries never inflate `cardiscope_ingest_samples_total` or `cardiscope_ingest_histograms_total`.
  - **Authoritative mapping table (unified 9-class `Outcome` taxonomy and exact static `text/plain` error bodies):**

| Stage 4 Condition | `Outcome` | `ForwardResult` | Upstream Status & Static Body | Upstream PRW 2.0 `Written` | Stage 5 Behaviour |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Effective outbound payload empty (all dropped or empty batch) | `"all_dropped"` | `Accepted: true` (no HTTP POST) | `204` (`400` if Stage 2 had invalid series) | `dropped` (= all valid items) | Normal `Catalogue` + `History` |
| Downstream `2xx` (`200`, `202`, `204`) | `"ok"` | `Accepted: true` | `204` (`400` if Stage 2 had invalid series) | All-3 PRW2 headers: `dropped + min(ds, kept)`; else `dropped + kept` | Normal `Catalogue` + `History` |
| Downstream `429` | `"rate_limited"` | `Accepted: false, Retryable: true` | `429` + `Retry-After` (`1s..60s`, default `1s`) / `"downstream rate limited\n"` | `0, 0, 0` | Index unseen series, `downstream_rejected_batches++`, skip DPM & `History` |
| Downstream `503` / `504` / other `5xx` | `"downstream_5xx"` | `Accepted: false, Retryable: true` | `503` (clamped `Retry-After` if valid) / `504` / `502` / `"downstream unavailable\n"` (`504`: `"downstream timeout\n"`) | Omitted | Index unseen series, `downstream_rejected_batches++`, skip DPM & `History` |
| Derived `fwdCtx` timeout (`ctx.Err() == nil`) | `"timeout"` | `Accepted: false, Retryable: true` | `504` / `"downstream timeout\n"` | Omitted | Index unseen series, `downstream_rejected_batches++`, skip DPM & `History` |
| Parent `ctx.Err() != nil` | `"canceled"` | `Accepted: false, Retryable: true` | `503` if draining (`Retry-After: 5`), else abort (observe `499`) | Omitted | Skip Stage 5 cleanly (never `500`) |
| Downstream `401`/`403`, `3xx`, `404`/`405`/`415`, unlisted `4xx`, or transport/TLS/DNS error | `"downstream_error"` | `Accepted: false, Retryable: true` | `502` / `"downstream unavailable\n"` (never `401`/`403`, protecting Alloy WAL) | Omitted | Index unseen series, `downstream_rejected_batches++`, skip DPM & `History` |
| Downstream `400` / `422` (payload error, e.g. collision or out-of-order [OOO]) | `"downstream_4xx"` | `Accepted: false, Retryable: false` | `400` / `"downstream rejected batch\n"` | All-3 PRW2 headers: `dropped + min(ds, kept)`; else `dropped` | Record series, `downstream_rejected_batches++`, anomalies & `History` |
| Downstream `413`, local encoded cap (`> 32 MiB` / `> 8 MiB`), or `ErrEnforceLimitExceeded` | `"downstream_4xx"` | `Accepted: false, Retryable: false` | `413` / `"forwarded batch too large\n"` | `0, 0, 0` | Record series, `downstream_rejected_batches++`, anomalies & `History` |
| `ForwardInflightPool`, `ForwardEncodeSem`, `ForwardEncodePool`, or `ForwardWirePool` saturated | `"saturated"` | `Accepted: false, Retryable: true` | `503` + `Retry-After: 1` / `"downstream unavailable\n"` | Omitted | Index unseen series, `downstream_rejected_batches++`, skip DPM & `History` |

Note: when Stage 2 had `InvalidSeries > 0` and Stage 4 returned retryable failure, the retryable upstream status takes precedence so Alloy retries the valid portion; if Stage 4 succeeded, upstream returns `400` with `ForwardResult.Written*`.

#### Wire Re-Encoding (`internal/forward`)

`internal/forward` is a leaf package importing `internal/pipeline`, `internal/config`, `internal/limit`, `internal/selfobs`, `protowire`, `snappy`, and `prometheus/model/histogram` (zero new Go modules; zero imports of `prompb`, `internal/ingest`, `internal/rules`, `internal/catalogue`, or `internal/history`). Shared PRW media-type and `Written`-header constants move to `internal/pipeline` (with aliases kept in `internal/ingest`).

- **Protocol selection (`-forward-protocol`):**
  - `auto` (default): preserves incoming protocol (`ProtocolPRW2 -> PRW 2.0`, `ProtocolPRW1 -> PRW 1.0`), lossless for all samples, native histograms, exemplars, and `start_timestamp` (within Stage 2's existing UTF-8 truncation of `Help` at `1024 B` and `Unit` at `128 B`).
  - `prw1`: forces `prometheus.WriteRequest` output (flattening surviving PRW 2.0 per-series `Metadata` into deduplicated `WriteRequest.metadata` and omitting PRW 2.0 `start_timestamp`, which PRW 1.0 cannot represent).
  - No silent runtime fallback on `415`: a protocol mismatch returns `502` (`"downstream_error"`) with a content-free `slog.Error` advising `-forward-protocol=prw1`.
- **Wire encoding invariants (matching `internal/ingest/{prw2,prw1,histogram}.go` and verified in `tools/relabeldiff`):**
  - **Two-pass PRW 2.0 symbol-table encoding:** Pass 1 encodes surviving `TimeSeries` into a scratch buffer while interning strings into a per-batch symbol table seeded with `symbols[0] = ""`; Pass 2 emits field `4` (`symbols`) first followed by field `5` (`timeseries`), guaranteeing canonical wire order in O(N) without scanning labels twice.
  - **Bit-exact floating-point and `oneof` preservation:** Every protobuf `double` field (`Sample.value`, `Histogram.sum`, `Histogram.zero_threshold`, `Histogram.zero_count_float`, `Exemplar.value`) emits its tag whenever `math.Float64bits(v) != 0` so `-0.0`, `NaN`, `StaleNaN`, `+Inf`, and `-Inf` round-trip bit-exact. Native histograms always emit `count_int` (tag `1`) for integer histograms or `count_float` (tag `2`) for float histograms even when count is `0`, preserving the protobuf `oneof` mode on zero-count `StaleNaN` histograms.
  - **Empty outbound payload skip:** If zero surviving `TimeSeries` and zero `WriteRequest.metadata` entries remain to send, skip the HTTP POST and return `Outcome: "all_dropped"`.

#### Configuration, Security Model, and Privacy Invariants

**Operator-only startup configuration (`internal/config`, CLI flags > `CARDISCOPE_*` env > defaults):**

| CLI Flag | Environment Variable | Go Type | Default | Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `-forward-url` | `CARDISCOPE_FORWARD_URL` | `string` | `""` | Empty disables forwarding. Valid `https://` or `http://` URL with non-empty host; rejects `userinfo` (`user:pass@host`), `#fragment`, and non-loopback `http://` (checked via `config.IsLoopbackHost(u.Hostname())`) unless `-forward-allow-insecure-http` is set. |
| `-forward-protocol` | `CARDISCOPE_FORWARD_PROTOCOL` | `string` | `auto` | `auto` \| `prw1`; tracks `ForwardProtocolSet` and fails closed if explicitly set without `-forward-url`. |
| `-forward-ca-file` | `CARDISCOPE_FORWARD_CA_FILE` | `string` | `""` | Optional PEM CA bundle (`<= 1 MiB`), read and validated once in `validateAndResolve()` into `ResolvedForwardCAPEM` and appended to `x509.SystemCertPool()` (falling back to `x509.NewCertPool()` if unavailable); fails closed if `AppendCertsFromPEM` returns `false`; requires `-forward-url`. |
| `-forward-allow-insecure-http` | `CARDISCOPE_FORWARD_ALLOW_INSECURE_HTTP` | `bool` | `false` | Explicit opt-in for non-loopback plaintext `http://`; requires `-forward-url`. |
| `-forward-bearer-token-file` | `CARDISCOPE_FORWARD_BEARER_TOKEN_FILE` | `string` | `""` | Secret file (`<= 64 KiB`, trailing `\r\n` trimmed, non-empty, no interior CR/LF via shared `readSecretFile`); mutually exclusive with env token and Basic auth; requires `-forward-url`. |
| - | `CARDISCOPE_FORWARD_BEARER_TOKEN` | `string` | `""` | Env-only alternative (no CLI flag); mutually exclusive with token file and Basic auth; requires `-forward-url`. |
| `-forward-basic-auth-user` | `CARDISCOPE_FORWARD_BASIC_AUTH_USER` | `string` | `""` | HTTP Basic username (rejects `:` and CR/LF); requires non-empty password file or env var; mutually exclusive with Bearer auth; requires `-forward-url`. |
| `-forward-basic-auth-password-file` | `CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD_FILE` | `string` | `""` | Secret file (`<= 64 KiB`, trailing `\r\n` trimmed, non-empty, no interior CR/LF via shared `readSecretFile`); mutually exclusive with env password and Bearer auth; requires user and `-forward-url`. |
| - | `CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD` | `string` | `""` | Env-only alternative (no CLI flag); mutually exclusive with password file and Bearer auth; requires user and `-forward-url`. |

**Security and privacy controls (adds [Threat T14](#security-threat-table), extends [Threat T3](#security-threat-table)):**

- **Credential zeroing order:** In `cmd/cardiscope/main.go`, construct `forward.New(...)` and zero all downstream secret fields on `cfg` **before** passing `cfg` to `history.NewManager` and `workspace.New` so no other subsystem retains copies of downstream credentials.
- **No `*url.Error` or response-body leakage:** Never log or return raw `http.Client.Do` errors (`*url.Error` embeds the full URL and query string) or downstream response bodies. Startup logs emit only `SanitisedForwardURL()` (`scheme://host/path`, stripping any `?query`). Structured `slog` records use fixed low-cardinality keys only: `"protocol"`, `"outcome"`, `"status"`, `"duration_ms"`, `"input_series"`, `"dropped_series"`, `"mutated_series"`.
- **TLS and redirect hardening:** TLS 1.2+ with verified roots by default (no insecure-skip-verify flag); `CheckRedirect` refuses all `3xx` redirects. Add `internal/forward/` to `LOOP.md` `guarded-paths`.

#### Self-Observability, API, and UI Status Exposure

- **Narrow observer (`internal/selfobs`):** Add `ForwardObserver` (and `NopForwardObserver`, implemented by `*selfobs.Metrics`) with `ObserveForwardRequest(protocol, outcome string, dur time.Duration)`, `ObserveForwardSeries(unchanged, mutated, dropped int)`, and `ObserveForwardBytes(protocol string, compressedBytes int)`, plus `MetricsOptions.ForwardInflight func() int` backed by `atomic.Int64` on `RemoteWriteForwarder`.
- **Low-cardinality `/metrics` families** (strict allowlist normalisation; `//nolint:misspell` on `"canceled"` matching existing `selfobs` query outcome contract):
  - `cardiscope_forward_requests_total{protocol,outcome}` (`protocol` in `{"prw2","prw1"}`; `outcome` in the 9 unified classes above)
  - `cardiscope_forward_duration_seconds` (histogram, buckets `[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20]`)
  - `cardiscope_forward_series_total{outcome}` (pre-seeded disjoint partition `{"forwarded_unchanged","forwarded_mutated","dropped"}`)
  - `cardiscope_forward_bytes_total{protocol}` (pre-seeded `{"prw2","prw1"}`)
  - `cardiscope_forward_inflight` (gauge; `0` when disabled)
- **API status (`internal/api`):**
  - `WorkspaceSummary.EnforceForwarding` (`json:"enforce_forwarding"`) and `PatchWorkspaceRequest.EnforceForwarding` (`json:"enforce_forwarding,omitempty"`) carry the setting.
  - Surface existing `Catalogue.SummarySnapshot.DownstreamRejectedBatches` as `IngestSummary.DownstreamRejectedBatches` (`json:"downstream_rejected_batches"`).
  - Add `Forwarding ForwardingStatus` (`json:"forwarding"`) on `SummaryResponse` (zero URLs, hostnames, or credentials; `api.NewHandler` defaults empty `Mode` to `"preview"`):
    ```go
    type ForwardingStatus struct {
        Configured bool   `json:"configured"` // true when -forward-url is set on the instance
        Active     bool   `json:"active"`     // true when Configured && workspace enforce_forwarding
        Mode       string `json:"mode"`       // "preview" | "enforce"
        Protocol   string `json:"protocol"`   // "" when !Configured; "auto" | "prw1"
    }
    ```
- **Embedded Web UI (`internal/web`):**
  - Sidebar footer shows a compact status line when `summary.forwarding.configured == true`: `■ PREVIEW` (`status-ok`) when inactive, or `◆ ENFORCE` (`status-warn`, WCAG 2.1 AA in both themes) with protocol when active, plus an explicit **Enable / Disable forwarding** toggle (sending `PATCH /api/v1/workspace` with `X-Cardiscope-CSRF: 1`; zero URL/credential fields).
  - Global workspace banner renders a `● FAIL` notice when `summary.ingest.downstream_rejected_batches > 0` (`"N batches rejected by downstream target since the last reset"`, rendered via `textContent`).

#### Alternatives Considered

1. **Synchronous inline forwarding vs bounded async in-memory queue:** Synchronous inline forwarding is chosen because `cardiscope` has no WAL; an async queue returning `204` before downstream receipt silently drops metrics on crash, restart, or overflow, breaks Stage 5 `ForwardResult` retry-safety and PRW 2.0 `Written` headers, and competes for heap inside `GOMEMLIMIT`.
2. **Streaming `protowire` encoder vs `prometheus/prometheus/prompb` marshalling:** `protowire` adds zero new Go modules (reusing `protowire`, `snappy`, and `model/histogram` already in `go.mod`), enforces `MaxForwardDecodedBytes` during encoding, and is verified round-trip against upstream `writev2.Request` and `prompb.WriteRequest` in `tools/relabeldiff`.
3. **Workspace `enforce_forwarding` opt-in vs global auto-enforce on `-forward-url`:** Opt-in (default `false` at every start) prevents exploratory traffic from leaking unfiltered telemetry to a downstream target before rules are reviewed.
4. **Always decode and re-encode vs raw Snappy pass-through when rules are empty:** Decoding is already required for Stage 5 `Catalogue` and `history.Store` visibility; reusing the retained `Batch` payload for re-encoding keeps a single validated code path and enforces PRW 2.0/1.0 wire cleanliness even with zero rules.

#### Risks & Limits

- **Ephemeral cutover proxy (no cross-restart state):** The catalogue, rules, and the `enforce_forwarding` toggle live only in memory and do not survive restarts (no startup rule files or armed/unarmed `503` boot gate). After a restart, the workspace starts with `enforce_forwarding: false`; teams should promote exported Alloy `prometheus.relabel` blocks to durable collector config once cutover validation finishes.
- **Protocol downgrade and metadata truncation:** `-forward-protocol=prw1` omits PRW 2.0 `start_timestamp` fields because PRW 1.0 has no wire field for them; Stage 2 UTF-8 truncation (`Help` `1024 B`, `Unit` `128 B`) applies to forwarded metadata as well.
- **Process proxy environment variables:** `http.ProxyFromEnvironment` honours `HTTPS_PROXY`/`HTTP_PROXY`/`NO_PROXY` from the process environment; operators must ensure container/host proxy variables are trusted when `-forward-url` is enabled.
- **Downstream latency adds to ingest latency:** Under synchronous forwarding, upstream `POST /api/v1/write` latency includes downstream round-trip time (capped at `ForwardTimeout = 10s`); sustained downstream stalls shed excess writes with `503` (`Retry-After: 1`) once `ForwardInflightPool (32)` fills.

### 13. SSRF-Hardened Active `/metrics` URL Scraper (#16) (`internal/scrape`)

#### Problem Statement

Onboarding an exporter that is not yet wired into Grafana Alloy currently forces engineers either to configure a temporary Alloy `prometheus.remote_write` pipeline or to copy-paste `/metrics` text snapshots manually into `POST /api/v1/ingest/exposition`. Manual paste gives only a single snapshot (`estimated_dpm` is `null` and rolling sample history cannot accumulate across scrapes), while standing up Alloy just to inspect one exporter slows local and staging onboarding reviews.

#### Goals & Non-Goals

- **Goals:**
  - **One-shot and interval pull-mode scraping:** Reuse `internal/ingest/exposition.go` and the five-stage `internal/pipeline` `previewPipeline` seam (`ModePredictOnly` / `NopForwarder`, matching `/ingest/exposition` so scraped `ProtocolExposition` batches populate `Catalogue`, `history.Store`, and live `estimated_dpm` across interval scrapes while never forwarding downstream via [Section 12](#12-in-flight-rule-enforcement-modeenforce-and-remote-write-forwarding-internalforward-internalrules-14)). Both one-shot (instant preview) and bounded interval scraping (sustained DPM and rolling history charts without deploying Alloy) ship together in [#16](https://github.com/rknightion/cardiscope/issues/16).
  - **Opt-in, fail-closed SSRF defence:** Disabled by default; restricted to callers holding the shared token (or loopback when auth is disabled); built on the Go standard library and existing `internal/*` packages with zero new third-party modules in `go.mod` (`CGO_ENABLED=0` static binary stays within the `<= 25 MiB` `just build` gate).
  - **Bounded memory and zero Remote-Write starvation:** Buffer scraped response bodies in a disjoint `8 MiB` `ScrapePoolA` independent of `ingest.Limiter.PoolA` (`16 MiB`) so slow or saturated scrapes never starve `POST /api/v1/write`, while sharing `PoolB` during fast in-memory parsing and staying within `GOMEMLIMIT=1600MiB` (`0 B` when disabled, `<= 8 MiB` burst when enabled).
- **Non-Goals (explicitly out of scope for #16):**
  - No remote target authentication credentials (Bearer, Basic, or client mTLS certs for external exporters) to avoid secret storage and credential-forwarding SSRF surface; operators scraping authenticated endpoints should run Grafana Alloy locally and remote-write into `cardiscope`.
  - No service discovery, Prometheus `scrape_config` YAML import, HTTP redirect following, or `PrometheusProto` pull scraping (text `0.0.4` and OpenMetrics `1.0.0` only).
  - Supersedes v1 `NG3` post-v1 (reconciling [Alternative G](#alternative-g-secondary-ingest-active-metrics-scraping-in-v1-vs-exposition-paste-only) and [Future Improvements #2](#future-improvements)).

#### Opt-In Fail-Closed Activation and Configuration Surface

Active scraping adds three CLI flags (with flat `CARDISCOPE_*` environment variables, following [Section 9](#9-self-observability-configuration-and-packaging-internalselfobs-internalconfig) precedence: CLI flags > env vars > defaults) parsed by `internal/config/config.go` (reusing existing `parseAllowedHosts`):

| CLI Flag | Environment Variable | Go Type | Default | Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `-scrape-enabled` | `CARDISCOPE_SCRAPE_ENABLED` | `bool` | `false` | Master opt-in kill switch. When `false`, `*scrape.Manager` is `nil`, zero background scrape goroutines start, and scrape API endpoints return `403` (`scrape_disabled`) after authentication. |
| `-scrape-allow-hosts` | `CARDISCOPE_SCRAPE_ALLOW_HOSTS` | `string` (`[]string`) | `""` | Comma-separated operator target allowlist (`1..256` entries when enabled). Required and non-empty whenever `-scrape-enabled=true`; bare `*` and broad CIDRs fail startup. |
| `-scrape-allow-private` | `CARDISCOPE_SCRAPE_ALLOW_PRIVATE` | `bool` | `false` | Explicit opt-in allowing RFC 1918 / ULA private IPs (and loopback only when an explicit literal loopback IP/CIDR rule is also in `-scrape-allow-hosts`). Cloud metadata, link-local, unspecified, multicast, broadcast, reserved, NAT64, Teredo, 6to4, and non-`2000::/3` IPv6 ranges remain unconditionally blocked. |

**Single-owner startup validation (zero import cycle):**

1. **`internal/config/config.go` (`Config.Validate()`):** Validates only flag/env bounds and cross-flag safety without duplicating URL or CIDR parsing:
   - When `-scrape-enabled=false`, active scraping is unconditionally inactive regardless of whether `-scrape-allow-hosts` or `-scrape-allow-private` remains in the environment (single-flag incident kill switch; `main.go` logs a content-free `slog.Warn` if either stale flag is set while disabled).
   - When `-scrape-enabled=true`: require `1 <= len(cfg.ScrapeAllowHosts) <= 256` (`ScrapeMaxAllowHosts`), refuse `-allow-unauthenticated=true` on any non-loopback `-listen` address (`!config.IsLoopbackHost(host)`), and when `!cfg.AuthEnabled()` (unauthenticated loopback), refuse `-allowed-hosts` if it contains `*` or any non-loopback host (`!config.IsLoopbackHost(host)`) so a relaxed `HostGuard` cannot turn a loopback scraper into a network-reachable SSRF pivot.
2. **`cmd/cardiscope/main.go` (`scrape.ParsePolicy`):** Sole authoritative owner of allowlist grammar and Tier 1 / Tier 2 CIDR policy validation. Called **before** `history.NewManager` and `lc.Listen` whenever `cfg.ScrapeEnabled` is true so invalid allowlist syntax, Tier 1 entries, or Tier 2 entries without `-scrape-allow-private` fail closed before opening files or sockets.

**Operational examples (CUJ 1 and CUJ 2):**

- **CUJ 1 (local developer workstation scraping a local exporter):** Loopback and private IPs stay blocked by default even on `127.0.0.1:8080`. To scrape a local exporter on `127.0.0.1:9100`, opt in with port pinning (preventing self-scrapes of `127.0.0.1:8080`):
  `./cardiscope -scrape-enabled -scrape-allow-private -scrape-allow-hosts 127.0.0.1:9100`
- **CUJ 2 (shared staging host behind TLS with the shared token):** Enable auth and scope the allowlist to staging exporters:
  `./cardiscope -listen 0.0.0.0:8080 -auth-token-file /run/secrets/cardiscope-token -cookie-secure -scrape-enabled -scrape-allow-private -scrape-allow-hosts '*.staging.example.com:9100,198.51.100.0/24'`
  (substituting the staging exporter subnet for the RFC 5737 documentation CIDR above). Because wildcard hostname rules never authorise loopback IPs, `*.staging.example.com` cannot pivot to `127.0.0.1` or `::1`, and only the shared token (or loopback when auth is disabled) can configure scraping.

Compiled safety constants in `internal/config/config.go` (not CLI flags):

- `ScrapeDialTimeout = 5 * time.Second`, `ScrapeDialAddrTimeout = 2 * time.Second`, `ScrapeTLSHandshakeTimeout = 5 * time.Second`, `ScrapeResponseHeaderTimeout = 5 * time.Second`, `ScrapeTotalTimeout = 10 * time.Second` (well below `http.Server.WriteTimeout = 30s`)
- `ScrapeMaxResponseHeaderBytes = 64 << 10` (`64 KiB`), `ScrapeMaxCompressedBytes = MaxRequestBytes` (`8 MiB`), `ScrapeMaxDecompressedBytes = MaxRequestBytes` (`8 MiB`), `ScrapePoolABytes int64 = 8 << 20` (`8 MiB` disjoint `ScrapePoolA`, independent of `ingest.Limiter.PoolA`)
- `ScrapeMinInterval = 5 * time.Second`, `ScrapeMaxInterval = 1 * time.Hour`, `ScrapeDefaultInterval = 15 * time.Second`, `ScrapeMaxBackoff = 5 * time.Minute`
- `ScrapeMaxTargets = 64` (the former global cap; the per-session cap of `8` is removed by [#117](https://github.com/rknightion/cardiscope/issues/117)), `ScrapeMaxConcurrentOnce = 4`, `ScrapeMaxConcurrentInterval = 4`
- `ScrapeMaxURLBytes = 2048`, `ScrapeMaxAllowHosts = 256`, `ScrapeMaxDNSAddrs = 16`, `ScrapeRequestBodyBytes = 16 << 10` (`16 KiB`)

#### SSRF Threat Model

Summarised in the master [Security Threat Table](#security-threat-table) (`T15`-`T17`); per-vector control mapping:

| ID | Threat | Primary Control (Normative Detail Below) |
| :--- | :--- | :--- |
| T15.1 | Cloud metadata (IMDSv1/v2 IPv4/IPv6, ECS, GCP, Azure, Oracle, Alibaba) or link-local SSRF | Tier 1 unconditional IP deny list (`ClassifyIP` -> `TierBlockedAlways`) + startup rejection of Tier 1 allowlist entries. |
| T15.2 | DNS rebinding (TTL=0 alternating A/AAAA) or multi-homed poisoned RRset TOCTOU | DNS-TOCTOU-safe single-resolution `DialContext` (all-answers check, `<= 16` cap, literal `netip.AddrPort` dial) + `net.Dialer.Control` pre-`connect(2)` check. |
| T15.3 | Open redirect on an allowlisted host pivoting to internal/metadata targets | `http.Client.CheckRedirect` unconditionally returns `ErrRedirectBlocked` on all `3xx`. |
| T15.4 | IPv4-mapped/compatible IPv6, NAT64, Teredo, 6to4, legacy numeric IPv4, zone ID, or IDNA homograph bypass | Strict ASCII URL grammar, `netip.Addr.Unmap()` pre-classification, and IPv6 allowlist-only `2000::/3` Tier 3. |
| T15.5 | `HTTP_PROXY` / `HTTPS_PROXY` bypass or HTTP/2 connection coalescing | Dedicated `http.Transport` with `Proxy: nil`, `DisableKeepAlives: true`, and HTTP/2 disabled (`TLSNextProto` empty map). |
| T15.6 | DNS exfiltration / blind external DNS query oracle | Pre-DNS allowlist matching: un-allowlisted hostnames fail before `LookupNetIP`. |
| T16 | Gzip zip-bomb, oversized response, slow-drip tarpit, or Remote-Write `PoolA` starvation | `DisableCompression: true`, limit-tracking `8 MiB` wire + `8 MiB` decompressed readers, disjoint `8 MiB` `ScrapePoolA` (leaving 100% of `ingest.Limiter.PoolA` free), `10s` total timeout, flat `onceSem`/`intervalSem` (`4`/`4`), and failure backoff. |
| T17.1 | Internal port-scan / banner error oracle or raw metric leakage | Coalesced static error codes (`scrape_fetch_failed`, `scrape_target_blocked`), zero raw bodies/IPs/URLs/DNS errors in responses, logs, or `/metrics`. |
| T17.2 | Privilege escalation (unauthenticated caller), CSRF, browser `Host` pivot, or credential leakage | Shared-token (or loopback) auth before feature check, `workspace.CSRF` + `checkPromSameOrigin` + loopback `-allowed-hosts` guard, fixed outbound headers, and `Jar: nil`. |

#### URL Validation, Allowlist Grammar, and IP Egress Policy (`internal/scrape/policy.go`)

##### Strict URL Validation and Canonicalisation (`Policy.ValidateURL`)

Empty `url` returns `ErrInvalidURL` (`400` `invalid_request`). Every non-empty URL failing any check below returns `ErrTargetBlocked` (`403` `scrape_target_blocked`):

1. **Length and character hygiene:** `len(raw) <= 2048` (`ScrapeMaxURLBytes`). Reject any byte `<= 0x20` or `>= 0x7f` (control chars, whitespace, CR/LF, DEL, non-ASCII) and backslash `\` anywhere in `raw`. Raw non-ASCII hostnames are rejected; internationalised domains must use canonical ASCII punycode (`xn--...`) in both `-scrape-allow-hosts` and the target URL.
2. **Scheme, authority, and path grammar (`net/url.Parse`):**
   - Scheme must be strictly `http` or `https` (case-folded to lowercase).
   - Reject non-nil `u.User`, non-empty `u.Opaque`, non-empty `u.Fragment`, and `%` anywhere in `u.Host` (blocks percent-encoded host/zone tricks).
   - Reject percent-encoded NUL (`%00`) and CR/LF (`%0d`, `%0a`) in `u.RawPath`/`u.Path` and `u.RawQuery`. Normalise empty path to `"/"`.
   - **Host:** Lowercase ASCII. Reject empty host, leading dot, trailing dot, and `..`.
     - IP literal (brackets stripped for IPv6): parse strictly with `netip.ParseAddr`, rejecting `addr.Zone() != ""`, then unmap via `addr.Unmap()`.
     - DNS hostname: every dot-separated label must match `^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$` (total length `<= 253`), and the rightmost label must **not** be all ASCII digits or start with `0x` (blocks OS `getaddrinfo` legacy IPv4 forms such as `2130706433`, `0x7f000001`, `0177.0.0.1`, and `127.1`).
   - **Port:** Explicit port must be strictly ASCII digits `1..65535` with no leading zero (`:080` rejected). Default effective port is `80` (`http`) or `443` (`https`).
3. **Canonical URL (`ValidatedURL.Canonical`):** Built deterministically as `<scheme>://<canonical-host>[:<non-default-port>]<path>[?<raw-query>]`, where default ports (`http:80`, `https:443`) are omitted, IPv6 literals use `netip.Addr.String()` in `[...]` (and IPv4-mapped IPv6 rewrites to its unmapped IPv4 dotted form), empty path normalises to `"/"`, and `RawQuery` is preserved verbatim. `TargetStatus.URL` stores `Canonical`, and duplicate detection compares `Canonical`.

##### Operator Host Allowlist Grammar (`-scrape-allow-hosts`)

Comma-separated entries are split and trimmed via `parseAllowedHosts` (empty comma-separated segments are skipped; zero remaining entries fail startup when `-scrape-enabled=true`). Each entry (max `256`, ASCII only, no scheme/path/userinfo/`%`) must parse as one of four rule kinds:

1. **Exact hostname (`host` or `host:port`):** e.g. `exporter.example.com` (any valid port `1..65535`) or `exporter.example.com:9100` (pinned effective port). Validated with the RFC 1123 and non-numeric-TLD rules above.
2. **Subdomain wildcard (`*.suffix` or `*.suffix:port`):** `*` is permitted only as the leftmost complete label, and `<suffix>` must have at least two DNS labels (rejecting bare `*`, `*.com`, and `*.*.example.com`). Matches one or more subdomains and never the bare apex.
3. **Exact IP literal (`ip`, `ip:port`, `[ipv6]`, or `[ipv6]:port`):** e.g. `198.51.100.10`, `198.51.100.10:9100`, `2001:db8::1`, `[2001:db8::1]`, `[2001:db8::1]:9100`, or `127.0.0.1:9100`. Parsed via `netip.ParseAddr` + `Unmap()`, rejecting zone IDs.
4. **CIDR prefix (`prefix/len`):** e.g. `198.51.100.0/24` or `2001:db8::/32` (any valid port; no `:port` suffix). Minimum prefix length is `/8` for IPv4 and `/16` for IPv6.

**Startup CIDR policy (`scrape.ParsePolicy`):**

- Reject any exact IP entry classified as `TierBlockedAlways`, and reject any CIDR overlapping a broad Tier 1 range (`0.0.0.0/8`, `169.254.0.0/16`, `192.0.0.0/24`, RFC 7526 6to4 relay `192.88.99/24`, `224.0.0.0/4`, `240.0.0.0/4`, `fe80::/10`, `ff00::/8`, `64:ff9b::/96`, `64:ff9b:1::/48`, `2001::/32`, `2002::/16`, `2001:10::/28`, `2001:20::/28`, `::/96`, `100::/64`, `fec0::/10`).
- **Tier 2 supernet rule:** Tier 2 supernets enclosing narrow `/32` or `/128` metadata carve-outs (`100.64.0.0/10` enclosing `100.100.100.200/32`, and `fc00::/7` enclosing `fd00:ec2::254/128`) are **permitted** at startup when `-scrape-allow-private=true`, while runtime `CheckIP` unconditionally blocks those `/32`/`/128` metadata addresses per IP.
- Reject any exact IP or CIDR falling in `TierPrivate` or `TierLoopback` unless `-scrape-allow-private=true` is set.

**Pre-DNS evaluation and loopback separation:** URLs carrying a DNS hostname match **only** exact-hostname and `*.suffix` rules before DNS resolution (zero outbound DNS queries for un-allowlisted hostnames). URLs carrying an IP literal match exact-IP and CIDR rules before dialling. `ValidatedURL.AllowLoopback` is set `true` **only** when the URL host is a literal loopback IP matching an explicit literal loopback IP or loopback CIDR allowlist rule; DNS hostnames and wildcards never set `AllowLoopback`.

##### IP Egress Classification (`Policy.ClassifyIP` and `Policy.CheckIP`)

Pre-classification normalisation runs on every `netip.Addr` before tier matching:

```go
if !addr.IsValid() || addr.Zone() != "" {
    return TierBlockedAlways
}
addr = addr.Unmap() // Unmaps ::ffff:0:0/96 (IPv4-mapped IPv6) to pure IPv4 before classification
```

Four disjoint tiers (`type BlockTier uint8`):

1. **`TierBlockedAlways` (unconditionally blocked, even with `-scrape-allow-private=true`):**
   - **IPv4:** `0.0.0.0/8` (unspecified / Linux local route), `100.100.100.200/32` (Alibaba metadata), `169.254.0.0/16` (link-local, AWS/GCP/Azure/OpenStack IMDS `169.254.169.254`, ECS `169.254.170.2`), `192.0.0.0/24` (IETF protocol assignments including Oracle metadata `192.0.0.192`), RFC 7526 6to4 relay anycast (`192.88.99/24`, via `netip.PrefixFrom(netip.AddrFrom4([4]byte{192, 88, 99, 0}), 24)`), `224.0.0.0/4` (multicast), `240.0.0.0/4` (reserved), `255.255.255.255/32` (limited broadcast).
   - **IPv6 (deny-by-default outside `2000::/3`):** Every IPv6 address outside `2000::/3` except `TierLoopback` and `TierPrivate` below (automatically blocking IPv4-compatible `::/96` such as `::169.254.169.254`, `::/128`, `fe80::/10`, `ff00::/8`, `64:ff9b::/96`, `64:ff9b:1::/48`, `::ffff:0:0:0/96`, `100::/64`, `fec0::/10`, and `fd00:ec2::254/128`), **plus** inside `2000::/3`: `2001::/32` (Teredo), `2002::/16` (6to4), `2001:10::/28` and `2001:20::/28` (ORCHID).
2. **`TierLoopback` (permitted only when `-scrape-allow-private=true` AND `allowLoopback == true` from a literal loopback allowlist rule):**
   - IPv4 `127.0.0.0/8` (`addr.IsLoopback()`) and IPv6 `::1/128`.
3. **`TierPrivate` (permitted only when `-scrape-allow-private=true` AND target matches `-scrape-allow-hosts`):**
   - **IPv4:** RFC 1918 private blocks (`10/8`, `172.16/12`, `192.168/16` - covered by `addr.IsPrivate()` and explicit `netip.PrefixFrom(netip.AddrFrom4(...), ...)`), `100.64.0.0/10` (CGNAT, minus Tier 1 `100.100.100.200/32`), `198.18.0.0/15` (benchmarking / internal lab).
   - **IPv6:** `fc00::/7` (ULA, `addr.IsPrivate()`, minus Tier 1 `fd00:ec2::254/128`), and `2001:2::/48` (IPv6 benchmarking inside `2000::/3`).
4. **`TierAllowed` (permitted whenever target matches `-scrape-allow-hosts`):**
   - **IPv4:** All remaining valid IPv4 addresses.
   - **IPv6:** Strictly allowlist-only global unicast `2000::/3` minus the Tier 1 and Tier 2 exclusions above.
   - RFC 5737 (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`) and RFC 3849 (`2001:db8::/32`) remain in `TierAllowed` so public-safe tests and examples can exercise allowed-IP paths without real external IP addresses.

#### DNS-TOCTOU-Safe Transport and Bounded Decompression (`internal/scrape/client.go`)

Pre-flight `net.LookupIP` before `http.Client.Do` is vulnerable to TTL=0 DNS rebinding. `scrape.Client` closes the TOCTOU window on a dedicated `http.Transport` (`Proxy: nil`, `DisableCompression: true`, `DisableKeepAlives: true`, `MaxResponseHeaderBytes: config.ScrapeMaxResponseHeaderBytes`, `TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{}`, `TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}`):

1. **Single-resolution bounded sequential `DialContext`:**
   - Bound the entire dial call with `ScrapeDialTimeout` (`5s`). If the request host is an IP literal, use `[addr]`; otherwise call `Resolver.LookupNetIP(dialCtx, "ip", host)` **once**. Reject empty responses (`ErrFetchFailed`) and **fail closed** on responses with `len(addrs) > ScrapeMaxDNSAddrs` (`16`, returning `ErrTargetBlocked` - never truncate).
   - Check every resolved `netip.Addr` via `Policy.CheckIP(addr, target.AllowLoopback)`; any single blocked IP fails the whole dial with `ErrTargetBlocked`.
   - Dial validated `netip.AddrPort` entries sequentially with zero racing goroutines: when `len(addrs) > 1`, bound each individual attempt to `min(remaining, ScrapeDialAddrTimeout)` (`2s`) inside the `5s` aggregate dial budget so one unreachable address cannot starve the remaining addresses. Because the dialled string is a literal IP, `net.Dialer` performs zero second DNS lookup while `http.Transport` preserves TLS `ServerName` and the HTTP `Host` header from `req.URL.Host`.
2. **Raw-socket `net.Dialer.Control` defence:** `rawDialer.Control` parses `netip.ParseAddrPort(address)` immediately before `connect(2)` and calls `Policy.CheckIP(addr, policy.HasLoopbackRule())`, requiring zero OS-specific syscalls across Linux, `darwin`, and Windows.
3. **Redirects, headers, and zip-bomb bounds:**
   - `http.Client.CheckRedirect` always returns `ErrRedirectBlocked` (`301`/`302`/`303`/`307`/`308`). `http.Client.Jar` is `nil`.
   - Fixed outbound headers only: `Accept: application/openmetrics-text;version=1.0.0;q=0.5, text/plain;version=0.0.4;q=0.4`, `Accept-Encoding: gzip`, and `User-Agent: cardiscope/<version>` (using `version.Version`, overridable in `ManagerOptions.UserAgent`). Incoming `Authorization`, `Cookie`, and `X-Cardiscope-CSRF` headers are never forwarded.
   - Non-`200` status returns `ErrFetchFailed` without buffering the body.
   - `Content-Type` is validated via exported `ingest.NegotiateExpositionMediaType` (`text/plain` or `application/openmetrics-text`) before reading the body (`ErrUnsupportedMediaType` otherwise).
   - `resp.Header.Values("Content-Encoding")` allows at most one header value: empty `""` or case-insensitive `"gzip"` (duplicate or unsupported values return `ErrFetchFailed`).
   - Pre-check `resp.ContentLength > config.ScrapeMaxCompressedBytes` -> `ErrBodyTooLarge`.
   - Wrap `resp.Body` in a limit-tracking `io.Reader` capped at `config.ScrapeMaxCompressedBytes` (`8 MiB`) **before** `gzip.NewReader` so exceeding `8 MiB` on compressed wire bytes sets `exceeded = true` and deterministically returns `ErrBodyTooLarge` (`413`) instead of surfacing a corrupt-gzip `ErrFetchFailed` (`502`). When `gzip`, wrap `gzip.NewReader` in the shared bounded reader capped at `config.ScrapeMaxDecompressedBytes` (`8 MiB`).
   - **Shared `internal/ingest` bounded exposition helper + disjoint `ScrapePoolA`:** `internal/ingest` exports a bounded `ReadAndParseExposition` helper (shared with `internal/api`'s `/ingest/exposition` handler, keeping the slice-based parser without a streaming rewrite). `/ingest/exposition` passes `ingest.Limiter.PoolA` as `rawPool`, whereas `internal/scrape` passes its own disjoint `ScrapePoolA` (`limit.NewBytePool(8<<20)`) and never acquires `ingest.Limiter.PoolA`. This guarantees `POST /api/v1/write` retains its full `16 MiB` `PoolA` headroom even when scrapes are slow or saturated, while allowing full `8 MiB` exposition scrapes (`ScrapeMaxDecompressedBytes`) with `<= 8 MiB` bounded burst RAM (`0 B` when disabled). Only after network reading completes does parsing acquire `ingest.Limiter.PoolB` (`48 MiB`, `MaxBatchBytes: config.MaxBatchBytes`); `ScrapePoolA` releases immediately once `ParseExpositionWithOptions` finishes, `PoolB` shrinks to `estBatchBytes`, `batch.ReceivedAt` is stamped with `now().UTC()` at parse completion, and `Pipeline.ProcessWithRecorder(ctx, batch, sink.Recorder)` runs. On success, call `Observer.ObserveIngestCounts("exposition", recRes.SamplesRecorded, recRes.HistogramsRecorded)` (never `ObserveIngestRequest`, which tracks HTTP ingress endpoints).

#### Concurrency, Backoff, Authorisation, and Workspace Lifecycle (`internal/scrape/manager.go`)

- **Flat concurrency gates:** `scrape.Manager` uses two static `limit.CountSemaphore` fields - `onceSem` (`4`, `ScrapeMaxConcurrentOnce`) and `intervalSem` (`4`, `ScrapeMaxConcurrentInterval`), total `8` - each acquired with `config.SemaphoreWaitTimeout` (`100ms`), and tracks live admitted scrapes via `inflight atomic.Int64` for `Inflight()`. `TargetSink` carries only `{Recorder}` (no `AllowIngest` coupling).
- **Non-overlapping interval targets with failure backoff:** Each interval target runs on one goroutine (`<= 64`). `POST /api/v1/scrape/targets` validates synchronously and returns `201 Created`; the goroutine runs an immediate first scrape and waits after completion before the next attempt (never overlapping). Consecutive failed ticks back off exponentially with effective ceiling `backoffCap = max(interval, ScrapeMaxBackoff)` (where `ScrapeMaxBackoff = 5m`), computing `baseDelay = min(interval << min(consecutiveFailures, 6), backoffCap)` and `nextDelay = max(interval, baseDelay + jitter)` with uniform `+/-10%` jitter (`[-baseDelay/10, +baseDelay/10]`), guaranteeing `nextDelay >= interval` even when `interval > 5m` (for example `interval_seconds = 3600`), and resetting immediately to `interval` on any `"ok"` scrape. On every attempt, `TargetStatus` updates `LastScrapeAt`, `LastStatus` (`"ok"` or `"error"`), `LastErrorCode` (`""` on `"ok"`, or the exact API wire error code via `scrape.ErrorCode(err)` on error), `LastDuration`, `LastSeriesIngested` (`0` on error), `ScrapesTotal++`, and `ErrorsTotal++` (on error).
- **Authorisation and CSRF/origin guards:** All scrape routes require the shared token (or loopback when auth is disabled), the same check as every other workbench route; unauthenticated requests in auth mode receive `401` (`unauthenticated`). The former Admin-only helper and its `403` for session and ingest scopes are removed by [#117](https://github.com/rknightion/cardiscope/issues/117). Exact handler guard order:
  1. Method check (`405` `method_not_allowed` JSON envelope via method-agnostic `ServeMux` patterns).
  2. Authentication (`401` before checking feature state so unauthenticated callers cannot probe `-scrape-enabled`).
  3. Same-origin browser guard: whenever `p.ViaCookie || !h.ws.AuthEnabled()`, call existing `checkPromSameOrigin(r)` (`403` `forbidden` on failure). (`workspace.CSRF` already enforces Bearer or `X-Cardiscope-CSRF: 1` on `POST`/`DELETE` and blocks `Authorization: Basic`.)
  4. Feature-enabled check: if `h.scraper == nil`, return `403` `scrape_disabled`.
  5. Drain check (`POST` routes only: `h.readiness.IsDraining()` -> `503` `draining`; `GET` and `DELETE` remain available during drain).
  6. Target UUIDv4 validation (`DELETE` only -> `400` `invalid_request`).
- **Workspace lifecycle hook and preserving targets on reset:**
  - `internal/workspace` defines a narrow `LifecycleHook` interface (`CancelInflight()`, `Close()`) without importing `internal/scrape`. The per-session `OpenSession`/`CloseSession` slots are removed: the scrape manager serves the one workspace from startup to shutdown.
  - **`Workspace.Reset()` preserves configured interval targets** (matching reset's contract of keeping rules and settings): `Reset()` calls non-blocking `hook.CancelInflight()` outside `recordMu` to abort any in-flight scrape attempt, then clears `Catalogue` and `History` under `recordMu.Lock()`.
  - **`Workspace.Close()` (shutdown only):** Calls `hook.Close()` **before** `recordMu.Lock(); Catalogue.Close()`, cancelling all in-flight scrapes and stopping all interval targets, awaiting their `WaitGroup`.
  - **`cmd/cardiscope/main.go` wiring and LIFO shutdown order:** Forward-declare `var scrapeMgr *scrape.Manager` for `selfobs.MetricsOptions` gauge callbacks; hoist shared `pipe` and `limiter` out of `buildRouter` into `runServer`; construct `scrapeMgr` (when `cfg.ScrapeEnabled`) before `workspace.New` and pass it as `Options.LifecycleHook`; register `defer scrapeMgr.Close()` **after** `defer ws.Close()` and `defer queryEngine.Close()` so LIFO runs `scrapeMgr.Close()` first immediately after `srv.Shutdown`, then `queryEngine.Close()`, `ws.Close()`, and `histMgr.Close()`. Emit `"scrape_enabled"` in the startup `"cardiscope listening"` log.

#### Scrape Error Taxonomy (extending [Section 7](#7-versioned-json-api-apiv1-internalapi))

| HTTP Status | `error.code` | Sentinel (`internal/scrape`) | Static Content-Free Message | Condition |
| :---: | :--- | :--- | :--- | :--- |
| `400` | `"invalid_request"` | `ErrInvalidURL` | `"scrape url is required"` | Empty `url`, malformed JSON, or malformed `{target_id}` UUIDv4. |
| `403` | `"scrape_disabled"` | `ErrDisabled` | `"active scraping is disabled"` | `-scrape-enabled=false` (`h.scraper == nil`), checked after authentication. |
| `403` | `"scrape_target_blocked"` | `ErrTargetBlocked` | `"scrape target blocked by policy"` | Coalesced URL grammar, allowlist, `> 16` DNS answers, or IP egress denial. |
| `404` | `"not_found"` | `ErrTargetNotFound` | `"scrape target not found"` | Unknown target ID. |
| `409` | `"conflict"` | `ErrDuplicateTarget` | `"scrape target already exists"` | Canonical URL already active. |
| `413` | `"scrape_body_too_large"` | `ErrBodyTooLarge` | `"scrape response exceeds size limit"` | Compressed wire `> 8 MiB`, decompressed `> 8 MiB`, or decoded batch `> 32 MiB`. |
| `415` | `"scrape_unsupported_media_type"` | `ErrUnsupportedMediaType` | `"target Content-Type must be text/plain or application/openmetrics-text"` | Target `Content-Type` is not Prometheus `0.0.4` or OpenMetrics `1.0.0`. |
| `422` | `"validation_failed"` | `ErrInvalidInterval` | `ValidationErrorResponse` (`field: "interval_seconds"`) | `interval_seconds` outside `5..3600`. |
| `422` | `"scrape_redirect_blocked"` | `ErrRedirectBlocked` | `"scrape target redirects are not allowed"` | Target returned `3xx`. |
| `422` | `"scrape_parse_failed"` | `ErrParseFailed` | `"target response is not valid Prometheus or OpenMetrics exposition"` | Exposition parser rejected payload (never echoes response bytes). |
| `429` | `"rate_limited"` | `ErrRateLimited` | `"too many concurrent scrapes"` | `onceSem`, `ScrapePoolA`, or `PoolB` exhausted (`Retry-After: 1`). |
| `429` | `"limit_exceeded"` | `ErrTargetLimitExceeded` | `"maximum scrape targets reached"` | Target cap (`64`) reached. |
| `499` / `503` | `"scrape_canceled"` | `ErrCanceled` | `"scrape cancelled"` | `499` (`statusClientClosedRequest`) on client disconnect; `503` on workspace reset or shutdown (`//nolint:misspell` on wire string `"scrape_canceled"`). |
| `502` | `"scrape_fetch_failed"` | `ErrFetchFailed` | `"failed to fetch scrape target"` | Coalesced DNS error, TCP connect error, TLS error, non-`200` status, bad `Content-Encoding`, or read error. |
| `503` | `"draining"` | `ErrDraining` | `"server is shutting down"` | Readiness gate draining on `POST`. |
| `504` | `"scrape_timeout"` | `ErrTimeout` | `"scrape target timed out"` | Dial, TLS, header, or `10s` total scrape deadline exceeded. |

#### Scrape Endpoints and Go/JSON Schemas

| Method and Path | Credential (Auth Mode) | Status and Contract |
| :--- | :--- | :--- |
| `POST /api/v1/scrape` | Token (or loopback) | Body `ScrapeOnceRequest` (`<= 16 KiB`, `application/json`, CSRF). Synchronous SSRF-checked scrape + pipeline ingest. Returns `200` `ScrapeOnceResponse` or error code above; `409` `conflict` while the workspace is importing or holds an imported snapshot ([Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot)). |
| `GET /api/v1/scrape/targets` | Token (or loopback) | Lists active interval targets sorted by `created_at` asc (tie-break `id`). Returns `200` `ScrapeTargetsResponse`. |
| `POST /api/v1/scrape/targets` | Token (or loopback) | Body `CreateScrapeTargetRequest` (`<= 16 KiB`, `application/json`, CSRF). Validates URL, allowlist, interval (`5..3600s`, default `15`), and the `64`-target cap; starts background goroutine with immediate first scrape. Returns `201` `ScrapeTargetResponse`; `409` `conflict` while the workspace is importing or holds an imported snapshot (the target is added through `Workspace.WhileLive`). |
| `DELETE /api/v1/scrape/targets/{target_id}` | Token (or loopback) | Cancels any in-flight scrape for `{target_id}`, awaits goroutine exit, and removes the target. Returns `204 No Content`. |

```go
// Additive field on AuthMeResponse populated in BOTH routeAuthMe and routeAuthLogin
// (true iff server has -scrape-enabled AND the caller is authenticated or on loopback with auth disabled):
type AuthMeResponse struct {
    AuthEnabled   bool `json:"auth_enabled"`
    ScrapeEnabled bool `json:"scrape_enabled"`
}

type ScrapeOnceRequest struct {
    URL string `json:"url"`
}

type ScrapeOnceResponse struct {
    SeriesIngested                   int    `json:"series_ingested"`
    MetricsUpdated                   int    `json:"metrics_updated"`
    HistorySamplesDroppedOutOfWindow uint64 `json:"history_samples_dropped_out_of_window"`
    DurationMs                       int64  `json:"duration_ms"`
}

type CreateScrapeTargetRequest struct {
    URL             string `json:"url"`
    IntervalSeconds *int   `json:"interval_seconds,omitempty"` // default 15; valid range 5..3600
}

type ScrapeTargetView struct {
    ID                 string     `json:"id"`  // RFC 9562 UUIDv4
    URL                string     `json:"url"` // CanonicalURL
    IntervalSeconds    int        `json:"interval_seconds"`
    CreatedAt          time.Time  `json:"created_at"`
    LastScrapeAt       *time.Time `json:"last_scrape_at"`
    LastStatus         string     `json:"last_status"` // "pending" | "ok" | "error"
    LastErrorCode      string     `json:"last_error_code,omitempty"`
    LastDurationMs     *int64     `json:"last_duration_ms"`
    LastSeriesIngested int        `json:"last_series_ingested"`
    ScrapesTotal       uint64     `json:"scrapes_total"`
    ErrorsTotal        uint64     `json:"errors_total"`
}

type ScrapeTargetResponse struct {
    Target ScrapeTargetView `json:"target"`
}

type ScrapeTargetsResponse struct {
    Targets []ScrapeTargetView `json:"targets"`
}
```

#### Embedded Web UI Panel (`internal/web`)

- **Hidden unless enabled and authorised:** `index.html.tmpl` adds a **Scrape URL** button (`id="btn-open-scrape-modal"`, `hidden` by default) beside **Paste metrics** in the Overview header and a modal dialog (`id="scrape-modal-backdrop"`). `app.js` unhides the button only when `auth.scrape_enabled === true` (from both `/api/v1/auth/me` and `/api/v1/auth/login`).
- **Modal behaviour and workbench lifecycle wiring (`internal/web/assets/app.js`):**
  - One-shot scrape form (`URL` + **Scrape once** -> `POST /api/v1/scrape` with `X-Cardiscope-CSRF: 1`, inline status badge via `textContent`).
  - Interval targets form (`URL`, `Interval (s)` `5..3600` default `15`, **Add target** -> `POST /api/v1/scrape/targets`) above an active targets table (`URL`, `Interval`, semantic status badge `■ OK`/`◆ PENDING`/`● FAIL` + coarse `last_error_code`, `Series`, **Stop** button -> `DELETE /api/v1/scrape/targets/{target_id}`).
  - Wire `#scrape-modal-backdrop` into `closeAllModals()`, the global `Tab` focus-trap backdrop array, and refresh `GET /api/v1/scrape/targets` on the existing 5-second poll tick while `#scrape-modal-backdrop` is open. All dynamic strings render via `textContent` under the existing strict CSP.

#### Self-Observability (`internal/selfobs`)

Add `ScrapeObserver` (`ObserveScrape(mode, outcome string, dur time.Duration)`) and `NopScrapeObserver` in `internal/selfobs/probes.go`, plus `ScrapeTargetsActive func() int` and `ScrapeInflight func() int` callbacks on `MetricsOptions`. `GET /metrics` emits four low-cardinality metric families (never recording target URLs, hostnames, or IPs as labels):

- `cardiscope_scrape_requests_total{mode,outcome}` (`mode` in `{"once","interval"}`; `outcome` in `{"ok","blocked","redirect_blocked","timeout","body_too_large","unsupported_media_type","parse_failed","fetch_failed","rate_limited","canceled"}`, fallback `"unknown"`, with `//nolint:misspell` on `"canceled"`)
- `cardiscope_scrape_duration_seconds` (histogram, buckets `[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]`)
- `cardiscope_scrape_targets_active` (gauge)
- `cardiscope_scrape_inflight` (gauge)

#### Alternatives Considered

1. **SSRF egress guard (stdlib `DialContext` + `net.Dialer.Control` vs third-party SSRF library or external egress proxy):** An external egress proxy breaks the single-binary zero-infrastructure goal (G1); third-party Go SSRF libraries add supply-chain dependencies without handling `cardiscope`'s loopback/RFC 1918 split and `ingest.Limiter` integration. Stdlib `net/netip` + `DialContext` + `Control` adds zero dependencies and enforces the exact policy in-process.
2. **Scraping modes (built-in interval + one-shot vs one-shot only / Alloy sidecar):** One-shot alone cannot populate `estimated_dpm` or rolling history charts without deploying Grafana Alloy, which defeats fast pull-mode onboarding. Bounding interval targets to `<= 64` single-goroutine loops with exponential backoff delivers live DPM and history at `< 0.5 MiB` stack overhead.
3. **Redirects (disabled vs re-validated per hop):** Re-validating redirects per hop still adds header/host-forwarding edge cases, redirect-loop complexity, and protocol-downgrade risk for a capability Prometheus `/metrics` endpoints rarely use. Disabling redirects unconditionally eliminates the entire bypass class.
4. **IDNA handling (ASCII punycode `xn--` vs `golang.org/x/net/idna`):** Requiring canonical ASCII punycode avoids adding `golang.org/x/net` to `go.mod` and removes Unicode homograph and UTS#46 normalisation differentials.
5. **Target authentication (out of scope vs stored per-target credentials):** Storing target Bearer/Basic secrets adds credential-handling, secret-redaction, and credential-forwarding SSRF risk out of proportion for an ephemeral preview tool; Alloy remote-write covers authenticated targets.

#### Risks & Limits

- **DNS-based allowlist with `-scrape-allow-private=true`:** When `-scrape-allow-private=true` is enabled for staging RFC 1918 networks, a compromised allowlisted hostname can still resolve to other RFC 1918 hosts inside that staging VPC (though loopback `127.0.0.0/8`/`::1` and all Tier 1 cloud-metadata/link-local ranges remain blocked). Operators should narrow `-scrape-allow-hosts` to dedicated exporter subdomains or subnets with port pinning.
- **No remote target auth or `PrometheusProto` pull:** Targets requiring authentication or protobuf exposition still use Grafana Alloy `prometheus.remote_write` into `POST /api/v1/write`.
- **Interval targets are ephemeral:** Targets live only in memory and are deleted on process restart (preserved across workspace reset).
- **Target cap and backoff:** Up to `64` targets; failing targets back off up to `max(interval, 5m)` (never shorter than `interval`) until a scrape succeeds.

### 14. Per-Metric Overflow Sampling (#19) (`internal/catalogue`)

#### Problem and Goals

One workspace holds up to `-max-series` series (default `1,000,000`). Today one flooding metric can fill that cap alone. Every later unseen series of every other metric then routes to the workspace HLL ring ([Section 3](#3-cardinality-engine-and-active-series-estimation-internalcatalogue) items 5-6), so smaller metrics are registered by name but never catalogued, and the UI can say only that the cap was hit and by roughly how many series in total. It cannot say which metrics overflowed or by how much.

Goals, from the owner's rulings on [#19](https://github.com/rknightion/cardiscope/issues/19) (2026-12-07), restated for the single workspace of [#117](https://github.com/rknightion/cardiscope/issues/117):

- A per-metric series cap, set by a flag with a `CARDISCOPE_*` variable, so one metric cannot starve the rest of the workspace.
- A per-metric estimate of series not captured, for every overflow reason, bounded in memory and decaying over `-active-window`.
- Loud overflow in the UI: which metrics overflowed, roughly by how much, and the flag and variable to raise, or a plain statement that the limit cannot be raised.

Non-goals: no change to `ModeEnforce` forwarding (it runs before `Catalogue.Record` and ignores catalogue admission); no change to history admission beyond the existing `admitted` contract (a refused series is `admitted = false`, as for any overflow today); no flags for the fixed internal caps (label names, strings, metrics); no eviction of captured series to make room; no scaling of rule predictions by an assumed sample fraction; no runtime change of either cap (both are startup flags).

#### Per-Metric Series Cap

- **The cap:** `metric_cap = max(1, floor(max_series * pct / 100))`, where `pct` is `-max-series-per-metric-percent` (default `50`). It is fixed at startup: `500,000` at the defaults and `50,000` at `-max-series=100000`. `pct = 100` turns the check off. With one workspace there is no burst lending between tenants, so the cap needs none of the runtime "reachable quota" term the per-session design needed.
- **What is guaranteed:** no metric ever holds more than `metric_cap` captured series. With one flooding metric, every other metric keeps at least `max_series - metric_cap` series of room (`500,000` at the defaults). Two or more flooding metrics can still fill the workspace together; `series_limit` then applies as today, and the estimates below show each of them.
- **Admission order** for an unseen, non-stale series (the slow path in `recordSeries`):
  1. *Refusal pre-checks, no write lock.* If the series counter is at `-max-series` (atomic load), overflow with `series_limit`, as today. Otherwise, if the metric is in the lock-free set of metrics at their cap (a `sync.Map` and an atomic count, kept in step with `activeSeriesCount` under `metaMu.Lock()`), then under the `metaMu.RLock()` that `handleOverflow` already takes, if its `activeSeriesCount >= metric_cap`, overflow with `metric_series_limit`. The pre-checks only refuse; they never admit. So a flood of refused series costs what the cap-reached overflow path costs today (the shard write lock, `metaMu.RLock()`, and the overflow table lock), and no refused series takes `metaMu.Lock()`.
  2. *Exact check under `metaMu.Lock()`* in `acquireStructuralForSeries`: re-check the metric cap, then acquire series and label-pair quota, then the metric, label-name and string quotas, rolling back in reverse. The series and label-pair acquires move into this function from `recordSeries`. `activeSeriesCount` is incremented here and decremented only under `metaMu.Lock()` (`cleanupRemovedSeries`, `rollbackStructuralForSeries`), so check and increment are one step and the cap is exact.
  3. Because the metric cap is checked before any quota is taken, a series refused by its metric cap never holds series or label-pair quota, even briefly. It cannot make a concurrent series of another metric see a transient `series_limit` and set the sticky `cap_reached`.
- **Cost:** two atomic compare-and-swaps move inside a `metaMu.Lock()` hold that the unseen-series path already takes; the two slices that hold took are now allocated before it. An admitted series takes no extra lock: its pre-check reads the atomic count of capped metrics and, only while some metric is at its cap, the lock-free set. A first build that took `metaMu.RLock()` for every unseen series measured about `30%` slower first-fill admission with `8` writers, queued behind the `metaMu.Lock()` each unseen series takes. The fast path for existing series (estimated `> 99%` of steady-state traffic) is unchanged. This cost is gated, not assumed: `TestOverflowFlood1M` measures first-fill admission throughput on the base and the head on the same machine, and PR 1 does not merge if the head is more than `10%` slower ([#19 Build Plan](#19-build-plan-per-metric-overflow-sampling)).
- **Stale pre-check reads:** a series removed after the pre-check read, or a count raised for a moment by a rollback, can refuse a series that had room. The sender presents that series again with its next sample, and admission within the cap is first-come in any case, so this delays capture by one scrape at most.
- **Reason `metric_series_limit`:** routes through `handleOverflow` like the other reasons (workspace HLL ring, per-metric sketch below, `overflow_samples` counted as for `series_limit`, `admitted = false`, `cardiscope_history_samples_dropped_total{reason="overflow"}`). It does **not** set the sticky `cap_reached` / `cap_reason`, which keep their meaning "a workspace limit refused a series at some point since the last reset" (they are historical: admission never reads them, so once `cleanupRemovedSeries` frees quota through expiry or `StaleNaN`, new series are admitted again while `cap_reached` stays true, and a `label_pair_limit` or `string_memory` refusal stops only series that need more of that resource). So the mixed unseen `[sample, StaleNaN]` admission rule, which reads `cap_reached`, is unchanged for metrics under their cap. A mixed unseen stale series of a metric at its cap is routed to `metric_series_limit` overflow, so history never holds a series of a capped metric that the catalogue refused.
- **Live workspace-limit state:** `noteCapReached`, which every workspace-limit refusal already calls under `stateMu`, also records `lastCapOverflowAt` and `lastCapOverflowReason`. `cap_overflowing` is `now - lastCapOverflowAt < 3 * (activeWindow / 4)`, the same recent-window test as a metric's `overflowing` flag. It says whether a workspace limit is refusing series now; `cap_reached` only says one did since the last reset. Reset clears both.
- **Precedence:** when the workspace is already full as a series arrives, the pre-check reports `series_limit`, because with the workspace full, raising `-max-series-per-metric-percent` alone would admit nothing. When the workspace fills between the pre-check and the locked check, the locked check, which tests the metric cap first so that no quota is taken for a refused series, reports `metric_series_limit`. Both are correct refusals; only the reason differs, and only in that race. The deterministic precedence test covers the first case only.
- **Capture order:** first-come within the cap (see Alternatives). The captured series of a capped metric are a prefix of its series, often from the first targets to report, not a uniform sample. The UI says that its label statistics, predictions, exports and history cover captured series only.

#### Per-Metric Overflow Estimates

- **Sketch:** each tracked metric gets an `hllRing` exactly as the workspace uses now (dense `p = 12`, four buckets of `activeWindow / 4`, `16 KiB` of registers, relative standard error `1.04 / sqrt(4096) = 1.6%`), fed the existing 64-bit series hash, so there is no new hashing and no precision parameter to add.
- **Slot table:** the `Catalogue` owns an `overflowTable` holding the workspace ring and at most `overflow_sketch_slots = 64` slots, each `{metricID, ring, assignedAt, partialUntil}`, under one `overflowTable.mu`. That mutex takes the place `hllRing.mu` has in the lock hierarchy today (`metaMu -> overflowTable.mu`; the rings keep no lock of their own), so an overflow event still waits on one contended lock. A slot's ring is allocated on first use and kept; reset zeroes rings and owners.
- **Per-metric fields:** `metricEntry` gains `overflowRecords atomic.Uint64` (hot path), `rank [4]uint32` (`Sweep` only), `slot int32` (guarded by `overflowTable.mu`, `-1` when untracked) and `lastOverflowReason uint8`.
- **Hot path (`handleOverflow`):** increment `overflowRecords`; then, under `overflowTable.mu`, add the hash to the workspace ring and, when the metric owns a slot whose `metricID` still matches, to that slot's ring. An untracked metric takes a free slot first-come, so a pasted exposition snapshot is estimated at once. Series of metrics that have no `metricEntry` (refused by `metric_limit` or `string_memory` before registration) feed only the workspace ring, as now.
- **Ranking and replacement** run in the 30-second `Sweep`, under the `metaMu.Lock()` it already holds to walk at most `max_metrics = 25,000` entries. Each metric's `overflowRecords` is swapped into its `rank` window, and its rank is the sum over the last four sweeps (`2m`, which covers scrape intervals up to `2m` without aliasing). Free slots go to the highest-ranked untracked metrics. When none are free, an untracked metric replaces the lowest-ranked tracked metric only if its rank is more than `1.25x` the victim's, with at most `8` swaps per sweep; ties break on the lower metric ID. A reassigned ring is cleared. A slot that `Sweep` assigns starts with an empty ring: until its first overflow after assignment its `estimated_series` is `null` (shown as "not estimated yet") and it is flagged `estimate_partial`.
- **Decay, the `overflowing` flag, and release:** the bucket holding a metric's last overflow survives more than `3` and at most `4` spans (`activeWindow`) after that overflow. So `overflowing` is defined as `now - lastOverflowAt < 3 * (activeWindow / 4)` (`15m` at the default `20m`). A tracked metric that is `overflowing` and whose slot has received at least one hash since assignment always has a positive estimate; a slot assigned by `Sweep` before its first hash reports `null`, as above. Every estimate reaches `0` no later than `activeWindow` after the last overflow. `Sweep` releases a slot only when its metric is no longer `overflowing` (or its `metricEntry` is deleted), never because the ring is empty. So a slot assigned to a metric scraped less often than every 30 seconds is not freed before its first hash arrives, and with more than `64` overflowing metrics slots change hands only through the `1.25x` replacement rule, not through release and reassignment on every sweep. A metric with no captured series stays listed while its last overflow is inside the active window (the existing eviction rule).
- **Partial estimates:** a slot given to a metric that had already overflowed untracked inside the active window sets `partialUntil = assignedAt + activeWindow`. Until then its estimate is a lower bound and is flagged `estimate_partial`.
- **Read cost:** the summary is computed on read: one `metaMu.RLock()` walk of at most `25,000` metrics (as `GET /metrics` already does) and at most `64` ring estimates. Each estimate holds `overflowTable.mu` for one `16 KiB` merge only, so the overflow hot path never waits behind the whole table.

#### Memory Bound at `1M` Series

| Item | Per Unit | Hard Bound |
| :--- | :--- | :--- |
| Overflow sketch slot (`hllRing`, about `16.1 KiB` by `unsafe.Sizeof`, plus a slot header under `64 B`) | `<= 20 KiB` allocated, including size-class rounding | `64` slots, `<= 1.25 MiB` |
| `metricEntry` growth (`29 B` of new fields) | `<= 64 B`, including size-class rounding | `25,000` metrics, `<= 1.53 MiB` |
| **Total added** | | **`<= 2.8 MiB`**, independent of `-max-series` |

Against the [Unified Process-Wide Memory Budget](#unified-process-wide-memory-budget) this is under `1%` of the measured `1M` post-GC heap (`340-346 MiB`, `TestBudget1M`) and leaves the `1,280 MiB` post-GC and `1,536 MiB` peak gates, `GOMEMLIMIT=1600MiB` and the `2 GiB` container unchanged. A refused series holds no series, label-pair or string budget, so the per-metric cap lowers `Catalogue` memory in a flood rather than raising it. A larger sketch (one per metric) is rejected below on memory.

#### Configuration

| CLI Flag | Environment Variable | Go Type | Default | Constraint |
| :--- | :--- | :--- | :--- | :--- |
| `-max-series-per-metric-percent` | `CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT` | `int` | `50` | `1..100`; `100` turns the per-metric cap off. |

The default of `50`, and WARN for per-metric overflow with FAIL for the workspace cap, are owner rulings (2026-12-07). A percentage rather than a series count, so it follows `-max-series` without cross-flag validation and never fails startup when an operator lowers `-max-series`. The API also reports the effective cap in series, so the UI can show both. The new name was never shipped in any form, so there is nothing to migrate. Fixed constants in `internal/config` (they bound memory and churn, not admission, so no operator needs to raise them to see data): `overflow_sketch_slots = 64`, `overflow_rank_sweeps = 4`, `overflow_replace_ratio = 1.25`, `overflow_max_swaps_per_sweep = 8`, and `overflow_top_metrics = 5`.

#### API (extending [Section 7](#7-versioned-json-api-apiv1-internalapi))

- `IngestSummary` gains `overflow` (`OverflowSummary`). Existing fields keep their meaning; `overflow_estimated_series` still counts every series not captured, now including `metric_series_limit` overflow.

```go
type OverflowSummary struct {
    MetricsOverflowing int                      `json:"metrics_overflowing"`   // metrics with overflowing == true
    MetricsEstimated   int                      `json:"metrics_estimated"`     // of those, metrics holding a sketch slot
    CapOverflowing     bool                     `json:"cap_overflowing"`       // a workspace limit refused a series within 3 * (activeWindow / 4)
    CapOverflowReason  string                   `json:"cap_overflow_reason"`   // reason of the latest workspace-limit refusal; "" when none since reset
    MaxSeriesPerMetric int64                    `json:"max_series_per_metric"` // effective cap; equals -max-series when the percentage is 100
    Top                []OverflowMetric         `json:"top"`                   // at most 5; always a non-nil array
    Limits             map[string]OverflowLimit `json:"limits"`                // one entry for every overflow reason
}

type OverflowMetric struct {
    MetricID        uint64 `json:"metric_id"`
    Name            string `json:"name"`
    CapturedSeries  int64  `json:"captured_series"`
    EstimatedSeries *int64 `json:"estimated_series"` // series not captured; null when the metric holds no slot
    EstimatePartial bool   `json:"estimate_partial"`
    Reason          string `json:"reason"` // last overflow reason for this metric
}

type OverflowLimit struct {
    Flag     string `json:"flag"`     // "" for fixed internal limits
    Env      string `json:"env"`
    Value    int64  `json:"value"`    // current setting (percent or series); 0 for fixed limits
    Max      int64  `json:"max"`      // the flag's upper bound
    Raisable bool   `json:"raisable"` // Flag != "" and Value < Max
}
```

- `top` orders tracked metrics by `estimated_series` descending, then untracked metrics by rank (with `estimated_series: null`).
- `limits` comes from one fixed server-side table, filled from the `-max-series`, `-max-series-per-metric-percent`, and `-snapshot-max-bytes` values the process started with (`api.Options.MaxSeries`, where `0` means the default series cap, `workspace.Workspace.MaxSeriesPerMetricPercent()`, where `100` turns the per-metric cap off, and `api.Options.SnapshotMaxBytes` / `workspace.Workspace.SnapshotMaxBytes()`, where `0` means the default `2 GiB` snapshot cap): `metric_series_limit` maps to `-max-series-per-metric-percent` (max `100`); `series_limit` and `label_pair_limit` map to `-max-series` / `CARDISCOPE_MAX_SERIES` (max `1,000,000`; the label-pair cap is `16 * max_series`); `snapshot_max_bytes` maps to `-snapshot-max-bytes` / `CARDISCOPE_SNAPSHOT_MAX_BYTES` (max `16 GiB`); `label_name_limit`, `string_memory` and `metric_limit` are fixed and map to `""` with `raisable: false`. At the defaults `-max-series` is already at its maximum, so `series_limit` reports `raisable: false`, while `snapshot_max_bytes` reports `raisable: true` up to `16 GiB`.
- `MetricRow` gains `overflowing` (`bool`), `overflow_estimated_series` (`*int64`, `null` when untracked), `overflow_estimate_partial` (`bool`) and `overflow_reason` (`string`, `""` when not overflowing). `overflow_samples` is unchanged.
- `GET /api/v1/metrics` gains `overflow=all` or `overflow=only` (default `all`) and `sort=overflow_desc` (estimate descending with `null` last, then `overflow_samples` descending, then name). Any other value returns `400` `invalid_request`.
- The Markdown summary (`internal/emit/summary.go`) lists up to five overflowing metrics with their reason and estimate in an **Overflowing Metrics** table (with a count of any not listed). The overview's `Overflow estimated series` line keeps the workspace total and names the workspace limit only when `cap_reached` is true.

#### Embedded Web UI (extending [Section 8](#8-embedded-web-ui-internalweb))

- **Overflow banner, top of every view.** Current-failure wording is used only for a live admission state; the sticky flag gets historical wording. In order of precedence:
  - `● FAIL` when `cap_overflowing`: a workspace limit is refusing new series now. For `series_limit` it reads "Series cap reached: new series of every metric are being refused"; for the other workspace limits it names the limit and says that only new series needing more of it are refused. It clears by itself `3 * (activeWindow / 4)` (`15m` at the default) after the last refusal.
  - Otherwise `◆ WARN N metrics over the per-metric cap` when `metrics_overflowing > 0`, clearing the same way.
  - Otherwise `◆ WARN` when only `cap_reached` is true: "A workspace limit (`<cap_reason>`) was reached earlier; data captured around then may be incomplete. No series has been refused for 15 minutes." It says no reset is needed for capture to continue, and that **Reset workspace** clears this notice together with all captured data; it does not present reset as the fix.
  - It lists the `top` metrics, for example `example_request_duration_seconds_bucket: about 48,120 series not captured (500,000 captured)`, with "at least" for partial estimates and "count not estimated" for untracked metrics. It says that predictions, exports and history cover captured series only.
  - It names the fix from `limits`: "Restart with `-max-series-per-metric-percent` (`CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT`) above 50; a restart clears captured data and rules, so export rules first." When `raisable` is false it says the limit is already at its maximum (or fixed) and suggests splitting the stream across two instances or dropping series in Alloy before they reach `cardiscope`.
  - A **Show overflowing metrics** button opens Overview with `overflow=only&sort=overflow_desc`.
- **Sidebar footer:** a one-line status under the live status (`● FAIL Series cap`, `◆ WARN Overflow: 3 metrics`, or `◆ WARN Limit reached earlier`), visible from every view, linking to the same filter, and following the banner's states.
- **Overview table:** the `OVF:<samples>` mini-badge becomes `◆ OVERFLOW ~48k` (`◆ OVERFLOW` with "not estimated" when untracked); the toolbar gains an **Overflowing only (N)** toggle and the `overflow_desc` sort.
- **Metric Detail:** the `Active series` card adds `◆ WARN about 48,120 more not captured` and the flag to raise.
- Metric names render through `textContent` only. Desktop only; status colour is always paired with shape and word, as elsewhere in the design system.

#### Self-Observability and Privacy

- `cardiscope_catalogue_overflow_records_total{reason}` (counter; `reason` in `{"series_limit","metric_series_limit","label_pair_limit","label_name_limit","string_memory","metric_limit"}`), kept on the `Catalogue` outside the state that reset clears, so it stays monotonic across reset.
- `cardiscope_catalogue_overflow_metrics` (gauge: metrics overflowing within the active window, refreshed on `Sweep`).
- `cardiscope_catalogue_overflow_sketches` (gauge: slots in use, at most `64`).
- No metric names or label values in any family, and no new log lines. Metric names appear only in the authorised workbench API and UI, as for every other catalogue field.

#### Alternatives Considered

1. **One full sketch per metric:** a `16 KiB` ring for each of `25,000` metrics is about `400 MiB` (`100 MiB` even at `p = 10`), more than the measured `1M` post-GC heap. Rejected; the slot table covers the offenders that matter in a bounded `1.25 MiB`.
2. **Uniform per-metric sampling (bottom-k hash or reservoir replacement):** a true uniform sample would make a capped metric's label statistics representative, but replacing captured series moves `seriesSetGeneration`, forcing `Predict` and `LabelList` recomputes at `1M`, and breaks the `admitted` contract for series already in history (guarded `internal/history`). Rejected for first-come capture plus an estimate, which meets the goals.
3. **Absolute per-metric flag:** needs validation against `-max-series` and is silently wrong after `-max-series` is lowered. Rejected for a percentage.
4. **Soft cap with reserved headroom** (a metric may pass its share while the workspace is below, say, `90%` full): captures more of a lone large metric, but needs two settings and makes "which flag do I raise" a two-part answer in the UI. Rejected for one share; operators who need a lone metric captured whole set `100`.
5. **The per-session design's cap from reachable quota:** with lending removed by [#117](https://github.com/rknightion/cardiscope/issues/117), the reachable quota is `-max-series`, so the cap is a constant.
6. **Lower sketch precision (`p = 10`, `4 KiB` per ring):** saves about `0.8 MiB` at `64` slots but needs a precision parameter on `hllRing` and doubles the error to `3.25%`. Rejected for reusing the workspace ring as is.
7. **Rank by sketch estimate alone:** untracked metrics have no estimate to compare; overflow records are comparable across tracked and untracked metrics and cost one atomic add.

#### Risks and Limits

- A capped metric's distinct label counts and top-K values reflect its first-captured series (often the first targets to report); the UI says so.
- Ranking by records favours high sample-rate metrics over equally wide low-rate ones; the `1.25x` margin and at most `8` swaps per sweep limit churn.
- More than `64` overflowing metrics leaves the rest counted in `metrics_overflowing` but not estimated.
- The default `50` captures fewer series than before for one metric above half of `-max-series` (above `500,000` at the defaults, where it used to capture up to `1,000,000`). The banner names the flag. The release note is generated by release-please from PR 3's squash commit, whose subject is the pull request title, so that title names the change (for example `feat(config): cap series per metric at half of -max-series by default`).
- Both caps are startup flags, and a restart clears captured data and the in-memory rule set; the banner says to export rules first.
- At the defaults `-max-series` is at its maximum, so a full workspace cannot be fixed by a flag; the UI says so and points to splitting the stream or dropping series upstream.
- An estimate counts series refused within the window, including series captured later once room freed up, so it can overstate for up to `-active-window` after a flood ends.

The build steps and their test gates are in [#19 Build Plan](#19-build-plan-per-metric-overflow-sampling).

### 15. Offline Catalogue Snapshots (#18) (`internal/snapshot`)

**Status:** built ([#18](https://github.com/rknightion/cardiscope/issues/18), pull requests `#18-A` to `#18-E` in the [#18 Build Plan](#18-build-plan-offline-catalogue-snapshots)).

#### Problem Statement

A catalogue lives only in the process that received the stream, and only until the next reset or restart. Authoring or reviewing keep and drop rules against real cardinality today means reaching that instance while the exporter is still sending. Exposition paste ([Section 2](#2-ingest-and-protocol-negotiation-internalingest)) needs the raw exporter and loses DPM, and the Markdown change summary ([Section 4](#4-rule-ir-relabel-engine-predictor-and-emitters-internalrules-internalemit)) is content-free by design, so neither can drive `Predict`. A snapshot exports the workspace's captured series set as a file the operator keeps. Any `cardiscope` can import it into its workspace, read-only, and rule preview, collision warnings, cost-shape projections, and every emitter then give the results the source gave, with the per-metric exceptions named below.

**CUJ 5 - Offline rule review:** A platform engineer captures 20 minutes of a new exporter on a shared staging host, downloads a snapshot, and attaches it to the onboarding ticket. Days later a reviewer imports it into a loopback `cardiscope`, iterates on rules, and copies the Alloy and Adaptive Metrics output, without access to the staging host or the exporter.

#### Decisions

The owner ruled on 2026-12-07 to build this, design first, covering the file format, the export and import API, the UI entry point, and keeping the raw label values in the file out of logs and self-telemetry ([#18](https://github.com/rknightion/cardiscope/issues/18)). This section redoes the earlier multi-session design (branch `run-20261207-1/d18`) for one workspace ([Single Workspace (#117)](#single-workspace-117)), keeping its format, validation, and privacy rules. The owner confirmed on 2026-12-07 that import replaces the workspace, that Remote-Write gets `409` while a snapshot is loaded, and that import is refused while interval scrape targets exist. The decisions this redo makes, with their reasons:

1. **Import replaces the workspace's data and leaves the workspace read-only until the next reset.** There is no second session to open the file in. Of the two options #117 left open, a separate read-only process needs a restart, a startup flag, and a file path the server reads, while the owner asked for an import API and a UI entry point. Reset already means "discard captured data, keep my work", so import is a reset followed by a load.
2. **Reset first, then load; never build a second catalogue beside the live one and swap.** One `GlobalBudget` backs one open `Catalogue` (`catalogue.New` panics on a second), and a second catalogue at `1M` series would add an estimated `~255-560 MiB` (the `1,000,000` catalogue row in [Unified Process-Wide Memory Budget](#unified-process-wide-memory-budget)) on top of the measured `643-682 MiB` peak. Loading into the purged catalogue keeps the process at the size of a live workspace holding the same series. The cost is that a file rejected after the reset leaves the workspace empty and live. A preflight reads the gzip header and the `header` record before anything is reset, so the common mistakes (not a snapshot, a newer format version, more series than `-max-series`) leave the workspace untouched.
3. **Exact, not weighted.** The file holds every captured series' full label set, because no aggregate or sample keeps `Predict` exact (Alternatives Considered, below), and the `1M` file is an estimated `10-20 MiB` compressed.
4. **The operator holds the file; `cardiscope` never stores it.** Export streams from memory to the HTTP response and import streams from the request body into memory. There is no server-side path, flag, or scratch file. Imported data lives in memory until the next reset, the next import, or process exit, and never survives a restart, as the ephemeral data rule requires.

#### What a Snapshot Holds, Where It Goes, and What It Never Holds

A snapshot holds, raw and unredacted by design:

1. **Every captured series as its complete sorted label set**, `__name__` included. Metric and label IDs are not exported: they are opaque per-process values and are renumbered on import.
2. **One record per metric in the metric table**, including metrics with no series left (`active_series: 0`), with the `catalogue.MetricSnapshot` fields the series do not give: type, help, unit, native histogram flag, estimated DPM at capture (`null` for a workspace fed by one exposition scrape), and the out-of-order, duplicate-timestamp, and overflow sample counters.
3. **Workspace ingest state:** active window, `cap_reached`, `cap_reason`, the HLL `overflow_estimated_series` estimate (a number, not the `16 KiB` register ring), the workspace out-of-order and duplicate-timestamp totals, and `included_dpm`.

Of the per-metric overflow state from [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue) (#19), version 1 carries what the source counted: each metric's `overflow_samples` and the workspace `overflow_estimated_series`, as captured. It does not carry the per-metric overflowing flag, sketch estimate, partial flag, or overflow reason, nor `Summary`'s overflow block: they are time-windowed live state, a frozen catalogue reports none of them (below), and the import could not show them truthfully. A later release may add them as informational fields under the additive rule in Versioning and Compatibility.
4. **The rule set** at export time (the `cardiscope-rules.v1.json` `RuleSet`, comments and regexes included), so a reviewer can start from the proposal under review.
5. **Provenance:** the writing `cardiscope` version, `exported_at`, and `captured_at` (when the series were read from a live workspace; re-exporting an imported snapshot keeps it).

It goes to whoever calls the export, as a browser download or a `curl -o` file, and from then on `cardiscope` has no control over it. The export dialog says so.

It never holds the auth token or its digest, login cookies, the listen address or any host name of the `cardiscope` instance, `-forward-url` or forwarding credentials, scrape target URLs, other configuration (flags, environment, scratch paths), sample values or timestamps, native histogram buckets, exemplars, or sample history. Host names and addresses that a sender put into label values (an `instance` label, say) are captured data and travel in the file like any other label value.

#### Why Predict Stays Exact, and Where It Does Not

`Predict` and the Adaptive Metrics emitter read a catalogue only through `rules.CatalogueReader` (`Generation`, `IngestDPM`, `VisitSeries`, `VisitMetrics`) and `rules.ShardedCatalogueReader` (`NumShards`, `VisitShards`, which the parallel pass uses), plus per-metric type metadata; the other emitters read only the rules and those results. The frozen catalogue implements both interfaces unchanged. The output depends on the multiset of full label sets, every metric in the metric table with its DPM and type (including metrics that have no series left, below), the rules, and `included_dpm`. The file carries all of them.

**Metrics with no series.** A metric whose last series went stale or was evicted stays in the catalogue until its 5-minute DPM ring empties (`deleteMetricIfDrainedLocked` in `internal/catalogue/catalogue.go`), and so does a metric that registered only overflow samples. Such a metric still counts in `IngestDPM`, `VisitMetrics`, the baseline billable equivalent, and the projections. The exporter therefore writes a `metric` record for every metric in the metric table, with `active_series: 0` when it has no series, and the import creates those metrics during the load, before its capacity check (step 4 below), charged against `max_metrics` and the string cap like any other.

**Exact on every rule set:** `before_series`, `dropped_series`, `collapsed_series`, `after_series` (the total), `reduction_percent`, `dropped_by_rule`, `cleared_name_warnings` and `cleared_name_by_rule`, collision warnings (aggregated per post-rule metric and sorted by `buildCollisionWarnings`), the per-metric `active_series`, `dropped_series`, `surviving_pre_collapse`, and DPM, the Alloy and Adaptive Metrics DPM and billable-equivalent projections (the Alloy projection uses `surviving_pre_collapse`, not per-metric `after_series`), and the emitted Alloy, Adaptive Metrics, OpenTelemetry Collector, and Terraform text.

**Order-dependent on some rule sets.** The fold in `internal/rules/predict.go` credits a surviving post-rule identity to the source metric of the first series it reaches and counts every later series with the same identity as collapsed, attributed to the later series' last mutating rule. Visit order follows the per-process `maphash` seed and shard map order, so two catalogues holding the same series, live or imported, can differ in:

- per-metric `after_series`, and with it per-metric `rule_outcome`, the metrics list `outcome` filter, and the Markdown summary's per-metric table, whenever series of two different source metrics reach the same post-rule identity (a `replace` that writes `__name__`, or a rule that removes it); a reviewer ran this on a scratch copy and saw one metric's `after_series` come out as 28 of 64 in one order and 36 of 64 in another;
- `collapsed_by_rule` and the `collapsed` action in `affecting_rules`, whenever series mutated by two different rules collapse together.

Totals are unchanged in both cases. This is a property of `Predict` today, not of snapshots, and is filed as a follow-up. Until it is fixed the equivalence test (build step 2) compares these fields exactly only on rule sets where neither condition can occur, and by their totals otherwise; the UI's snapshot banner does not claim per-metric exactness for rule sets that rename metrics.

**Floating-point order.** Floating-point sums depend on the order of their terms. `VisitMetrics` visits by metric ID, but `IngestDPM` sums per-metric DPM in Go map order today, so the live total can differ in its last bits between two calls on the same catalogue. Build step 1 makes `IngestDPM` sum in metric ID order, and the frozen catalogue keeps the source's metric order (below), so source and import add the same values in the same order and match bit for bit.

Two further differences hold on every rule set, and the UI states both:

- **Overflow series are absent on both sides.** Series the source routed to HLL overflow were never captured, so neither the source's `Predict` nor the import's covers them. The file carries `cap_reached`, `cap_reason`, and the overflow estimate, so the imported workspace shows the same "predictions cover captured series only" warning.
- **DPM is frozen at capture.** The imported workspace reports per-metric DPM as it stood when the series were read; it does not decay or update.

**A moving source.** Export reads the live catalogue shard by shard while ingest continues (`VisitSeries` copies one chunk of a shard at a time), so a series added or evicted during the pass may or may not appear. The file is still self-consistent: metric records follow the series, and each metric's `active_series` counts the series actually written. The exporter writes a metric record for every metric in the table read after the series pass, and for every metric it wrote series for; fields come from that table, falling back to the table read before the pass for a metric that drained during it, and to type `unknown` with zero DPM for a metric that appeared and drained within the pass.

#### File Format (`cardiscope-snapshot.v1.ndjson.gz`)

A snapshot is gzip-compressed (RFC 1952) newline-delimited JSON: one UTF-8 JSON object per line, each with a `type` field, in a fixed order. It needs only the standard library (`compress/gzip`, `encoding/json`, `bufio`) and can be inspected with `gunzip -c | head`.

```json
{"type":"header","format":"cardiscope.catalogue-snapshot","version":1,"cardiscope_version":"v1.1.0","exported_at":"2026-12-07T11:00:00Z","captured_at":"2026-12-07T11:00:00Z","series":2,"active_window_seconds":1200,"included_dpm":1.0,"dpm_known":true,"ingest":{"cap_reached":false,"cap_reason":"","overflow_estimated_series":0,"out_of_order_samples":0,"duplicate_timestamp_samples":0}}
{"type":"rules","rules":{"schema_version":1,"rules":[]}}
{"type":"series","labels":["__name__","http_requests_total","instance","192.0.2.10:9100","job","api","status","200"]}
{"type":"series","labels":["__name__","http_requests_total","instance","192.0.2.11:9100","job","api","status","200"]}
{"type":"metric","name":"http_requests_total","metric_type":"counter","help":"Total requests.","unit":"","active_series":2,"estimated_dpm":8.0,"has_native_histogram":false,"out_of_order_samples":0,"duplicate_timestamp_samples":0,"overflow_samples":0}
{"type":"end","series":2,"metrics":1}
```

- **Order:** exactly one `header`, then exactly one `rules`, then `series` records, then `metric` records sorted by source metric ID, then exactly one `end`, after which the gzip stream ends. Metric records follow the series so the exporter can count what it wrote, and their order lets the importer keep the source's metric order. Every metric that has series has exactly one record; a record may also have `active_series: 0` and no series (above).
- **`header.series`** is the captured series count when the export began. It is advisory: the import preflight compares it with `-max-series`, and `end.series` is the authoritative count.
- **`dpm_known`** is `false` for a workspace fed by one exposition scrape; every `estimated_dpm` is then `null`.
- **Label sets as flat arrays:** `labels` alternates name and value, sorted by name, `__name__` included. An array rather than a JSON object keeps the order explicit and makes a repeated label name detectable instead of silently last-wins.
- **Inline strings, no symbol table:** measured below, a symbol table saves 18% on the standard shape and 14% on the widest legal shape after gzip, costs 15% on a realistic shape, and adds reference validation to the import path. gzip already removes the repetition.
- **Encoding:** the exporter writes the `header`, `rules`, `metric`, and `end` records with `json.Encoder` and `SetEscapeHTML(false)`, and `series` lines with a small hand-written string encoder whose output is byte for byte what that encoder gives (a unit test compares them over every byte and random strings). The catalogue holds only valid UTF-8 (ingest validates it), so values round-trip byte for byte, and Go encodes a `float64` in the shortest form that parses back to the same value, so DPM round-trips exactly. The reader accepts any valid JSON encoding of the same values (reordered fields, other escapes, whitespace).
- **Integrity:** gzip's CRC-32 and length trailer catch corruption and truncation. `gzip.Reader` checks them only when it reaches the end of the data, and its output is tentative until `io.EOF`, so import reads to `io.EOF` before it commits. The `end` counts catch a stream cut at a record boundary before compression or edited by hand. There is no signature: the file is as trustworthy as the channel that carried it, and import validates every record as untrusted input either way.
- **Download name:** always `cardiscope-snapshot.v1.ndjson.gz`, like the other fixed download names in [Section 7](#7-versioned-json-api-apiv1-internalapi).

#### Versioning and Compatibility

- `format` is the fixed string `cardiscope.catalogue-snapshot` and `version` an integer major version. A reader rejects any other `format` and any `version` it does not support (`422`, field `header.version`), in the preflight.
- Within a version, fields are additive: a reader ignores unknown fields on known record types, so a later release can add an informational field without breaking older readers. A reader rejects an unknown record `type`. A new record type, a changed meaning, or a removed field needs `version: 2`.
- A writer always writes the newest version it knows. A reader keeps accepting every version `cardiscope` has shipped; dropping one is a breaking change under the published-names rule in `AGENTS.md`.
- The `rules` record follows the Rule IR's own `schema_version` and is validated with `rules.Validate`, exactly as `PUT /api/v1/rules` validates.

#### Size Limits and Resource Bounds

| Bound | Value | Enforced by |
| :--- | :--- | :--- |
| Compressed request body | `256 MiB` | `http.MaxBytesReader` on import (`413 payload_too_large`) |
| Decompressed stream | `2 GiB` default (`-snapshot-max-bytes`, `1 MiB` to `16 GiB`) | A counting reader over `gzip.Reader` on import (`413`). The exporter runs a sizing pass and refuses with `413` before writing a byte; if the live catalogue grows past the cap during the write it aborts, leaving a file without `end` or gzip trailer that import rejects |
| One line (record) | `4 MiB` | `bufio.Reader` with a hard line cap (`422`). The largest legal series line (`128` labels at the `1 KiB` name and `4 KiB` value limits, worst-case JSON escaping) is under `3.5 MiB`. A `series` line's label array is scanned in place: elements are counted before any is decoded, and each string's length is checked against the name and value limits before it is copied, so a line of a million tiny strings is rejected at element `257` and an over-long value is never allocated |
| Series, label pairs, label names, metrics, string bytes | The importing instance's caps: `-max-series`, `16 * max_series` label pairs, and the fixed caps in [Section 3](#3-cardinality-engine-and-active-series-estimation-internalcatalogue) | The normal `Catalogue` admission path (below) |
| Snapshot operations | `1` at a time process-wide, export or import | `limit.CountSemaphore(1)` (`429 limit_exceeded`, `Retry-After: 1`) |
| Import read deadline | `30s`, moved to `30s` from now after each `1 MiB` of body read, ceiling `10m`; the write deadline is moved to `30s` after the last record | `http.ResponseController` `SetReadDeadline` and `SetWriteDeadline` |
| Export write deadline | `30s`, moved to `30s` from now after each flushed `1 MiB` of compressed output, ceiling `10m` | `http.ResponseController.SetWriteDeadline` |

The server's `ReadTimeout` and `WriteTimeout` (`30s` each in `cmd/cardiscope/main.go`) both run from the end of the request headers, so a large transfer needs its handler to move them. A deadline that has already passed cannot be extended, so each move happens while the current deadline is still ahead, and a peer that stalls for `30s` is dropped. `http.NewResponseController` needs the original `ResponseWriter` or an `Unwrap` method on any wrapper and otherwise returns `ErrNotSupported`, so any middleware that wraps the writer gains `Unwrap`.

**Measured sizes (2026-12-07, Go 1.27.4, linux/arm64, synthetic data). The `100,000` and widest rows were measured with a scratch encoder; the standard and realistic `1,000,000` rows were measured with `internal/snapshot`'s writer by `TestSnapshot1M` (build step 2), their symbol table column staying an estimate; the widest `1M`-default row is an estimate, linear from the measured rows:**

| Shape | Series | Raw NDJSON | gzip | gzip with symbol table |
| :--- | ---: | ---: | ---: | ---: |
| Standard (`TestBudget100k` shape: 200 metrics, 10 labels) | 100,000 | 22.0 MiB | 1.03 MiB | 0.84 MiB |
| Realistic (hashed pod names, random instance addresses, 10 labels) | 100,000 | 26.1 MiB | 2.03 MiB | 2.33 MiB |
| Widest legal before #117 (`4,000,000 / 128` series of 128 labels) | 31,250 | 62.2 MiB | 13.6 MiB | 11.7 MiB |
| Standard | 1,000,000 | 221.4 MiB | 10.64 MiB | ~8.4 MiB *(est.)* |
| Realistic | 1,000,000 | 236.3 MiB | 23.22 MiB | ~23 MiB *(est.)* |
| Widest legal at the `1M` default (`16,000,000 / 128` series of 128 labels) *(est.)* | 125,000 | ~249 MiB | ~54 MiB | ~47 MiB |

Single-threaded encoding took 0.3-0.8 s for each measured shape, so an estimated `3-8 s` at `1M` plus a sizing pass of similar cost. The compressed cap is about `4.7x` the widest estimated file and `12x` the realistic one; the decompressed cap is about `8x` the largest estimated raw stream. A catalogue that still exceeds them needs long label values repeated across most series, and the sizing pass reports that before any byte is sent. Build step 2 measured the `1M` shapes: the largest measured file, `23.22 MiB` compressed and `236.3 MiB` decompressed, is under a quarter of each cap (`64 MiB` and `512 MiB`), so both caps stand. `TestSnapshot1M` (`just bench-load-1m`, `GOMAXPROCS=4` on 8 vCPU arm64, other work on the host at a load average of about 4-6) measured export at `1.9-2.8 s` including the sizing pass and load at `5.0-7.3 s` for the two `1M` shapes, against the `150 s` gate.

**Transient memory (estimated, measured by build step 2):** import holds one line (`<= 4 MiB`), at most one decoded string token from it (`<= 4 MiB`, rejected once it passes the name or value limit), at most `2 * MaxLabelsPerSeries` retained strings for the current series, one admission batch (`<= 1,000` series or `4 MiB` of label strings, whichever comes first), and the gzip and line buffers: about `13 MiB` at worst. Measured by `TestSnapshot1M` as the peak live heap above the loaded catalogue, sampled with `GOGC=10`: under `2 MiB` for both `1M` shapes, and a `4 MiB` line of one-byte strings or one `4 MiB` value is rejected after `8.1` and `12.2 MiB` of total allocation. The imported catalogue replaces the purged one, so the resident heap never exceeds that of a live workspace holding the same series. Export (measured: `23-27 MiB` of peak live heap above the source at `1M`) holds one shard's `VisitSeries` copy (up to a sixteenth of `16M` label pairs as `pipeline.LabelPair` string headers, about `40 MiB`), two metric tables (`<= 25,000` entries each), and the gzip writer. With one operation at a time, a snapshot adds about `45 MiB` to the measured `643-682 MiB` `1M` peak, an estimated `~727 MiB` peak against the `1,536 MiB` peak gate. The resident post-GC heap is unchanged, because the operation's buffers are freed when it ends.

#### Export and Import API (`internal/api`)

| Method and Path | Credential (Auth Mode) | Status and Contract |
| :--- | :--- | :--- |
| `GET /api/v1/workspace/snapshot` | Token (Bearer or cookie) | Streams `200`, `Content-Type: application/gzip`, `Content-Disposition: attachment; filename="cardiscope-snapshot.v1.ndjson.gz"`. `403` from the same-origin guard; `409 conflict` while the state is `importing` (checked before the semaphore); `429 limit_exceeded` while another snapshot operation holds the semaphore, which includes an import still in its preflight (steps 1-2 below), because the state is still `live` then; `413 payload_too_large` when the sizing pass exceeds the decompressed cap. Works on an imported snapshot too: re-export writes the frozen values and keeps `captured_at`. |
| `POST /api/v1/workspace/import` | Token (Bearer or cookie), CSRF header | Body is the gzip file with `Content-Type: application/gzip`. Query: `rules=keep\|replace` (required; `replace` installs the snapshot's rule set, `keep` keeps the workspace's) and optional `included_dpm` (default: the header's value). Returns `200 ImportResponse`. `400 invalid_request` for the query; `409 conflict` while interval scrape targets exist; `413` for either size cap; `415 unsupported_media_type`; `422 ValidationErrorResponse` for a malformed file or one over a cap; `429 limit_exceeded` while another snapshot operation runs. |

Both are new exact patterns under the existing `/api/v1/workspace` prefix, beside `/api/v1/workspace/reset`, so routing needs no precedence rules. The query string carries only a keyword and a number and is never logged in any case.

**Cross-site requests.** Import is a mutating `POST` under `workspace.CSRF`, and `application/gzip` is not a type an HTML form can send; the handler itself returns `415` unless `mime.ParseMediaType` yields `application/gzip`, as the exposition handler checks its own types. Export is a `GET` that returns every captured value and costs seconds of CPU at `1M`, so it applies `checkPromSameOrigin` (`internal/api/prom_api.go`) under the same conditions as `/prom/`: whenever the login cookie is the credential or auth is disabled. A cross-site page can then no longer start one, while the UI's same-origin link and non-browser clients still work.

```go
// Additive: both fields are omitted while the workspace is live.
type WorkspaceSummary struct {
    // ... existing fields ...
    Importing bool          `json:"importing,omitempty"`
    Snapshot  *SnapshotInfo `json:"snapshot,omitempty"` // present while read-only
}

type SnapshotInfo struct {
    CapturedAt    time.Time `json:"captured_at"`
    ExportedAt    time.Time `json:"exported_at"`
    ImportedAt    time.Time `json:"imported_at"`
    SourceVersion string    `json:"source_version"` // header.cardiscope_version: <= 64 bytes of printable ASCII, else invalid_header
    FormatVersion int       `json:"format_version"`
}

type ImportResponse struct {
    Workspace WorkspaceSummary `json:"workspace"`
    Series    int64            `json:"series"`
    Metrics   int              `json:"metrics"`
}
```

Validation failures use the existing `ValidationErrorResponse`: each `FieldError` names a record field path (`header.version`, `series.labels`, `metric.active_series`, `end.series`) and a message built only from a fixed reason code and the 1-based line number, never the offending name or value. Reason codes are `not_gzip`, `corrupt_or_truncated`, `too_large` (the decompressed cap; `413`), `unsupported_format`, `unsupported_version`, `unknown_record_type`, `record_out_of_order`, `missing_end`, `data_after_end` (a record, a second gzip member, or bytes after the gzip trailer), `line_too_long`, `invalid_utf8`, `invalid_record` (a line that is not a JSON object of its record type), `invalid_header`, `invalid_label`, `too_many_labels`, `missing_metric_name`, `duplicate_series`, `invalid_metric` (a metric record's name, type, help, unit, or DPM), `duplicate_metric`, `missing_metric_record` (a metric with series but no record, reported at the `end` line), `metadata_not_stored`, `count_mismatch`, `invalid_rules`, `exceeds_series_cap` (which names `-max-series`), and `exceeds_capacity` (which names the `cap_reason`, or `metric_series_limit` when the importing instance's per-metric cap from [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue) refuses a series). `error.message` says whether the workspace was reset ("snapshot rejected; workspace unchanged" from the preflight, "snapshot rejected; workspace reset and empty" after it).

#### Import Sequence and the Read-Only State (`internal/workspace`, `internal/snapshot`, `internal/catalogue`)

A new leaf package `internal/snapshot` owns the record types, `Write` (sizing pass, then the stream), `ReadHeader` (the preflight), and a streaming `Load` into a `*catalogue.Catalogue`. The imports run `internal/api -> internal/workspace -> internal/snapshot -> internal/{catalogue,rules,pipeline,config}`; `internal/catalogue` never imports it. (The package is unrelated to `internal/history/snapshot.go`, which reads history segments.)

The workspace gains an import state, stored as an atomic and written only under `recordMu.Lock()`:

| State | Entered by | Remote-Write, paste, scrape | Rules, emitters, reads | Left by |
| :--- | :--- | :--- | :--- | :--- |
| `live` | Start, reset, a failed import | Accepted | Yes | An import passing its preflight |
| `importing` | An import passing its preflight | `409 conflict` | Yes, over the partly loaded catalogue | Commit (to `snapshot`) or failure (to `live`) |
| `snapshot` | A committed import | `409 conflict` | Yes, over the frozen catalogue | Reset (to `live`) or another import |

`Workspace.Import(ctx, body, opts)` runs in this order:

1. **Checks in the handler:** credential, CSRF, content type, query, and the snapshot semaphore. It refuses with `409` while interval scrape targets exist, because they would scrape into a read-only workspace every interval; the message tells the operator to remove them first. This early check is for a fast answer; step 3 repeats it under the lock.
2. **Preflight:** wrap the body in the size caps, open the gzip stream, and read and validate the `header` record: `format` and `version`, `cardiscope_version` at most `64` bytes of printable ASCII, RFC 3339 times, and `header.series <= -max-series`. A failure here leaves the workspace untouched.
3. **Reset into `importing`:** cancel in-flight one-shot scrapes, then take `recordMu.Lock()` and check again that no interval scrape target exists; if one does, release the lock and refuse with `409`, the workspace untouched. Adding a target goes through `Workspace.WhileLive(fn)`, which holds `recordMu.RLock()` around its state check and `fn` (here `scrape.Manager.AddTarget`, which only starts the target's goroutine), so no target can appear after this check while the state is not `live`. `fn` must not take `recordMu` again, directly or by recording: Go's `sync.RWMutex` blocks a new reader while a writer waits, so a nested read lock deadlocks against step 3. The recheck counts targets through `LifecycleHook`, which gains `ActiveTargets() int` (implemented by `scrape.Manager.ActiveTargets`). Still under the lock, set the state to `importing` and purge the catalogue and the history store; set `enforce_forwarding` to `false` and `LastResetAt`, and invalidate the prediction and `LabelList` caches. This is `Workspace.Reset` plus the state change. From here until the state returns to `live`, the workspace's 30-second sweep skips `Catalogue.Sweep` (it still reaps login cookies): loaded series carry their batch's arrival time, so with a short `-active-window` a slow import would otherwise evict its own early series before the commit.
4. **Load:** `snapshot.Load` validates each `series` line locally and feeds it to `Catalogue.RecordWithAdmissions` directly (not through the recorder) in batches of one-sample, non-stale `pipeline.SeriesRecord` values with `ProtocolExposition`, which reuses normalisation, interning, string-byte accounting, and every cap. The local check requires an even element count of at most `2 * config.MaxLabelsPerSeries`; every name and value non-empty, valid UTF-8, and within `config.MaxLabelNameBytes` and `config.MaxLabelValueBytes`; names strictly ascending (which rejects unsorted input and repeated names); and `__name__` present. It is local because the ingest equivalent, `validateLabelPair` in `internal/ingest/prw2.go`, is unexported in a guarded path, and the catalogue's own normalisation checks no byte or UTF-8 limits and keeps the last of a repeated label; each carries a comment pointing at the other. Any `admitted[i] == false` fails the import, because a partial import would silently change every number the reviewer sees; a series the importing instance's per-metric cap (#19) refuses fails it with `exceeds_capacity` naming `metric_series_limit`, and one a workspace cap refuses names that cap, workspace caps first when a batch hits both. After each batch the captured-series count must have grown by the batch size, so the first duplicate series fails the import (`duplicate_series`) rather than a stream of repeated lines running on to the decompressed cap. Each `metric` record's `active_series` must equal the series admitted under its name (`0` for a metric with no series), a name may appear in only one record (`duplicate_metric`), and every metric that has series must have a record; each record is then applied with a new `Catalogue.LoadMetric(rec) error`. It creates the metric when it has no series (charging `max_metrics` and the name's bytes), and sets type, help, and unit on that metric only, charging help and unit to the string cap once. It never touches family metadata: the ingest metadata path (`recordBatchMetadata`) is not used, because it creates a family entry that charges the same strings a second time and, through `applyFamilyMetaRetroactivelyLocked`, copies a base family's type and help onto `_total`, `_bucket`, `_sum`, and similar metrics that have none of their own (source `jobs` as a gauge with help, and `jobs_total` with no metadata, would import `jobs_total` as that gauge). A cap that would refuse a metric or its strings makes `LoadMetric` return an error naming the `cap_reason`, and the import fails with `exceeds_capacity`; nothing is dropped silently. Then the `end` counts are checked, the stream is read to `io.EOF`, and the rules are validated.
5. **Commit:** first check the importing catalogue's own state, after every metric, including those with no series, exists and carries its metadata. The import fails if the catalogue reports `cap_reached` (`exceeds_capacity` with its `cap_reason`) or if any metric's stored type, help, or unit differs from its record (`metadata_not_stored`, a guard against a future path that drops metadata quietly); only then does `Freeze` install the source's cap state over the catalogue's. `Freeze` creates nothing and charges nothing, so it cannot fail. Then under `recordMu.Lock()`, `Catalogue.Freeze`, set the state to `snapshot` with its `SnapshotInfo`, set `included_dpm`, and with `rules=replace` install the rule set (a new revision; rule edits made while importing are replaced). Then invalidate the caches.
6. **Failure after step 3** (a bad record, a cap, a client disconnect, or shutdown): under `recordMu.Lock()` purge the catalogue again and set the state to `live`. The workspace is empty and live, and `GlobalBudget.Stats()` is back at zero.

**Why the recorder checks the state under the lock.** A writer that saw `live` and then waited for `recordMu.RLock()` could otherwise record into the catalogue being loaded. `workspaceRecorder.Record` reads the state after it holds `recordMu.RLock()`, and step 3 changes it under `recordMu.Lock()`, so every writer either finished before the purge or sees `importing` and records nothing. Handlers also read the state early so a refused request does no decode work, but that early read is an optimisation, not the guard.

**While `importing` or `snapshot`:**

- `POST /api/v1/write` returns `409` with a fixed message. Remote-Write senders treat a `4xx` other than `429` as not retryable and drop the batch, which is what the operator chose by importing; a `503` or `429` would make every sender queue and retry until the next reset. These count in `cardiscope_ingest_requests_total{status="409"}`.
- Exposition paste, one-shot scrapes, adding an interval target, and `PATCH /api/v1/workspace` turning `enforce_forwarding` on return `409` ("workspace holds an imported snapshot").
- `POST /api/v1/workspace/reset` returns `409` while importing, because the import owns the catalogue; in `snapshot` it returns the workspace to `live`.
- Export returns `409` while importing and works in `snapshot`.
- The 30-second sweep leaves the catalogue alone (step 3); the frozen catalogue's own `Sweep` skip (below) is the second guard after the commit.
- Rule edits, dry runs, `Predict`, emitters, and `included_dpm` work as on a live workspace.
- The history store was purged and receives nothing, so history and PromQL routes answer as for an empty store; the UI shows its history-off state for charts while `snapshot` is present. Nothing is written to scratch disk.

**`Catalogue.Freeze(FrozenState)`** installs the file's workspace-level and per-metric state and sets a `frozen` flag under `purgeMu.Lock()`. A frozen catalogue:

- returns `ErrFrozen` from `Record` and `RecordWithAdmissions` (defence in depth behind the recorder check);
- skips active-window eviction, metric draining, HLL rotation, and family-metadata reaping in `Sweep`, so series never age out;
- records the source order for every metric, including those `LoadMetric` created with no series;
- reports the frozen per-metric and total DPM from `VisitMetrics`, `IngestDPM`, `Metrics`, `MetricDetail`, and `Summary` whatever `now` is passed, and the frozen cap state, overflow estimate, active window, and anomaly counters from `Summary`, `Metrics`, and `MetricDetail` (`MetricDetail` shares `Metrics`'s per-metric snapshot);
- reports no live per-metric overflow ([Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue)): the overflowing flag, sketch estimate, and overflow reason are time-windowed live state, so each metric reports none and `Summary`'s overflow block is empty apart from the configured per-metric cap, while the frozen `cap_reached`, `cap_reason`, workspace overflow estimate, and per-metric `overflow_samples` carry what the source saw;
- keeps `Generation()` constant, so the prediction cache is invalidated only by rule edits;
- visits metrics in `VisitMetrics` and `Metrics` in the source order recorded by `Freeze`, not by the new IDs, which follow each metric's first appearance in the series stream (shard order).

`Purge` clears the frozen state, so a reset returns an ordinary live catalogue. `MetricDetail`'s per-label statistics, `LabelList`, `LabelDetail`, `HasSeries`, and `VisitSeries` are unchanged, so the metrics, labels, rules, and emit routes need no snapshot-specific code.

#### Embedded Web UI (`internal/web`)

- **Export:** a **Download snapshot** secondary action in the Overview header opens a short dialog: "This file contains every captured metric name, label, and label value in this workspace, and the current rules. Anyone with the file can read them, and cardiscope keeps no copy." **Download** is a plain same-origin link to `GET /api/v1/workspace/snapshot`.
- **Import:** an **Import snapshot** action beside **Reset workspace** opens a dialog with a file picker (`.gz`), a rules choice (**Use the snapshot's rules** or **Keep current rules**; the first is preselected when the workspace has no rules, the second otherwise), and an optional **Included DPM** (blank uses the snapshot's). The dialog warns: "Importing discards the captured series and sample history in this workspace, even if the file is rejected part-way. Until you reset the workspace, senders get an error and drop their data." `app.js` sends the file with `fetch` (`Content-Type: application/gzip`, `X-Cardiscope-CSRF: 1`), shows an indeterminate progress state, lists field errors by line and reason, and reloads the summary either way.
- **Read-only state:** a sidebar badge pairing a shape with the word `SNAPSHOT` in the design system's neutral style, and a persistent banner: "Imported snapshot captured <captured_at> by cardiscope <version>. Read-only: no ingest and no sample history. Samples per minute are frozen at capture. Reset the workspace to receive live data again." When the source hit a cap, the existing `cap_reached` banner is worded for the source ("The source hit <cap_reason>; about N series were not captured and are not in this snapshot"). **Paste metrics**, **Scrape URL**, and the forwarding toggle are hidden; Metric Detail charts, the series table, and Explore show the history-off state. While an import runs (seen from another browser), the badge reads `IMPORTING`, the banner says an import is in progress, and **Download snapshot** is hidden as well.
- File-derived strings render with `textContent` under the existing CSP. The browser never parses the file.

#### Security and Privacy

- **The file holds raw content by design:** metric names, label names, label values, help and unit text, and the rules. Any authenticated caller can export, because with one principal the same caller can already read every series through the metrics, labels, and `/prom/` routes. The export makes that one download: threat T4's accepted risk now includes taking the whole catalogue at once and replacing the workspace's data (T18 in the [Security Threat Table](#security-threat-table)).
- **Never on `cardiscope`'s disk:** export streams from memory to the response and import streams from the request into memory; no temporary file, no scratch directory, no server-side import path.
- **Never in logs, self-telemetry, or errors:** logs record the route template, series and metric counts, compressed and decompressed byte counts, duration, and a fixed outcome class. Error responses carry fixed messages, field paths, line numbers, and reason codes. `encoding/json` and `compress/gzip` errors are mapped to fixed reasons and never forwarded, because `encoding/json` syntax and type errors can quote input.
- **Hostile files:** gzip bombs stop at the decompressed cap, over-long lines at the line cap, over-long label arrays at the token count, invalid UTF-8 and invalid labels at validation, duplicates at the first repeat, and memory exhaustion at the normal catalogue caps, all before allocation grows past the bounds above. A hostile file can empty the workspace, but only a caller holding the token, which can reset the workspace anyway.

#### Self-Observability

One counter family, `cardiscope_snapshot_operations_total{op,outcome}`, with `op` in `{"export","import"}` and `outcome` in `{"ok","too_large","invalid","conflict","limit","canceled","error"}` (never content), through a narrow `SnapshotObserver` in `internal/selfobs`. Imported series count in the existing `cardiscope_active_series` gauge.

#### Alternatives Considered

1. **Weighted aggregates (per-metric label marginals, distinct counts, weighted top-K) instead of full label sets:** rejected because `Predict` cannot be exact on them. Whether dropping a label collapses two series depends on whether they agree on every other label, which is the joint distribution, not the marginals; `drop_series` and `keep_series` on one label change the counts of every other label; `replace` combines labels. Any aggregate that keeps all of that is the full set. Sampling with weights biases collapse counts, because collisions do not scale linearly with the sample rate, by an error that depends on the label distribution and cannot be bounded in general. The catalogue caps bound the exact set, and it compresses to an estimated `10-20 MiB` at `1M`.
2. **PRW 2.0 (`io.prometheus.write.v2.Request`) as the file format:** it interns symbols and carries type, help, and unit, but has no place for DPM, overflow state, rules, or an end record, and importing through `/api/v1/write` would make the workspace live and time-dependent.
3. **One JSON document instead of NDJSON:** it must be decoded whole or with a token-level decoder; NDJSON bounds per-record memory with a line cap and gives errors a line number.
4. **A symbol table instead of inline strings:** measured above; the gain after gzip is small and not consistent, and references add validation.
5. **A separate read-only process (a startup flag naming the file):** needs a restart, a configuration step, and a server-side file read, where the owner asked for an API and a UI entry point. It could be added later on top of `snapshot.Load`.
6. **Build a second catalogue beside the live one and swap:** keeps live data on a rejected file, but breaks the one-catalogue-per-`GlobalBudget` rule and adds up to an estimated `~560 MiB` at `1M` (decision 2).
7. **Merge a snapshot into live data, or two snapshots together:** mixing frozen and live series, or two captures, makes DPM and cap state meaningless.
8. **Pause interval scrape targets while read-only instead of refusing the import:** needs snapshot awareness in `internal/scrape`, a guarded path, for a rare case; refusing names the fix.

#### Risks & Limits

- **A shared file is a data disclosure.** Anyone holding the file sees every captured label value. Mitigated by the export dialog, the `README.md` and `SECURITY.md` guidance, and by putting nothing but captured data, rules, and provenance in it; `cardiscope` cannot control a file once downloaded.
- **A file rejected after the reset leaves an empty workspace.** The preflight catches the common mistakes first, and the import dialog says so before the operator confirms.
- **Senders lose data while a snapshot is loaded.** Remote-Write batches get `409` and are dropped until the next reset; the dialog and banner say so.
- **Staleness.** A snapshot does not follow the exporter; rules authored against it should be checked on live data before cutover ([CUJ 4](#cuj-4-live-onboarding-cutover-with-inline-rule-enforcement)).
- **Smaller importing instances.** The preflight refuses a header series count above `-max-series` before the reset; a file that fits the series cap but not the label-pair or string cap fails after the reset with the cap named.
- **Order-dependent per-metric fields.** Per-metric `after_series` and `rule_outcome` (when rules move series between metrics) and `collapsed_by_rule` (when two rules' series collapse together) can differ from the source until `Predict`'s fold is made order-independent (follow-up); totals are exact.

---

## Risks & Limits

### Security Threat Table

| ID | Threat | Mitigation |
| :--- | :--- | :--- |
| T1 | Snappy decompression bomb, concurrent body buffering, or protobuf repeated-field OOM bomb on `/api/v1/write`, `/ingest/exposition`, or management JSON routes | `Content-Length` pre-check (`8 MiB`), chunked body reads under disjoint Pool A (`16 MiB`) and Pool B (`48 MiB`, shrunk to `estBatchBytes` post-Stage-2 and held through Stage 5; single-batch `MaxBatchBytes = 32 MiB` -> non-retryable `413`), `snappy.DecodedLen` pre-check (`32 MiB`), incremental `protowire` decoding enforcing all repeated-field and `max_label_pairs_per_request` caps before allocation, `http.MaxBytesReader` on management and query JSON/POST endpoints, and `GOMEMLIMIT` (`1600MiB` at the default cap). |
| T2 | High-cardinality, wide-label, metadata-only, or high-churn memory exhaustion | One workspace series cap (`-max-series`, default `1,000,000`), `max_label_pairs = 16,000,000`, `max_metrics = 25,000`, `max_label_names = 25,000`, `max_family_metadata = 25,000` with reaper eviction, `128 MiB` unified ref-counted string cap, `purgeMu` lifecycle barrier, lazy per-label aggregation, memoised `LabelList`, decaying `16 KiB` HLL overflow ring, unseen stale-only series blocked from `ActiveSpool`, and `history_max_spool_series = 2 * max_series` cap dropping excess without early spool rotation. |
| T3 | Raw incoming label values, sample values, or query expressions leaking into logs, proxy access logs, error responses, or leftover disk files | Scratch-only `0700`/`0600` spool and `.csg` files wiped on startup (including dead crashed sibling runs), graceful shutdown, and workspace reset (`-history-retention=0s` disables disk I/O); opaque `metric_id`/`label_id` URLs on catalogue routes and `POST` query bodies in the embedded UI; UTF-8-safe byte truncation on `help` (`1024 B`) and `unit` (`128 B`); route-template-only `slog` logging, content-free `/metrics`, and static sanitised error strings (never forwarding raw `promql` `err.Error()`, label values, sample values, query strings, or scratch paths). |
| T4 | Leaked shared token, cookie theft, or token guessing | One optional shared token (`>= 32` bytes, from exactly one of a file, an environment variable, or the `-auth-token` flag; the flag is visible in `ps`, an exposure the owner accepted, so the file and environment forms are preferred) compared in constant time over SHA-256 digests; opaque random `cardiscope_sid` cookie IDs (`HttpOnly; SameSite=Strict`, `Secure` on TLS, `8h` TTL, revoked on logout, `1,024`-entry cap) so the browser never stores the token; HTTP Basic accepted only on `POST /api/v1/write`; decoupled global login and write-auth-failure rate limiters. Accepted risk (owner ruling, 2026-12-07, [#117](https://github.com/rknightion/cardiscope/issues/117)): there is no write-only ingest credential any more, so anyone who can read an Alloy config or a `/metrics` scrape config holding the token can also read every captured series, edit or replace the rules, reset the workspace, turn on `enforce_forwarding` (changing what reaches the downstream named by `-forward-url`), and add interval scrape targets (outbound requests limited by the SSRF policy in [Section 13](#13-ssrf-hardened-active-metrics-url-scraper-16-internalscrape)); deployments that cannot accept this run one instance per trust boundary. Rotating the token needs a restart, which drops every cookie and discards captured data and the in-memory rules. |
| T5 | Stored XSS via untrusted metric names, help text, or label values in the UI | Go `html/template` auto-escaping, static embedded assets (`app.css`, `app.js`, `charts.js`, vendored `uPlot 1.6.32`, and self-hosted `.woff2` fonts) with `textContent` DOM rendering, automated static CSP test guarding the vendored minified bundle (`M12-B`), real-browser `securitypolicyviolation` verification (`M12-C`), and strict CSP (`default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'`). |
| T6 | Regex Denial of Service (ReDoS) or Alloy River / OTel YAML / Terraform HCL configuration injection | Go `regexp` (RE2 linear-time engine), `max_regex_length = 1,024`, `max_rules = 200`, strict option validation (`ComponentLabel`, `ForwardTo`, `ProcessorName`, `Segment`), control-character rejection/stripping on comments/pipeline names/matchers, OTTL string quoting + `confmap` `$` -> `$$` escaping + YAML single-quoted scalars, and HCL2 string quoting with `${` -> `$${` / `%{` -> `%%{` escaping (`#21`). |
| T7 | CSRF or loopback DNS rebinding triggering rule edits, workspace reset, or query-DoS | `HttpOnly; SameSite=Strict` cookies (`-cookie-secure` for TLS), no Basic Auth on management or query routes, mandatory `X-Cardiscope-CSRF: 1` or `Authorization: Bearer` on all mutating `/api/v1/` routes and authenticated/cookie-bearing `POST /prom/api/v1/*`, Fetch-Metadata (`Sec-Fetch-Site` outside `{"", "same-origin", "none"}`) and `Origin` (`"null"`, malformed, or `host:port` mismatch against `r.Host`) `403` rejection on `GET` and `POST /prom/api/v1/*` whenever the `cardiscope_sid` login cookie is the credential as well as whenever auth is disabled (both loopback and `-allow-unauthenticated`), and strict `Host` validation active whenever auth is disabled. |
| T8 | Unauthenticated non-loopback network exposure | Default `-listen 127.0.0.1:8080`; fail-closed startup refusing non-loopback listeners unless a token (`-auth-token`, `-auth-token-file`, `CARDISCOPE_AUTH_TOKEN_FILE`, or `CARDISCOPE_AUTH_TOKEN`) or explicit `-allow-unauthenticated` is set. |
| T9 | Scratch disk exhaustion, `tmpfs` container cgroup OOM, multi-instance wipe collision, or symlink deletion outside `-data-dir` | Unified lockfile (`flock`/`LockFileEx` via `golang.org/x/sys`) + `.cardiscope-scratch` sentinel + explicit leaf `O_NOFOLLOW`/`fstat` + `<temp>/cardiscope-uid-<euid>` owner/`0700` verification + `os.OpenRoot` across both default temp (`run-<uuid>` dead-sibling sweep) and explicit `-data-dir` (refusing non-empty foreign dirs); cross-platform `80%` free-space clamp and Linux `TMPFS_MAGIC` `min(64 MiB, 50% free)` clamp on unset cap; unified `HistoryDiskBudget` accounting active spools, pending spools, seal temps, and sealed segments (`history_max_concurrent_seals = 2`, scaled `effectiveSpoolMaxBytes`); non-blocking `ENOSPC`/`EIO` degradation; unwritable unset default degrades to `storage_mode: "disabled"`. |
| T10 | PromQL CPU/memory/FD/oversized-JSON DoS or histogram decode memory amplification | Whole-request aggregate decode caps (`200k` buckets, `50k` spans, `50k` custom bounds, `1 MiB` exemplar bytes) + Pool B (`48 MiB`, single-batch `32 MiB` cap -> `413`); `max_concurrent_queries = 4`; resident `QueryMemPool = 32 MiB`; `promql.EngineOpts` (`MaxSamples = 1,000,000`, `Timeout = 15s`) + `query_max_histogram_buckets = 2,000,000`; `query_max_steps = 1,200`; `limit <= 500`; `query_max_collapse_fan_in = 1,000` on `/query` and `/query_range`; raw native-histogram response guardrail (`10` series, `120` steps on `/query_range`, `8 MiB` JSON); `64 KiB` `POST` / `16 KiB` `GET` query caps; zero `mmap` and query-scoped `SegmentReader` (`<= 8` FDs/query, `<= 256` total container FDs); Zstd `4 MiB` section max-decoded-byte caps; context cancellation inside decode loops and on shutdown. |
| T11 | TLS protocol downgrade, weak ciphers, or slow-handshake connection exhaustion ([#22](https://github.com/rknightion/cardiscope/issues/22)) | `MinVersion: tls.VersionTLS12` rejects TLS 1.0/1.1; explicit 6-suite TLS 1.2 ECDHE AEAD `CipherSuites` excludes CBC-SHA1 (TLS 1.3 AEAD suites always enabled); `http.Server.ReadHeaderTimeout = 10s` bounds stalled handshakes. |
| T12 | Private-key disclosure in logs/errors, FIFO hang or oversized PEM OOM, or broken/expired certificate rotation causing outage ([#22](https://github.com/rknightion/cardiscope/issues/22)) | Portable `os.Stat` regular-file pre-check before `os.Open` + `f.Stat` check + `1 MiB` (`MaxTLSPEMBytes`) `LimitReader`; static sanitised startup errors and fixed reload `reason` logs emit no PEM, private-key, or SAN data; non-Windows warns on world-accessible key modes (`mode&0o007 != 0`); failed or `expired_leaf` reloads retain the active `*tls.Certificate` atomically and increment `cardiscope_tls_cert_reloads_total{result="error"}`. |
| T13 | Login cookie downgrade, cross-scheme browser CSRF on native TLS, or HSTS cross-port lockout ([#22](https://github.com/rknightion/cardiscope/issues/22)) | `Config.EffectiveCookieSecure()` enforces `; Secure` on `cardiscope_sid` login and logout cookies whenever native TLS is active (still ignoring `X-Forwarded-Proto`); `isSameOriginHeader` requires `"https"` `Origin` on `/prom/api/v1/*` when `r.TLS != nil` (while `workspace.CSRF` custom headers block cross-scheme requests on management routes); omitting automatic HSTS avoids host-wide cross-port browser lockout; TLS never bypasses non-loopback auth guards or `HostGuard`. |
| T14 | Outbound forwarding SSRF, redirect credential leak, `replace` label-expansion OOM, or unfiltered telemetry leak ([#14](https://github.com/rknightion/cardiscope/issues/14), [#98](https://github.com/rknightion/cardiscope/issues/98)) | Startup-only operator `-forward-url` (no API/UI target controls, no user-controlled SSRF); `CheckRedirect` returns `http.ErrUseLastResponse`; TLS 1.2+ verified by default (optional single-read `-forward-ca-file`, no insecure-skip-verify flag); non-loopback `http://` fails closed without `-forward-allow-insecure-http`; file/env-only credentials zeroed on `cfg` before `history`/`workspace` init; never log raw `*url.Error` or downstream bodies; workspace `enforce_forwarding` opt-in (default `false` at every start); Stage 3 `MaxLabelsPerSeries`/`MaxLabelValueBytes`/`MaxBatchBytes` expansion guard + process-wide `ForwardVerdictPool (48 MiB)` failing closed with `429` + `eval.ReleaseVerdicts()` (`eval.Verdicts = nil` + verdict pool release) before network I/O; `ForwardInflightPool (32)`, `ForwardEncodeSem (4)`, upfront post-rule `ForwardEncodePool (72 MiB)` independent of `Pool B`, Snappy tight-copy guard, and `ForwardWirePool (16 MiB)`. |
| T15 | Active `/metrics` scraper SSRF via cloud metadata, link-local, DNS rebinding, redirect pivot, proxy/H2 bypass, DNS exfiltration, or non-standard IP/IDNA forms ([#16](https://github.com/rknightion/cardiscope/issues/16)) | Disabled by default (`-scrape-enabled=false`); sole startup policy owner `scrape.ParsePolicy` in `main.go`; strict ASCII/punycode `http`/`https` URL grammar rejecting userinfo, `%` in host, `\`, trailing dots, legacy numeric IPv4, and zone IDs; pre-DNS allowlist (`1..256` rules, no bare `*`, loopback separated from RFC 1918); `netip.Addr.Unmap()` + IPv6 allowlist-only `2000::/3` Tier 3 + unconditional Tier 1 cloud-metadata/link-local/tunnel blocks; DNS-TOCTOU-safe single-resolution `DialContext` (`<= 16` fail-closed, all-answers check, literal `netip.AddrPort` dial) + `net.Dialer.Control`; `Proxy: nil`, `DisableKeepAlives: true`, HTTP/2 disabled, and redirects unconditionally blocked (`422 scrape_redirect_blocked`). |
| T16 | Active scraper gzip zip-bomb, oversized response, slow-drip tarpit, or Remote-Write `PoolA` starvation ([#16](https://github.com/rknightion/cardiscope/issues/16)) | `DisableCompression: true`, `MaxResponseHeaderBytes = 64 KiB`, limit-tracking `8 MiB` compressed + `8 MiB` decompressed readers sharing `ingest.ReadAndParseExposition`, disjoint `8 MiB` `ScrapePoolA` (leaving 100% of `ingest.Limiter.PoolA` free for `POST /api/v1/write`), `5s` dial (`2s`/addr sequential) and `10s` total timeout, flat `onceSem`/`intervalSem` (`4`/`4`), and `<= 64` single-goroutine interval targets with capped jittered failure backoff (`max(interval, 5m)` ceiling, clamped `>= interval`). |
| T17 | Active scraper privilege escalation, browser/CSRF/loopback `Host` pivot, error-oracle port scanning, or credential leakage ([#16](https://github.com/rknightion/cardiscope/issues/16)) | Non-loopback `-allow-unauthenticated` and unauthenticated loopback `-allowed-hosts` (`*` or non-loopback) refused at startup; shared-token authentication (or loopback with auth disabled) enforced before the `scrape_disabled` check; `workspace.CSRF` + `checkPromSameOrigin`; fixed outbound headers (`Accept`, `Accept-Encoding: gzip`, `User-Agent`) with `Jar: nil` and no remote target auth; coalesced static error codes (`scrape_fetch_failed`, `scrape_target_blocked`), and zero raw bodies, IPs, URLs, or DNS/TLS errors in responses, logs, or `/metrics`. |
| T18 | Disclosure through, or abuse of, offline catalogue snapshots ([#18](https://github.com/rknightion/cardiscope/issues/18)): a hostile or oversized file, a cross-site export, or a leaked token taking the whole catalogue at once | Export and import need the shared token (or loopback); export applies the `/prom/` same-origin guard and import the CSRF header and an `application/gzip` body; fixed `256 MiB` compressed cap and configurable decompressed cap (`-snapshot-max-bytes`, default `2 GiB`, `1 MiB` to `16 GiB`), a `4 MiB` line cap, token-stream decoding, local label validation, fail-fast duplicate detection, and the normal catalogue caps; one snapshot operation at a time; files never touch `cardiscope`'s disk, and logs, `/metrics`, and errors carry only counts, line numbers, and fixed reason codes. Accepted with T4: any token holder can download every captured series in one file ([Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot)). |

### Scalability, Accuracy, and Operational Limits

- **Captured-series prediction and history ceiling:** Both rule prediction and sample history track series admitted by `Catalogue` (`<= -max-series`, default `1,000,000`, and at most the per-metric cap for any one metric). When `cap_reached == true` or any metric is overflowing (including per-metric overflow, [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue)), overflow series route only to `Catalogue`'s HLL rings; both `/summary` and `/history/series` (`cap_reached`, `metrics_overflowing`) warn that predictions and history exclude overflow series, and the UI shows the same warning on the Overview banner and the Metric Detail series table.
- **Proportional per-metric DPM assumption:** Because DPM rings are tracked per metric rather than per series, `drop_series` and `keep_series` rules estimate dropped DPM proportionally (`metric_dpm * dropped_series / active_series`). If a single metric mixes series with markedly different scrape intervals, dropped DPM is an approximation rather than an exact per-series sum.
- **Process restart loses all state and history:** Both active memory state and scratch-disk sample history are ephemeral and wiped on restart. Operators should download `cardiscope-rules.v1.json`, or a catalogue snapshot that also carries the captured series ([Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot)), before stopping a long review.
- **Reset is the only way to clear data short of a restart:** With no sessions there is no TTL. Captured series age out of the active window (`-active-window`) and history ages out of `-history-retention`; **Reset workspace** clears both at once.
- **`rule_mode=after` models Alloy relabel collisions:** When label-dropping rules collapse distinct counters onto one post-rule label set with staggered scrape timestamps, `rule_mode=after` merges samples deterministically on `/query` and `/query_range` (up to `1,000` colliding series per post-rule series) and emits a collision warning (counter `rate()` charts may show sawtooth reset artefacts, illustrating what Alloy would produce without Adaptive Metrics server-side aggregation).
- **`tmpfs`, small-disk auto-clamping, and Kubernetes `ephemeral-storage`:** On Linux `tmpfs` mounts (when `-history-max-disk-bytes` is unset) or disks with less free space than the configured cap, `cardiscope` automatically clamps `DiskCapBytes` to protect container memory and disk stability, surfacing the reduced cap in `SummaryResponse.history` and `/metrics`. On Kubernetes, because the `80%` free-space clamp inspects the node's underlying disk rather than the pod's `ephemeral-storage` limit, the `10 GiB` default can trip pod `ephemeral-storage` eviction unless operators set `-history-max-disk-bytes` explicitly below the pod's limit or mount a sized volume.
- **Single-scrape exposition DPM and historical paste window:** One-shot exposition paste cannot measure sample rate (`estimated_dpm` is `null`), and pasted snapshots carrying timestamps outside `[max(now - min(historyRetention, 30m), diskEvictedUntilMs), now + 10m]` are dropped from history and counted in `history_samples_dropped_out_of_window` while still populating `Catalogue`.
- **Upstream specification and schema drift:** Prometheus Remote-Write 2.0 is at `v2.0-rc.6`, and Grafana Cloud Adaptive Metrics rule schemas can evolve. Automated CI checks (`tools/relabeldiff` and `alloy validate` against pinned Prometheus `v0.316.0` and Alloy `v1.22.0`, extended in `#21` with `otelcol-contrib validate` against `v0.166.0` and offline `terraform validate` against Terraform `v1.17.3` + `grafana/grafana-adaptive-metrics` `v0.4.0`) detect regressions when those dependencies are bumped; Grafana Cloud Adaptive Metrics API changes still require checking upstream provider releases.
- **Full metric data visibility:** `cardiscope` displays all received metric names, labels, values, native histograms, and exemplars as-is in the UI, API, and explicit exports. Operators should restrict access to shared instances with authentication and review exported rules and summaries before committing them to public repositories.

---

## Testing Strategy

The suites below combine already-verified `v1.0.0-rc.7` baseline tests with planned `#15` additions (`M9`-`M12`, labelled explicitly below):

1. **Unit and table-driven tests (`internal/*`):** Standard-library `testing` only, `-race` enabled:
   - `config` and `limit`: baseline flag/env/default precedence and fail-closed guards; planned `#15` additions cover `int64` disk caps, negative/short/`0s` retention bounds, `HistoryMaxDiskSet` from env and flags, and extracted `internal/limit` `CountSemaphore`/`BytePool` caps (single pool after [#117](https://github.com/rknightion/cardiscope/issues/117)).
   - `ingest` and `pipeline`: baseline PRW 2.0/1.0 and exposition suites; planned `#15` additions cover full native-histogram (`-4..8`, `-53`, float/int) and exemplar wire decoding, `model/histogram.Validate()` parity, per-series rollback, two-pool `Pool A -> Pool B` shrink and `413` vs `429` admission, `stateless`/`stateless-st`, and OpenMetrics exemplar parsing.
   - `catalogue`: baseline sharded concurrency, `purgeMu`, HLL decay, and PRW 1.0 metadata backfill; planned #117 additions (build plan PR 2) cover the single series cap and the `16 * max_series` label-pair cap; planned `#15` additions cover `RecordWithAdmissions` (blocking unseen stale-only series) and `HasSeries`.
   - `history` *(planned M9)*: `ActiveSpool` writer-driven `publishedOffset`, non-blocking rotation and `seal_backpressure`, `max_spool_series`, range-partitioned streaming seal, wall-clock `15m` contiguous `segmentSeq` `L0 -> L1` coalescing, `.csg` corruption unit tests (CRC32C and Zstd byte caps), OOO/duplicate/zero-timestamp/`StaleNaN`/`NaN`/`+Inf`/`-Inf`/schema `-4..8` and `-53` changes/`StartTimestampMs`/exemplar bounds, `purgeGen` race fencing, ref-counted `fileRef` + `liveRefs` unlink, unified lockfile/sentinel/`O_NOFOLLOW`/`os.OpenRoot` startup and shutdown wipe (including dead-sibling sweep and `<temp>/cardiscope-uid-<euid>` ownership check), `tmpfs`/free-space clamping, unwritable default `"disabled"` fallback, and `ENOSPC`/`EIO` degradation/recovery.
   - `query` and `rules` *(planned M10 alongside baseline `rules`)*: `promql` adapter (`UseStartTimestamps: true`), resident `QueryMemPool` and `2M` histogram-bucket aborts, `rule_mode=after` positive-only pushdown and scoped collapse, raw histogram guardrails on `/query` and `/query_range`, content-free `promql` error mapping (injecting sensitive label values into many-to-many match errors), `EvalWorkspace`, and `MutatesAllLabels()`.
   - `workspace`, `api`, `web`, and `selfobs`: baseline CSRF, API, optional local / CI-required `node` `vm` JS harness for `app.js`, and `/metrics`; `#15` and `#49` additions cover `recordMu` lifecycle swap on `Reset()`/`Close()`, `/prom/` origin/CSRF `403` guard (including `Sec-Fetch-Site: same-site`, `cross-site`, and `Origin: null` on both `GET` and `POST` when authenticated via `cardiscope_sid` cookie or when auth is disabled), Prometheus vs `ErrorResponse` envelopes, `GET`/`POST` query limits, Overview history banner (`M11`), metrics `outcome` filter and `affecting_rules` (`M12-A`), vendored `uPlot` minified-bundle CSP audit and self-hosted font/licence routing (`M12-B`), desktop redesign `node` `vm` + real-browser headless Chromium / Orca `securitypolicyviolation` and screenshot verification (`M12-C`), and history/query `/metrics`; planned #117 additions (build plan PR 1) cover shared-token auth (Bearer everywhere, Basic password on `POST /api/v1/write` only, login cookie; loopback without auth; non-loopback refused without a token or `-allow-unauthenticated`; removed environment variables refused), reset turning `enforce_forwarding` off, and the UI without sessions.
2. **Differential verification (`tools/relabeldiff`):** Separate Go module importing `github.com/prometheus/prometheus v0.316.0`, `github.com/prometheus/common v0.74.0`, and `github.com/prometheus/client_model v0.6.3`, with `replace github.com/rknightion/cardiscope => ../..` (isolating test-only `tsdb`, `prompb`, and `common/expfmt` imports from root `go.mod` and `govulncheck` scope). Wired into `just tools-check` and `.github/workflows/ci.yml`:
   - *Baseline:* identical surviving labels and drop verdicts between `internal/rules` and upstream `model/relabel` across 10,000+ cases, plus baseline PRW 2.0/1.0 and `expfmt` parity.
   - *Planned M9:* extend PRW 2.0/1.0 wire parity to full native histograms (`-4..8`, `-53`, float/int, start timestamps) and exemplars, and extend `expfmt` parity to OpenMetrics exemplars.
   - *Planned M10:* verify identical PromQL instant/range/native-histogram/staleness/reset query results between `internal/history` + `internal/query` and upstream `tsdb.DB` + `promql.Engine`.
3. **Emitter validation against upstream CLIs (`internal/emit/{alloy,otel,terraform}_test.go`):** Baseline Alloy golden tests verify exact byte-for-byte `alloy fmt` formatting and execute `alloy validate` on a synthetic harness using pinned Alloy `v1.22.0` (failing when missing under `CI=true` or `CARDISCOPE_REQUIRE_ALLOY=1`). Post-v1 `#21` adds matching golden and CLI validation suites against pinned `otelcol-contrib v0.166.0` (`otelcol-contrib validate`) and offline `terraform v1.17.3` + `grafana/grafana-adaptive-metrics v0.4.0` (`terraform fmt -check` + `terraform validate -json`, failing when missing under `CI=true` or `CARDISCOPE_REQUIRE_OTELCOL=1` / `CARDISCOPE_REQUIRE_TERRAFORM=1`).
4. **Fuzz testing (`internal/ingest/fuzz_test.go`, baseline extended in M9):** Native Go fuzz targets (`FuzzDecodePRW2`, `FuzzDecodePRW1`, `FuzzParseExposition` - extended in M9 to exercise `RetainSamples: true` over native histograms and exemplars) with checked-in seed corpora exercised during `just check` and bounded 15s local runs via `just fuzz`. (Self-written `.csg` scratch files stay covered by targeted corruption unit tests rather than adding a 4th fuzz target.)
5. **Live Alloy end-to-end test (`test/e2e/alloy_e2e_test.go`, build tag `//go:build e2e`):** Baseline builds `./cmd/cardiscope` into `t.TempDir()`, spawns a local mock `/metrics` server, `cardiscope`, and Grafana Alloy `v1.22.0` (`prometheus.scrape` -> `prometheus.remote_write` PRW 2.0 and 1.0) verifying live relabel parity. Planned M11 adds a separate `TestAlloyNativeHistogramsAndExemplarsE2E` test with a `protowire`-encoded `PrometheusProto` mock target (`scrape_protocols`, `scrape_native_histograms`, `send_native_histograms`, `send_exemplars`) verifying `POST /prom/api/v1/query_range` (`rule_mode=before` and `after`), native histogram `histogram_quantile`, latest exemplar retrieval, and `POST /history/series`.
6. **Memory, prediction latency, and ingest throughput suite (`//go:build loadbudget`):** Runs without `-race` via `just bench-load`. Baseline `TestBudget100k` verifies post-GC `runtime.MemStats.HeapInuse < 100 MiB` and p95 prediction latency `< 250 ms` on `100,000` standard-shape series (plus adversarial `128`-label, `10,000`-metric, and `catalogue.LabelList` polling checks). Planned M11 adds `TestCombinedBudget100k` (in `internal/workspace/budget_test.go` to keep the package DAG clean), driving Snappy + `DecodePRW2WithOptions(RetainSamples: true)` + `Pipeline.ProcessWithRecorder(..., ws.Recorder())` over `100,000` series across `20` scrapes and a forced seal with `1h` retention enabled, asserting combined post-GC `HeapInuse < 100 MiB`, `Predict` p95 `< 250 ms`, and sustained PRW 2.0 ingest throughput `>= 50,000 samples/s`. [#117](https://github.com/rknightion/cardiscope/issues/117) adds `1M` tests that run in the separate owner-run recipe `just bench-load-1m` (they take minutes and several GiB, outside CI's budget): `TestBudget1M` (same file, same shape at `1,000,000` series, plus one scrape after the forced seal so the active spool holds every series) asserting combined post-GC `HeapInuse < 1,280 MiB` and peak `HeapInuse` below `1,536 MiB` (sampled every `2 ms` with `GOGC=1`, so it follows the live working set as `TestHistory1M` does) while a `Predict`, a `POST /rules/validate` dry run, and a `LabelList` recompute run together; `TestPredict1M` (`internal/rules/budget_test.go`) asserting `Predict` p95 `< 500 ms` over `20` passes with `GOMAXPROCS=4` (the `1M` gate set by owner ruling; `100k` keeps `< 250 ms`); and `TestHistory1M` (`internal/history/budget_test.go`) writing `1M` mixed series through two spool intervals on an injected clock with a `10 GiB` cap, asserting rotation reason `age`, one `L0` per spool, and seal peak `HeapInuse` growth `<= 32 MiB`; and `TestHistory1MQuery` (`internal/history/query_budget_test.go`, [#110](https://github.com/rknightion/cardiscope/issues/110)) filling one spool with `~1M` series over `8` scrapes in the soak's shape and asserting that `16` history queries of the soak's mix from `4` workers sharing one `QueryMemPool` keep p95 `< 500 ms` with no pool rejection at `GOMAXPROCS=4`. So the `1M` estimates are measured before the soak rather than first tested by it.
7. **Pre-v1.0.0 `1,000,000`-Series Container Soak Specification (Owner-Run Gate):** Before lifting the hold on release PR [#28](https://github.com/rknightion/cardiscope/pull/28) (`v1.0.0`), the maintainer runs a sustained single-workspace container soak against the release-candidate `distroless:nonroot` image under **`docker run --memory=2g --memory-swap=2g -e GOMEMLIMIT=1600MiB --cpus=4`** with a disk-backed scratch volume mounted at `-data-dir /var/lib/cardiscope`. The container size is an estimate from [Unified Process-Wide Memory Budget](#unified-process-wide-memory-budget); `4` vCPU (from `2`) because the sample rate is four times that of the `250k` soak.
   - **Workload shape:** `1,000,000` active series in the one workspace, ~10 labels/series, `15s` scrape cadence (`66,667 samples/s` sustained): 80% float counters + noisy gauges, 15% native exponential histograms (20 buckets, schema 3, plus periodic schema/bucket changes), 5% custom-bucket `-53` histograms, exemplars on 10% of series, 1% `StaleNaN` + ephemeral pod churn per minute, and 1% late OOO samples (5-25 minutes late).
   - **Accelerated retention, disk-cap pressure, and query mix:** Run `>= 3` hours with `-history-retention=24h` and `-history-max-disk-bytes=3221225472` (`3 GiB` tightened cap; the workload writes at least `~1.1 GiB/h` *(est.)*, and the `1M` working set of active and pending spools, seal temp files, and one coalesce's inputs and output is `~1.5 GiB` *(est.)*, so a `1 GiB` cap would starve history; at `3 GiB` oldest-first disk-cap evictions start in the second hour and repeat, alongside `L0 -> L1` `15m` coalescing), plus a 10-minute phase exercising `rule_mode=before` and `rule_mode=after` PromQL range queries (`4` concurrent clients issuing `rate`, ratio `a / b`, `histogram_quantile(0.95, ...)`, and non-`__name__` label queries) alongside live `GET /summary` and `POST /rules/validate` polling.
   - **Supplemental fan-in check (10-15 minute run in the same container):** Pre-populated `96`-block (`24h`) fan-in run (`100k` series) exercising PromQL `rate`, ratio, and non-`__name__` queries over `96` `L1` blocks. The former `32`-session overhead check is dropped with sessions.
   - **Fault-injection checks (separate targeted container runs):**
     1. `--read-only` rootfs with no scratch mount (`-data-dir` unset): verifies startup succeeds in `storage_mode: "disabled"`, `/readyz` returns `200`, `degraded_disk_error: "dir_unwritable"`, and `POST /api/v1/write` continues returning `204`.
     2. Linux `tmpfs`-backed `/tmp` with unset `-history-max-disk-bytes`: verifies startup `WARN` and automatic `min(64 MiB, 50% free)` cap clamping (zero cgroup OOMKill).
     3. Tight loopback filesystem (`128 MiB` formatted ext4 image, `~110 MiB` free for `nonroot` so startup's `>= 64 MiB` guard passes with `-history-max-disk-bytes=67108864`), then write an `80 MiB` external filler file after startup so seals hit genuine `ENOSPC`: verifies emergency eviction, transition to `degraded_disk_error: "disk_full"` without OOM or `POST /api/v1/write` failures, and recovery after removing the filler and calling `POST /api/v1/workspace/reset`.
     4. `SIGKILL` crash-restart and foreign-file refusal: `SIGKILL` an active container, restart against the same `-data-dir` and verify prior `workspace/` data is wiped on start (and on default temp dir, dead `run-*` sibling is swept); place a foreign file in `-data-dir` without `.cardiscope-scratch` and verify fail-closed exit without deleting the file.
     5. Concurrent `15s` range queries during `POST /api/v1/workspace/reset` and graceful `SIGTERM`: verifies queries cancel within the `5s` shutdown timeout and `/var/lib/cardiscope/workspace/` is wiped on exit.
   - **Pass criteria:** Static `CGO_ENABLED=0` binary `<= 25 MiB`; zero OOMKills; container cgroup `memory.stat` `anon` plus `kernel` stays `<= 2 GiB` (the `kernel` field when the kernel reports it, else the sum of `kernel_stack`, `pagetables`, `percpu`, `sock`, `slab` and `vmalloc`; file cache is excluded, and `memory.current` and `memory.peak` are recorded as informational figures only) (live heap after GC, `go_gc_heap_live_bytes < 1,280 MiB`; the soak gates the peak of that series, never the raw `go_memstats_heap_inuse_bytes` samples, which include garbage the next GC frees; owner ruling 2026-12-07); zero `5xx` ingest responses; `Predict` p95 stays `< 500 ms` on the `1M` workspace (owner ruling 2026-12-07; the `100k` gate stays `< 250 ms`); `diskEvictedUntilMs` advances monotonically with `truncated_by_disk_cap == true` once the cap is reached; `cardiscope_history_query_duration_seconds` p95 `< 500 ms`; open FDs stay `<= 256`; outside the fault runs, `cardiscope_history_samples_dropped_total{reason=~"seal_backpressure|disk_degraded"}` stays `0` and `history.effective_retention_seconds` in `GET /api/v1/summary` stays `>= 1800` once evictions start, so history is not silently starved; zero raw label values or query strings in container `stderr` logs or `/metrics`. Each criterion keeps its `250k` intent; the memory figures scale with the container and the query latency limit does not; the `Predict` limit moves from `250 ms` to `500 ms` at `1M` by owner ruling, because one pass now covers four times the series. *Known risk:* `Predict` measured `69.21 ms` p95 at `100k` on 8 vCPU, so a single-goroutine pass over `1M` series is estimated at `~0.7 s`. The `500 ms` limit relies on the parallel pass ([Section 4](#4-rule-ir-relabel-engine-predictor-and-emitters-internalrules-internalemit), build plan PR 4), estimated at `~0.25-0.35 s` with `4` workers (the serial fold does not scale); `TestPredict1M` measured p95 `318.0-326.6 ms` with `GOMAXPROCS=4` on 8 vCPU arm64 (build plan PR 5), on the synthetic standard shape rather than the soak's mixed workload.

---

## Alternatives Considered

### Alternative A - PRW Wire Decoding (`prometheus/prometheus` vs `client_golang/exp/api/remote` vs `protoc-gen-go` vs `protowire`)

- **Option 1 - Import `github.com/prometheus/prometheus` `prompb` and `tsdb` directly:** Pulling `prometheus/tsdb` (storage only) adds `+78` compiled modules (`80` total) and `+10.25 MiB` (see [Research and Prototype Measurements](#research-and-prototype-measurements-measured-vs-estimated)), while `proto.Unmarshal` lacks pre-allocation repeated-field caps. (History and querying imports only the narrower `promql`, `promql/parser`, `tsdb/chunkenc`, and `model/histogram` subpackages while keeping `internal/ingest` on incremental `protowire` so decode allocation-bomb protection remains intact.)
- **Option 2 - Import `github.com/prometheus/client_golang/exp/api/remote`:** Smaller dependency graph (~20 modules) with maintained PRW 1.0/2.0 structs, but resides under an experimental `exp/` package path and decodes via `proto.Unmarshal`, which lacks pre-allocation repeated-field caps against 2-byte repeated-message OOM payloads.
- **Option 3 - Generate Go structs with `protoc-gen-go` from vendored `.proto` files:** Keeps dependencies low, but requires maintaining `protoc`, `protoc-gen-go`, and `gogoproto`-stripping scripts and still needs a separate pre-validation pass to prevent `proto.Unmarshal` memory amplification.
- **Chosen - Direct streaming `google.golang.org/protobuf/encoding/protowire`:** Enforces all structural count and byte caps before allocation, avoids intermediate `prompb` struct trees, removes all `protoc` build tooling, keeps `internal/ingest` independent of `prompb`, and verifies wire parity across all decoded fields against upstream structs in `tools/relabeldiff`.

### Alternative B - Cardinality Tracking (Eager Per-Label Maps + Sketches vs Lazy Exact Aggregation + Decaying Overflow HLL)

- **Option 1 - Sketches only (HLL per metric and label):** Minimal memory, but cannot evaluate regex rules or detect label-drop series collisions accurately.
- **Option 2 - Bounded series index + eager per-`(metric, label)` value maps, per-label HLL, and Space-Saving top-K:** Allocates an estimated 300-400 MiB on wide 128-label metrics and drifts permanently after 20-minute window evictions because monotonic sketches cannot decrement.
- **Chosen - Bounded sharded series index + lazy exact per-label aggregation + decaying overflow HLL ring:** Zero steady-state per-label memory, exact sliding-window eviction, memoised `LabelList` summary, and decaying overflow estimation.

### Alternative C - Relabel Engine (Import `prometheus/prometheus/model/relabel` vs Pure-Go Engine + Differential Verification)

- **Option 1 - Import upstream `model/relabel` directly inside `internal/rules`:** `model/relabel.Process` operates on allocated `labels.Labels` per series with no per-rule drop attribution or collapse-cause tracking and cannot memoise `labeldrop`/`labelkeep` regex predicates on interned `uint32` `Catalogue` IDs (which `internal/rules/predict.go` relies on to achieve `69.21 ms` p95 `Predict` over `100,000` series in `v1.0.0-rc.7` `just bench-load`, `linux/arm64`, 8 vCPU).
- **Chosen - Pure-Go 5-action relabel engine in `internal/rules` verified differentially against upstream `model/relabel` in `tools/relabeldiff`:** Preserves interned-ID predicate memoisation and exact per-rule drop/collapse attribution while proving parity on 10,000+ test cases in CI.

### Alternative D - Authentication and Tenancy (Three-Scope Multi-Session Tokens vs One Shared Token)

- **Option 1 - Stateless three-scope capability tokens (Admin, Session Access, Session Ingest) over isolated sessions (chosen before [#117](https://github.com/rknightion/cardiscope/issues/117)):** Isolates teams on one host, but costs session create/list/delete, TTLs, per-session floors and pools, a session picker, per-incarnation cookie revocation, and a scoped authorisation check on every route. The owner ruled on 2026-12-07 that this tenancy is not needed: a team that wants separate data runs a separate instance.
- **Option 2 - User accounts and OIDC/RBAC:** Adds external IdP configuration, persistent state, and operator overhead out of proportion for an ephemeral preview tool.
- **Chosen - One optional shared token (Bearer, or HTTP Basic password on ingest only) with `HttpOnly; SameSite=Strict` cookie login for the UI, none on loopback:** One credential to configure in Alloy and share with reviewers, zero database, and the existing fail-closed, `Host`-guard, and CSRF defences unchanged. It gives up the write-only ingest token (see [Threat T4](#security-threat-table)).

### Alternative E - String Interning & Catalogue Concurrency (Monolithic Compacting Table vs Ref-Counted Sharded Value Table + Live Monotonic Structural IDs)

- **Option 1 - Single catalogue-wide `sync.RWMutex`:** Holding `RLock` during a prediction scan (estimated 50-150 ms under load) blocks all incoming writers under Go's writer-preferring `RWMutex`, stalling Alloy WAL shards.
- **Option 2 - Append-only unified `stringTable` with periodic compaction:** Forces stop-the-world cross-shard ID remapping, creates 2x transient heap spikes, and corrupts REST `metric_id`/`label_id` URLs.
- **Chosen - 16-shard `maphash` series index + live monotonic never-reused `uint32` structural IDs + 16-shard leaf-locked ref-counted `valueTable` + `purgeMu` barrier + memoised `Predict`/`LabelList` caches:** Reclaims churned strings immediately in O(1), avoids steady-state write-lock thrash via read-first probes, keeps REST IDs stable, and minimises writer lock contention.

### Alternative F - Web UI Stack (SPA Bundle vs Embedded `html/template` + Static Embedded CSS/JS)

- **Option 1 - React/TypeScript SPA:** Adds Node toolchain, npm lockfile supply-chain surface, and build complexity.
- **Option 2 - Inline `<style>` and `<script>` inside templates:** Forces `script-src 'unsafe-inline'` in CSP, weakening XSS defence-in-depth on untrusted exporter strings.
- **Chosen - Single Go binary using `go:embed` with `html/template` shell + static embedded `/assets/*` (`app.css`, `app.js`, `charts.js`, vendored `uPlot 1.6.32`, and self-hosted `.woff2` fonts):** Zero Node build step and strict CSP without `'unsafe-inline'`.

### Alternative G - Secondary Ingest (Active `/metrics` Scraping in v1 vs Exposition Paste Only)

- **Option 1 - Ship active HTTP scraping in v1:** Enables pulling `/metrics` URLs directly, but introduces SSRF surface (link-local metadata endpoints, internal port scanning, DNS rebinding, and additional TLS and auth configuration) before the core Remote-Write workflow is proven.
- **Chosen - Ship exposition text paste/upload in v1 and defer active scraping to post-v1 ([#16](https://github.com/rknightion/cardiscope/issues/16)):** Delivers offline testing and CUJ 3 without SSRF risk in v1, keeping the `pipeline.Batch` seam ready for the guarded post-v1 scraper specified in [Section 13](#13-ssrf-hardened-active-metrics-url-scraper-16-internalscrape).

### Alternative H - Sample History Storage Engine (Embedded Prometheus TSDB vs Parquet vs VictoriaMetrics / `tstorage` / KV vs In-RAM `ActiveHead` vs Spool-Backed Segmented `.csg` Store)

See [Research and Prototype Measurements](#research-and-prototype-measurements-measured-vs-estimated) for complete benchmark tables.

- **Option 1 - Embed `github.com/prometheus/prometheus/tsdb` (`v0.316.0`):** Measured `360.16 MiB` `HeapInuse` / `401.48 MiB` `VmRSS` at `250k` float series (storage alone, even with `WALSegmentSize = -1`), `247.80 MiB` `HeapInuse` / `391.99 MiB` `VmRSS` at `100k` native histograms, and `137.95 MiB` fixed RAM across `32` small sessions (`19.6x` the `ActiveSpool` prototype's `7.05 MiB`). Exceeded the pre-#117 `512 MiB` / `GOMEMLIMIT=400MiB` budget when combined with `Catalogue` and ingress pools, compiles `80` external modules (projected `~19.9-20.9 MiB`), and lacked O(1) per-session delete/purge (a pre-#117 requirement; reset still needs a fast wipe) without tombstone and compaction lag.
- **Option 2 - Pure-Go columnar Parquet (`github.com/parquet-go/parquet-go v0.33.0`):** Measured `2,027 ms` (`100k`) and `5,129 ms` (`250k`) filtered query latency due to lacking an inverted label index; fixed column schemas do not represent up to `128` dynamic UTF-8 labels or sparse native histograms without custom encoding; adds `+6.69 MiB`.
- **Option 3 - VictoriaMetrics `lib/storage` (`v1.157.0`), `nakabonne/tstorage`, `go.etcd.io/bbolt`, or `modernc.org/sqlite`:** Verified from upstream source that VictoriaMetrics converts Prometheus native histograms into classic `vmrange` label series on ingest rather than storing native histograms losslessly; `tstorage` lacks label-matcher indexing and native histograms; `bbolt` and `sqlite` lack Gorilla-XOR / native-histogram chunk compression and inverted label postings.
- **Option 4 - In-RAM 16-shard staggered `ActiveHead` with per-shard `.csg` files:** Prototype testing measured `158.52-177.70 MiB` `HeapInuse` on the `250k` mixed (80/20 float + native histogram) workload even with a pointer-free string slab, and sealing 16 independent shards per session creates `48` files per `15m` (`4,608` per `24h`), inducing cascading compaction write amplification.
- **Chosen - Spool-backed `ActiveSpool` (`s2`-framed `2m` tail) + range-partitioned canonical UTF-8 `.csg` v1 store reusing Prometheus `tsdb/chunkenc` + single-pass `15m` wall-clock epoch `L0 -> L1` merge:** Projected to fit within the pre-#117 `512 MiB` / `GOMEMLIMIT=400MiB` budget based on isolated prototype measurements (`14.94 MiB` `ActiveSpool` HeapInuse at `250k` mixed 80/20 on `GOMAXPROCS=2`; `7.05 MiB` across `32` sessions; `1.61 MiB` for `3,072` `O(1)` envelopes covering `25k` metrics; `5.12 B/sample` float density vs `6.48 B/sample` for TSDB; `18.81 ms` vs `46.63 ms` at `250k` series; `0.78-3.52 ms` measured `os.Remove` eviction), with fast reset (per-session purge/delete before #117) via ref-counted file unlink and bounded `2x` write amplification.

### Alternative I - Query Engine (Custom Selector-and-Function Subset vs Embedded `prometheus/promql`)

- **Option 1 - Custom pure-Go PromQL-subset parser and evaluator (zero new Go modules, projected `~9.6 MiB` binary):** Reimplementing PromQL parsing (UTF-8 quoting), `rate`/`increase` extrapolation, counter resets, `StaleNaN` lookback, and native histogram math (exponential `-4..8` schema reduction, `ZeroThreshold` widening, custom `-53` `histogram_quantile` and `histogram_fraction`) adds an estimated 5,000-8,000 LoC of complex numerical code before `v1.0.0` release, yet still lacks binary ratio expressions (`rate(errors[5m]) / rate(requests[5m])`).
- **Option 2 - Structured UI dropdown filter API only (no query language, projected `~9.6 MiB` binary):** Preserves zero new root dependencies, but gives up ad-hoc ratio queries and external Prometheus API tooling (rejected in [OQ3](#settled-scope-decisions)).
- **Chosen ([OQ3](#settled-scope-decisions)) - Embed `github.com/prometheus/prometheus/promql` (`v0.316.0`) over a memory-bounded, rule-aware `storage.Queryable`:** Adds `+4.25 MiB` measured prototype delta (see [Research and Prototype Measurements](#research-and-prototype-measurements-measured-vs-estimated)), provides upstream `prometheus/promql` and native histogram semantics, and reuses `promql/parser`, `tsdb/chunkenc`, and `model/histogram` from the same dependency tree.

### Alternative J - Query UI (Prebuilt Static SPA Consoles vs Embedded Workbench)

- **Option 1 - Embed Prometheus Mantine UI (`v3.16.0`), VictoriaMetrics `vmui` (`v1.157.0`), PromLens, or Perses:** Verified from primary sources: Prometheus Mantine UI injects inline `<script>` placeholders in `index.html` (violating strict CSP) and requires React/Vite/Node; `vmui` is an `833 KiB` Preact bundle tailored to MetricsQL with no native histogram storage or `cardiscope` auth/CSRF/theme integration; PromLens is archived (`2026-07-10`); Perses is a full React platform. Browser-side SQL/WASM engines (such as DuckDB-Wasm) would also require multi-MiB WASM bundles and relaxing CSP with `'wasm-unsafe-eval'`.
- **Chosen - Extend `cardiscope`'s embedded static UI (`internal/web`) with vendored `uPlot`:** Zero Node build step, preserves strict CSP without `'unsafe-inline'`, and reuses the existing auth, CSRF handling, and `--t2o-*` themes directly.

### Alternative K - Vendored Charting Library (`uPlot` vs `Chart.js` vs `Apache ECharts` vs `Lightweight Charts` vs Hand-Rolled Canvas)

- **Option 1 - `Chart.js v4.6.2` (`~195 KiB` + time-axis adapter) or `Apache ECharts 6.1.0` (`488-698 KiB` minified):** Larger bundles (`3.8x-13.5x` `uPlot`); `Chart.js` requires an additional time-axis adapter.
- **Option 2 - `TradingView Lightweight Charts v5.3.0` (`~44 KiB`):** Built for financial OHLC candlesticks rather than multi-series Prometheus legends and metric histograms.
- **Option 3 - Hand-rolled Canvas 2D:** Zero third-party JS, but duplicates axis scaling, device-pixel-ratio scaling, brush zoom, crosshair synchronisation, and legend formatting.
- **Chosen - Vendor `uPlot 1.6.32` (MIT, `51,081 B` JS + `1,857 B` CSS = `51.7 KiB` minified uncompressed):** Time-series charting engine used by Grafana, Prometheus Mantine UI, and VictoriaMetrics `vmui`; source-audited as compliant with `style-src 'self'` without `'unsafe-inline'`.

### Alternative L - Sizing One Workspace at `1M` Series (#117)

- **Default cap: keep `250,000` and let operators raise it, vs default `1,000,000`:** Keeping `250k` needs no new memory work, but the owner ruled the default to `1M` so one workspace holds what the old global cap allowed. Chosen: `1M` default, landed last in the build plan after it is measured.
- **`Predict` at `1M`: incremental per-series prediction, background recompute that serves the last result, more catalogue shards, or a parallel per-shard pass with a churn interval:** Incremental prediction must undo collapse accounting on eviction and rule changes, a large rewrite of verified code. Background-only recompute leaves rule edits stale. More shards change every catalogue lock path. A hybrid (rule edits recompute at once, series churn recomputes in the background) keeps rule edits as slow as one pass; the `15s` churn interval already gives most of its CPU saving. Chosen: parallel evaluation with a serial fold plus the `15s` interval for series-only changes, because it reuses the verified serial accounting and shortens rule edits to an estimated `~0.25-0.35 s`, inside the `< 500 ms` gate the owner set for `1M` (settled decision 5 in [Single Workspace (#117)](#single-workspace-117)).
- **Spool at `1M`: shard the spool by series hash into several spools, vs scale the rotation triggers with `max_series`:** Sharded spools keep the measured per-spool size but write several `L0` per interval with overlapping metric ranges, which breaks the `<= 96` `L1` bound and widens every query's merge. Chosen: scaled triggers and more seal partitions, which keep one `L0` per spool.
- **Reset: clear everything, keep everything except data, or keep work but turn forwarding off:** Clearing rules loses the review's work; keeping `enforce_forwarding` would forward the next sender under rules written for the previous one. Chosen: keep rules, `included_dpm`, interval targets, and cookies; set `enforce_forwarding` to `false`.

---

## Non-Functional Requirements

- **Memory targets:** Post-GC `HeapInuse < 100 MiB` at `100,000` active series (~10 labels/series), gated by `TestBudget100k` (`Catalogue`-only) and `TestCombinedBudget100k` (`Catalogue + history.Store` with `1h` retention enabled). Container cgroup `anon` plus `kernel` `<= 2 GiB` at `1,000,000` mixed series with concurrent ingest and queries under `GOMEMLIMIT=1600MiB` (estimate), measured first by `TestBudget1M` and verified in the owner-run `1M` container soak (see [OQ7](#settled-scope-decisions)).
- **Latency and throughput targets (`just bench-load`, and `just bench-load-1m` for `1M`):** `p95 < 250 ms` for rule prediction over `100,000` active series on 2 vCPU, and `p95 < 500 ms` over `1,000,000` series with `4` workers (owner ruling 2026-12-07); sustained `>= 50,000 samples/s` PRW 2.0 ingest throughput on 2 vCPU with `1h` history enabled, and `>= 66,667 samples/s` at `1M` series on 4 vCPU (checked by the owner-run soak); interactive single-metric PromQL range queries `< 250 ms` p95 over `1h` and `< 500 ms` p95 over `24h` (`<= 96` coalesced `L1` blocks on ~200-metric workloads).
- **Binary size target (enforced by `just build`):** Static `CGO_ENABLED=0` binary `<= 25 MiB` (adding ~200-350 KiB for vendored `uPlot 1.6.32` and self-hosted `.woff2` fonts on top of the ~15.25 MiB `M11` binary, leaving > 9 MiB of headroom).
- **Availability and shutdown:** `SIGINT`/`SIGTERM` transitions `/readyz` and `/api/v1/write` to `503` for `-shutdown-drain-delay`, cancels active query contexts immediately before `5s` graceful HTTP shutdown, and wipes scratch history before exiting. Scratch-disk degradation keeps `/readyz` `200 OK` so cardinality preview and rule export continue uninterrupted.
- **Accessibility and theme parity:** Embedded desktop UI (including `uPlot` charts and keyboard-navigable legend/table readouts in `M12`) meets WCAG 2.1 AA contrast in both light and dark themes, supports full keyboard navigation, and pairs every semantic status colour with a distinct shape and word (desktop-only scope; mobile layouts and screen-reader-specific work are out of scope per owner ruling).

---

## Additional Resources

- [Prometheus Remote-Write 2.0 Specification (`v2.0-rc.6`)](https://github.com/prometheus/docs/blob/main/docs/specs/prw/remote_write_spec_2_0.md)
- [Prometheus Remote-Write 1.0 Specification (`v1.0`)](https://github.com/prometheus/docs/blob/main/docs/specs/prw/remote_write_spec.md)
- [Prometheus HTTP API v1 Specification (`v3.16.0`)](https://github.com/prometheus/prometheus/blob/v3.16.0/docs/querying/api.md)
- [Prometheus `model/relabel` Reference (`v3.16.0`)](https://github.com/prometheus/prometheus/blob/v3.16.0/model/relabel/relabel.go)
- [Prometheus `tsdb/chunkenc` Reference (`v3.16.0`)](https://github.com/prometheus/prometheus/tree/v3.16.0/tsdb/chunkenc)
- [uPlot Time-Series Charting Library (`1.6.32`, MIT)](https://github.com/leeoniya/uPlot/tree/1.6.32)
- [Hanken Grotesk Typeface (SIL OFL 1.1)](https://github.com/marcologous/hanken-grotesk)
- [JetBrains Mono Typeface (SIL OFL 1.1)](https://github.com/JetBrains/JetBrainsMono)
- [Grafana Alloy `prometheus.remote_write` Reference (`v1.22.0`)](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/prometheus.remote_write.md)
- [Grafana Alloy `prometheus.relabel` Reference (`v1.22.0`)](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/prometheus.relabel.md)
- [Grafana Cloud Adaptive Metrics Rule Schema (`v0.4.0`)](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/docs/resources/rule.md)
- [Grafana Cloud Fleet Management Pipelines](https://grafana.com/docs/grafana-cloud/send-data/fleet-management/)
- [Grafana Cloud Active Series and DPM Billing](https://grafana.com/docs/grafana-cloud/cost-management-and-billing/understand-your-invoice/metrics-invoice/)
- [Maintainer Shared CI and Privacy Hub (`rknightion/.github`)](https://github.com/rknightion/.github)
- [cardiscope Repository Scaffold (`README.md`)](https://github.com/rknightion/cardiscope/blob/main/README.md)
- [cardiscope Security Policy (`SECURITY.md`)](https://github.com/rknightion/cardiscope/blob/main/SECURITY.md)

---

## Future Improvements

Post-v1 backlog items (distinct from the pre-v1.0.0 `M12` frontend redesign, which now covers [#17](https://github.com/rknightion/cardiscope/issues/17) self-hosted fonts and visual design pass):

1. **v2 In-Flight Rule Enforcement and Remote-Write Forwarding ([#14](https://github.com/rknightion/cardiscope/issues/14)):** Designed in [Section 12](#12-in-flight-rule-enforcement-modeenforce-and-remote-write-forwarding-internalforward-internalrules-14) and [Post-v1 Plan: #14](#post-v1-plan-14-in-flight-rule-enforcement-and-remote-write-forwarding). Implement `ModeEnforce` in `internal/rules` and a synchronous PRW 2.0 and 1.0 `RemoteWriteForwarder` in `internal/forward` behind `internal/pipeline.Forwarder` (reusing retained float, native histogram, and exemplar slices) so `cardiscope` can act as an opt-in inline filter proxy during onboarding cutovers.
2. **Active `/metrics` URL Scraper (SSRF-Hardened, [#16](https://github.com/rknightion/cardiscope/issues/16)):** Designed in [Section 13](#13-ssrf-hardened-active-metrics-url-scraper-16-internalscrape) and [Post-v1 Plan: #16](#post-v1-plan-16-ssrf-hardened-active-metrics-url-scraper). Pull-mode one-shot and interval scraping reusing `internal/ingest/exposition.go`, guarded by private-CIDR / link-local egress policy, DNS-rebind protection, and opt-in host allowlists.
3. **Logarithmic 2D Native Histogram Canvas Heatmaps:** Add full time-by-bucket logarithmic 2D heatmaps for native histograms beyond the v1 scalar trend + per-series bucket bar/table view. (Self-hosted Hanken Grotesk and JetBrains Mono `.woff2` fonts and `font-src 'self'` CSP, tracked in [#17](https://github.com/rknightion/cardiscope/issues/17), are now delivered in `M12`.)
4. **Offline Catalogue Snapshots ([#18](https://github.com/rknightion/cardiscope/issues/18)):** Designed in [Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot) with its [#18 Build Plan](#18-build-plan-offline-catalogue-snapshots). Exact export of the workspace's captured series set to a versioned file the operator keeps, and import into any `cardiscope` as a read-only workspace, for offline rule review beyond exposition paste and Markdown summaries.
5. **Per-Metric Overflow Sampling ([#19](https://github.com/rknightion/cardiscope/issues/19)):** Designed in [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue) and [#19 Build Plan](#19-build-plan-per-metric-overflow-sampling): a per-metric series cap (`-max-series-per-metric-percent`), bounded decaying overflow sketches for the top offending metrics, and loud UI overflow that names the flag to raise.
6. **Optional YAML Config File and OTLP/HTTP Self-Telemetry:** Add `-config` YAML loading or OTLP/HTTP metric push if operator feedback requests them beyond CLI flags, env vars, and `/metrics` scraping.
7. **Additional Emitters ([#21](https://github.com/rknightion/cardiscope/issues/21), designed in [Section 10](#10-opentelemetry-collector-and-terraform-emitters-21-internalemit)):** OpenTelemetry Collector `filter`/`transform` processor YAML emitter and Terraform `grafana-adaptive-metrics_rule` HCL emitter.
8. **Kubernetes Deployment Manifests / Helm Chart:** Deferred per [#13](https://github.com/rknightion/cardiscope/issues/13) (Kubernetes/Helm priority question) until real container deployments identify concrete requirements. Native TLS listener support (`-tls-cert`, `-tls-key`, [#22](https://github.com/rknightion/cardiscope/issues/22)) is specified in [Section 11](#11-native-tls-listener-support-22-cmdcardiscope-internalconfig).
9. **Runtime Per-Metric Cap Change:** Let `PATCH /api/v1/workspace` raise the per-metric share of [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue) without a restart, which today clears captured data and rules. Not built: the owner ruled on 2026-12-07 that the cap is a flag and environment variable only.

---

## Detailed Implementation Plan

> The `M9`-`M12`, `#21`, `#22`, `#14`, and `#16` plans below record how those features were built under the multi-session model; their file lists, session names, and `/api/v1/sessions/{id}` paths are historical. [#117 Build Plan](#117-build-plan-single-workspace-before-v100) supersedes them where they conflict.

### Existing Repository State

The repository `main` branch (`v1.0.0-rc.7`, commit `392ebd0`) already implements and tests `M1`-`M3` and `M5`-`M8` (`M4` was dropped when runtime redaction was removed): `internal/{config,pipeline,ingest,catalogue,rules,emit,session,api,web,selfobs,version}`, `cmd/cardiscope`, `tools/relabeldiff`, `test/e2e`, `examples/`, `Dockerfile`, `.goreleaser.yaml`, `justfile`, and GitHub Actions CI. Measured `v1.0.0-rc.7` baseline (`linux/arm64`, 8 vCPU Neoverse-N2, Go `1.27.4`, `just build </dev/null` and `just bench-load </dev/null` on `100,000` series with ~10 labels/series and 200 metrics): `9.31 MiB` static `CGO_ENABLED=0` binary, `25.28 MiB` post-GC `HeapInuse`, `69.21 ms` p95 `Predict` latency, and `498,993 samples/s` PRW 2.0 ingest throughput.

**Milestone Issues and Frontend Redesign:** All open questions for `M9`-`M11` (`OQ3`-`OQ7`) were ruled by the owner on 2026-12-04 ([Settled Scope Decisions](#settled-scope-decisions)), and the implementation issues are filed under [#15](https://github.com/rknightion/cardiscope/issues/15) (metric sample history, charts, and querying): [#46](https://github.com/rknightion/cardiscope/issues/46) (`M9`), [#47](https://github.com/rknightion/cardiscope/issues/47) (`M10`), and [#48](https://github.com/rknightion/cardiscope/issues/48) (`M11`). On 2026-12-04 the owner approved the full desktop frontend redesign for [#49](https://github.com/rknightion/cardiscope/issues/49) (`M12`, also covering [#17](https://github.com/rknightion/cardiscope/issues/17) self-hosted fonts and visual pass) and brought `M12` into the pre-v1.0.0 run; v1.0.0 release PR [#28](https://github.com/rknightion/cardiscope/pull/28) remains held until `M12` and the owner-run container soak complete (a `1,000,000`-series single-workspace soak since [#117](https://github.com/rknightion/cardiscope/issues/117)).

### Milestone Sequence

Three sequential backend and verification milestones (`M9`-`M11`) deliver scratch-disk sample history, PromQL querying, rule overlays, Overview retention status, combined load gates, and live Alloy E2E verification, followed by `M12` for vendored charting and UI layout. Every milestone must compile with `CGO_ENABLED=0` across all five GoReleaser targets (`linux/{amd64,arm64}`, `darwin/{amd64,arm64}`, `windows/amd64` in CI/GoReleaser; local gates verify the `darwin` and `windows` build-tag splits), pass `just check </dev/null`, and uphold fail-closed security invariants with no dependency on later milestones.

| Milestone | Status | Summary |
| :--- | :---: | :--- |
| `M1`-`M3`, `M5`-`M8` | Complete (`v1.0.0-rc.7`) | Config, 5-stage pipeline, PRW 2.0/1.0 and exposition ingest, sharded `Catalogue`, Rule IR and Alloy/Adaptive Metrics/Markdown emitters, multi-session three-scope auth and CSRF, JSON API v1, 5-tab Web UI, `/metrics`, `tools/relabeldiff`, `test/e2e`, fuzzers, and `loadbudget` tests. (`M4` dropped.) |
| `M9` | Filed ([#46](https://github.com/rknightion/cardiscope/issues/46), `#15` part 1) | Shared `internal/limit`, history config and `model/histogram` ingest decode (existing 2-pool `Pool A`/`Pool B`), `Catalogue.RecordWithAdmissions`/`HasSeries`, `internal/history` (`ActiveSpool` + canonical UTF-8 `.csg` v1 + wall-clock `15m` `L0 -> L1` merge + unified lockfile/sentinel/`O_NOFOLLOW` wipe + unified `HistoryDiskBudget`), session/shutdown/selfobs wiring, `README.md`/`SECURITY.md`, and `just build` `<= 25 MiB` check. |
| `M10` | Filed ([#47](https://github.com/rknightion/cardiscope/issues/47), `#15` part 2) | Exported `rules.EvalWorkspace` and static provenance helpers, `internal/query` (`promql.Engine`, resident `QueryMemPool`, `RuleOverlayQueryable`, `promql/parser` wrapper), Prometheus HTTP API v1 subset + `/prom/` origin/CSRF guard + `POST /history/series`, query `/metrics`, and `tools/relabeldiff` PromQL differential tests. |
| `M11` | Filed ([#48](https://github.com/rknightion/cardiscope/issues/48), `#15` part 3) | Overview effective-retention status banner, `Dockerfile` `/var/lib/cardiscope` build-stage setup, combined 100k load gates (`internal/session/budget_test.go`), and live Alloy native-histogram/exemplar E2E. |
| `M12` | Approved ([#49](https://github.com/rknightion/cardiscope/issues/49), [#17](https://github.com/rknightion/cardiscope/issues/17)) | `M12-A` metrics `outcome` filter and `affecting_rules` API; `M12-B` vendored `uPlot 1.6.32`, bundled Hanken Grotesk & JetBrains Mono `.woff2` fonts, `font-src 'self'` CSP, static CSP audit, and `Dockerfile`/GoReleaser licence packaging (`Apache-2.0 AND MIT AND OFL-1.1`); `M12-C` full approved desktop UI redesign, `charts.js`, preserved v1 features, and real-browser `securitypolicyviolation` + dual-theme visual verification. |

#### M9 Execution Specification (Storage Engine, Ingest Extensions, and Session Integration)

1. **Config (`internal/config/config.go`):**
   - Add exported fields on `Config`: `DataDir string`, `HistoryRetention time.Duration`, `HistoryMaxDiskBytes int64`, `HistoryMaxDiskSet bool` (set from both `applyEnv` via a new `envInt64` helper and CLI `fs.Visit`; existing local `setFlags` handles explicit `-history-retention=0s`). Update `Defaults()`.
   - Keep existing `CompressedPoolGlobal` (`16 << 20`), `CompressedPoolPerSession` (`8 << 20`), `DecodedPoolGlobal` (`48 << 20`), and `DecodedPoolPerSession` (`32 << 20`); add `MaxBatchBytes = 32 << 20`, the Section 9 native-histogram/exemplar decode constants, and the Section 9 `History*` storage/retention/disk constants (`DefaultHistoryRetention = time.Hour`, `MinHistoryRetention = 5 * time.Minute`, `MaxHistoryRetention = 24 * time.Hour`, `DefaultHistoryMaxDiskBytes = 10 << 30`, `MinHistoryMaxDiskBytes = 64 << 20`, `MaxHistoryMaxDiskBytes = 100 << 30`, `HistorySpoolInterval = 2 * time.Minute`, `HistorySpoolMaxBytes = 16 << 20`, `HistoryMaxPendingSpools = 2`, `HistoryCoalesceSpan = 15 * time.Minute`, `HistorySubBlockMaxSeries = 512`, `HistorySubBlockMaxBytes = 128 << 10`, `HistoryChunkMaxSamples = 120`, `HistoryTier1MaxLabelValues = 256`, `HistoryTmpfsDefaultCapBytes = 64 << 20`, `HistoryMaxConcurrentSeals = 2`, `HistoryMaxOOOWindow = 30 * time.Minute`, `HistoryMaxFutureSkew = 10 * time.Minute`, `HistoryENOSPCBackoff = 30 * time.Second`).
   - Reject `< 0s`, `> 0s and < 5m`, and `> 24h` for `-history-retention`; allow `-history-retention=0s` even if `-data-dir` is empty; validate `-history-max-disk-bytes` in `[64 MiB, 100 GiB]`.
2. **Shared concurrency and memory pools (`internal/limit`):**
   - Move `CountSemaphore`, `BytePool`, `ErrPoolExhausted`, and `ErrPoolLimitExceeded` from `internal/ingest/semaphore.go` into stdlib-only `internal/limit` and delete `internal/ingest/semaphore.go` outright (updating `internal/ingest` callers and tests, and reusing directly in `internal/api` and `M10` `internal/query`). Add `(*BytePool).TryAcquire(sessionID string, n int64) error` (non-blocking extra reservation) and `(*BytePool).ReleasePartial(sessionID string, delta int64)` (shrinking a held permit post-Stage-2).
   - Keep the existing two ingress pools: Pool A (`16 MiB` global / `8 MiB` per session; released immediately after `snappy.Decode` on PRW and after Stage 2 parsing on exposition) and Pool B (`48 MiB` global / `32 MiB` per session; acquired for `decodedLen` on PRW or raw body size on exposition, extended via `ReserveExtra` if packed expansion exceeds initial permits, shrunk down to `EstBatchBytes` once `decoded = nil` post-Stage-2, and held through Stage 5 via `defer`).
3. **Pipeline and ingest wire decoding (`internal/pipeline`, `internal/ingest`):**
   - Add `FloatSample`, `HistogramSample` (wrapping `*histogram.Histogram` / `*histogram.FloatHistogram`), `Exemplar`, slice references on `SeriesRecord`/`Batch`, and `RecordResult.HistorySamplesDroppedOutOfWindow uint64`.
   - Preserve existing exported decoder signatures (`DecodePRW2`, `DecodePRW1`, `ParseExposition`) and add pure `DecodeOptions{RetainSamples bool, MaxBatchBytes int64, ReserveExtra func(delta int64) error}` with companions `DecodePRW2WithOptions`, `DecodePRW1WithOptions`, and `ParseExpositionWithOptions` (returning `EstBatchBytes int64` on `DecodeResult` and alongside `*pipeline.Batch` on exposition). Wire `RetainSamples: histMgr.Enabled()` through `ingest.Options` and `api.Options`.
   - Estimate Go-heap bytes during Stage 2 as `32 B/LabelPair + copied UTF-8 string bytes + 96 B/SeriesRecord + 24 B/FloatSample + (160 + 16*buckets + 8*spans) B/HistogramSample + (64 + labels) B/Exemplar`. Exceeding `MaxBatchBytes` (`32 MiB`) returns `ErrBatchTooLarge` mapped to non-retryable `413 Content Too Large`; `limit.ErrPoolExhausted` / `limit.ErrPoolLimitExceeded` from `ReserveExtra` releases any acquired permits and maps to `429 Too Many Requests` with `Retry-After: 1` (and PRW 2.0 `Written: 0` headers).
   - Decode `Histogram` (PRW 2.0 `TimeSeries.3`, PRW 1.0 `TimeSeries.4`) and `Exemplar` (PRW 2.0 `TimeSeries.4`, PRW 1.0 `TimeSeries.3`) incrementally via `protowire` per upstream `prompb/types.proto` and `prompb/io/prometheus/write/v2/types.proto` (matching exact field tags: `9=negative_deltas`, `10=negative_counts`, `11=positive_spans`, `12=positive_deltas`, `13=positive_counts`, `14=reset_hint`, and `17=start_timestamp` on PRW 2.0 only; float mode set only when any of tags `2, 7, 10, 13` appear on wire, rejecting mixes with integer tags `1, 6, 9, 12`). Call `h.Validate()` / `fh.Validate()` per histogram unconditionally even when `RetainSamples == false`, rolling back `Batch` payload slices on per-series validation failure while keeping whole-request aggregate counters monotonic.
   - Parse and validate OpenMetrics `1.0.0` (`application/openmetrics-text`) trailing `# {labels} value [timestamp]` exemplars (`<= 32` labels, `<= 512` bytes); trailing `#` exemplars on Prometheus `0.0.4` (`text/plain`) sample lines fail parsing with `400` per upstream `expfmt` parity. Update `internal/ingest/fuzz_test.go` to exercise `RetainSamples: true`.
4. **Catalogue seams (`internal/catalogue/catalogue.go`):**
   - Add `RecordWithAdmissions(ctx context.Context, eval pipeline.EvaluatedBatch, fwd pipeline.ForwardResult) (pipeline.RecordResult, []bool, error)`: returns `admitted[i] == false` if label normalisation fails, the series routes to HLL overflow, or an unseen stale-only (`!HasNonStale && LastIsStale`) series arrives; returns `true` for captured series, updates/deletions of an existing series, and short-lived `[sample, StaleNaN]` series when not at `cap_reached`.
   - Add `HasSeries(labels []pipeline.LabelPair) bool` calling `normaliseLabels` and `hashLabels` under `purgeMu.RLock() -> seriesShard.RLock() -> valueShard.mu.RLock()` (via `values.lookupEqual`, then sequential `metaMu.RLock()` for label-name comparison).
5. **History storage engine (`internal/history`) - exact `.csg` v1 framing and cross-milestone Go API:**
   - **Little-endian `.csg` v1 layout:**
     - `Header (16 B)`: `Magic "CSG1"` (`4 B`) | `Version = 1` (`uint16`) | `Flags` (`uint16`: bit `0` = `L1` coalesced) | `segmentSeq` (`uint64`).
     - `Metric Sub-Blocks` (metrics grouped and sorted lexicographically by `__name__`; series within each metric sorted by canonical UTF-8 `labels.Compare`, giving `(__name__ asc, labels.Compare asc)`; split whenever `seriesCount >= 512` OR uncompressed sub-index `>= 128 KiB`, allowing a single wide series > `128 KiB`):
       1. Raw `chunkenc` payloads (`EncXOR`, `EncXOR2`, `EncHistogram`, `EncHistogramST`, `EncFloatHistogram`, `EncFloatHistogramST`), split at `<= 120` samples/chunk, with no per-chunk CRC32C.
       2. `Zstd Sub-Index` (max decoded `4 MiB`, Castagnoli CRC32C in TOC): sorted local symbol table (`symCount uint32`, `[off, len]` pairs, UTF-8 byte slab) and fixed-width series descriptors (`lastTimestampMs int64`, label `symID` slice ref, chunk descriptor slice `{enc uint8, off uint32 /* relative to subBlockRef.chunksOff */, len uint32, minTS int64, maxTS int64}`, optional latest exemplar `{ts int64, val float64, labelSymIDs}`).
     - `Zstd Segment Inverted Postings` (write cap `2 MiB`, read cap `4 MiB`, CRC32C in footer): Tier-1 `labelName -> []metricOrd` for all labels plus exact `(labelName, labelValue) -> []metricOrd` only for labels with `<= 256` distinct values in the segment.
     - `Zstd Metric Directory TOC` (write cap `3.5 MiB`, read cap `4 MiB`, CRC32C in footer): `metricCount uint32`, sorted entries `{name, minTS, maxTS, seriesCount, []subBlockRef{subIdxOff uint64, subIdxLen uint32, subIdxCRC uint32, chunksOff uint64, chunksLen uint64}}`.
     - `Footer (36 B)`: `tocOff uint64` | `tocLen uint32` | `tocCRC uint32` | `postOff uint64` | `postLen uint32` | `postCRC uint32` | `Magic "CSG1"` (`4 B`).
   - **`ActiveSpool` and coalescing invariants:** `ActiveSpool` frames (`SERIES_DEF`, `FLOAT` `21 B`, `FLOAT_ST` `29 B`, `HIST`, `EXEMPLAR`) flush self-contained `s2` blocks and advance `publishedOffset atomic.Int64`. Intra-spool duplicate timestamps resolve by `intraSegmentAppendOrder` during spool scan and range-partitioned sealing; `L0 -> L1` coalescing merges contiguous `segmentSeq` batches inside wall-clock `floor(spoolCreatedAt / 15m)` epochs (`L1.segmentSeq = max(input.segmentSeq)`). When `!fwd.Accepted && fwd.Retryable`, `(*SessionStore).Record` skips writes. Every scratch file shares ref-counted `fileRef` + `HistoryDiskBudget`: `Record` (and `fileRef.Release()`) updates global and per-session byte reservations/deductions via **atomic counters only** (taking no `HistoryDiskBudget` mutex while holding `session.metaMu`), while background eviction follows strict lock order `HistoryDiskBudget.mu -> session.metaMu`.
   - **Exported Go API (`internal/history`, complete M9 -> M10/M11 contract so M10 and M11 never touch `guarded-path` `internal/history/`):**
     - `type ManagerOptions struct { Config config.Config; Observer selfobs.HistoryObserver; Logger *slog.Logger; Now func() time.Time }`
     - `NewManager(opts ManagerOptions) (*Manager, error)` (returns `(*Manager, nil)` in disabled mode when retention `== 0s` or unset default temp dir is unwritable; verifies leaf `O_NOFOLLOW` + `fstat` and `<temp>/cardiscope-uid-<euid>` ownership/`0700` before `os.OpenRoot`; on default temp dir creates `run-<uuid>/` (`0700`), acquires exclusive non-blocking `.cardiscope.lock` **first**, writes `.cardiscope-scratch` **second**, and then sweeps dead `run-*` siblings closing `.cardiscope.lock` before removal; on explicit `-data-dir` acquires `.cardiscope.lock` **first** before checking/writing `.cardiscope-scratch` and wiping/creating `sessions/`; clamps free space and Linux `tmpfs`, and starts background seal/coalesce/reap workers stopped cleanly by `Close()`).
     - `(*Manager).Enabled() bool`, `(*Manager).OpenSession(uid string) (*SessionStore, error)` (`nil, nil` when disabled), `(*Manager).SessionStatus(s *SessionStore, now time.Time) Status` (handles `s == nil`, returning `degraded_disk_error: "dir_unwritable"` or `"disabled"` cleanly), `(*Manager).Stats() ManagerStats` (`DiskUsedBytes`, `DiskCapBytes`, `ActiveBufferBytes`), `(*Manager).Close() error`.
     - `(*SessionStore).Record(ctx context.Context, eval pipeline.EvaluatedBatch, fwd pipeline.ForwardResult, admitted []bool) (droppedOOW uint64)`, `(*SessionStore).ForceSeal(ctx context.Context) error` (for deterministic sealing in `M11` `TestCombinedBudget100k`), `(*SessionStore).Snapshot(mint, maxt int64) (*ReadSnapshot, error)`, `(*SessionStore).Purge()`, `(*SessionStore).Close()`.
     - `ReadSnapshot` exported methods for `M10` `internal/query`: `Release()`, `EffectiveRetentionStartMs() *int64`, `Warnings() []string`, `MetricNames(ctx context.Context, matchers []Matcher, mem *limit.BytePool, sessionID string) ([]string, error)`, `ScanSeries(ctx context.Context, req ScanRequest, onSeries func(SeriesHeader, ChunkRef) error) error` (streaming metric-by-metric in `(__name__ asc, labels.Compare asc)` order directly from `.csg` sub-blocks via a query-scoped `SegmentReader` capped at `<= 8` open FDs - already strict `labels.Compare` order for single-metric scans, and driving `O(limit)` pagination for `POST /history/series`; multi-metric PromQL `Select(sortSeries=true, ...)` merges/sorts into strict `labels.Compare` order inside `internal/query`), `ReadChunks(ctx context.Context, ref ChunkRef, mem *limit.BytePool, sessionID string) ([]ChunkSlice, error)`, and `ReadLatestPayload(ctx context.Context, ref ChunkRef, mint, maxt int64) (LatestPayload, error)` (for lazy `POST /history/series` page reads).
     - OS primitives (Linux, `darwin`, and Windows only) using `golang.org/x/sys/unix` and `golang.org/x/sys/windows` across `fs_unix.go` (`//go:build linux || darwin`, `Flock`, leaf `O_NOFOLLOW`/`fstat`, `euid`), `fs_statfs_linux.go` (`//go:build linux`, `unix.Statfs` + `TMPFS_MAGIC`), `fs_statfs_darwin.go` (`//go:build darwin`, `unix.Statfs`), and `fs_windows.go` (`//go:build windows`, `windows.LockFileEx`, `windows.UnlockFileEx`, `windows.GetDiskFreeSpaceEx`).
6. **Wiring, lifecycle, observability, build gate, and docs:**
   - `cmd/cardiscope/main.go`: construct `metrics` (`*selfobs.Metrics`) with forward-declared `var histMgr *history.Manager` gauge callbacks **before** calling `history.NewManager` and **before** `lc.Listen` (fail-closed before binding sockets); register `defer histMgr.Close()` immediately after `NewManager` and before `defer store.Close()` so LIFO runs `store.Close()` then `histMgr.Close()` after `srv.Shutdown` (and cleans up scratch on bind failure); pass `histMgr` via `session.StoreOptions.History` (existing tests with `opts.History == nil` stay disk-free) and `RetainSamples: histMgr.Enabled()` into both `ingest.Options` and `api.Options`; cancel `http.Server.BaseContext` strictly **after** `drainTimer` completes and immediately before `srv.Shutdown`.
   - `internal/session/store.go`: add `Session.recordMu`, `Session.Recorder()`, `Session.Close()` (wired into `Delete`, `cleanupRemoved`, and `Close`), acquire `recordMu.Lock()` and call `s.History.Purge()` inside `Session.Purge()`, degrade gracefully to `History == nil` if `OpenSession` returns an error in `NewStore` or `Store.Create`, and route both `ResolveIngest` and `api.routeIngestExposition` through `sess.Recorder()`.
   - `internal/selfobs`: add narrow `HistoryObserver` interface (`ObserveSegmentSealed(reason string)`, `ObserveEviction(reason string, n uint64)`, `ObserveDiskError(op string)`, `ObserveSamplesDropped(reason string, n uint64)`) for the 4 history counter families, and add 3 gauge callbacks on `MetricsOptions` (`HistoryDiskUsedBytes`, `HistoryDiskCapBytes`, `HistoryActiveBufferBytes func() int64`).
   - `LOOP.md`: add `internal/history/` to `guarded-paths`.
   - `justfile`: add POSIX-portable `CGO_ENABLED=0` static binary size check (`wc -c < 'bin/{{ binary }}'` `<= 26214400` bytes = `25 MiB`) to `just build`.
   - `README.md`: document the 3 new history flags (`16` total CLI flags), default `1h` ephemeral scratch-disk history, `-history-retention=0s` diskless mode, and container volume/`tmpfs` deployment guidance.
   - `SECURITY.md`: update the data-handling section for ephemeral scratch-only history wiped on startup, graceful shutdown, purge, and delete (`-history-retention=0s` diskless option).
   - `cmd/cardiscope/main_test.go`: use `time.Now()` timestamps and isolated `t.TempDir()` `-data-dir` paths for new history startup/wipe tests (existing tests use 2023 timestamps).
7. **M9 Exit Gate:**
   - `just check </dev/null` (including `<= 25 MiB` static binary check and `-race`), `just tools-check </dev/null` (PRW 2.0/1.0 native-histogram and exemplar parity + OpenMetrics exemplar parity), `just fuzz </dev/null` (3 ingest fuzz targets with `RetainSamples: true`), and `CGO_ENABLED=0` cross-compile checks (`GOOS=darwin GOARCH=arm64`, `GOOS=windows GOARCH=amd64`).
   - Unit and `-race` tests detect no data races under concurrent ingest, seal, coalesce, evict, purge, and delete, and verify: `StaleNaN`, OOO, duplicates, zero-timestamp, `NaN`/`+Inf`/`-Inf`, schema `-4..8` and `-53` changes, float/histogram `StartTimestampMs`, and latest exemplars survive `Catalogue` `activeWindow` expiry; `.csg` corruption (bad CRC32C and oversized Zstd sections) skips cleanly with `disk_errors_total{op="read"}`; explicit unwritable, symlink, or foreign non-empty `-data-dir` fails closed without deleting files; `<temp>/cardiscope-uid-<euid>` ownership/mode check, dead-sibling `run-*` sweep, and graceful shutdown wipe succeed; `tmpfs` and `80%` free-space clamping work; simulated `ENOSPC`/`EIO` and unwritable default temp dir keep `/api/v1/write` returning `204` and `/readyz` returning `200`; per-series invalid native histograms return `400` without truncating; `-history-retention=0s` creates no scratch directory, keeps `Session.History == nil`, and writes zero `.csg` files.

#### M10 Execution Specification (PromQL Query Engine, Rule Overlay, and HTTP API)

1. **Config (`internal/config/config.go`):**
   - Add exported PascalCase query safety constants: `MaxQueryBodyBytes = 64 << 10`, `MaxQueryGetBytes = 16 << 10`, `MaxConcurrentQueries = 4`, `QueryMemPoolGlobalBytes = 32 << 20`, `QueryMemPoolSessionBytes = 24 << 20`, `QueryMaxOpenFDs = 8`, `QueryTimeout = 15 * time.Second`, `QueryLookbackDelta = 5 * time.Minute`, `QueryMaxSamples = 1_000_000`, `QueryMaxHistogramBuckets = 2_000_000`, `QueryMaxSteps = 1_200`, `QueryDefaultSeriesLimit = 50`, `QueryDefaultExemplarsLimit = 100`, `QueryMaxSeriesLimit = 500`, `QueryMaxCollapseFanIn = 1_000`, `QueryMaxHistogramSeries = 10`, `QueryMaxHistogramSteps = 120`, `QueryMaxHistogramResponseBytes = 8 << 20`, `HistorySeriesMaxPageBuckets = 2_048`.
2. **Rule provenance and workspace exports (`internal/rules`, `internal/session`):**
   - In `internal/rules/ir.go`: fix existing `stepMayMutateName` to use `!step.staticTarget || step.staticTargetVal == MetricNameLabel` (avoiding `$$`-escaped literal misclassification) and export `CompiledRuleSet.MutatesAllLabels() bool`, `MayMutateMetricName() bool`, `MutatesLabel(name string) bool`, and `DropsMetricByNameOnly(name string) bool`.
   - In `internal/rules/relabel.go`: export `CompiledRuleSet.NewEvalWorkspace() *EvalWorkspace` wrapping existing `evalWorkspace`, with `(*EvalWorkspace).EvalLabels(in []pipeline.LabelPair) (out []pipeline.LabelPair, keep bool, mutated bool)` (`out` aliases the workspace scratch slice until the next call).
   - Export `Session.CompiledRules() (*rules.CompiledRuleSet, uint64)` in `internal/session/store.go`.
3. **Query engine (`internal/query`):**
   - Embed `promql.Engine` (`MaxSamples: 1_000_000`, `Timeout: 15s`, `LookbackDelta: 5m`, `EnableAtModifier: true`, `EnableNegativeOffset: true`, `UseStartTimestamps: true`).
   - Export `Engine` (`NewEngine(obs selfobs.QueryObserver) *Engine`, `Inflight() int`, `InstantQuery`, `RangeQuery`, `Series`, `LabelNames`, `LabelValues`, `Exemplars`, `HistorySeries`, `ParseExemplarSelectors` wrapping `parser.NewParser(parser.Options{}).ParseExpr` + `parser.ExtractSelectors`) and typed sentinel errors (`ErrBadData`, `ErrLimitExceeded`, `ErrTooManyConcurrent`, `ErrTimeout`, `ErrCanceled`, `ErrHistoryDisabled`, `ErrExecution`).
   - Enforce `MaxConcurrentQueries` (`limit.CountSemaphore`), resident `QueryMemPool` (`32 MiB` global / `24 MiB` session via `limit.BytePool`), and `QueryMaxHistogramBuckets` (`2,000,000`) across all 8 query endpoints.
   - Implement `RuleOverlayQueryable` (`rule_mode=before|after`, positive-only unmutated matcher pushdown, pre-chunk drop skipping, `QueryMaxCollapseFanIn = 1,000` scoped to `/query` and `/query_range` sample merges only, deterministic collapse with collision warning, exemplar labels unmodified; on `Select(sortSeries=true, ...)`, single-metric unmutated scans stream in strict `labels.Compare` order directly from `ScanSeries`, while multi-metric scans and label-mutating `rule_mode=after` merge/sort matched series in strict `labels.Compare` order under `QueryMemPool`).
   - Enforce `QueryMaxSteps` (`1,200`), Prometheus/Go duration parsing (`15s`, `1m`, `500ms`, or float seconds) on `step` and `timeout`, `limit` `0|1..500` (default `50` on `/query` and `/query_range`, `100` on `/query_exemplars`, `500` on `/series`/`/labels`/`/label/{name}/values`/`/metadata`), raw native-histogram guardrails (applying explicit `limit <= 10` before `10`-series cap; `120` steps on `/query_range` only; `8 MiB` JSON), and static content-free error mapping (never returning `promql` `err.Error()`).
4. **API, `/prom/` guard, and observability (`internal/api`, `internal/session`, `internal/selfobs`, `cmd/cardiscope`):**
   - Keep `internal/session/csrf.go` stateless by exempting `/api/v1/sessions/{id}/prom/` from `session.CSRF` (updating `internal/session/session_test.go`).
   - In `internal/api/api.go`: extract pure non-writing `decideSessionForPrincipal` (keeping existing `resolveSessionForPrincipal` intact for `api_test.go:1619-1670`) shared by `lookupSession`, `lookupSessionForExposition`, and `lookupSessionForProm` so `/prom/` routes format `401`/`403`/`404` as Prometheus JSON envelopes and run session auth/lookup before the unmatched `/prom/` 404 fallback.
   - Implement `internal/api/prom_api.go`: cohesive `/prom/` auth/CSRF/origin guard (mandatory `Authorization: Bearer` or `X-Cardiscope-CSRF: 1` on `POST /prom/api/v1/*` when auth is enabled or a `cardiscope_sid` login cookie is present; apply the `Sec-Fetch-Site` (`""`, `"same-origin"`, or `"none"`) and `Origin` (reject `"null"`/malformed; require case-insensitive `host:port` equality against `r.Host`) `403` `"forbidden"` checks whenever the `cardiscope_sid` login cookie is the credential, whatever the HTTP method (`GET` or `POST`), as well as whenever auth is disabled across both loopback and `-allow-unauthenticated`, while keeping non-browser CLI/Grafana requests working), 7 Prometheus routes (plus `/prom/` 404 fallback), and `POST /api/v1/sessions/{id}/history/series` (`*int` `Page`/`Limit`, `(__name__ asc, labels.Compare asc)` streaming pagination, lazy per-page latest payload via `ReadLatestPayload`, pre-rule `Catalogue.HasSeries`, `JSONFloat`, `504 query_timeout`, `499`/`503 query_canceled`, `429 limit_exceeded`/`rate_limited`, `64 KiB` `POST` / `16 KiB` `GET` caps, and `/metadata` from live `Catalogue`).
   - In `internal/selfobs`: add `QueryObserver` (`ObserveQuery(endpoint, outcome string, dur time.Duration)`), `MetricsOptions.HistoryQueriesInflight func() int`, parameterise `durationHistogram` for the 12-bucket `{0.005..15}` `cardiscope_history_query_duration_seconds` histogram, and update `wantFamilies` in `selfobs_test.go`. Add `tools/relabeldiff/query_diff_test.go` (updating `tools/relabeldiff/go.mod` and `tools/relabeldiff/go.sum`).
5. **M10 Exit Gate:**
   - `just check </dev/null`, `just tools-check </dev/null`, and `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -race ./internal/emit/...` pass.
   - Differential tests verify matching instant/range float, counter-reset (`UseStartTimestamps: true`), `StaleNaN`, `NaN`/`+Inf`/`-Inf`, and native-histogram (`histogram_quantile`, `histogram_sum`, `histogram_count`, `histogram_fraction`, schema reduction) outputs against upstream `tsdb.DB` + `promql.Engine`.
   - API and unit tests verify:
     - Three-scope auth (`Session Ingest` -> `403`, cross-session `Session Access` -> `403`, unknown session Admin -> `404`; `disk_used_bytes` and `disk_cap_evictions_total` session-scoped);
     - `/prom/` origin/CSRF guard rejects cross-site, sibling-port `same-site`, and `Origin: null`/malformed browser requests (`403`) on both `GET` and `POST` whenever the `cardiscope_sid` login cookie is the credential as well as whenever auth is disabled (loopback and `-allow-unauthenticated`), while non-browser CLI/Grafana requests (including `Authorization: Bearer` in auth mode) succeed and `POST /history/series` always requires CSRF;
     - Tested `promql` many-to-many error paths and captured `slog` logs omit raw label values;
     - `rule_mode=after` matches `CompiledRuleSet` and `model/relabel` (including multi-label and dynamic `$1` `replace`, negative matchers, pre-rule `active_in_catalogue`, `collapsed_series_count = pre - post`, and collision warnings);
     - Concurrency (`4`), resident `QueryMemPool`, `query_max_steps` (`1,200`), `limit` (`0|1..500`), `64 KiB`/`16 KiB` caps, raw histogram guardrails (`10` series / `120` steps on `/query_range` / `8 MiB`), timeout (`504`), server vs client cancellation (`503` vs `499`), and disabled history (`503` `history_disabled` / `unavailable`) all match Section 7.

#### M11 Execution Specification (Overview Retention Banner, Load Gates, Container Volume Setup, and Live Alloy E2E)

1. **Overview effective-retention banner and container volume prep (`internal/web`, `Dockerfile`):**
   - Update `internal/web/index.html.tmpl`, `internal/web/assets/app.js`, and `internal/web/assets/app.css` to render a compact status banner (`id="history-status-banner"`, hidden when history is healthy at full window or disabled via `-history-retention=0s`, visible with semantic `--t2o-warn` / `--t2o-fail` shape+word status when `truncated_by_disk_cap == true` or `degraded_disk_error != ""`, and surfacing effective retention duration and session `disk_used_bytes` / `disk_cap_bytes` in the Overview stat strip). Extend `internal/web/web_test.go` (`node` `vm` harness) to verify all banner states via `textContent`.
   - Update `Dockerfile`: pre-create `/out/data` (`0700`) in the `build` stage and `COPY --from=build --chown=65532:65532 /out/data /var/lib/cardiscope` into `distroless:nonroot` (which has no shell).
2. **Combined load budgets (`internal/session/budget_test.go`, `justfile`):**
   - Create `internal/session/budget_test.go` (`//go:build loadbudget`, `package session_test`, avoiding any `catalogue <-> history` DAG cycle):
     - `TestCombinedBudget100k`: times full Snappy decode + `ingest.DecodePRW2WithOptions(RetainSamples: true)` + `Pipeline.ProcessWithRecorder(..., sess.Recorder())` over `20` scrapes of `100,000` standard-shape series (~10 labels/series, 200 metrics) with `-history-retention=1h`, calls `sess.History.ForceSeal(ctx)`, and asserts post-GC `HeapInuse < 100 MiB`, p95 `Predict < 250 ms`, and sustained PRW 2.0 ingest throughput `>= 50,000 samples/s`.
     - `BenchmarkIngestPRW2WithHistory`: reports `samples/s` and `B/op` for PRW 2.0 decode + `Catalogue` + `history.SessionStore`.
   - Update `just bench-load` in `justfile` to:
     `go test -tags=loadbudget -v -run 'TestBudget100k|TestCombinedBudget100k' -bench 'BenchmarkPredict100k|BenchmarkIngestPRW2|BenchmarkIngestPRW2WithHistory' -benchmem ./internal/rules ./internal/ingest ./internal/session`.
3. **Live Alloy native-histogram and exemplar E2E (`test/e2e/alloy_e2e_test.go`):**
   - Keep existing float E2E assertions unchanged (noting `alloy_e2e_test.go:463` launches `cardiscope` without `-data-dir`, exercising default scratch creation and wipe); add a separate top-level `TestAlloyNativeHistogramsAndExemplarsE2E` test serving a `protowire`-encoded `PrometheusProto` (`application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited`) mock target (zero extra direct `client_model` dependency in root `go.mod`) with Alloy `v1.22.0` `prometheus.scrape` (`scrape_protocols = ["PrometheusProto"]`, `scrape_native_histograms = true`) and `prometheus.remote_write` (`send_native_histograms = true`, `send_exemplars = true`), verifying `POST /prom/api/v1/query_range` (`before` and `after`), `histogram_quantile(0.95, ...)`, `POST /prom/api/v1/query_exemplars`, and `POST /history/series`.
4. **M11 Exit Gate:**
   - `just check </dev/null` (including `<= 25 MiB` static binary check), `just tools-check </dev/null`, `just bench-load </dev/null` (`TestCombinedBudget100k` `< 100 MiB` `HeapInuse`, `< 250 ms` p95 `Predict`, `>= 50,000 samples/s`), and `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -tags=e2e -race -count=1 ./test/e2e/...` all pass.

#### M12 Execution Specification (Metrics Outcome API, Vendored Assets & Fonts, and Approved Desktop Redesign)

`M12` ([#49](https://github.com/rknightion/cardiscope/issues/49), covering [#17](https://github.com/rknightion/cardiscope/issues/17)) executes in three sequential implementation slices (`M12-A`, `M12-B`, `M12-C`) after this design specification update (`M12-D`), keeping static `CGO_ENABLED=0` binary size well under the `<= 25 MiB` budget (bundling `uPlot 1.6.32` and `.woff2` fonts adds ~200-350 KiB on top of the ~15.25 MiB `M11` binary):

1. **`M12-A` - Metrics Rule-Outcome Filter and Affecting-Rules API (`internal/rules`, `internal/api`):**
   - `internal/rules/ir.go`: record 1-based `RuleOrder int` (`i + 1` in `RuleSet.Rules`) on `CompiledStep`.
   - `internal/rules/relabel.go`: add `droppedStep uint16` (`stepIdx + 1`) and fixed stack bitset `mutatedSteps [4]uint64` (256 bits >= `max_rules_per_session = 200`, zero heap allocations) to `evalOutcome`.
   - `internal/rules/predict.go`: define `AffectingRuleRef{ID string, Order int, Kind string, Action string}` and add `RuleOutcome string` + `AffectingRules []AffectingRuleRef` on `MetricPrediction`. Accumulate per-metric `droppedSteps`, `collapsedSteps`, and `mutatedSteps` `[4]uint64` bitsets during `VisitSeries` (recording `mutatedSteps` on surviving series only), materialise the exact 3-way `RuleOutcome` (`"dropped"` / `"collapsed"` / `"kept"`) and ordered `AffectingRules` (ascending `RuleOrder`, precedence `"dropped" > "collapsed" > "mutated"`) post-loop, and deep-copy `AffectingRules` in `clonePrediction`.
   - `internal/api/api.go`: extend `GET /api/v1/sessions/{id}/metrics` with optional `outcome=all|kept|collapsed|dropped` (`400` `invalid_request` on any other non-empty value); add additive `RuleOutcome` (`json:"rule_outcome"`) and `AffectingRules` (`json:"affecting_rules"`, always non-nil `[]`) to `MetricRow` (shared with `MetricDetailResponse.Metric`), defaulting absent metrics to `"kept"` / `[]`.
   - Tests (`internal/rules/rules_test.go`, `internal/api/api_test.go`) and `just bench-load </dev/null` verify exact partition semantics across `drop_metric`, `keep_metrics`, `drop_metric_label`, `drop_label`, `drop_series`, `replace` (including 1-to-1 mutations and disabled leading rules affecting `Order`), `400` rejection on invalid `outcome`, and 100k `Predict` p95 `< 250 ms`.

2. **`M12-B` - Vendored `uPlot 1.6.32`, Self-Hosted Fonts, `font-src 'self'` CSP, and Release Packaging (`internal/web`, `Dockerfile`, `.goreleaser.yaml`):**
   - **Pinned `uPlot 1.6.32` assets (`internal/web/assets/vendor/`):**
     - `uplot.iife.min.js` (`51,081 B`) from `https://raw.githubusercontent.com/leeoniya/uPlot/1.6.32/dist/uPlot.iife.min.js` (SHA-256 `19c8d4c6ad88929a79f4ae49d6f7161566dfd0ba3d15cc495e974f787eb78f1f`).
     - `uplot.min.css` (`1,857 B`) from `https://raw.githubusercontent.com/leeoniya/uPlot/1.6.32/dist/uPlot.min.css` (SHA-256 `df630c6a8d6f8eeaff264b50f73ce5b114f646ffd9a0bb74f049b0a00135fa04`).
     - `uPlot.LICENSE` (`1,078 B`) from `https://raw.githubusercontent.com/leeoniya/uPlot/1.6.32/LICENSE` (SHA-256 `8f989229699b4fe2f1a0432d0e9edc338a8a911e250e2d1b01ecd770a5f5b1bd`).
   - **Self-hosted `.woff2` fonts (`internal/web/assets/fonts/`):**
     - Bundle **Hanken Grotesk** (`400`, `500`, `600` weights or variable `.woff2` + `HankenGrotesk.OFL.txt` from pinned `marcologous/hanken-grotesk` upstream URLs) and **JetBrains Mono** (`400`, `600` weights or static/variable `.woff2` + `JetBrainsMono.OFL.txt` from pinned `JetBrains/JetBrainsMono` upstream URLs), recording exact upstream URLs and SHA-256 checksums and verifying them in tests.
   - **Web routing, CSP, and `@font-face` (`internal/web/web.go`, `internal/web/assets/app.css`, `internal/web/web_test.go`):**
     - Update `ContentSecurityPolicy` in `web.go` to add `font-src 'self'` (keeping zero `'unsafe-inline'` and zero external CDNs; security header change requiring a Codex or owner review verdict).
     - Register explicit asset routes for `/assets/vendor/uplot.min.css`, `/assets/vendor/uplot.iife.min.js`, `/assets/charts.js` (stub or initial module ready for `M12-C`), and every bundled `/assets/fonts/*.woff2` (`Content-Type: font/woff2`, immutable cache), hashing all routed assets in `computeAssetHash` and leaving all licence files (`uPlot.LICENSE`, `HankenGrotesk.OFL.txt`, `JetBrainsMono.OFL.txt`) unrouted (`404`).
     - Declare `@font-face` rules in `app.css` (`font-display: swap`) for `"Hanken Grotesk"` and `"JetBrains Mono"`.
     - Add unit tests in `web_test.go` verifying `font-src 'self'` in CSP, `200` + `Content-Type` + immutable `Cache-Control` on all routed vendor/font assets, `404` on licence files, zero `uplot`/`charts.js` references in `login.html.tmpl`, and the static CSP bundle audit scanning minified `uplot.iife.min.js` for banned patterns (`setAttribute("style"`, `cssText`, `<style`, `innerHTML`, `outerHTML`, `eval(`, `new Function`).
   - **Container and archive packaging (`Dockerfile`, `.goreleaser.yaml`):**
     - `Dockerfile`: copy `/licenses/uPlot.LICENSE`, `/licenses/HankenGrotesk.OFL.txt`, and `/licenses/JetBrainsMono.OFL.txt`, and update `LABEL org.opencontainers.image.licenses="Apache-2.0 AND MIT AND OFL-1.1"`.
     - `.goreleaser.yaml`: add `archives[].files` explicitly listing `LICENSE`, `README.md`, `internal/web/assets/vendor/uPlot.LICENSE`, `internal/web/assets/fonts/HankenGrotesk.OFL.txt`, and `internal/web/assets/fonts/JetBrainsMono.OFL.txt`.

3. **`M12-C` - Full Approved Desktop UI Redesign, `charts.js`, and Real-Browser Verification (`internal/web`):**
   - Implement the complete approved desktop shell and all views in `index.html.tmpl`, `login.html.tmpl`, `assets/app.css`, `assets/app.js`, and `assets/charts.js` matching Section 8: persistent `200px` sidebar shell (with one-line history status and inline problem-state notices), Overview (4-card strip, series-share bar, `outcome` filter + preserved type filter, sort, paging, manual Refresh, per-metric Keep/remove-drop-rule, anomaly badges, `N/A` null DPM, overflow banner, row click -> full-page Metric Detail, row checkboxes -> bulk selection bar), full-page Metric Detail (with `uPlot` time-series chart, `before`/`after` rule overlay and collapse caveat, native-histogram bucket view, latest exemplar, Labels table preserving "Drop series matching value", and paginated matcher-filtered Series table via `POST /history/series`), Explore (PromQL workbench backed by `POST /prom/api/v1/query_range`, `/query`, `/query_exemplars`, `uPlot` charts, brush zoom, zoom-aware 15s refresh, series stats table, native-histogram bucket view, and exemplars), split-pane Labels (preserving sort and paging), Rules, Output (preserving Regenerate/Refresh and grounded verbatim in Go emitters), Sessions (preserving Purge and Included DPM editing for both Admin and Session Access scopes), and all shared states/dialogs (`Paste metrics`, `Purge data`, `Delete session`, `Log in`).
   - Desktop-only scope (keyboard usability and WCAG 2.1 AA contrast in both light and dark themes required; no mobile layout or screen-reader work).
   - Extend `internal/web/web_test.go` (`node` `vm` harness) covering the redesigned views, outcome filter, affecting-rules rendering, `charts.js` helpers, and preserved v1 controls.
   - **M12 Exit Gate (Real-Browser Verification):** Run `just check </dev/null` (including `<= 25 MiB` static binary check) and execute agent-driven real-browser verification (headless Chromium or Orca browser) against a live local `cardiscope` binary receiving float, native histogram, and exemplar metrics, confirming:
     - Zero `securitypolicyviolation` events across initial render, window resize, chart hover, brush zoom, reset zoom, and theme toggle;
     - Zero console errors and zero external network requests;
     - Both light and dark themes captured as screenshots and verified screen-by-screen against the approved desktop design and the preserved-features checklist.

### Target Files to Create / Modify (`M9`-`M12`)

Repository-relative file paths created, modified, or deleted in `M9`-`M11`:

#### M9 Target Files

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `go.mod` | Modify | Add `github.com/prometheus/prometheus v0.316.0` (`model/histogram`, `tsdb/chunkenc`) and direct `golang.org/x/sys` dependency. |
| `go.sum` | Modify | Checksums for added modules. |
| `LOOP.md` | Modify | Add `internal/history/` to `guarded-paths`. |
| `justfile` | Modify | Add POSIX-portable `wc -c` `<= 25 MiB` static binary check to `build`. |
| `README.md` | Modify | Document 3 new history flags (`16` total), default `1h` scratch-disk history, `-history-retention=0s`, and container volume/`tmpfs` guidance. |
| `SECURITY.md` | Modify | Update disk-handling section for ephemeral scratch-only history wiped on start/shutdown/purge/delete (`-history-retention=0s` diskless option). |
| `internal/limit/semaphore.go` | Create | Shared stdlib `CountSemaphore`, `BytePool` (with `TryAcquire` and `ReleasePartial`), `ErrPoolExhausted`, and `ErrPoolLimitExceeded` moved from `internal/ingest/semaphore.go`. |
| `internal/limit/semaphore_test.go` | Create | Unit tests for global and per-session fairness, `TryAcquire`, `ReleasePartial`, and timeouts. |
| `internal/config/config.go` | Modify | Add `DataDir`, `HistoryRetention`, `HistoryMaxDiskBytes`, `HistoryMaxDiskSet`, `envInt64`, `Defaults()` updates, validation, `MaxBatchBytes`, and M9 PascalCase safety constants. |
| `internal/config/config_test.go` | Modify | Tests for `int64` disk cap, negative/short/`0s` retention, and `HistoryMaxDiskSet` from env and flags. |
| `internal/pipeline/pipeline.go` | Modify | Add `FloatSample`, `HistogramSample` (`*histogram.Histogram`/`*FloatHistogram`), `Exemplar`, `Batch`/`SeriesRecord` refs, and `RecordResult.HistorySamplesDroppedOutOfWindow`. |
| `internal/pipeline/pipeline_test.go` | Modify | Tests for new payload and `RecordResult` fields. |
| `internal/ingest/semaphore.go` | Delete | Remove duplicate types now in `internal/limit`. |
| `internal/ingest/prw2.go` | Modify | Add `DecodeOptions` + `DecodePRW2WithOptions`, full float/histogram/exemplar decode, `model/histogram.Validate()`, `EstBatchBytes`/`ReserveExtra`, and per-series rollback. |
| `internal/ingest/prw1.go` | Modify | Add `DecodePRW1WithOptions`, full float/histogram/exemplar decode, `model/histogram.Validate()`, `EstBatchBytes`/`ReserveExtra`, and per-series rollback. |
| `internal/ingest/exposition.go` | Modify | Add `ParseExpositionWithOptions`, OpenMetrics exemplar parsing/validation (400 on `0.0.4` `#` exemplars), and `EstBatchBytes`/`ReserveExtra`. |
| `internal/ingest/handler.go` | Modify | Keep 2-pool Pool A (`16/8 MiB`, released after `snappy.Decode`) and Pool B (`48/32 MiB`, shrunk to `EstBatchBytes` post-Stage-2 and held through Stage 5), map `ErrBatchTooLarge` -> `413` and pool errors -> `429`, wire `Options.RetainSamples`. |
| `internal/ingest/ingest_test.go` | Modify | Full PRW 2.0/1.0 native histogram (`-4..8`, `-53`, float/int) and exemplar tests + two-pool shrink/`413`/`429` and rollback tests (update `internal/limit` imports). |
| `internal/ingest/exposition_test.go` | Modify | OpenMetrics exemplar valid/invalid/oversized and Prometheus `0.0.4` `400` tests. |
| `internal/ingest/fuzz_test.go` | Modify | Exercise `RetainSamples: true` across `FuzzDecodePRW2`, `FuzzDecodePRW1`, and `FuzzParseExposition`. |
| `internal/catalogue/catalogue.go` | Modify | Add `RecordWithAdmissions` (blocking unseen stale-only series) and O(1) `HasSeries`. |
| `internal/catalogue/catalogue_test.go` | Modify | Tests for `RecordWithAdmissions` (all edge cases) and `HasSeries`. |
| `internal/history/manager.go` | Create | `Manager`, `ManagerOptions`, `ManagerStats`, `Status`, `Enabled`, `SessionStatus`, unified lockfile/sentinel/leaf `O_NOFOLLOW`+`fstat`/`os.OpenRoot`, dead-sibling `run-*` sweep, shared low-memory `zstd` pool, worker pool (`history_max_concurrent_seals = 2`). |
| `internal/history/spool.go` | Create | Ref-counted `ActiveSpool` (`s2`-framed `2m` sequential spool, `FLOAT_ST` `29 B`, writer-driven `publishedOffset`, global `max_spool_series_global`, scaled `effectiveSpoolMaxBytes`, non-blocking rotation, `seal_backpressure`, live spool reader). |
| `internal/history/segment.go` | Create | Little-endian `.csg` v1 codec (metrics grouped/sorted by `__name__`, series within each metric sorted by canonical UTF-8 `labels.Compare` (`(__name__ asc, labels.Compare asc)`), `segmentSeq` header, `<= 512`-series / `<= 128 KiB` sub-blocks, `EncXOR`/`EncXOR2`/`EncHistogram`/`EncHistogramST`/`EncFloatHistogram`/`EncFloatHistogramST`, `120`-sample chunk split, `lastTimestampMs`, Tier-1 postings, 3 section CRC32Cs, `O(1)` envelope, query-scoped `SegmentReader`, range-partitioned seal, wall-clock `15m` contiguous `segmentSeq` `L0 -> L1` merge). |
| `internal/history/store.go` | Create | `SessionStore` (`Record`, `ForceSeal`, `Snapshot`/`ReadSnapshot`, `Purge`, `Close`, `purgeGen` fencing, `liveRefs`, OOO/duplicate/zero-ts/exemplar/watermark logic). |
| `internal/history/disk_budget.go` | Create | Unified `HistoryDiskBudget` (accounting spools, seal temps, and segments via lock-free atomic global/per-session counters so `Record` never acquires `HistoryDiskBudget.mu` under `session.metaMu`; strict lock order `HistoryDiskBudget.mu -> session.metaMu` for largest-excess background eviction; `fileRef.Release()` post-unlink atomic deduction; minimal `ENOSPC`/`EIO` degradation/probe). |
| `internal/history/fs_unix.go` | Create | Unix `unix.Flock`, leaf `O_NOFOLLOW` + `fstat`, and `euid` helpers (`//go:build linux \|\| darwin`). |
| `internal/history/fs_statfs_linux.go` | Create | Linux `unix.Statfs` `TMPFS_MAGIC` and free-space helper (`//go:build linux`). |
| `internal/history/fs_statfs_darwin.go` | Create | Darwin `unix.Statfs` free-space helper (`//go:build darwin`). |
| `internal/history/fs_windows.go` | Create | Windows `windows.LockFileEx`, `windows.UnlockFileEx`, and `windows.GetDiskFreeSpaceEx` (`//go:build windows`). |
| `internal/history/history_test.go` | Create | Unit, concurrency, corruption, wipe, `tmpfs`/free-space clamp, unwritable `"disabled"` fallback, and `ENOSPC`/`EIO` tests. |
| `internal/session/store.go` | Modify | Add `StoreOptions.History`, `Session.recordMu`, `Session.History`, `Session.Recorder()`, `Session.Purge()` history wiring, `Session.Close()` (wired into `Delete`, `cleanupRemoved`, `Close`), non-blocking `Create` directory setup, graceful `OpenSession` failure degradation, and `ResolveIngest` recorder wiring. |
| `internal/session/session_test.go` | Modify | Tests for `recordMu` lifecycle, `Purge()`/`Close()` scratch wipe, and `History == nil` diskless unit isolation. |
| `internal/api/api.go` | Modify | Add `HistoryStatus` to `SummaryResponse` (via `Manager.SessionStatus`), add `ExpositionIngestResponse.HistorySamplesDroppedOutOfWindow`, switch `routeIngestExposition` to `sess.Recorder()`, 2-pool Pool A + Pool B shrink, and `ParseExpositionWithOptions`. |
| `internal/api/api_test.go` | Modify | Tests for `SummaryResponse.history` and exposition history drop reporting. |
| `internal/selfobs/probes.go` | Modify | Add narrow `HistoryObserver` interface (and no-op implementation). |
| `internal/selfobs/metrics.go` | Modify | Add 3 history gauge callbacks on `MetricsOptions` and 4 history counter families. |
| `internal/selfobs/selfobs_test.go` | Modify | Tests for history `/metrics` families and label allowlists. |
| `cmd/cardiscope/main.go` | Modify | Create `metrics` before `history.NewManager` (forward-declared `histMgr` callbacks), init `NewManager` and `defer histMgr.Close()` before `lc.Listen` and `defer store.Close()`, wire `RetainSamples: histMgr.Enabled()` to `ingest` and `api`, cancel `BaseContext` after `drainTimer` and immediately before `srv.Shutdown`. |
| `cmd/cardiscope/main_test.go` | Modify | Tests for fail-closed invalid `-data-dir` startup and graceful shutdown scratch wipe using `time.Now()` timestamps and `t.TempDir()`. |
| `tools/relabeldiff/go.mod` | Modify | Tidy module requirements after M9 adds `model/histogram` and `tsdb/chunkenc` (`-mod=readonly` clean). |
| `tools/relabeldiff/go.sum` | Modify | Tidied checksums for `tools/relabeldiff`. |
| `tools/relabeldiff/relabel_diff_test.go` | Modify | Extend PRW 2.0/1.0 wire parity to full native histograms (`-4..8`, `-53`, float/int, start timestamps) and exemplars. |
| `tools/relabeldiff/exposition_diff_test.go` | Modify | Extend `expfmt` parity to OpenMetrics exemplars and Prometheus `0.0.4` `400` rejection. |

#### M10 Target Files

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `go.mod` | Modify | Add transitive module requirements pulled in by `promql`, `promql/parser`, `storage`, and `model/labels` (same `github.com/prometheus/prometheus v0.316.0` module). |
| `go.sum` | Modify | Updated checksums for added transitive modules. |
| `internal/config/config.go` | Modify | Add all M10 PascalCase query safety constants (`MaxQueryBodyBytes` through `HistorySeriesMaxPageBuckets`). |
| `internal/rules/ir.go` | Modify | Fix `stepMayMutateName` for `$$`-escaped literals; export `MutatesAllLabels()`, `MayMutateMetricName()`, `MutatesLabel(name)`, and `DropsMetricByNameOnly(name)`. |
| `internal/rules/relabel.go` | Modify | Export `CompiledRuleSet.NewEvalWorkspace()` and `(*EvalWorkspace).EvalLabels(in)` wrapping existing `evalWorkspace`. |
| `internal/rules/rules_test.go` | Modify | Unit tests for provenance helpers (including dynamic `$1` targets and `$`-bearing literal labels) and `EvalWorkspace`. |
| `internal/query/engine.go` | Create | `Engine` wrapping `promql.Engine` (`UseStartTimestamps: true`, `MaxSamples: 1_000_000`), `limit.CountSemaphore(4)`, resident `limit.BytePool(32 MiB / 24 MiB)`, `QueryMaxHistogramBuckets`, `ParseExemplarSelectors`, raw native-histogram guardrails, and static content-free error mapping. |
| `internal/query/queryable.go` | Create | `storage.Queryable` over `history.ReadSnapshot` with resident `QueryMemPool` accounting, `2M` histogram-bucket guard, multi-metric `Select(sortSeries=true)` strict `labels.Compare` merge/sort, and context cancellation. |
| `internal/query/overlay.go` | Create | `RuleOverlayQueryable` (`before`/`after`, positive-only unmutated matcher pushdown, pre-chunk drop skipping, strict `labels.Compare` sort for post-relabel/multi-metric `Select(sortSeries=true)`, `QueryMaxCollapseFanIn = 1,000` on `/query` and `/query_range` only, collision warning). |
| `internal/query/query_test.go` | Create | Unit tests for PromQL, resident memory and histogram-bucket aborts, `rule_mode=after`, raw histogram guardrails, and non-leakage test for many-to-many `promql` errors. |
| `internal/session/store.go` | Modify | Export `Session.CompiledRules() (*rules.CompiledRuleSet, uint64)`. |
| `internal/session/csrf.go` | Modify | Exempt `/api/v1/sessions/{id}/prom/` so `session.CSRF` stays stateless and delegates `/prom/` checks to `internal/api/prom_api.go`. |
| `internal/session/session_test.go` | Modify | Tests confirming `session.CSRF` exempts `/prom/` while still gating `POST /history/series` and all mutating `/api/v1/` routes. |
| `internal/api/api.go` | Modify | Extract pure `decideSessionForPrincipal` (keeping `resolveSessionForPrincipal` intact for `api_test.go:1619-1670`); wire `query.Engine` into `api.Options`. |
| `internal/api/prom_api.go` | Create | Cohesive `/prom/` auth/CSRF/origin guard (reusing host-parsing helper; mandatory Bearer/`X-Cardiscope-CSRF: 1` on `POST` when auth/cookie active; blocking `Sec-Fetch-Site` outside `{"", "same-origin", "none"}`, `Origin: null`/malformed, and `host:port` mismatch on `GET` and `POST` whenever `cardiscope_sid` is the credential or auth is disabled), 7 `/prom/api/v1/*` routes (plus `/prom/` 404 fallback after session lookup), and `POST /api/v1/sessions/{id}/history/series`. |
| `internal/api/api_test.go` | Modify | Add M10 API, auth-scope, origin/CSRF guard, status-table (`400`..`504`), `limit=0`, `GET`/`POST` cap, and `POST /history/series` tests. |
| `internal/selfobs/probes.go` | Modify | Add narrow `QueryObserver` interface. |
| `internal/selfobs/metrics.go` | Modify | Parameterise `durationHistogram` for 12-bucket `{0.005..15}` `cardiscope_history_query_duration_seconds`; add `cardiscope_history_queries_total` and `cardiscope_history_queries_inflight` callback. |
| `internal/selfobs/selfobs_test.go` | Modify | Update `wantFamilies` and add tests for query `/metrics` families. |
| `cmd/cardiscope/main.go` | Modify | Construct `query.Engine` and wire into `api.Options` and `selfobs.MetricsOptions.HistoryQueriesInflight`. |
| `tools/relabeldiff/go.mod` | Modify | Add requirements for `tsdb` and `promql` differential tests (`-mod=readonly` clean). |
| `tools/relabeldiff/go.sum` | Modify | Tidied checksums for `tools/relabeldiff`. |
| `tools/relabeldiff/query_diff_test.go` | Create | Differential PromQL tests comparing `internal/history` + `internal/query` against upstream `tsdb.DB` + `promql.Engine`. |

#### M11 Target Files

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `Dockerfile` | Modify | Pre-create `/out/data` (`0700`) in `build` stage and `COPY --from=build --chown=65532:65532 /out/data /var/lib/cardiscope` into `distroless:nonroot`. |
| `justfile` | Modify | Update `bench-load` `-run`, `-bench`, and package list to include `./internal/session` (`TestCombinedBudget100k`, `BenchmarkIngestPRW2WithHistory`). |
| `internal/web/assets/app.js` | Modify | Render `SummaryResponse.history` effective-retention, truncation, and degradation status banner (`#history-status-banner`) in Overview header via `textContent`. |
| `internal/web/assets/app.css` | Modify | Styles for Overview effective-retention banner (WCAG 2.1 AA in light and dark themes). |
| `internal/web/index.html.tmpl` | Modify | Add Overview history status banner container (`#history-status-banner`). |
| `internal/web/web_test.go` | Modify | Extend `node` `vm` harness tests for `#history-status-banner` hidden, healthy, truncated, and degraded states. |
| `internal/session/budget_test.go` | Create | `//go:build loadbudget` (`package session_test`): `TestCombinedBudget100k` (full Snappy + `DecodePRW2WithOptions` + `Session.Recorder()` + `ForceSeal`: `< 100 MiB`, `< 250 ms` p95, `>= 50,000 samples/s`) and `BenchmarkIngestPRW2WithHistory`. |
| `test/e2e/alloy_e2e_test.go` | Modify | Add top-level `TestAlloyNativeHistogramsAndExemplarsE2E` (`protowire` `PrometheusProto` mock target + Alloy `v1.22.0` native-histogram and exemplar remote-write -> PromQL and `/history/series`). |

#### M12 Target Files

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `internal/rules/ir.go` | Modify | (`M12-A`) Record 1-based `RuleOrder` (`i + 1` in `RuleSet.Rules`) on `CompiledStep`. |
| `internal/rules/relabel.go` | Modify | (`M12-A`) Track `droppedStep uint16` and stack bitset `mutatedSteps [4]uint64` in `evalOutcome`. |
| `internal/rules/predict.go` | Modify | (`M12-A`) Add `AffectingRuleRef`, `MetricPrediction.RuleOutcome`, and `MetricPrediction.AffectingRules` via `[4]uint64` bitsets during `VisitSeries`; deep-copy in `clonePrediction`. |
| `internal/rules/rules_test.go` | Modify | (`M12-A`) Unit tests for `RuleOutcome` 3-way partition, `AffectingRules` ordering/precedence, disabled leading rules, and 1-to-1 mutations. |
| `internal/api/api.go` | Modify | (`M12-A`) Add `outcome=all\|kept\|collapsed\|dropped` filter (`400` on invalid value) on `GET /metrics` and `RuleOutcome`/`AffectingRules` on `MetricRow` (shared with `MetricDetailResponse`). |
| `internal/api/api_test.go` | Modify | (`M12-A`) Tests for `outcome` filtering, `400` rejection, `affecting_rules` on `/metrics` and `/metrics/{metric_id}`, and `percent_of_total` invariance under filters. |
| `internal/web/assets/vendor/uplot.iife.min.js` | Create | (`M12-B`) Pinned `uPlot 1.6.32` minified IIFE JS (`51,081 B`). |
| `internal/web/assets/vendor/uplot.min.css` | Create | (`M12-B`) Pinned `uPlot 1.6.32` minified CSS (`1,857 B`). |
| `internal/web/assets/vendor/uPlot.LICENSE` | Create | (`M12-B`) Pinned `uPlot 1.6.32` MIT licence (`1,078 B`, unrouted over HTTP). |
| `internal/web/assets/fonts/*.woff2` | Create | (`M12-B`) Bundled Hanken Grotesk (`400`, `500`, `600`) and JetBrains Mono (`400`, `600`) `.woff2` files from pinned upstream sources. |
| `internal/web/assets/fonts/HankenGrotesk.OFL.txt` | Create | (`M12-B`) SIL OFL 1.1 licence for Hanken Grotesk (unrouted over HTTP). |
| `internal/web/assets/fonts/JetBrainsMono.OFL.txt` | Create | (`M12-B`) SIL OFL 1.1 licence for JetBrains Mono (unrouted over HTTP). |
| `internal/web/web.go` | Modify | (`M12-B`) Add `font-src 'self'` to `ContentSecurityPolicy`; embed, route, and hash `vendor/uplot.*`, `charts.js`, and `fonts/*.woff2` while keeping licence files unrouted. |
| `Dockerfile` | Modify | (`M12-B`) Copy `/licenses/uPlot.LICENSE`, `/licenses/HankenGrotesk.OFL.txt`, and `/licenses/JetBrainsMono.OFL.txt`; update `org.opencontainers.image.licenses="Apache-2.0 AND MIT AND OFL-1.1"`. |
| `.goreleaser.yaml` | Modify | (`M12-B`) Add `archives[].files` including `LICENSE`, `README.md`, `uPlot.LICENSE`, `HankenGrotesk.OFL.txt`, and `JetBrainsMono.OFL.txt`. |
| `internal/web/assets/charts.js` | Create | (`M12-B`/`M12-C`) CSP-clean `uPlot` time-series wrapper, theme-change redraw, brush zoom, series isolation, and native-histogram bucket view helpers. |
| `internal/web/index.html.tmpl` | Modify | (`M12-C`) Full approved desktop sidebar shell, Overview, full-page Metric Detail, Explore, split-pane Labels, Rules, Output, Sessions, and modals. |
| `internal/web/login.html.tmpl` | Modify | (`M12-C`) Updated login card matching the approved design (no `uPlot` or `charts.js`). |
| `internal/web/assets/app.css` | Modify | (`M12-B`/`M12-C`) Self-hosted `@font-face` declarations and full approved desktop styles (`--t2o-*` light and dark tokens, WCAG 2.1 AA contrast). |
| `internal/web/assets/app.js` | Modify | (`M12-C`) Hash routing (`#metric/<id>`, `#explore`), outcome filter, affecting-rules display, bulk selection bar, full-page Metric Detail, Explore PromQL workbench, inline Label Detail, and preserved v1 features. |
| `internal/web/web_test.go` | Modify | (`M12-B`/`M12-C`) CSP `font-src 'self'` assertion, static `uPlot` minified-bundle CSP audit, font/licence route tests, and `node` `vm` tests covering redesigned views and preserved features. |

### Verification Plan

Run these checks before merging each applicable milestone PR (stdin from `/dev/null` for `just`):

1. **Full repository gate (every PR):** `just check </dev/null` (runs `forbidden-words`, `fmt-check`, `lint`, `vet`, `test` [`CGO_ENABLED=1 go test -race ./...`], `tidy-check`, `audit` [`govulncheck ./...`], and `build` [`CGO_ENABLED=0` static binary asserted `<= 25 MiB` and `go build ./...`]).
2. **Cross-platform compile check (`M9`+):** `CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build ./...` and `CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...` locally (CI and GoReleaser cover all five release targets `linux/{amd64,arm64}`, `darwin/{amd64,arm64}`, and `windows/amd64`).
3. **Differential verification gate (`M9`-`M11`):** `just tools-check </dev/null` (runs `CGO_ENABLED=1 go test -race ./...` inside `tools/relabeldiff`, verifying `model/relabel`, full PRW 2.0/1.0 native-histogram and exemplar decode parity, `expfmt` + OpenMetrics exemplar parity, and `M10` PromQL parity against upstream `tsdb.DB` + `promql.Engine`).
4. **Alloy emitter (`M10`) and live E2E (`M11`) gates:** `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -race ./internal/emit/...` (`M10`, where `internal/rules` changes) and `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -tags=e2e -race -count=1 ./test/e2e/...` (`M11`).
5. **Memory, prediction latency, and ingest throughput gate (`M11`, `M12-A`):** `just bench-load </dev/null` (runs `//go:build loadbudget` without `-race`: `TestBudget100k` and `TestCombinedBudget100k` fail if `HeapInuse >= 100 MiB` or p95 prediction `>= 250 ms`, and `TestCombinedBudget100k` fails if sustained PRW 2.0 ingest `< 50,000 samples/s`; `BenchmarkPredict100k`, `BenchmarkIngestPRW2`, and `BenchmarkIngestPRW2WithHistory` report throughput and allocations). The `1M` tests from #117 (`TestBudget1M`, `TestPredict1M`, `TestHistory1M`) run in the owner-run `just bench-load-1m </dev/null`, outside CI's time budget.
6. **Fuzzing check (`M9`):** `just fuzz </dev/null` (local pre-merge check running bounded 15s single-target fuzz invocations across `FuzzDecodePRW2`, `FuzzDecodePRW1`, and `FuzzParseExposition` with `RetainSamples: true`; CI runs checked-in regression seed corpora on every `just check`).
7. **Real-browser CSP and dual-theme visual gate (`M12-C`):** Agent-run headless Chromium (or Orca browser) against a live local `cardiscope` binary receiving float, native histogram, and exemplar traffic, verifying zero `securitypolicyviolation` events across render, resize, hover, brush zoom, reset zoom, and theme toggle, and comparing light and dark theme screenshots against the approved desktop design.
8. **Container soak (owner-run before tagging `v1.0.0`):** Run the soak and fault-injection checklist in [Testing Strategy #7](#testing-strategy); since [#117](https://github.com/rknightion/cardiscope/issues/117) that is one `1,000,000`-series workspace under `2 GiB` / `GOMEMLIMIT=1600MiB` / `4 vCPU`, after the #117 build plan lands.
9. **Privacy and secret hygiene (every PR):** Run `python3 .github/privacy/sweep --staged` **before committing** (`.github/workflows/privacy-sweep.yml` also runs in CI); `just check </dev/null` runs `forbidden-words` before pushing.

### Post-v1 Plan: #21 (OpenTelemetry Collector and Terraform Emitters)

Issue [#21](https://github.com/rknightion/cardiscope/issues/21) lands in **two sequential pull requests** to honour the repository rule (`AGENTS.md`) that pull requests modifying `.github/workflows/` carry `Task: none, <reason>` + `Refs #21` rather than `Closes #21`:

- **PR 1 (Validator tooling & CI, `Refs #21`):** Adds `setup-validators` / `_emit_tools` to `justfile` (keeping `_tools` fast and untouched for `fmt`/`lint`/`audit`/`check-fast`) installing SHA-256-verified `otelcol-contrib` `v0.166.0`, `terraform` `v1.17.3`, and unpacked `terraform-provider-grafana-adaptive-metrics` `v0.4.0` into `.tools/`, and wires cached `just setup` + version/mirror smoke checks + `CARDISCOPE_REQUIRE_OTELCOL=1` / `CARDISCOPE_REQUIRE_TERRAFORM=1` into `.github/workflows/ci.yml`.
- **PR 2 (Emitters, API, UI, Docs, and Tests, `Closes #21`):** Implements `CompiledStep` accessors, `internal/emit/{otel,terraform}.go`, API routes, Output subtabs, `README.md` updates, and tests running immediately against PR 1's installed validators in CI.

#### Target Files to Create / Modify (#21)

| File Path | PR | Action | Scope |
| :--- | :---: | :---: | :--- |
| `justfile` | PR 1 | Modify | Add checksum-pinned `otelcol_contrib_version := "0.166.0"`, `terraform_version := "1.17.3"`, `tf_am_provider_version := "0.4.0"` (no `# renovate:` annotations) and dedicated `setup-validators` / `_emit_tools` recipe (invoked by `just setup`, not `_tools`) using portable `sha256sum`/`shasum -a 256` and `.tools/.<tool>-version` stamps; leave `just fuzz` ingest-only. |
| `.github/workflows/ci.yml` | PR 1 | Modify | Cache `.tools/` by pinned validator versions/OS/arch, run `just setup </dev/null`, add smoke step checking `.tools/otelcol-contrib --version`, `.tools/terraform version`, and unpacked provider binary under `.tools/tf-mirror/`, and set `CARDISCOPE_REQUIRE_OTELCOL: "1"`, `CARDISCOPE_REQUIRE_TERRAFORM: "1"`, and `CARDISCOPE_TF_MIRROR_DIR` alongside `CARDISCOPE_REQUIRE_ALLOY: "1"`. |
| `internal/rules/ir.go` | PR 2 | Modify | Export value-receiver `CompiledStep.StaticTarget() (string, bool)`, `StaticReplacement() (string, bool)`, and `MutatesLabel(name string) bool`. |
| `internal/rules/rules_test.go` | PR 2 | Modify | Unit tests for `StaticTarget()`, `StaticReplacement()`, and `MutatesLabel(name)` across literals, `$$` escapes, capture templates, and `labeldrop`/`labelkeep`. |
| `internal/emit/alloy.go` | PR 2 | Modify | Generalise `ErrInvalidOptions` to `errors.New("invalid emit options")` and update the package doc comment for all emitters. |
| `internal/emit/otel.go` | PR 2 | Create | Implement `OTelOptions`, `OTelResult`, `ValidateOTelOptions`, `EmitOTel`, 8-kind IR-to-OTTL translation, `datapoint.attributes`-only `nil` guards, filter hoisting, omitted-rule barriers/warnings, staged processor numbering, and OTTL/`confmap`/YAML escaping. |
| `internal/emit/otel_test.go` | PR 2 | Create | `package emit_test` (reusing `strPtr`, `readGolden`): unit, golden, adversarial escaping, `FuzzEmitOTel`, and `otelcol-contrib validate` harness tests. |
| `internal/emit/terraform.go` | PR 2 | Create | Implement `TerraformOptions`, `ValidateTerraformOptions`, `EmitTerraform`, two-pass order-invariant identifier sanitisation, HCL2 `${`/`%{` escaping, and `terraform fmt`-canonical rendering. |
| `internal/emit/terraform_test.go` | PR 2 | Create | `package emit_test` (reusing `strPtr`, `readGolden`, `buildFakeCatalogue`): unit, golden, identifier collision, adversarial escaping, `FuzzEmitTerraform`, and shared-init offline `terraform fmt -check` + `terraform validate -json` tests. |
| `internal/emit/testdata/otel_basic.golden` | PR 2 | Create | Golden fixture for basic OTel `filter` + `transform` rules. |
| `internal/emit/testdata/otel_interleaved.golden` | PR 2 | Create | Golden fixture for hoisted vs interleaved staged OTel processors and omitted-rule dependency warning. |
| `internal/emit/testdata/otel_utf8.golden` | PR 2 | Create | Golden fixture for UTF-8 names, `$` escaping, and quotes in OTel YAML. |
| `internal/emit/testdata/terraform_rules.golden` | PR 2 | Create | Golden fixture for individual `grafana-adaptive-metrics_rule` blocks (`drop`, `drop_labels`, `match_type`, `segment`). |
| `internal/emit/testdata/terraform_utf8.golden` | PR 2 | Create | Golden fixture for UTF-8 metric names and order-invariant collision suffixes in Terraform HCL. |
| `internal/emit/testdata/terraform_provider.golden` | PR 2 | Create | Golden fixture with `IncludeProvider: true` (`terraform { required_providers { ... } }`). |
| `internal/api/api.go` | PR 2 | Modify | Add `OTelEmitResponse`, `TerraformEmitResponse`, and routes `GET /api/v1/sessions/{id}/emit/otel` and `GET /api/v1/sessions/{id}/emit/terraform` (calling `ValidateTerraformOptions` before `sess.AdaptiveMetrics(h.now())`, reusing `parseOptionalBool` and `http.ServeContent`). |
| `internal/api/api_test.go` | PR 2 | Modify | Tests for JSON and `?download=true` headers/filenames, `400 invalid_request` static errors, empty-ruleset non-nil slices, and three-scope auth. |
| `internal/web/index.html.tmpl` | PR 2 | Modify | Add `subtab-otel` / `#output-panel-otel` and `subtab-terraform` / `#output-panel-terraform` inside `#view-output` (5 subtabs total, reusing `.alloy-split`). |
| `internal/web/assets/app.js` | PR 2 | Modify | Replace `state.lastAMExpressibilityKey` with `state.lastExpressibilityKeys`, extend `clearSessionViews()` / `resetSessionContext()` / `bindEvents()` / `updateExportLinks()`, track applied `state.otelOptions`/`state.tfOptions`, add OTel and Terraform loaders/renderers, and share expressibility table rendering + `copyElementText`. |
| `internal/web/web_test.go` | PR 2 | Modify | Extend `TestIndexStaticAssetsAndContentHash` and `node` `vm` harness tests for OTel/Terraform subtabs, dirty-input polling isolation, session-switch clearing, banners, download `href` sync, and Terraform inline aggregation updates. |
| `README.md` | PR 2 | Modify | Document `/emit/otel`, `/emit/terraform`, `just setup` validator installation, and `CARDISCOPE_REQUIRE_OTELCOL` / `CARDISCOPE_REQUIRE_TERRAFORM`. |

#### Test Matrix and Verification Commands (#21)

1. **Semantic & golden coverage (`internal/emit/{otel,terraform}_test.go`):**
   - OTel: all 8 IR kinds (including `drop_series`/`keep_series` with regexes matching and not matching `""`, `label == "__name__"` emitting zero `== nil` checks, `drop_metric_label` reading unescaped `$` labels, `replace` sub-cases A-F including `src == "__name__"` -> attribute `dst`, filter hoisting when preceding transforms do not mutate the read label, interleaved stage numbering when they do, omitted-rule `depends_on_omitted_rule` warnings + hoisting barrier, `prometheus_resource_label` warnings on `job`/`instance` without overriding `unsupported`, empty/disabled ruleset, and invalid `OTelOptions`).
   - Terraform: `drop = true` omitting `drop_labels`/`aggregations`, `drop_labels` + `aggregations`, `match_type` exact/prefix/suffix, `segment`, `include_provider=true`, two-pass order-invariant identifier collision hashing (`<= 64` bytes regardless of rule order), empty ruleset, and invalid `TerraformOptions` (including whitespace-only `Segment`) / malformed `AggregationRule`.
2. **Adversarial escaping & fuzz targets (`internal/emit/{otel,terraform}_test.go`):**
   - Test vectors including `C:\`, `"`, `'`, `${env:SECRET}`, `${file:/etc/passwd}`, `$${var.x}`, `%{if true}`, `$1`, `$$`, `\r\n`, `\x00`, and multi-byte UTF-8 (`métrique.café+1`, `k8s.pod.$name/日本語`) verified structurally and through `otelcol-contrib validate` and offline `terraform fmt -check` + `terraform validate -json`.
   - Seeded `FuzzEmitOTel` and `FuzzEmitTerraform` targets (seed corpora exercised by `just test` / `just check`; ad-hoc fuzzing via `go test -run=^$ -fuzz=^FuzzEmit -fuzztime=15s ./internal/emit`) asserting no panics, no raw control characters in emitted strings, and no unescaped template interpolation sequences on valid `RuleSet` inputs.
3. **Verification commands:**
   - **Local (after `just setup </dev/null`, which does not install `alloy`):**
     `CARDISCOPE_REQUIRE_OTELCOL=1 CARDISCOPE_REQUIRE_TERRAFORM=1 CGO_ENABLED=1 go test -race -v ./internal/emit/...`
   - **CI (or local with `alloy` on `PATH`):**
     `CARDISCOPE_REQUIRE_ALLOY=1 CARDISCOPE_REQUIRE_OTELCOL=1 CARDISCOPE_REQUIRE_TERRAFORM=1 CGO_ENABLED=1 go test -race -v ./internal/emit/...`
   - **Full repository gates:** `just check </dev/null`, `just tools-check </dev/null`, and `python3 .github/privacy/sweep --staged` before every commit.

### Post-v1 Plan: #22 (Native TLS Listener Support)

Delivered in four incremental, buildable, and testable phases closing [#22](https://github.com/rknightion/cardiscope/issues/22). Because Phase 1 modifies `internal/session/auth.go` (a `guarded-path` in `LOOP.md`), the pull request requires an explicit security review verdict. All test certificates and private keys are generated ephemerally at test runtime via `crypto/ecdsa`, `crypto/x509`, and `encoding/pem` inside `t.TempDir()` so zero PEM private-key fixtures are ever committed to git.

#### Execution Specification (4 Phases)

1. **Phase 1 - Configuration, Cookie Security, and `/prom/` Origin Scheme (`internal/config`, `internal/session`, `internal/api`):**
   - `internal/config/config.go`: add `MaxTLSPEMBytes = 1 << 20`, `TLSReloadInterval = 60 * time.Second`, `Config.TLSCertFile`, `Config.TLSKeyFile`, `-tls-cert`/`-tls-key` flags, `CARDISCOPE_TLS_CERT`/`CARDISCOPE_TLS_KEY` env vars in `applyEnv`, `TLSEnabled() bool`, `EffectiveCookieSecure() bool`, and partial-pair conflict rejection in `validateAndResolve()`.
   - `internal/session/auth.go`: replace `Secure: s.cfg.CookieSecure` with `Secure: s.cfg.EffectiveCookieSecure()` in `(*Store).Login` and `(*Store).ClearAuthCookie` (updating the `#nosec G124` comment; never reading `X-Forwarded-Proto`).
   - `internal/api/prom_api.go`: update `isSameOriginHeader(originHeader, reqHost string, isTLS bool) bool`, passing `r.TLS != nil` from `checkPromSameOrigin(r)`, and reject non-`"https"` origins when `isTLS` is true (`403` Prometheus JSON `"forbidden"`).
   - *Phase 1 checkpoint:* `CGO_ENABLED=1 go test -race ./internal/config ./internal/session ./internal/api`.
2. **Phase 2 - Self-Observability and UI Scheme Awareness (`internal/selfobs`, `internal/web`):**
   - `internal/selfobs/metrics.go`: add `MetricsOptions.TLSCertExpiryUnixSeconds func() int64` and `(*Metrics).ObserveTLSCertReload(result string)` (nil-receiver safe; `normaliseTLSReloadResult` maps `case "ok", "error": return r; default: return "unknown"`; pre-seed `tlsCertReloads` with `"ok": 0, "error": 0`; reuse `snapshotCounterMap` and `sortLabelSamples`). Emit `cardiscope_tls_cert_expiry_timestamp_seconds` headers always and its sample line only when `expiry > 0`; emit `cardiscope_tls_cert_reloads_total{result}` (`+2` metric families).
   - `internal/web/web.go`, `internal/web/index.html.tmpl`, `internal/web/assets/app.js`: keep `web.Options` unchanged; set `pageData.Scheme` to `"https"` when `r.TLS != nil` else `"http"` in `handleIndex`; render `url = "{{.Scheme}}://{{.ListenAddr}}/api/v1/write"` in `#empty-alloy-snippet`; update `app.js` on workbench init to replace the snippet URL origin with `window.location.origin` when available so wildcard binds (`0.0.0.0:8443`) show the reachable HTTPS origin. Keep `web.SecurityHeaders` free of `Strict-Transport-Security`.
   - *Phase 2 checkpoint:* `CGO_ENABLED=1 go test -race ./internal/selfobs ./internal/web`.
3. **Phase 3 - Portable TLS Reloader and Server Wiring (`cmd/cardiscope`):**
   - Create `cmd/cardiscope/tls.go` (portable across Linux, macOS, and Windows with no build tags):
     - `newTLSReloader(certFile, keyFile string, onReload func(result string), logger *slog.Logger) (*tlsReloader, error)` plus `newTLSReloaderWithOptions(certFile, keyFile string, interval time.Duration, onReload func(result string), logger *slog.Logger, now func() time.Time) (*tlsReloader, error)`.
     - Bounded file reader helper: `os.Stat(path)` verifying `Mode().IsRegular()` before `os.Open(path)` (`#nosec G304` operator-configured paths), `f.Stat()` verifying `Mode().IsRegular()`, and `io.ReadAll(io.LimitReader(f, config.MaxTLSPEMBytes+1))`.
     - Static sanitised startup error strings naming the flag (`invalid -tls-cert`, `invalid -tls-key`, or `invalid TLS keypair`) without `%w`-wrapping raw `tls.X509KeyPair` or `x509.ParseCertificate` errors; no PEM, private-key, or SAN data in errors or logs.
     - `(*tlsReloader).TLSConfig() *tls.Config`: `MinVersion: tls.VersionTLS12`, explicit 6-suite TLS 1.2 ECDHE AEAD `CipherSuites`, `GetCertificate: r.GetCertificate` (leaving `Certificates` empty).
     - `(*tlsReloader).GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error)` (lock-free `atomic.Pointer.Load()`) and `(*tlsReloader).ExpiryUnixSeconds() int64`.
     - `(*tlsReloader).Reload() error`: serialised under `reloadMu`; compares SHA-256 digests of raw cert and key bytes and returns `nil` without parsing, warning, or counting if unchanged; rejects already-expired leaves (`now.After(leaf.NotAfter)`, `reason="expired_leaf"`); warns on `now.Before(leaf.NotBefore)` and on non-Windows world-accessible key permissions (`runtime.GOOS != "windows"` and `keyMode.Perm()&0o007 != 0`); preserves active cert and stored digests on any failure while emitting `onReload("error")` and `slog.Warn` with the fixed 9-value `reason` vocabulary; atomically swaps cert and `expiryUnix`, updates hashes, emits `onReload("ok")`, and logs `slog.Info` with `not_after` on success.
     - `(*tlsReloader).Start(ctx context.Context)` and `(*tlsReloader).Close()`: lifecycle-mutex guarded (`lifeMu`, `started`, `closed`, `cancel`, `wg`, mirroring `internal/session/store.go`), safe to call `Close()` idempotently or before `Start()`.
   - Modify `cmd/cardiscope/main.go`:
     - Add `type serverOptions struct { onListening func(addr string); tlsReloadInterval time.Duration }` and `runServerWithOptions(...)`, keeping `runServer(...)` as a thin wrapper.
     - Forward-declare `var certReloader *tlsReloader`, wire `TLSCertExpiryUnixSeconds` callback in `selfobs.MetricsOptions`, construct `certReloader` **before** `history.NewManager` and `lc.Listen` when `cfg.TLSEnabled()`, set `srv.ErrorLog = slog.NewLogLogger(logger.Handler(), slog.LevelWarn)`, set `srv.TLSConfig = certReloader.TLSConfig()`, call `certReloader.Start(ctx)` followed immediately by `defer certReloader.Close()` before the `ServeTLS` goroutine, serve via `srv.ServeTLS(ln, "", "")` when TLS is enabled (else `srv.Serve(ln)`), and pass `scheme` into `printLoopbackBanner` and startup `slog.Info` (`"scheme"`, `"tls_enabled"`).
   - *Phase 3 checkpoint:* `CGO_ENABLED=1 go test -race ./cmd/cardiscope` and cross-compile `CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...`.
4. **Phase 4 - End-to-End HTTPS Verification and Documentation (`cmd/cardiscope/main_test.go`, `README.md`, `SECURITY.md`, `Dockerfile`):**
   - Add end-to-end HTTPS tests in `cmd/cardiscope/main_test.go` (using `runServerWithOptions` for millisecond live rotation and `http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: ...}` for HTTP/2 ALPN verification) and `cmd/cardiscope/tls_unix_test.go` (`//go:build !windows`) for symlink-swap and `chmod` permission-warning tests.
   - Update `README.md` (`+2` TLS CLI flags, native TLS staging example, Alloy HTTPS config, HTTPS `GET /healthz` and `GET /readyz` probes, `60s` certificate rotation), `SECURITY.md` (`## Runtime data handling` network posture), and `Dockerfile` (comments for mounting TLS certificate and private-key files readable by `65532:65532`).
   - *Phase 4 checkpoint:* full verification suite below.

#### Target Files to Create / Modify (`#22`)

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `internal/config/config.go` | Modify | `+2` TLS flags/env vars, `MaxTLSPEMBytes`, `TLSReloadInterval`, `TLSEnabled()`, `EffectiveCookieSecure()`, partial-pair conflict validation. |
| `internal/config/config_test.go` | Modify | TLS flag/env precedence, partial-pair rejection, non-loopback auth guard with TLS, helper truth table. |
| `internal/session/auth.go` | Modify | Use `EffectiveCookieSecure()` on `Login` and `ClearAuthCookie` (`guarded-path`). |
| `internal/session/session_test.go` | Modify | Verify `Secure=true` cookies under native TLS without `-cookie-secure` and `Secure=false` on plaintext. |
| `internal/api/prom_api.go` | Modify | Enforce `"https"` `Origin` scheme in `isSameOriginHeader` when `r.TLS != nil`. |
| `internal/api/prom_api_test.go` | Modify | Reject `Origin: http://...` (`403`) on `r.TLS != nil`; preserve `r.TLS == nil` reverse-proxy behaviour. |
| `internal/web/web.go` | Modify | Derive `pageData.Scheme` from `r.TLS != nil`. |
| `internal/web/index.html.tmpl` | Modify | Render `{{.Scheme}}` in `#empty-alloy-snippet`. |
| `internal/web/assets/app.js` | Modify | Update `#empty-alloy-snippet` with `window.location.origin` when available. |
| `internal/web/web_test.go` | Modify | Verify `https://` snippet on `r.TLS != nil`, `http://` default, and absence of HSTS. |
| `internal/selfobs/metrics.go` | Modify | `+2` TLS metric families (`TLSCertExpiryUnixSeconds` omitted when `0`; `ObserveTLSCertReload`). |
| `internal/selfobs/selfobs_test.go` | Modify | Update `wantFamilies` (`+2` families) and assert TLS expiry omission/presence and reload counter normalisation. |
| `cmd/cardiscope/tls.go` | Create | Portable `tlsReloader` (`os.Stat` + `f.Stat` + `1 MiB` cap, 6-suite TLS 1.2 AEAD config, `60s` SHA-256 poll, expired-leaf reload rejection, lifecycle mutex). |
| `cmd/cardiscope/tls_test.go` | Create | Portable unit and `-race` tests for `tlsReloader` validation, rotation, failure retention, and zero key leakage. |
| `cmd/cardiscope/tls_unix_test.go` | Create | `//go:build !windows` tests for FIFO rejection, symlink-swap rotation, and `chmod` world-readable key warning. |
| `cmd/cardiscope/main.go` | Modify | `serverOptions` / `runServerWithOptions`, `certReloader` init before storage/listen, `srv.ErrorLog` (`LevelWarn`), `ServeTLS`, `https://` banner/logs. |
| `cmd/cardiscope/main_test.go` | Modify | End-to-end HTTPS tests: TLS 1.2/1.3, HTTP/2 ALPN, TLS 1.1 rejection, plaintext `400`, fail-closed startup, PRW 2.0 + probes + `/metrics`, `Secure` cookie, fast live rotation, graceful drain `503`. |
| `README.md` | Modify | Document `+2` TLS flags, native TLS staging deployment, Alloy HTTPS endpoint, HTTPS probes, and `60s` rotation. |
| `SECURITY.md` | Modify | Update `## Runtime data handling` for native TLS alongside reverse-proxy deployment. |
| `Dockerfile` | Modify | Update comments for mounting TLS certificate and private-key files readable by `65532:65532`. |

#### Test Matrix (`#22`)

1. **Config precedence and fail-closed validation (`internal/config/config_test.go`):** Partial `-tls-cert`, `-tls-key`, or `CARDISCOPE_TLS_*` -> error; CLI flag overrides env; non-loopback with TLS and no auth/`-allow-unauthenticated` -> error; `TLSEnabled()` and `EffectiveCookieSecure()` truth table.
2. **TLS protocol, cipher, and ALPN enforcement (`cmd/cardiscope/main_test.go`):** TLS 1.3 client succeeds; TLS 1.2 AEAD client succeeds; TLS 1.2 CBC-SHA1-only client fails handshake; TLS 1.1 client fails handshake; plaintext HTTP receives `400 Bad Request`; `http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: ...}` negotiates `HTTP/2.0`; IP-literal connection without SNI succeeds.
3. **Startup fail-closed PEM validation (`cmd/cardiscope/main_test.go`, `cmd/cardiscope/tls_test.go`, `cmd/cardiscope/tls_unix_test.go`):** Missing file, unreadable file, directory, FIFO (`syscall.Mkfifo` on Unix), file `> MaxTLSPEMBytes` (`1 MiB`), corrupted PEM, encrypted private key, empty file, cert/key mismatch, and combined single-file PEM bundle (valid). Verify `-data-dir` is not created on invalid TLS startup, and error output contains no PEM, private-key, or SAN data.
4. **Runtime certificate rotation and fail-safe retention (`cmd/cardiscope/tls_test.go`, `cmd/cardiscope/tls_unix_test.go`, `cmd/cardiscope/main_test.go`):**
   - Replace cert+key on disk (and via symlink swap in `tls_unix_test.go`) -> fast `runServerWithOptions` poll detects SHA-256 change, new TLS client observes new leaf serial, `cardiscope_tls_cert_reloads_total{result="ok"}` increments, and `cardiscope_tls_cert_expiry_timestamp_seconds` updates.
   - Startup load leaves `cardiscope_tls_cert_reloads_total{result="ok"}` at `0`; unchanged files on poll produce zero counter increments.
   - Corrupt, mismatched, oversized, or already-expired (`expired_leaf`) files during reload -> active certificate stays served, `cardiscope_tls_cert_reloads_total{result="error"}` increments, log emits only the fixed `reason` (no PEM, private-key, or SAN data), and subsequent valid write recovers on the next poll.
   - World-readable key (`0644` in `tls_unix_test.go`) logs advisory warning once on startup and once on hash-changed rotation (`0440`/`0600` produce no warning).
   - Concurrent TLS handshakes + concurrent `Reload()` + `Start()`/`Close()` under `-race` -> zero data races.
5. **Cookie, Origin, and Header security (`internal/session/session_test.go`, `internal/api/prom_api_test.go`, `internal/web/web_test.go`, `cmd/cardiscope/main_test.go`):**
   - Native TLS login and logout set `Secure; HttpOnly; SameSite=Strict` on `cardiscope_sid` even with `-cookie-secure=false`; `X-Forwarded-Proto: https` on plaintext HTTP still never sets `Secure`.
   - `/prom/api/v1/query` with `r.TLS != nil` rejects `Origin: http://...` (`403` Prometheus JSON `"forbidden"`) and accepts matching `Origin: https://...`.
   - `Strict-Transport-Security` is absent on HTTPS responses; CSP and other `SecurityHeaders` remain intact; loopback banner and `#empty-alloy-snippet` render `https://` (`app.js` updates `#empty-alloy-snippet` to `window.location.origin`).
6. **End-to-end HTTPS routes and graceful drain (`cmd/cardiscope/main_test.go`):** `GET /healthz`, `GET /readyz`, `GET /metrics` (Admin Bearer over HTTPS, asserting `cardiscope_tls_cert_expiry_timestamp_seconds` present on TLS and omitted on plaintext), `POST /api/v1/write` (PRW 2.0 over HTTPS), and `SIGINT`/`SIGTERM` drain returning `503` on `GET /readyz` and `POST /api/v1/write` over HTTPS before shutdown.

#### Verification Commands (`#22`)

Run before opening and merging the implementation PR (stdin from `/dev/null` for `just`):

1. `just check </dev/null` (`forbidden-words`, `fmt-check`, `lint` including `gosec G402`/`G304`/`G124` and UK `misspell`, `vet`, `CGO_ENABLED=1 go test -race ./...`, `tidy-check`, `govulncheck ./...`, and `CGO_ENABLED=0` static binary `<= 25 MiB`).
2. `CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build ./...` and `CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...`.
3. `python3 .github/privacy/sweep --staged` before committing (confirming zero committed PEM keys or real identifiers).
4. Security review verdict on the pull request (required by `LOOP.md` `guarded-paths` for `internal/session/auth.go`).

### Post-v1 Plan: #14 (In-Flight Rule Enforcement and Remote-Write Forwarding)

Implements [Section 12](#12-in-flight-rule-enforcement-modeenforce-and-remote-write-forwarding-internalforward-internalrules-14) on top of the completed v1.0.0 (`M1`-`M12`) codebase in three incremental, buildable, independently testable phases. Because this work touches `guarded-paths` (`internal/ingest/`, `internal/session/`) and adds outbound forwarding (`internal/forward/`), every implementation PR requires a hosted review verdict.

#### Phase 1 (`#14-A`) - Config, Pipeline Seam, `ModeEnforce` Evaluator, and Session Opt-In

1. **Config (`internal/config/config.go`):**
   - Add exported forwarding constants: `ForwardTimeout = 10 * time.Second`, `MaxInflightForwards = 32`, `MaxInflightForwardsPerSession = 16`, `MaxConcurrentForwardEncodes = 4`, `ForwardEncodePoolBytes = 72 << 20`, `ForwardWirePoolGlobalBytes = 16 << 20`, `ForwardWirePoolSessionBytes = 8 << 20`, `MaxForwardDecodedBytes = MaxDecodedBytes`, `MaxForwardBodyBytes = MaxRequestBytes`, `ForwardSnappySlackBytes = 64 << 10`, `MaxForwardCAFileBytes = 1 << 20`, `MaxForwardResponseDrainBytes = 4 << 10`, `DefaultForwardProtocol = "auto"`, `MaxForwardRetryAfter = 60 * time.Second`.
   - Extract shared `readSecretFile(path, flagName string, maxBytes int64)` for `-admin-token-file` and the two forwarding secret files. Add the 7 CLI flags, 2 env-only secret fields, `ForwardProtocolSet`, `ResolvedForwardCAPEM`, `ForwardEnabled() bool`, and `SanitisedForwardURL() string`. Enforce URL, `userinfo`, `#fragment`, `IsLoopbackHost`, single-read CA PEM, Basic Auth `:`/CR/LF, mutual-exclusion, and orphan-flag validation.
2. **Pipeline contracts (`internal/pipeline/pipeline.go`):**
   - Lift PRW media-type and `Written`-header constants (`ContentTypePRW2`, `ContentTypePRW1`, `HeaderSamplesWritten`, `HeaderHistogramsWritten`, `HeaderExemplarsWritten`) into `internal/pipeline` (keeping aliases in `internal/ingest`).
   - Extend `ForwardResult` with `StatusCode int`, `RetryAfter time.Duration`, `Outcome string`, `WrittenSamples uint64`, `WrittenHistograms uint64`, `WrittenExemplars uint64`, and `HasWrittenCounts bool`.
   - Change `Forwarder.Forward` (and `NopForwarder.Forward`) to `Forward(ctx context.Context, eval *EvaluatedBatch) (ForwardResult, error)`, transferring `eval.Verdicts` ownership to Stage 4 so Stage 4 may nil `eval.Verdicts` on the caller's pointer before network I/O while keeping `eval.Input` and `eval.Stats` intact for Stage 5 (`Record` reads only `eval.Input` and `fwd`).
   - Add `ProcessResult{EvalStats, Forward, Record}` and `(*Pipeline).ProcessSession(ctx, batch, enforce, eval, recorder)` (delegating `Process` and `ProcessWithRecorder` to it; invoking `fwdStage.Forward(ctx, &eval)` with no separate `Verdicts` alias; skipping Stage 5 cleanly when `ctx.Err() != nil`; mapping `ErrEnforceLimitExceeded` to non-retryable `413`).
3. **In-flight evaluator and session opt-in (`internal/rules/enforce.go`, `internal/session/store.go`):**
   - Implement `RuleSource`, `ErrEnforceLimitExceeded`, and `Evaluator` pooling unexported `*evalWorkspace` (zero label copy on unmutated series; `clear(ws.work[:cap(ws.work)])` before `Put`; `MaxLabelsPerSeries`/`MaxLabelNameBytes`/`MaxLabelValueBytes`/`MaxBatchBytes` expansion guards).
   - Add `EnforceForwarding() bool`, `SetEnforceForwarding(bool)`, and `Evaluator() pipeline.Evaluator` on `session.Session` (default `false`), and wire `SessionTarget{SessionID, Recorder, Enforce, Evaluator}` in `(*Store).ResolveIngest`.
4. **Phase 1 checkpoint:** `CGO_ENABLED=1 go test -race ./internal/config ./internal/pipeline ./internal/rules ./internal/session`.

#### Phase 2 (`#14-B`) - PRW 2.0/1.0 Encoders, `RemoteWriteForwarder`, Self-Observability, and Differential Parity

1. **Self-observability (`internal/selfobs/probes.go`, `internal/selfobs/metrics.go`):**
   - Add `ForwardObserver`, `NopForwardObserver`, `MetricsOptions.ForwardInflight`, and the 5 `cardiscope_forward_*` metric families (pre-seeding `cardiscope_forward_series_total` and `cardiscope_forward_bytes_total`; `//nolint:misspell` on `"canceled"`).
2. **Encoders and forwarder (`internal/forward/`):**
   - `encode_prw2.go`: two-pass PRW 2.0 `protowire` encoder (`symbols[0] == ""`, packed `labels_refs`, `math.Float64bits(v) != 0` on all `double` fields, always-emitted `count_int` tag `1` or `count_float` tag `2`, `MaxForwardDecodedBytes` cap).
   - `encode_prw1.go`: PRW 1.0 `protowire` encoder (`Exemplar` tag `3`, `Histogram` tag `4`, `MetricMetadata` field `3` tags `1/2/4/5`, PRW 2.0 -> PRW 1.0 metadata deduplication).
   - `forwarder.go`: `Options`, `RemoteWriteForwarder` (`Forward(ctx, eval *EvaluatedBatch)`, `atomic.Int64` `inflight`, `Close()`), hardened `*http.Transport`, `CheckRedirect` refusal, `ForwardInflightPool (32/16)`, `ForwardEncodeSem (4)`, upfront post-rule `estProtoBytes` + `ForwardEncodePool (72 MiB)` reservation (zero encoder callbacks; `tsBuf = nil` before Snappy), Snappy tight-copy guard (`> 64 KiB` slack), `defer` plus pre-`http.Client.Do` `eval.Verdicts = nil` on caller's `*EvaluatedBatch`, `ForwardWirePool (16 MiB/8 MiB)`, `4 KiB` response drain, all-or-nothing 3-header PRW 2.0 `Written` parsing, integer `Retry-After` clamping, and never logging raw `*url.Error`.
3. **Differential round-trip parity (`tools/relabeldiff/forward_diff_test.go`):**
   - Decode encoded PRW 2.0 and PRW 1.0 bytes with upstream `writev2.Request.Unmarshal` and `prompb.WriteRequest.Unmarshal`, plus verify `ModeEnforce` output against upstream `model/relabel`.
4. **Phase 2 checkpoint:** `CGO_ENABLED=1 go test -race ./internal/forward ./internal/selfobs`, `just tools-check </dev/null`, and `go test -bench=BenchmarkForwardEncode -benchmem ./internal/forward`.

#### Phase 3 (`#14-C`) - Ingest/Main Wiring, Session Toggle API/UI, E2E, and Docs

1. **Ingest handler (`internal/ingest/handler.go`):**
   - Add `Enforce bool` and `Evaluator pipeline.Evaluator` to `SessionTarget` (fixing `StaticSessionResolver.ResolveIngest` to return an explicit struct literal).
   - Switch to `h.pipeline.ProcessSession(...)`, clamp `fwdCtx` to remaining write headroom, map status/body/`Retry-After`/PRW 2.0 `Written` headers (`HasWrittenCounts`), handle parent cancellation (`503` if draining, else `499`), and guard `ObserveIngestCounts` on `fwd.Accepted || !fwd.Retryable`.
2. **API, Web UI, main wiring, and docs (`internal/api`, `internal/web`, `cmd/cardiscope`, `LOOP.md`, `README.md`, `SECURITY.md`):**
   - `internal/api`: add `ForwardingStatus`, `SummaryResponse.Forwarding` (defaulting empty `Mode` to `"preview"`), `SessionSummary.EnforceForwarding`, `PatchSessionRequest.EnforceForwarding` (Admin/loopback only, `403` for `Session Access`, `422` when unconfigured), and `IngestSummary.DownstreamRejectedBatches`.
   - `internal/web`: sidebar forwarding status + admin/loopback toggle and session-cumulative downstream rejection banner rendered via `textContent`.
   - `cmd/cardiscope/main.go`: construct `forward.New(...)` and zero all downstream secret fields on `cfg` **before** `history.NewManager` and `session.NewStore`; wire `ingest.Handler` `RetainSamples: histMgr.Enabled() || cfg.ForwardEnabled()` while keeping `api.Handler` `RetainSamples: histMgr.Enabled()`; wire separate `ingestPipeline` and `previewPipeline`, `ForwardInflight`, `defer fwd.Close()`, and sanitised startup log.
   - `LOOP.md`: add `internal/forward/` to `guarded-paths`. Update `README.md` and `SECURITY.md`.
3. **Live E2E (`test/e2e/alloy_e2e_test.go`):** Add `TestAlloyForwardEnforceE2E`.
4. **Phase 3 exit gate:** Full `just check </dev/null`, `just tools-check </dev/null`, `just bench-load </dev/null`, live E2E, and cross-compile checks.

#### Target Files to Create / Modify (`#14`)

| File Path | Phase | Action | Scope |
| :--- | :---: | :---: | :--- |
| `internal/config/config.go` | `#14-A` | Modify | Forwarding constants, 7 flags + 2 env secrets, shared `readSecretFile`, `ForwardProtocolSet`, single-read CA PEM, `SanitisedForwardURL()`, validation. |
| `internal/config/config_test.go` | `#14-A` | Modify | Forwarding flag/env/validation unit tests. |
| `internal/pipeline/pipeline.go` | `#14-A` | Modify | Lifted PRW constants, `Forwarder.Forward(ctx, *EvaluatedBatch)` ownership contract, `ForwardResult` fields, `ProcessResult`, `Pipeline.ProcessSession`. |
| `internal/pipeline/pipeline_test.go` | `#14-A` | Modify | `ProcessSession`, `*EvaluatedBatch` verdict-release ownership, cancellation, and `ErrEnforceLimitExceeded` unit tests. |
| `internal/rules/enforce.go` | `#14-A` | Create | `RuleSource`, `ErrEnforceLimitExceeded`, pooled `*evalWorkspace` `Evaluator`. |
| `internal/rules/rules_test.go` | `#14-A` | Modify | `ModeEnforce` relabel, expansion-bound, and concurrency tests. |
| `internal/session/store.go` | `#14-A` | Modify | `Session.EnforceForwarding` / `SetEnforceForwarding` / `Evaluator()` and `ResolveIngest` wiring. |
| `internal/session/session_test.go` | `#14-A` | Modify | Session opt-in default and atomic rule-snapshot tests. |
| `internal/selfobs/probes.go` | `#14-B` | Modify | `ForwardObserver` and `NopForwardObserver`. |
| `internal/selfobs/metrics.go` | `#14-B` | Modify | `MetricsOptions.ForwardInflight` and 5 `cardiscope_forward_*` families. |
| `internal/selfobs/selfobs_test.go` | `#14-B` | Modify | Forwarding metric families and allowlist tests. |
| `internal/forward/encode_prw2.go` | `#14-B` | Create | Two-pass PRW 2.0 `protowire` encoder. |
| `internal/forward/encode_prw1.go` | `#14-B` | Create | PRW 1.0 `protowire` encoder and PRW 2.0 downgrade metadata flattening. |
| `internal/forward/forwarder.go` | `#14-B` | Create | Synchronous `RemoteWriteForwarder`, hardened transport, pools, tight copy, status/header mapping. |
| `internal/forward/forwarder_test.go` | `#14-B` | Create | Unit, failure/status, pool/slice-pinning, privacy, `-race` tests, and `BenchmarkForwardEncode`. |
| `tools/relabeldiff/forward_diff_test.go` | `#14-B` | Create | Differential PRW 2.0/1.0 round-trip and `ModeEnforce` parity tests. |
| `internal/ingest/handler.go` | `#14-C` | Modify | `SessionTarget` fields, `StaticSessionResolver` literal fix, `ProcessSession` wiring, status/`Written`/cancel/`ObserveIngestCounts` handling. |
| `internal/ingest/ingest_test.go` | `#14-C` | Modify | Ingest forwarding status-table, `Written`, cancellation, and retry-safety tests. |
| `internal/api/api.go` | `#14-C` | Modify | `ForwardingStatus`, `SessionSummary`/`PatchSessionRequest` `enforce_forwarding` (Admin/loopback), `DownstreamRejectedBatches`. |
| `internal/api/api_test.go` | `#14-C` | Modify | Toggle auth (`403`/`422`), status privacy, and exposition non-forwarding tests. |
| `internal/web/index.html.tmpl` | `#14-C` | Modify | Sidebar forwarding status/toggle and downstream rejection banner. |
| `internal/web/assets/app.js` | `#14-C` | Modify | Forwarding status rendering, toggle PATCH handler, and rejection banner via `textContent`. |
| `internal/web/assets/app.css` | `#14-C` | Modify | WCAG 2.1 AA styles for sidebar forwarding indicator and toggle. |
| `internal/web/web_test.go` | `#14-C` | Modify | `node` `vm` tests for forwarding UI states and scope visibility. |
| `cmd/cardiscope/main.go` | `#14-C` | Modify | Forwarder init + secret zeroing before `history`/`session`, `RetainSamples`, dual pipelines, `ForwardInflight`, shutdown cleanup. |
| `cmd/cardiscope/main_test.go` | `#14-C` | Modify | Startup validation, diskless forwarding, secret-zeroing, and shutdown cancellation tests. |
| `test/e2e/alloy_e2e_test.go` | `#14-C` | Modify | `TestAlloyForwardEnforceE2E` live Alloy -> `cardiscope` -> mock downstream test. |
| `LOOP.md`, `README.md`, `SECURITY.md` | `#14-C` | Modify | Add `internal/forward/` to `guarded-paths`; document forwarding flags and security model. |

#### Planned Test Matrix and Verification Commands (`#14`)

1. **Unit and `-race` suite (`just check </dev/null`):**
   - `internal/config`: CLI/env precedence, `ForwardProtocolSet`, URL `userinfo`/`#fragment`, loopback vs non-loopback `http://`, invalid CA PEM, Basic Auth `:`/CR/LF/empty password, mutual exclusion, and orphan flags.
   - `internal/pipeline`, `internal/rules`, & `internal/session`: `Forward(ctx, *EvaluatedBatch)` clearing caller's `eval.Verdicts = nil` before Stage 5 while preserving `eval.Input` and `eval.Stats`; all 8 Rule IR kinds, `__name__` rewrites, empty-`__name__` drop, `replace` expansion hitting `MaxLabelValueBytes`/`MaxLabelsPerSeries`/`MaxBatchBytes` (`ErrEnforceLimitExceeded`), workspace string clearing, per-session `enforce_forwarding` default `false`, and concurrent `SetRules` under `-race`.
   - `internal/forward` & `internal/ingest`: every row of the Section 12 status table (`200`/`202`/`204`, `429` + `Retry-After` clamping, `503`/`504`/`500`, `401`/`403` -> `502`, `3xx` redirect refusal -> `502`, `404`/`415`/unlisted `4xx` -> `502`, `400`/`422` non-retryable + all-or-nothing 3-header `Written`, `413` encoded-size cap, derived `fwdCtx` timeout -> `504`, parent cancel -> `499`/`503` never `500`, `all_dropped`/empty payload zero-HTTP skip, `ForwardInflightPool`/`ForwardEncodeSem`/`ForwardEncodePool`/`ForwardWirePool` saturation -> `503` including concurrent `replace`-expanded batches, `ObserveIngestCounts` retry guard), tight Snappy slice-copy check, and privacy assertions confirming `*url.Error`, downstream bodies, label values, and credentials never leak to logs, responses, or `/metrics`.
   - `internal/api` & `internal/web`: `Session Access` `403` on `enforce_forwarding`, `422` when `-forward-url` unset, `SummaryResponse.forwarding` URL/credential omission, exposition non-forwarding, and `node` `vm` UI tests.
2. **Differential verification (`just tools-check </dev/null`):**
   - `tools/relabeldiff/forward_diff_test.go` will verify bit-exact PRW 2.0 and PRW 1.0 round-trip parity via upstream `writev2.Request.Unmarshal` and `prompb.WriteRequest.Unmarshal` across float samples (`-0.0`, `NaN`, `StaleNaN`, `±Inf`, negative timestamps, `start_timestamp`), integer and float native histograms (`-4..8`, `-53`, zero-count `StaleNaN`, all 4 reset hints), UTF-8 exemplars, metadata, and `ModeEnforce` vs `model/relabel`.
3. **Live Alloy E2E (`CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -tags=e2e -race -count=1 ./test/e2e/...`):**
   - `TestAlloyForwardEnforceE2E` will verify live Alloy `v1.22.0` -> `cardiscope` -> mock PRW 2.0 and PRW 1.0 downstream targets across `enforce_forwarding: false` (zero egress), `enforce_forwarding: true` (drops, mutations, native histograms, exemplars, pre-rule UI visibility, diskless `-history-retention=0s`), and transient `503`/`429` WAL retry recovery without DPM double-counting.
4. **Throughput, memory, cross-compile, and hygiene gates:**
   - `just bench-load </dev/null` (regression check with forwarding disabled) and `go test -bench=BenchmarkForwardEncode -benchmem ./internal/forward`.
   - `just check </dev/null` (includes `forbidden-words`, `fmt-check`, `lint`, `vet`, `-race`, `tidy-check`, `govulncheck`, and `CGO_ENABLED=0` static binary `<= 25 MiB`).
   - `CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build ./...` and `CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...`.
   - `python3 .github/privacy/sweep --staged` before committing.

### Post-v1 Plan: #16 (SSRF-Hardened Active /metrics URL Scraper)

This execution specification implements [Section 13](#13-ssrf-hardened-active-metrics-url-scraper-16-internalscrape) in four buildable, testable phases with zero new third-party dependencies in `go.mod` (`CGO_ENABLED=0` static binary stays within `<= 25 MiB`).

#### Core Go Types and Interfaces

1. **`internal/ingest/exposition.go` (shared bounded exposition helper):**
   - `func NegotiateExpositionMediaType(contentType string) (isOpenMetrics bool, ok bool)`
   - `func ReadAndParseExposition(ctx context.Context, r io.Reader, contentType string, rawPool, decodePool *limit.BytePool, waitTimeout time.Duration, sessionID string, maxBytes int64, now time.Time, opts DecodeOptions) (batch *pipeline.Batch, poolBHeld int64, err error)` (shared by `internal/api` `/ingest/exposition` passing `limiter.PoolA` and `internal/scrape` passing disjoint `ScrapePoolA`, enforcing chunked `rawPool` acquisition, `decodePool` acquire/shrink, and `ParseExpositionWithOptions`).
2. **`internal/scrape/policy.go`:**
   - `type BlockTier uint8` (`TierAllowed`, `TierPrivate`, `TierLoopback`, `TierBlockedAlways`)
   - `type Policy struct` (immutable compiled allowlist rules, `allowPrivate bool`, `hasLoopbackRule bool`)
   - `type ValidatedURL struct { Raw string; Canonical string; Scheme string; Host string; Port uint16; IsIP bool; Addr netip.Addr; AllowLoopback bool }`
   - `func ParsePolicy(rawAllowHosts []string, allowPrivate bool) (*Policy, error)`
   - `func (p *Policy) ValidateURL(raw string) (ValidatedURL, error)`
   - `func (p *Policy) ClassifyIP(addr netip.Addr) BlockTier`
   - `func (p *Policy) CheckIP(addr netip.Addr, allowLoopback bool) error`
   - `func (p *Policy) HasLoopbackRule() bool`
3. **`internal/scrape/client.go`:**
   - `type Resolver interface { LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) }` (defaults to `net.DefaultResolver`)
   - `type ClientOptions struct { Policy *Policy; Limiter *ingest.Limiter; ScrapePoolA *limit.BytePool; Resolver Resolver; UserAgent string; Now func() time.Time; RetainSamples bool }`
   - `type Client struct` (`func NewClient(opts ClientOptions) *Client`, `func (c *Client) FetchAndParse(ctx context.Context, sessionID string, target ValidatedURL) (batch *pipeline.Batch, poolBHeld int64, err error)` using a limit-tracking reader before `gzip.NewReader`, `MaxResponseHeaderBytes = 64 KiB`, `Proxy: nil`, `DisableCompression: true`, `DisableKeepAlives: true`, HTTP/2 disabled, sequential `DialContext` with `2s` per-addr / `5s` aggregate budget, `net.Dialer.Control`, and disabled redirects)
   - Sentinel errors: `ErrDisabled`, `ErrInvalidURL`, `ErrInvalidInterval`, `ErrTargetBlocked`, `ErrRedirectBlocked`, `ErrTimeout`, `ErrBodyTooLarge`, `ErrUnsupportedMediaType`, `ErrParseFailed`, `ErrFetchFailed`, `ErrRateLimited`, `ErrTargetLimitExceeded`, `ErrDuplicateTarget`, `ErrTargetNotFound`, `ErrSessionClosed`, `ErrDraining`, `ErrCanceled`; plus `func ErrorCode(err error) string` returning the exact API wire error code (`"scrape_*"` / `"rate_limited"` / etc.).
4. **`internal/scrape/manager.go`:**
   - `type TargetSink struct { SessionID string; SessionUID string; Recorder pipeline.Recorder }`
   - `type ScrapeResult struct { SeriesIngested int; MetricsUpdated int; HistorySamplesDroppedOutOfWindow uint64; Duration time.Duration }`
   - `type TargetStatus struct { ID string; URL string; Interval time.Duration; CreatedAt time.Time; LastScrapeAt *time.Time; LastStatus string; LastErrorCode string; LastDuration *time.Duration; LastSeriesIngested int; ScrapesTotal uint64; ErrorsTotal uint64 }` (`URL` is `CanonicalURL`)
   - `type ManagerOptions struct { Policy *Policy; Limiter *ingest.Limiter; Pipeline *pipeline.Pipeline; Readiness *selfobs.Readiness; Observer selfobs.Observer; ScrapeObserver selfobs.ScrapeObserver; Resolver Resolver; UserAgent string; Logger *slog.Logger; Now func() time.Time; RetainSamples bool }`
   - `type Manager struct` (owns `scrapePoolA = limit.NewBytePool(8<<20, 8<<20)`, `onceSem = limit.NewCountSemaphore(4)`, `intervalSem = limit.NewCountSemaphore(4)`, `inflight atomic.Int64`, and `O(MaxSessions)` `SessionUID`-keyed session map):
     - `NewManager(opts ManagerOptions) *Manager`
     - `(*Manager).ScrapeOnce(ctx context.Context, sink TargetSink, rawURL string) (ScrapeResult, error)`
     - `(*Manager).AddTarget(sink TargetSink, rawURL string, interval time.Duration) (TargetStatus, error)`
     - `(*Manager).ListTargets(sessionUID string) []TargetStatus`
     - `(*Manager).DeleteTarget(ctx context.Context, sessionUID, targetID string) error`
     - `(*Manager).OpenSession(sessionUID string)`, `(*Manager).CancelInflight(sessionUID string)`, `(*Manager).CloseSession(sessionUID string)`
     - `(*Manager).ActiveTargets() int`, `(*Manager).Inflight() int`, `(*Manager).Close()`
5. **`internal/session/store.go` (`LifecycleHook`):**
   - `type LifecycleHook interface { OpenSession(sessionUID string); CloseSession(sessionUID string); CancelInflight(sessionUID string) }`

#### Incremental Implementation Phases and Target Files (#16)

##### Phase 1: Config, Shared Ingest Helper, and `internal/scrape` Core

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `internal/config/config.go` | Modify | Add `ScrapeEnabled`, `ScrapeAllowHosts`, `ScrapeAllowPrivate` fields, CLI flags + `CARDISCOPE_*` env vars (reusing `parseAllowedHosts`), `Validate()` checks (non-empty allowlist `<= 256` when enabled, non-loopback `-allow-unauthenticated` refusal, unauthenticated loopback `-allowed-hosts` guard), and compiled `Scrape*` safety constants. |
| `internal/config/config_test.go` | Modify | Flag/env precedence, count cap, empty allowlist, non-loopback unauthenticated conflict, and loopback `-allowed-hosts` refusal tests. |
| `internal/ingest/exposition.go` | Modify | Export `NegotiateExpositionMediaType` and shared `ReadAndParseExposition` helper (parameterised by `rawPool` and `decodePool`). |
| `internal/scrape/policy.go` | Create | `ParsePolicy`, `ValidateURL`, `CanonicalURL`, `ClassifyIP` (IPv6 `2000::/3` allowlist-only Tier 3, Tier 2 loopback/private separation, Tier 2 supernet startup rule), and `CheckIP`. |
| `internal/scrape/client.go` | Create | DNS-TOCTOU-safe `Client`, `Resolver`, `DialContext` + `Control`, limit-tracking gzip/identity readers, disjoint `ScrapePoolA` + shared `PoolB` integration (`sess.ID`), and `ErrorCode(err)`. |
| `internal/scrape/manager.go` | Create | `Manager`, flat `onceSem`/`intervalSem` (`4`/`4`), `atomic.Int64` `Inflight`, single-goroutine interval targets with jittered exponential backoff, and bounded `OpenSession`/`CancelInflight`/`CloseSession`/`Close`. |
| `internal/scrape/scrape_test.go` | Create | Adversarial SSRF, allowlist/CIDR policy, DNS-rebind, redirect, zip-bomb, slow-drip, proxy-ignore, backoff, and lifecycle race tests (matrix below). |

Checkpoint: `CGO_ENABLED=1 go test -race -count=1 ./internal/config/... ./internal/ingest/... ./internal/scrape/...`

##### Phase 2: Session Lifecycle, Self-Observability, and `main.go` Wiring

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `internal/session/store.go` | Modify | Add `LifecycleHook` and `StoreOptions.LifecycleHook`; call `OpenSession` on default and created sessions, `CancelInflight` in `Session.Purge()` (preserving interval targets), and `CloseSession` in `Session.Close()` before `recordMu.Lock(); Catalogue.Close()`. |
| `internal/session/session_test.go` | Modify | Verify `OpenSession`, `CancelInflight` on `Purge`, and `CloseSession` on `Delete`, TTL expiry, and `Store.Close` under `-race`. |
| `internal/selfobs/probes.go` | Modify | Add `ScrapeObserver` and `NopScrapeObserver`. |
| `internal/selfobs/metrics.go` | Modify | Add `ScrapeTargetsActive` and `ScrapeInflight` callbacks on `MetricsOptions` and the four `cardiscope_scrape_*` metric families (with `//nolint:misspell` on `"canceled"`). |
| `internal/selfobs/selfobs_test.go` | Modify | Update `wantFamilies` and assert fixed low-cardinality scrape metric labels. |
| `cmd/cardiscope/main.go` | Modify | Validate `scrape.ParsePolicy` before `history.NewManager` and `lc.Listen`; log `slog.Warn` on stale flags when disabled; forward-declare `scrapeMgr`; hoist shared `pipe` and `limiter` into `runServer`; construct `scrapeMgr` before `session.NewStore`; register `defer scrapeMgr.Close()` after `store.Close()` and `queryEngine.Close()` (LIFO); log `"scrape_enabled"`. |
| `cmd/cardiscope/main_test.go` | Modify | Startup refusal tests (invalid allowlist syntax, Tier 1/Tier 2 rules, loopback `-allowed-hosts`) and graceful `SIGTERM` shutdown with an active interval scraper. |

Checkpoint: `CGO_ENABLED=1 go test -race -count=1 ./internal/session/... ./internal/selfobs/... ./cmd/cardiscope/...`

##### Phase 3: HTTP API Handlers and Auth/CSRF/Origin Guards

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `internal/api/api.go` | Modify | Add `Scraper *scrape.Manager` to `Options`; add `requireAdminPrincipal`; register `/api/v1/sessions/{id}/scrape`, `/api/v1/sessions/{id}/scrape/targets`, and `/api/v1/sessions/{id}/scrape/targets/{target_id}`; reuse `ingest.ReadAndParseExposition` in `routeIngestExposition`; populate `AuthMeResponse.ScrapeEnabled` in both `routeAuthMe` and `routeAuthLogin`. |
| `internal/api/scrape_api.go` | Create | Route handlers, request/response structs, guard ordering (`requireAdminPrincipal`, `checkPromSameOrigin`, `scrape_disabled`, drain, session lookup, UUIDv4 check), and sentinel-to-wire mapping (reusing `statusClientClosedRequest`, `//nolint:misspell` on `"scrape_canceled"`). |
| `internal/api/api_test.go` | Modify | Disabled `403 scrape_disabled`, scope isolation (`Admin`/`Session`/`Ingest`/unauthenticated), CSRF/Basic/Origin/HostGuard rejections, one-shot scrape, target CRUD, `409` duplicate, `422 validation_failed`, `429` caps, coarse errors, and `ScrapeEnabled` on `/auth/me` and `/auth/login`. |

Checkpoint: `CGO_ENABLED=1 go test -race -count=1 ./internal/api/...`

##### Phase 4: Embedded Web UI Modal and Documentation

| File Path | Action | Scope |
| :--- | :---: | :--- |
| `internal/web/index.html.tmpl` | Modify | Add hidden **Scrape URL** button in Overview header and `#scrape-modal-backdrop` modal dialog. |
| `internal/web/assets/app.js` | Modify | Gate scrape button on `auth.scrape_enabled`; wire `#scrape-modal-backdrop` into `closeAllModals()`, global `Tab` focus-trap array, `resetSessionContext()`, and 5s live target refresh while open; render via `textContent` with `X-Cardiscope-CSRF: 1`. |
| `internal/web/assets/app.css` | Modify | Styles for `#scrape-modal` and target status table using `--t2o-*` tokens (WCAG 2.1 AA in light and dark themes). |
| `internal/web/web_test.go` | Modify | Extend `node` `vm` harness tests verifying scrape controls stay hidden when `scrape_enabled` is false and render untrusted target strings via `textContent` when true. |
| `LOOP.md` | Modify | Add `internal/scrape/` to `guarded-paths`. |
| `README.md` | Modify | Document `-scrape-enabled`, `-scrape-allow-hosts`, `-scrape-allow-private`, CUJ 1/CUJ 2 examples, and SSRF guardrails. |
| `SECURITY.md` | Modify | Document active scraper threat model, default-off posture, blocked IP ranges, DNS-rebind protection, and Admin/loopback-only authorisation. |

Checkpoint: `CGO_ENABLED=1 go test -race -count=1 ./internal/web/...`

#### Adversarial Security Test Matrix

Every test runs under `CGO_ENABLED=1 go test -race ./...`. Construct userinfo bypass URLs programmatically in test code (avoiding literal embedded-credential URL syntax, which triggers `.github/privacy/identifier-patterns.txt:38`) and construct RFC 1918 and RFC 7526 IPv4 test addresses via `netip.AddrFrom4([4]byte{...})`:

| Category | Test Cases Required | Expected Result |
| :--- | :--- | :--- |
| **Blocked IPv4 CIDRs (Tier 1 & Tier 2)** | `0.0.0.0`, `0.1.2.3`, `100.64.0.1`, `100.100.100.200`, `127.0.0.1`, `127.255.255.254`, `169.254.169.254`, `169.254.170.2`, `192.0.0.192`, `198.18.0.1`, `224.0.0.1`, `240.0.0.1`, `255.255.255.255`, plus RFC 7526 `192.88.99/24` and RFC 1918 `10/8`, `172.16/12` (start/end), `192.168/16` via `netip.AddrFrom4` | All rejected with `ErrTargetBlocked` when `allowPrivate=false`. With `allowPrivate=true`, Tier 2 private IPs pass when allowlisted, loopback passes only with a literal loopback allowlist rule, and Tier 1 (including `100.100.100.200` inside `100.64.0.0/10` and RFC 7526 `192.88.99/24`) remain unconditionally rejected. |
| **Blocked IPv6 & Tunnel/Mapped CIDRs** | `::`, `::1`, `::169.254.169.254` (`::/96`), `fc00::1`, `fd12:3456::1`, `fd00:ec2::254`, `fe80::1`, `fe80::1%eth0`, `ff02::1`, `::ffff:127.0.0.1`, `::ffff:169.254.169.254`, IPv4-mapped RFC 1918 (`::ffff:0a00:0001`), `::ffff:0:169.254.169.254`, `64:ff9b::169.254.169.254`, `64:ff9b:1::0a00:0001`, `2001:0:a9fe:a9fe::1`, `2001:2::1`, `2001:10::1`, `2001:20::1`, `2002:a9fe:a9fe::1`, `100::1`, `fec0::1`, `4000::1` | Unmapped and rejected with `ErrTargetBlocked` (only `2000::/3` minus Tier 1/2 allowed by default). With `allowPrivate=true`, only `fc00::1`, `fd12:3456::1`, `2001:2::1`, IPv4-mapped RFC 1918 (and `::1` / `::ffff:127.0.0.1` only with literal loopback allowlist) pass; `::169.254.169.254`, `fd00:ec2::254`, `::ffff:169.254.169.254`, `fe80::1`, zone IDs, NAT64, Teredo, ORCHID, and 6to4 remain unconditionally rejected. |
| **DNS-Rebind, Poisoned RRset & Loopback Isolation** | Injectable fake `Resolver`: (a) alternates `[198.51.100.10]` then `[169.254.169.254]`; (b) mixed `[198.51.100.10, 169.254.169.254]`; (c) `17` addresses (`> ScrapeMaxDNSAddrs`); (d) allowlisted hostname resolving to `127.0.0.1` with `allowPrivate=true`; (e) 2-address sequential failover where addr 1 times out at `2s` and addr 2 succeeds inside `5s` | (a) `LookupNetIP` called once, literal IP dialled, `Host`/SNI preserved; (b)-(d) rejected with `ErrTargetBlocked` and zero TCP connections; (e) fails over within `5s`. |
| **Raw-Socket `Control` Defence** | Direct `rawDialer.Control("tcp4", "169.254.169.254:80", nil)` and `rawDialer.Control("tcp6", "[::ffff:169.254.169.254]:80", nil)` | Returns `ErrTargetBlocked` before `connect(2)`. |
| **Redirect Blocking** | Allowlisted `httptest.Server` returning `301`, `302`, `303`, `307`, `308` with `Location: http://169.254.169.254/latest/meta-data/` | Aborted with `422` `scrape_redirect_blocked`; second target receives zero requests; `Location` absent from response and logs. |
| **Gzip Bomb, Oversized & `PoolA` Headroom** | (a) `< 16 KiB` gzip bomb expanding to `16 MiB`; (b) `9 MiB` identity body; (c) `9 MiB` compressed gzip body (testing limit-tracking reader before `gzip.NewReader`); (d) duplicate/unsupported `Content-Encoding` and `text/html` `Content-Type`; (e) concurrent slow scrapes targeting session `S` saturating disjoint `ScrapePoolA` (`8 MiB`) while concurrent `POST /api/v1/write` requests target the **same session `S`** (and a second session `S2`) | (a)-(c) Deterministically `413` `scrape_body_too_large` with permits returned to `0`; (d) `502` `scrape_fetch_failed` and `415` `scrape_unsupported_media_type`; (e) both same-session (`S`) and cross-session (`S2`) Remote-Write requests succeed with `204` without `PoolA` starvation (zero `429`s from scrape pressure). |
| **Slow-Drip Tarpit & Backoff** | Server sleeping past response-header timeout or trickling `1 B/200ms` past `10s`; failing interval targets at `interval_seconds = 15` (verifying growth up to `5m` and reset on `"ok"`) and `interval_seconds = 3600` (verifying consecutive failures never produce `nextDelay < 3600s` even with negative jitter) | Aborted with `504` `scrape_timeout`, permits released, zero leaked goroutines; backoff grows to `max(interval, 5m)`, stays strictly `>= interval` across all jitter draws, and resets on recovery. |
| **Proxy-Env Ignore** | Set `HTTP_PROXY` / `HTTPS_PROXY` to a trap `httptest.Server` during scrape | Trap proxy receives zero requests. |
| **Allowlist & URL Parser Bypasses** | `file:///etc/passwd`, `gopher://127.0.0.1:6379/`, programmatic userinfo URL, `http://allowed.example.com\@evil.example.com/metrics`, `http://allowed.example.com./metrics`, `http://allowed%2eexample.com/metrics`, `http://ALLOWED.example.com:9100/metrics` (case-fold pass), `http://127.1/metrics`, `http://0177.0.0.1/metrics`, `http://0x7f000001/metrics`, `http://2130706433/metrics`, `http://[::ffff:127.0.0.1]/metrics` (`allowPrivate=false`), `http://exämple.com/metrics`, `http://allowed.example.com:080/metrics`, `http://allowed.example.com/metrics\r\nX-Inject: 1`, `http://staging.example.com/metrics` against `*.staging.example.com`, un-allowlisted host asserting `Resolver` call count `== 0` | Every bypass vector rejected with `403` `scrape_target_blocked` (zero DNS queries for un-allowlisted hostnames); valid uppercase `ALLOWED.example.com:9100` case-folds and succeeds. |
| **Error Oracle & Privacy Hygiene** | Capture API errors, `slog` JSON buffer, and `GET /metrics` across blocked IP, DNS NXDOMAIN, TCP refused, TLS mismatch, HTTP 500 with sensitive body, and malformed exposition with sensitive label value | DNS/TCP/TLS/HTTP-500 all return identical `502` `scrape_fetch_failed`; allowlist and IP blocks return identical `403` `scrape_target_blocked`; zero raw IPs, URLs, upstream bodies, or label values in errors, logs, or `/metrics`. |
| **Auth, CSRF, Origin, and HostGuard** | Unauthenticated (`401`), `ScopeSession` (`403` even when disabled), `ScopeIngest` (`403`), `Authorization: Basic` (`401`), missing `X-Cardiscope-CSRF: 1` (`403`), `Sec-Fetch-Site: cross-site` / `Origin: https://evil.example.com` (`403`), non-loopback `Host` (`403`), startup refusal on loopback `-allowed-hosts *`, credential non-forwarding check | All unauthorised / cross-origin / CSRF attempts rejected; outbound scrape requests carry zero incoming credentials. |
| **Lifecycle, Purge Preservation & Goroutine Cleanup** | Concurrent one-shot + active interval targets during `Session.Purge()` (confirming interval targets remain active while in-flight attempt cancels), `Store.Delete()`, TTL expiry, slug delete-and-recreate, and process `SIGTERM` under `-race`; verify `ModePredictOnly` + `Catalogue` + `history.SessionStore` ingestion | Zero data races; `Purge` preserves targets while clearing data; `Delete`/expiry/`SIGTERM` stop all interval targets and cancel in-flight scrapes; recreated slug starts with zero targets; `ActiveTargets() == 0`, `Inflight() == 0`, and goroutine count returns to baseline. |

#### Verification Commands (#16)

1. `just check </dev/null` (runs `forbidden-words`, `fmt-check`, `lint`, `vet`, `CGO_ENABLED=1 go test -race ./...`, `tidy-check`, `govulncheck`, and `<= 25 MiB` `CGO_ENABLED=0` static binary build).
2. `CGO_ENABLED=1 go test -race -count=1 ./internal/scrape/... ./internal/api/... ./internal/session/... ./internal/config/... ./internal/ingest/... ./internal/selfobs/... ./internal/web/... ./cmd/cardiscope/...`
3. `CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build ./...` and `CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...`
4. `python3 .github/privacy/sweep --staged` before committing and `just forbidden-words </dev/null` before pushing.
5. Security review verdict required on every `#16` PR (guarded security paths `internal/scrape/` and `internal/session/`).

### #117 Build Plan (Single Workspace, before v1.0.0)

Implements [Single Workspace (#117)](#single-workspace-117) in five pull requests, in order. #117 lands before `v1.0.0`: the release soak waits for it. Rules for every pull request:

- It keeps all four CI steps green on its own (see Verification Commands below), so a pull request that breaks a caller fixes that caller in the same change.
- A pull request that changes behaviour adds a test that fails on the unchanged code first; a pure rename or removal (PR 2 and PR 3 in part) proves itself by the unchanged tests still passing.
- Each touches paths that `LOOP.md` lists as guarded, so each gets a review verdict before merge.
- Pull requests 1-4 say `Refs #117`; pull request 5 closes it.
- The `-max-series` default stays `250,000` until pull request 5, so no interim build defaults to `1M` before that size is measured (the flag already accepts up to `1,000,000`).

1. **PR 1 (`#117-A`, `refactor!:`) - Workspace surface: auth, config, API, ingest, scrape, UI, soak kit, and docs.**
   - `internal/workspace` replaces `internal/session`: `Workspace` with `Reset` (sets `enforce_forwarding` to `false` and invalidates the prediction and `LabelList` caches), `Close`, `Recorder`, `CompiledRules`, `IncludedDPM`, and `EnforceForwarding`; shared-token auth and a cookie store without scopes; `HostGuard` moved unchanged; `CSRF` moved with its `/prom/` exemption matcher changed from `/api/v1/sessions/{id}/prom` to `/api/v1/prom`.
   - Interim caps: catalogue and history code is not changed. `config.Load` sets the internal `Config.MaxSessions = 1` and `Config.MaxSeriesPerSession = Config.MaxSeriesGlobal = -max-series` (fields kept, no flags), and `internal/config` sets every per-session constant to its global value: `DefaultMaxSessions = 1`, series, string bytes, metrics, label names, ingest Pool A and Pool B, `QueryMemPoolSessionBytes`, the forwarding verdict, inflight, and wire pools, `ScrapePoolA`, and the history spool series floor. The `ScanSeries` sub-index window, today `QueryMemPoolSessionBytes / 6`, becomes a fixed `4 MiB` constant first so that raise does not widen it. With one session allowed and open, the catalogue's spare floor is zero, so the workspace is never capped below the global limits. PR 2 and PR 3 delete these.
   - `internal/config`: `-max-series` (default `250000` until PR 5), `-auth-token`, `-auth-token-file`, `CARDISCOPE_AUTH_TOKEN`, `CARDISCOPE_AUTH_TOKEN_FILE` (mutually exclusive); remove the session flags; refuse the removed environment variables; rename `MaxRulesPerSession` to `MaxRules`, `maxAdminTokenFileBytes` to `maxAuthTokenFileBytes`; delete `DefaultSessionID`, `SessionRateLimit`, and `ReservedAdminCookies`; rename `MaxSessionBodyBytes` to `MaxWorkspaceBodyBytes`.
   - `internal/pipeline`: `ProcessSession` -> `ProcessBatch`; remove `Batch.SessionID`.
   - `internal/forward`: drop the `session_id` log key.
   - Soak kit: `cmd/soak` drives one workspace at today's `250k` shape with the token in `CARDISCOPE_AUTH_TOKEN`, no session flags, and no `cardiscope_active_sessions` read; remove the `sessions` subcommand and the `soak-sessions` recipe. `justfile` `bench-load` runs `./internal/workspace` instead of `./internal/session`.
   - Tests (each fails first on the unchanged code): with auth off on loopback, requests need no credential and the `Host` guard still applies; with a token, Bearer works on every route, a Basic password works on `POST /api/v1/write` and gets `401` elsewhere, and a login cookie works on the API and scrape routes but gets `401` on `POST /api/v1/write` and `GET /metrics`; the CSRF `/prom/` exemption and same-origin guard apply at `/api/v1/prom/`; startup refuses a non-loopback listener without a token or `-allow-unauthenticated`, a token with `-allow-unauthenticated`, more than one of the four token sources, a token under `32` bytes, and any removed environment variable; each of the four sources on its own enables auth; reset clears series and history, keeps rules and `included_dpm`, and sets `enforce_forwarding` to `false`; old `/api/v1/sessions` paths return `404`; removed flags fail as unknown; a workspace admits `250,000` series (the old per-session default was `100,000`); `GET /api/v1/auth/me` returns only `auth_enabled` and `scrape_enabled`; the `node` `vm` UI harness finds no session picker and a **Reset workspace** dialog.
   - Guarded paths: `internal/session/` (deleted), `internal/workspace/`, `internal/ingest/`, `internal/scrape/`, `internal/forward/`, and `LOOP.md` itself (its `guarded-paths` entry `internal/session/` becomes `internal/workspace/`, an edit the run owner makes).
2. **PR 2 (`#117-B`, `refactor:`) - Single caps in the catalogue and byte pools.**
   - `internal/catalogue`: delete `tieredPool`, `sessionQuota`, and the floors; plain atomic counters for series, string bytes, metrics, and label names; `max_label_pairs = 16 * max_series`.
   - `internal/limit`: `BytePool` loses its session key: `NewBytePool(limit int64)`, `Acquire(ctx, n int64, timeout time.Duration) error`, `TryAcquire(n int64) error` (still `ErrPoolLimitExceeded` for a request above the limit and `ErrPoolExhausted` for no headroom, which callers and tests tell apart), `Release(n int64)`, `ReleasePartial(n int64)`; `SessionUsed` is deleted. Every caller changes with it.
   - `internal/config`: delete the per-session pool and catalogue constants.
   - Tests: admission stops at exactly `-max-series`; the label-pair cap follows `-max-series` (fails first: today it is fixed); `cap_reason` values unchanged; a full `ForwardVerdictPool` or ingest pool (Pool A or Pool B) returns `429` and a full `ForwardInflightPool` returns `503` as today. Tests of floors and burst lending are deleted with the code, each named in the pull request body.
   - Guarded paths: `internal/ingest/`, `internal/forward/`, `internal/scrape/`, `internal/history/` (byte-pool call sites only), `internal/workspace/`.
3. **PR 3 (`#117-C`, `refactor:`) - One history store sized for `1M` series.**
   - `internal/history`: `Store` replaces `SessionStore`; `Manager.Open()` and `Manager.Status(now)`; `<scratch-root>/workspace/` layout; startup with a valid sentinel wipes every non-marker entry; oldest-first eviction; no seal stagger; spool triggers `clamp(effectiveDiskCap / 4, 1 MiB, max(16 MiB, 256 B * max_series))`; seal partitions `min(64, ceil(series / 8,192))`, and a seal of more than `8` partitions holds both seal slots; reservoir-sampled split points for a metric above `8,192` series; `max_spool_series` and `max_segment_series` at `2 * max_series`; `spoolSeriesBudget` reduces to one atomic counter.
   - Callers: `internal/query` (`*history.Store`), `internal/api` (`Status(now)`), `internal/workspace`, `cmd/soak` fault checks that look for `sessions/`, and `tools/relabeldiff/query_diff_test.go`; `internal/config` deletes `Config.MaxSessions`, `Config.MaxSeriesPerSession`, and `DefaultMaxSeriesPerSession`.
   - Tests: reset fencing under concurrent writers and queries; startup removes a leftover `sessions/` tree beside a valid sentinel (fails first); shutdown wipe of `workspace/`; eviction order is oldest `maxTS` first; `diskEvictedUntilMs` never moves backwards; `TestHistory1M` as in [Testing Strategy #6](#testing-strategy), run by `just bench-load-1m`.
   - Guarded paths: `internal/history/`, `internal/workspace/`.
4. **PR 4 (`#117-D`, `perf:`) - `Predict` and `LabelList` at `1M` series.**
   - `internal/catalogue`: `NumShards()` and `VisitShards(next, fn)` for the `rules.ShardedCatalogueReader` interface; `LabelList(now)` series-only recompute at most every `prediction_churn_interval`.
   - `internal/rules`: the two-phase pass (parallel evaluation, serial fold) in [Section 4](#4-rule-ir-relabel-engine-predictor-and-emitters-internalrules-internalemit), with a pass memo and eval workspace per worker.
   - `internal/workspace` and `internal/api`: the churn interval for the prediction and `AMProjection` caches; `max_concurrent_dry_runs = 2` for `POST /rules/validate`; constants in `internal/config`.
   - Tests: the parallel result equals the serial result on randomised catalogues with collapses inside and across shards, under `-race`; a rule edit always recomputes; a reset always invalidates; series churn within `15s` reuses the cache; a third concurrent dry run waits; `TestPredict1M` run by `just bench-load-1m` passes at p95 `< 500 ms`.
   - Guarded paths: `internal/workspace/`.
5. **PR 5 (`#117-E`, `feat!:`) - `1M` default, budget test, and soak size; closes #117.**
   - `internal/config`: `-max-series` default `1000000`. `cmd/cardiscope/main.go`: the startup `WARN` when `GOMEMLIMIT` is set below the scaled estimate.
   - `internal/workspace/budget_test.go`: `TestBudget1M`. `justfile`: new `bench-load-1m` recipe (`go test -tags=loadbudget -count=1 -p 1 -v -timeout 60m -run 'TestBudget1M|TestPredict1M|TestHistory1M' ./internal/workspace ./internal/rules ./internal/history`; `-count=1` so every run measures rather than replaying a cached result, and `-p 1` so the three packages run one at a time and no test's timing or memory shares the machine with another); `soak` defaults to `--memory=2g`, `GOMEMLIMIT=1600MiB`, `--cpus=4`, a `3 GiB` disk cap, and `3h`.
   - `cmd/soak`: the `1,000,000`-series workload and the pass criteria in Testing Strategy #7.
   - `README.md` and `Dockerfile`: container guidance from [Section 9](#9-self-observability-configuration-and-packaging-internalselfobs-internalconfig); the pull request body calls out the new default and its memory need as a breaking change.
   - `docs/design.md`: replace the estimated `1M` heap with the `TestBudget1M` measurement, applying the rule in [Unified Process-Wide Memory Budget](#unified-process-wide-memory-budget) if it is `1,280 MiB` or more.
   - Exit check for AC2 (no session concept remains): `rg -n -i 'session' internal cmd tools test justfile README.md SECURITY.md examples` shows no tenancy references; any remaining hit is named in the pull request body with why it is not tenancy.
   - Evidence: `just bench-load-1m </dev/null` output. The `3`-hour `1M` soak ([Testing Strategy #7](#testing-strategy)) stays the owner-run release gate after merge.
   - Guarded paths: `internal/workspace/`.

#### Target Files (#117)

| File | PR | Action | Purpose |
| :--- | :--- | :--- | :--- |
| `internal/session/auth.go`, `csrf.go`, `hostguard.go`, `store.go`, `session_test.go`, `budget_test.go` | 1 | Delete | Replaced by `internal/workspace`. |
| `internal/workspace/workspace.go`, `auth.go`, `csrf.go`, `hostguard.go`, `workspace_test.go`, `budget_test.go` | 1 (4, 5) | Create | Workspace, shared-token auth, cookies, CSRF, `Host` guard; `budget_test.go` moves `TestCombinedBudget100k` and `BenchmarkIngestPRW2WithHistory` (PR 1) and gains `TestBudget1M` (PR 5). |
| `internal/config/config.go`, `config_test.go` | 1-5 | Modify | Flags, environment refusal, interim and then deleted per-session constants, new constants, default. |
| `cmd/cardiscope/main.go`, `main_test.go` | 1, 5 | Modify | Wiring without sessions; `GOMEMLIMIT` warning. |
| `internal/api/api.go`, `api_test.go`, `prom_api.go`, `prom_api_test.go`, `scrape_api.go`, `scrape_api_test.go` | 1, 3, 4 | Modify | Routes, `WorkspaceSummary`, `AuthMeResponse`, `Status(now)`, dry-run semaphore. |
| `internal/ingest/handler.go`, `exposition.go`, `limiter.go`, `ingest_test.go`, `bench_test.go` | 1, 2 | Modify | Token check; single pools. |
| `internal/pipeline/pipeline.go`, `pipeline_test.go` | 1 | Modify | `ProcessBatch`; no `Batch.SessionID`. |
| `internal/forward/forwarder.go`, `forwarder_test.go` | 1, 2 | Modify | No `session_id` log key; single pools. |
| `internal/scrape/manager.go`, `client.go`, `policy.go`, `scrape_test.go` | 1, 2 | Modify | One target list, lifecycle hook; single pool. |
| `internal/selfobs/metrics.go`, `probes.go`, `selfobs_test.go` | 1 | Modify | Drop `cardiscope_active_sessions`. |
| `internal/emit/summary.go`, `summary_test.go` | 1 | Modify | Drop the session line. |
| `internal/rules/ir.go`, `relabel.go` | 1, 4 | Modify | `MaxRules`; per-worker pass memo. |
| `internal/rules/enforce.go`, `rules_test.go` | 2, 4 | Modify | Single verdict pool; parallel-equals-serial tests. |
| `internal/rules/predict.go` | 4 | Modify | Two-phase pass. |
| `internal/rules/budget_test.go` | 2, 4 | Modify | Drop session config; add `TestPredict1M`. |
| `internal/web/index.html.tmpl`, `assets/app.js`, `web_test.go` | 1 | Modify | No picker or Sessions view; Reset dialog. |
| `internal/catalogue/catalogue.go`, `catalogue_test.go`, `hll.go`, `valuetable.go` | 2, 4 | Modify | Atomic caps; `VisitShards`; `LabelList` interval. |
| `internal/limit/limit.go`, `limit_test.go` | 2 | Modify | `BytePool` without session key. |
| `internal/query/engine.go`, `iterator.go`, `parse.go`, `queryable.go`, `query_test.go` | 2, 3 | Modify | Single `QueryMemPool`; `*history.Store`. |
| `internal/history/session_store.go` -> `store.go`, `session_store_test.go` -> `store_test.go` | 3 | Rename | `Store`. |
| `internal/history/manager.go`, `spool.go`, `seal.go`, `coalesce.go`, `evict.go`, `disk_budget.go`, `degrade.go`, `worker.go`, `snapshot.go`, `csg_reader.go`, `zstd_pool.go` and their tests | 2, 3 | Modify | Byte-pool calls (PR 2); layout, sizing, eviction, wipe (PR 3). |
| `internal/history/budget_test.go` | 3 | Create | `TestHistory1M`. |
| `cmd/soak/client.go`, `faults.go`, `loader.go`, `main.go`, `soak.go`, `soak_test.go`, `supplemental.go`, `synthkit.go` | 1, 3, 5 | Modify | One workspace (PR 1), `workspace/` path (PR 3), `1M` size (PR 5). |
| `test/e2e/alloy_e2e_test.go` | 1 | Modify | Paths without `/sessions/default`. |
| `tools/relabeldiff/forward_diff_test.go` | 1 | Modify | No `Batch.SessionID`. |
| `tools/relabeldiff/query_diff_test.go` | 3 | Modify | `history.Store`, `Manager.Open`. |
| `justfile` | 1, 5 | Modify | `bench-load` path; remove `soak-sessions`; add `bench-load-1m`; soak defaults. |
| `README.md`, `SECURITY.md`, `examples/alloy-remote-write-v1.alloy`, `examples/alloy-remote-write-v2.alloy` | 1 (5) | Modify | Auth, endpoints, data handling (PR 1); container size (PR 5). |
| `Dockerfile` | 5 | Modify | Container guidance. |
| `LOOP.md` | 1 | Modify | `guarded-paths` entry (run owner). |

#### Verification Commands (#117)

Every pull request runs the four CI steps, with stdin from `/dev/null`: `just check`, `just tools-check`, `just bench-load`, and `CGO_ENABLED=1 go test -tags=e2e -race -count=1 ./test/e2e/...` (with Alloy available). PRs 3-5 also report `just bench-load-1m` output from the author's machine, naming its CPU and `GOMAXPROCS`; it is not a CI step.

### #19 Build Plan (Per-Metric Overflow Sampling)

Three pull requests in order, designed in [Section 14](#14-per-metric-overflow-sampling-19-internalcatalogue). Each runs the four CI steps listed in [Verification Commands (#117)](#verification-commands-117). Each new test is committed on its own first, so CI shows it red before the change that makes it pass. PRs 1 and 2 say `Refs #19`; PR 3 says `Closes #19`.

1. **PR 1 (`#19-A`, `feat(catalogue):`) - per-metric cap and estimates in the catalogue, off by default.**
   - `internal/catalogue`: `Options.MaxSeriesPerMetricPercent` (`0` or `100` turns the cap off, so behaviour is unchanged until PR 3); the admission order and `metric_series_limit`; the mixed unseen stale rule; `overflowTable`, slots, and ranking and release in `Sweep`; overflow fields on `SummarySnapshot` and `MetricSnapshot`; overflow record counters that survive reset. `internal/config`: the fixed constants.
   - Red first: `TestPerMetricCapPreservesSmallMetricDiscovery` (`-max-series` `1,000`, `pct = 50`, a `5,000`-series flood of one metric, then `100` series of a second, all of which must be captured), committed with the option present but not enforced, so it fails on `0` of `100` captured rather than on a compile error.
   - Test seams (unexported, test-only): a hook `testHookAfterPreCheck` called between the pre-checks and the locked check, and a count of successful series-quota acquires on the series `capCounter`. They make the two concurrency properties deterministic, so a broken implementation fails every run rather than only when a race window happens to open.
   - Tests under `-race`: the cap formula including `pct = 100` and `max(1, ...)`; **exact cap:** with the metric at `metric_cap - 1`, `16` writers of new series of that metric are all held at `testHookAfterPreCheck` (so all `16` passed the pre-check) and then released together, and exactly `1` is admitted (a check made only outside the lock admits `16`), followed by a stress run of `16` writers x `10,000` series that ends at exactly `metric_cap`; **a refused series holds no quota:** `10,000` new series of a metric at its cap leave the successful series-acquire count unchanged (an implementation that acquires and then releases moves it `10,000` times), and a series of another metric then takes the last free series slot with `cap_reached` still false; `metric_series_limit` never sets `cap_reached`, and a mixed unseen stale series of a capped metric returns `admitted = false`; `series_limit` is reported when the workspace is already full as a series of a metric at its cap arrives; **live versus sticky state:** on a fake clock, a `series_limit` refusal sets `cap_reached` and `cap_overflowing`; after the captured series expire, a new series of another metric is admitted while `cap_reached` stays true; at `3 spans` after the last refusal `cap_overflowing` is false, and a new refusal sets it again; a `string_memory` refusal does not stop a later series that needs no new strings; `metric_series_limit` never sets either flag; sketch accuracy within `4 x 1.6%` at `1k`, `50k` and `700k` distinct deterministic hashes; decay on a fake clock (at `lastOverflowAt + 3 spans - 1ns` the metric is `overflowing` with a positive estimate; at `+ 3 spans` the flag is false and the next `Sweep` releases the slot; at `+ 4 spans` the estimate is `0`); **Sweep-assigned slots:** a metric that overflows untracked once every `60s` gets a slot from `Sweep`, reports `estimated_series: null` with `estimate_partial` until its next overflow and a positive estimate after it, and keeps the slot across the sweeps in between; with `65` metrics overflowing at equal rank, slots in use stay at `64` and no slot changes hands over ten sweeps; a `1.3x` candidate replaces the lowest slot within two sweeps, a `1.2x` one never does, and swaps stay at most `8` per sweep; reset clears slots while the record counters stay monotonic.
   - Memory gates: `TestOverflowSketchBudget` (CI) asserts at most `64` slots under a `200`-metric overflow and per-slot size at most `20 KiB` counting pointees. `TestMetricEntrySize` (CI) is the separate entry-growth gate: it asserts `unsafe.Sizeof(metricEntry{})` is at most the size measured on `main` before PR 1 (a constant recorded in the test) plus `32 B`, which with size-class rounding keeps the `25,000`-metric growth within the `1.53 MiB` row above. `TestOverflowSketchHeap` (`-tags=loadbudget`, added to `just bench-load`, so in CI) measures the slots alone: its baseline is a post-GC `HeapInuse` reading taken after the catalogue already holds `25,000` registered metrics and no overflow; it then overflows `64` of them into slots and asserts a post-GC delta of at most `1.25 MiB`. `TestOverflowFlood1M` (added to `just bench-load-1m` with `./internal/catalogue`, owner-run) sends `1,200,000` series of one metric and `100` series each of `1,000` others at the `1M` defaults with `pct = 50`, and asserts the flooding metric holds exactly `500,000`, every small series is captured, `cap_reached` stays false, and the flood's estimate is within `6.5%` of `700,000`. It also records first-fill admission throughput (series admitted per second while the `1,000,000` unseen series arrive) and is run on the base commit and the head on the same machine; PR 1 does not merge if the head is more than `10%` slower. It reports overflow-path ingest throughput against the cap-reached path in the same run, without a gate.
   - Not a guarded path.
2. **PR 2 (`#19-B`, `feat(api,web):`) - overflow in the API, UI and Markdown summary.**
   - `internal/api`: `OverflowSummary`, the limits table, the `MetricRow` fields, and the `/metrics` filter and sort, with [Section 7](#7-versioned-json-api-apiv1-internalapi) updated. `internal/web`: banner, sidebar line, row badge, toggle, sort and detail card, with [Section 8](#8-embedded-web-ui-internalweb) updated. `internal/emit/summary.go`: the overflowing metrics list. `HistorySeriesResponse` (`internal/api/prom_api.go`, which today carries only `cap_reached` and `overflow_estimated_series`) gains `metrics_overflowing`, so `POST /history/series` and the Series table warn when per-metric overflow, not only the workspace cap, leaves history incomplete. Docs: [Section 3](#3-cardinality-engine-and-active-series-estimation-internalcatalogue) item 9 (the `admitted` contract: a short-lived `[sample, StaleNaN]` series is also `false` when its metric is at its cap) and the captured-series ceiling in [Scalability, Accuracy, and Operational Limits](#scalability-accuracy-and-operational-limits) (warnings also on per-metric overflow).
   - This is useful before PR 3: when the workspace cap is hit, the UI already names the overflowing metrics and their estimates.
   - Red first: an API test that floods a `-max-series` `100` workspace and expects `overflow.top[0]` to name the flooding metric with an estimate (fails: the field is absent).
   - Tests: the new fields; `overflow=only` and `sort=overflow_desc`; `400` on other values; the limits table for each reason, including `raisable: false` at `-max-series=1000000` and at `pct = 100`; `web_test.go` banner states: live FAIL (`cap_overflowing`, with "being refused" wording), per-metric WARN, and the historical notice (`cap_reached` with `cap_overflowing` false), whose text says the limit was reached earlier, never says series are being refused, and offers no reset as the fix; the "cannot be raised" text and `textContent` rendering of names; `summary_test.go`; a headless browser render of both themes with zero `securitypolicyviolation` events, as in `M12`.
3. **PR 3 (`#19-C`, `feat(config):`) - the flag, workspace wiring and self-telemetry; closes #19.**
   - `internal/config`: `-max-series-per-metric-percent` and `CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT`, default `50`, range `1..100`. `internal/workspace` passes it to `catalogue.Options`. `internal/selfobs` and `cmd/cardiscope`: the three metric families.
   - Red first: a workspace test where `-max-series=150` at the default percentage caps a flooding metric at `75` series (fails while unwired).
   - Tests: flag, variable and precedence, with `0` and `101` rejected; the families render and a flooded metric's name is absent from `/metrics`.
   - Docs: [Section 3](#3-cardinality-engine-and-active-series-estimation-internalcatalogue) item 5, the [Section 9](#9-self-observability-configuration-and-packaging-internalselfobs-internalconfig) configuration table and `/metrics` list, and `README.md`. The release note comes from this pull request's title, because release-please reads the squash commit subject, so the title names the behaviour change (one metric above half of `-max-series` is now capped), and the body repeats it.
   - Evidence: `just bench-load` (with `TestBudget100k` and `TestCombinedBudget100k` at their existing gates) in CI, and owner-run `just bench-load-1m` output with `TestBudget1M` and `TestOverflowFlood1M`, naming CPU and `GOMAXPROCS`.
   - Guarded path: `internal/workspace/`, so it needs a real Codex or owner verdict.

### #18 Build Plan (Offline Catalogue Snapshots)

Implements [Section 15](#15-offline-catalogue-snapshots-18-internalsnapshot) in five pull requests, in order, each landing on its own after this design. Rules for every pull request:

- It keeps the CI steps green on its own (see Verification Commands below).
- A pull request that changes behaviour adds tests that fail on the unchanged code first, and its body names how each was seen red.
- Pull requests 1-4 say `Refs #18`; pull request 5 closes it.
- Pull request 3 touches `internal/workspace/` and `internal/ingest/`, paths `LOOP.md` lists as guarded, and gets a real review verdict before merge. No step touches `internal/history/`, `internal/scrape/`, or `internal/forward/`.

1. **PR 1 (`#18-A`, `feat(catalogue):`) - Deterministic DPM totals and the frozen catalogue.**
   - `internal/catalogue`: `IngestDPM` sums per-metric DPM in metric ID order; `LoadMetric` (per-metric metadata and metrics with no series, never family metadata, returning an error on a cap); `FrozenState`, `Freeze`, `ErrFrozen`, frozen reporting in `VisitMetrics`, `IngestDPM`, `Metrics`, and `Summary`, the source metric order, the `Sweep` skip, and `Purge` clearing the frozen state.
   - Tests: `IngestDPM` equals the ID-ordered sum on every one of many calls over a catalogue whose per-metric DPM values make the sum order-sensitive (fails first: map order varies between calls); after `Freeze`, `Sweep` past the active window keeps every series, `Record` returns `ErrFrozen`, DPM, `Generation()`, and `VisitMetrics` order are constant across `now` values, `LoadMetric` on `jobs` (gauge, help `x`) then on `jobs_total` (no metadata) leaves `jobs_total` `unknown` with empty help, creates no family entry, and grows the string budget by exactly the help and unit bytes of each record (fails first if `LoadMetric` routes through `recordBatchMetadata`, as the reviewer's reproduction showed); `LoadMetric` creates a metric that has no series, charged against `max_metrics` and the string cap, and returns an error naming the cap when either is full; after `Freeze` those metrics keep their source position and count in `IngestDPM`; and `Purge` returns a live catalogue with `GlobalBudget.Stats()` at zero; `-race` with readers running during `Freeze`.
2. **PR 2 (`#18-B`, `feat(snapshot):`) - File format, export, and load.**
   - `internal/snapshot`: record types, `Write` with the sizing pass and the moving-source rules, `ReadHeader`, streaming `Load` with every cap and check, a checked-in golden v1 file (invented metric names, RFC 5737 addresses), and `FuzzLoadSnapshot` (its seed corpus runs in `just test`; the target joins `just fuzz`).
   - **Acceptance test, prediction equivalence:** build a source catalogue that exercises drops, `keep_metrics`, `drop_series` and `keep_series`, `replace` with captures, label drops that collapse series, a cleared `__name__`, native histograms, summaries with quantiles, a single-scrape (`null` DPM) case, a `cap_reached` overflow with a metric that has only overflow samples, a base family with metadata beside a `_total` metric without any (`jobs` gauge with help, `jobs_total` with none), and a metric whose last series received a staleness marker while its DPM ring is still non-zero (so it has no series but counts in `IngestDPM`; this case fails first if zero-series metrics are not exported). Export, load into a fresh catalogue, freeze, then for each rule set in a battery, under a fixed test clock, compare exactly (floating-point fields bit for bit) every field Section 15 lists as exact on every rule set, and the Alloy, Adaptive Metrics (rules, expressibility, projection), OpenTelemetry Collector, and Terraform output byte for byte. Per-metric `after_series`, `rule_outcome`, `affecting_rules`, `collapsed_by_rule`, and the Markdown summary are compared exactly on the rule sets in the battery that neither move series between source metrics nor collapse series mutated by different rules, and by their totals on the rest (a `replace` that writes `__name__` to merge two metrics is one of them). **What makes it fail:** it is written first against a stub `Load` that keeps per-metric marginals only, and against one that drops a label pair from one series; both must fail on collapsed counts, which shows the test tells a lossy file from an exact one.
   - Format tests: every rejection path (not gzip, wrong `format` or `version`, unknown record type, missing or repeated `header` or `rules`, records out of order, missing `end`, data after `end`, a corrupt or truncated gzip trailer, a count mismatch, a line over `4 MiB`, a generated gzip bomb past the decompressed cap, invalid UTF-8, invalid or repeated label names, a missing `__name__`, a duplicate series, a repeated metric record, a metric with series but no record, a record whose `active_series` disagrees with its series, an over-long or non-ASCII `cardiscope_version`, invalid rules, a cap exceeded, help text over the string cap) returns its fixed reason and line; an export racing concurrent ingest always loads cleanly with consistent counts.
   - Load budget (`//go:build loadbudget`, `TestSnapshot1M`, added to `just bench-load-1m`): export and load the `1M` standard and realistic shapes, recording file sizes, wall times, and transient heap. Gates: each export and each load finishes within `150 s` at `GOMAXPROCS=4` (a quarter of the `10m` deadline ceiling); transient heap growth stays within `64 MiB` above the loaded catalogue; `Predict` p95 on the loaded catalogue stays within the `500 ms` `1M` gate; a `4 MiB` line of one-byte strings and a `4 MiB` line holding one value are each rejected with transient heap growth under `16 MiB`. If a measured file exceeds a quarter of a size cap, this pull request raises the cap and updates Section 15's tables.
3. **PR 3 (`#18-C`, `feat(workspace):`) - Import lifecycle and read-only state.**
   - `internal/workspace`: the `live`/`importing`/`snapshot` state, `Workspace.Import` (preflight, reset into `importing`, load, commit, failure path), the recorder's state check under `recordMu.RLock()`, `Reset` refused while importing and returning `snapshot` to `live`, the sweep stop from step 3 onwards, the interval-target recheck under `recordMu.Lock()`, `Workspace.WhileLive(fn)` (runs `fn` under `recordMu.RLock()` only while `live`, for adding scrape targets; `fn` must not take `recordMu`), `ActiveTargets() int` on `LifecycleHook`, the pre-commit cap and metadata check, and `SnapshotInfo`. `internal/ingest`: the early `409` on `POST /api/v1/write`.
   - Tests: writer goroutines calling `ws.Recorder().Record` directly (bypassing the handlers' early state check) throughout an import never add a series to the imported catalogue, whose series set equals the file's exactly, under `-race` (fails with the recorder check removed); with `-active-window=1m` and a fake clock advanced `90s` during a slow load while the sweep runs, every loaded series is still present at commit (fails without the sweep stop); an interval target added concurrently with the import either makes the import refuse with the workspace untouched or is refused itself, never both accepted; a failure at each stage after the preflight leaves an empty live workspace with `GlobalBudget.Stats()` at zero and `LastResetAt` set; a preflight failure leaves series, history, rules, and `included_dpm` unchanged; `rules=keep` and `rules=replace` each leave the expected rule set and revision; with the catalogue's metric and string caps set low in the test configuration, a file whose zero-series metrics or metadata strings exceed the metric or string cap fails with `exceeds_capacity` before `Freeze`, leaving an empty live workspace (fails first if those metrics are created in `Freeze`), and a committed import's cap state equals the file's only when the load hit no cap; reset from `snapshot` accepts ingest again; `POST /api/v1/write` returns `409` while importing and in `snapshot`.
4. **PR 4 (`#18-D`, `feat(api):`) - Routes, guards, and telemetry.**
   - `internal/api`: both routes, query parsing, the `415` check, size caps, the moving read and write deadlines (with `Unwrap` on any writer wrapper), the snapshot semaphore, the same-origin guard on export, the interval-target refusal, adding scrape targets through `Workspace.WhileLive`, the `409` mappings for paste, scrape, and forwarding, fixed-reason error mapping, and `WorkspaceSummary.importing` and `snapshot`; Section 7's Endpoint Map and schemas gain the two routes. `internal/selfobs`: the counter family and `SnapshotObserver`.
   - Tests: token, cookie, and loopback `Host` guard on both routes; CSRF and `415` on import; `413` for each size cap; `422` for each reason with its line; `429` for a second concurrent operation; each `409` case; a cross-site export `403` while a same-origin and a non-browser export succeed; a slow upload that outlasts `30s` still gets its `200`, an export longer than `30s` completes, and a peer stalled for `30s` is dropped; **privacy canary:** a canary metric name and label value appear in the exported file and never in captured `slog` output, `GET /metrics`, or any error body across every failure path.
5. **PR 5 (`#18-E`, `feat(web):`) - UI and documentation; closes #18.**
   - `internal/web`: export dialog, import dialog with the rules choice and field errors, progress state, badge, banner, and hidden controls. `README.md`: export and import usage, what the file holds and never holds, and that it replaces the workspace's data. `SECURITY.md`: handling snapshot files. Section 15's status set to built.
   - Tests: the `node` `vm` UI harness covers both dialogs (including the rules default), the error list, the badge and banner, and the hidden controls.
   - Evidence: the PR 2 equivalence test and the `just bench-load-1m` `TestSnapshot1M` output.

#### Target Files (#18)

| File | PR | Action | Purpose |
| :--- | :--- | :--- | :--- |
| `internal/catalogue/catalogue.go`, `catalogue_test.go` | 1 | Modify | Ordered DPM sum; `Freeze` and frozen reporting. |
| `internal/snapshot/snapshot.go`, `write.go`, `load.go`, `snapshot_test.go`, `fuzz_test.go`, `budget_test.go`, `testdata/golden.v1.ndjson.gz` | 2 | Create | Format, export, load, golden file, fuzz target, `TestSnapshot1M`. |
| `justfile` | 2 | Modify | `bench-load-1m` runs `TestSnapshot1M` in `./internal/snapshot`; `fuzz` adds `FuzzLoadSnapshot`. |
| `internal/workspace/workspace.go`, `workspace_test.go` | 3 | Modify | Import state, `Import`, recorder check, reset rules. |
| `internal/ingest/handler.go`, `ingest_test.go` | 3 | Modify | Early `409` on `POST /api/v1/write`. |
| `internal/api/api.go`, `api_test.go`, `scrape_api.go`, `scrape_api_test.go` | 4 | Modify | Routes, guards, deadlines, error mapping, summary fields, `409` mappings. |
| `internal/selfobs/metrics.go`, `selfobs_test.go` | 4 | Modify | `cardiscope_snapshot_operations_total`. |
| `internal/web/index.html.tmpl`, `assets/app.js`, `assets/app.css`, `web_test.go` | 5 | Modify | Dialogs, badge, banner, hidden controls. |
| `README.md`, `SECURITY.md`, `docs/design.md` | 4, 5 | Modify | Usage, file handling, Section 7 and status. |

#### Verification Commands (#18)

Every pull request runs the CI steps with stdin from `/dev/null`: `just check`, `just tools-check`, `just bench-load`, and the Alloy end-to-end suite. Pull requests 2 and 3 also report `just bench-load-1m` output for `TestSnapshot1M` from the author's machine, naming its CPU and `GOMAXPROCS`; pull request 2 reports a `just fuzz` run. Neither is a CI step.
