# cardiscope - Architectural Design

- **Status:** Proposed
- **Author:** Rob Knight (`rknightion`)
- **Date:** 2026-12-03
- **Licence:** Apache-2.0
- **Target Milestone:** v1.0.0 (ephemeral preview receiver, cardinality workbench, and rule emitter)

---

## Overview

### Problem Statement

Platform teams and service owners onboarding a new Prometheus exporter face a visibility gap before metrics reach a paid backend such as Grafana Cloud. Sending an unvetted exporter directly to production risks unexpected active-series and data points per minute (DPM) billing spikes: monthly usage billed on the 95th percentile leaves roughly 36 hours of spike headroom in a 30-day month. Conversely, authoring `prometheus.relabel` or Grafana Cloud Adaptive Metrics drop rules blind - without observing real label distributions - frequently causes regex mismatches, misses high-cardinality labels, or drops labels in ways that collapse distinct series into duplicate-timestamp collisions.

### Proposed Solution

`cardiscope` is a single static Go binary with an embedded web UI that acts as a Prometheus Remote-Write (PRW 2.0 and 1.0) receiver and metric preview and drop-rule workbench. A user points Grafana Alloy - or any Prometheus Remote-Write sender - at `cardiscope` with live exporter traffic before routing that exporter to a paid backend. `cardiscope` catalogues incoming active series, per-label cardinality, DPM, and ingestion anomalies in bounded process memory. Users assemble and preview keep, drop, and relabel rules, inspect projected before-and-after active series and cost-shape impact, and export formatted Grafana Alloy `prometheus.relabel` blocks (to be verified in tests and CI via `alloy fmt` and `alloy validate`), Grafana Cloud Adaptive Metrics (AM) JSON rules, and redacted Markdown change summaries.

In v1, `cardiscope` is read-only and non-forwarding. Received telemetry remains in ephemeral process memory by default and is never written to disk unless the user explicitly downloads rules or summaries. Sensitive label values and metric help text are pseudonymised by default across the web UI, JSON API, and exported files.

A fixed architectural constraint governs v1: a later release (v2) will evaluate the same rule set in flight to filter incoming batches and forward surviving series to a downstream Prometheus Remote-Write backend. To avoid redesigning core packages when v2 lands, v1 uses a single Rule Intermediate Representation (Rule IR) shared by the preview predictor and every emitter, and routes all ingestion through a five-stage pipeline (`Receiver -> Decoder -> RuleEvaluator -> Forwarder -> CatalogueRecorder`) whose evaluator runs in pass-through `ModePredictOnly` mode and whose forwarder is a no-op stub in v1.

---

## Goals & Non-Goals

### Goals

- **G1 - Fast time to first answer:** A developer runs a single binary on loopback with zero flags (or a container with an explicit local command), points an Alloy `prometheus.remote_write` block at `http://127.0.0.1:8080/api/v1/write`, and views incoming metrics, active series counts, and top cardinality labels after the first scrape interval (typically 15-60 seconds).
- **G2 - Spec-compliant Remote-Write 2.0 and 1.0 ingest on one endpoint:** Support both `io.prometheus.write.v2.Request` and `prometheus.WriteRequest` on `POST /api/v1/write`, negotiated by `Content-Type` per the Prometheus Remote-Write 2.0 specification (including `415 Unsupported Media Type` with `Accept` and `Accept-Encoding` headers, and the three `X-Prometheus-Remote-Write-*-Written` response headers on PRW 2.0 responses). Accept pasted or uploaded Prometheus 0.0.4 and OpenMetrics 1.0.0 exposition text through the same ingest pipeline.
- **G3 - Bounded, predictable memory under cardinality spikes:** Keep exact per-series tracking up to configurable per-session (`100,000`) and global (`250,000`) series caps, compute per-label cardinality and top-K values lazily on read so sliding-window eviction stays exact, enforce hard bounds on label pairs, metrics, label names, strings, metadata, and in-flight bytes, and track post-cap overflow with a decaying HyperLogLog (HLL) ring. Target `< 100 MiB` post-GC `HeapInuse` at `100,000` active series (~10 labels/series) and `<= 512 MiB` total container RSS across active sessions.
- **G4 - Verified rule prediction and cost-shape impact:** Evaluate the Rule IR in memory against captured active series using a pure-Go relabel engine to be verified differentially against upstream `prometheus/prometheus` `model/relabel`. Report exact before-and-after active series on captured series, per-rule drops, series-collapse collisions caused by label drops, and distinct cost-shape projections for Alloy `prometheus.relabel` versus Grafana Cloud Adaptive Metrics.
- **G5 - Copy-ready rule emitters with explicit gap reporting:** Emit:
  1. Formatted Grafana Alloy `prometheus.relabel` blocks (and optional Grafana Cloud Fleet Management pipeline wrappers - Fleet Management is Grafana Cloud's remote configuration service for Alloy collectors), to be verified in tests and CI by `alloy fmt` and `alloy validate`.
  2. Grafana Cloud Adaptive Metrics JSON rules (`[]AggregationRule`) with an `ExpressibilityReport` detailing every rule that is exact, order-dependent, requires an explicit aggregation choice, or cannot be expressed in Adaptive Metrics.
  3. A redacted Markdown change summary for pull requests and onboarding reviews.
- **G6 - Privacy by default and safe deployment defaults:** Pseudonymise sensitive label values and metric help strings by default across the UI, API, and exports, scrub recognised high-confidence credential patterns on ingest, refuse non-loopback listeners without authentication unless explicitly overridden, enforce loopback `Host` header validation whenever auth is disabled, isolate multi-team sessions via scoped capability tokens, and keep received series out of process logs and disk storage.
- **G7 - Forward-compatible pipeline seam (fixed architectural constraint):** Maintain a single Rule IR and a five-stage ingest pipeline (`Receiver -> Decoder -> RuleEvaluator -> Forwarder -> CatalogueRecorder`) in v1 so v2 can enable in-flight enforcement (`ModeEnforce`) and downstream Remote-Write forwarding without redesigning the ingest, catalogue, or rule packages.

### Non-Goals (v1)

- **NG1 - No remote-write forwarding or in-flight enforcement in v1:** Data is received and analysed only. Forwarding surviving series to a downstream endpoint is deferred to v2.
- **NG2 - No time-series database, PromQL engine, or raw sample persistence:** `cardiscope` does not store historical sample arrays, evaluate PromQL, or persist received samples to disk.
- **NG3 - No active `/metrics` HTTP scraping in v1:** Active scraping is deferred to [Future Improvements](#future-improvements) to avoid introducing Server-Side Request Forgery (SSRF) surface into v1.
- **NG4 - No direct Grafana Cloud API mutations or Terraform state management:** `cardiscope` generates copy-ready Alloy configuration and Adaptive Metrics JSON; it holds no Grafana Cloud write credentials and makes no outbound API calls.
- **NG5 - No user accounts, RBAC, SSO/OIDC, or external database:** Authentication uses stateless admin and per-session capability tokens held only in memory.
- **NG6 - No clustering or cross-instance state replication:** `cardiscope` runs as a single process. Multiple teams on one staging host share one instance via isolated sessions.

---

## Open Questions

None. All v1 engineering decisions and post-v1 owner questions are settled:

1. **OQ1 (v2 priority - settled):** Prioritise the bounded opt-in raw sample and native histogram viewer first in v2 (live spot-checking of metric values and histogram buckets before forwarding), tracked in `#15` (Post-v1: Bounded opt-in raw sample and native histogram viewer, `p2`). In-flight rule enforcement and downstream Remote-Write forwarding remains in the post-v1 backlog as `#14` (Post-v1: In-flight rule enforcement and downstream Remote-Write forwarding, `p3`).
2. **OQ2 (Kubernetes packaging priority - settled):** Defer Kubernetes deployment manifests and Helm chart packaging until real container deployments identify concrete requirements, tracked in `#22` (Post-v1: Native TLS listener support and Kubernetes/Helm packaging, `p3`).

---

## Critical User Journeys (CUJs)

### CUJ 1 - Local Exporter Preview Before Onboarding (Single Developer, Loopback)

1. An engineer runs `./cardiscope` on a workstation (defaults to `-listen 127.0.0.1:8080`, zero flags, zero config files). With Docker, the engineer publishes only on host loopback and opts in explicitly to unauthenticated local preview:
   `docker run --rm -p 127.0.0.1:8080:8080 ghcr.io/rknightion/cardiscope:latest -listen 0.0.0.0:8080 -allow-unauthenticated`.
2. `cardiscope` writes the local UI URL (`http://127.0.0.1:8080`) and a copy-ready Alloy `prometheus.remote_write` snippet to `stdout`.
3. The engineer points a local or test Alloy instance at `http://127.0.0.1:8080/api/v1/write` (Remote-Write 2.0 or 1.0).
4. After the first scrape interval (typically 15-60 seconds), the UI stat strip refreshes automatically and displays live metric count, active series count, estimated DPM, and top cardinality drivers, with sensitive label values pseudonymised by default.
5. The engineer opens a high-cardinality metric, inspects per-label distinct counts, adds a `drop_metric` rule for unused diagnostics and a `drop_metric_label` rule for an unbounded label, and checks before-and-after active series, projected Alloy versus Adaptive Metrics cost-shape impact, and duplicate-timestamp collision warnings.
6. The engineer switches to **Output**, copies the generated `prometheus.relabel` block or Adaptive Metrics JSON, pastes it into the pipeline repository, and stops `cardiscope`. No telemetry remains on disk.

### CUJ 2 - Multi-Team Onboarding Review on a Shared Staging Host

1. A platform engineer deploys `cardiscope` on an internal staging host behind TLS termination with `-listen 0.0.0.0:8080 -admin-token-file /run/secrets/cardiscope-admin -cookie-secure` (or container env `CARDISCOPE_ADMIN_TOKEN`).
2. Using the admin token (via UI login or `POST /api/v1/sessions`), the platform engineer creates two isolated sessions: `team-alpha-net` (4h TTL) and `team-beta-lb` (4h TTL). Each creation response returns two one-time secrets: an `ingest_token` (write-only for Alloy) and a `session_token` (scoped read/write workbench access for that team only).
3. Team Alpha configures its Alloy test pipeline with HTTP Basic Auth (`username = "team-alpha-net"`, `password = <alpha-ingest-token>`) and logs into the `cardiscope` UI using `<alpha-session-token>`. Team Beta does the same with its own pair of tokens.
4. Both teams inspect their own metrics, iterate on rules, and export Alloy blocks simultaneously. Neither team can list, read, unredact, modify, or purge the other team's session, and an `ingest_token` leaked from Alloy config cannot read metrics, toggle redaction, or view rules.
5. Each session expires automatically after its TTL (or on manual purge/delete), freeing all in-memory series, strings, and login cookies.

### CUJ 3 - Rule Export and Peer Review Across Teams

1. During an onboarding review, a platform engineer builds a candidate rule set against live staging metrics.
2. In the **Rules** and **Output** views, `cardiscope` scans rule `regex`, `replacement`, `metric`, `metrics`, and `comment` fields for sensitive patterns and displays any `privacy_warnings` before export. The engineer downloads the redacted Markdown change summary (`GET /api/v1/sessions/{id}/emit/summary?download=true`) and the portable rule set (`GET /api/v1/sessions/{id}/rules?download=true` as `cardiscope-rules.v1.json`; download responses also emit `X-Cardiscope-Privacy-Warnings: <count>`).
3. The engineer attaches the Markdown summary and `cardiscope-rules.v1.json` to a pull request. A peer reviewer without access to the staging collector can inspect the summary directly, or start a local `cardiscope` instance, paste a redacted `/metrics` sample via **Paste Exposition** (`POST /api/v1/sessions/{id}/ingest/exposition`), import `cardiscope-rules.v1.json` (`PUT /api/v1/sessions/{id}/rules`), adjust rules, and re-export the Alloy block.

---

## Primary Sources Verified

All protocol, relabel, emitter, and billing details in this design were verified directly against upstream primary sources on **2026-12-03**:

| Area | Primary Source | Version / Tag Checked | Key Verified Facts |
| :--- | :--- | :--- | :--- |
| Prometheus Remote-Write 2.0 | [prometheus/docs `remote_write_spec_2_0.md`](https://github.com/prometheus/docs/blob/main/docs/specs/prw/remote_write_spec_2_0.md) | `v2.0-rc.6` (Oct 2026) | `Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request`, optional `;mode=` (`none`, `stateless`, `stateless-st`), `X-Prometheus-Remote-Write-Version: 2.0.0`, `415` response with `Accept` and `Accept-Encoding`, mandatory `X-Prometheus-Remote-Write-Samples-Written`, `-Histograms-Written`, `-Exemplars-Written` on `2xx` (except `202`) and `4xx`, Snappy compression (`Content-Encoding: snappy`), `symbols[0] == ""`, sorted UTF-8 labels, mutual exclusion of `samples` and `histograms` in one `TimeSeries`, partial writes (`400` + exact written counts). |
| Prometheus Remote-Write 1.0 | [prometheus/docs `remote_write_spec.md`](https://github.com/prometheus/docs/blob/main/docs/specs/prw/remote_write_spec.md) | `v1.0` (Apr 2023) | `Content-Type: application/x-protobuf` (optional `;proto=prometheus.WriteRequest`), `Content-Encoding: snappy`, `X-Prometheus-Remote-Write-Version: 0.1.0`, `204 No Content`, no `Written` headers. |
| PRW 2.0 and 1.0 Protobuf Wire Schemas | [prometheus/prometheus `prompb/io/prometheus/write/v2/types.proto`](https://github.com/prometheus/prometheus/blob/v3.16.0/prompb/io/prometheus/write/v2/types.proto), [`prompb/remote.proto`](https://github.com/prometheus/prometheus/blob/v3.16.0/prompb/remote.proto), [`prompb/types.proto`](https://github.com/prometheus/prometheus/blob/v3.16.0/prompb/types.proto) | `v3.16.0` (Go module `v0.316.0`) | `v2.Request`: `reserved 1..3`, `4=symbols`, `5=timeseries`. `v2.TimeSeries`: `1=labels_refs` (packed `uint32`), `2=samples`, `3=histograms`, `4=exemplars`, `5=metadata`, `reserved 6`. `v2.Sample`: `1=value`, `2=timestamp`, `3=start_timestamp`. `v2.Histogram`: `3=sum`, `15=timestamp`, `17=start_timestamp`. `v2.Metadata`: `1=type`, `3=help_ref`, `4=unit_ref`. `v1.WriteRequest`: `1=timeseries`, `reserved 2`, `3=metadata`. `v1.TimeSeries`: `1=labels`, `2=samples`, `3=exemplars`, `4=histograms`. `v1.MetricMetadata`: `1=type`, `2=metric_family_name`, `4=help`, `5=unit`. Float and histogram `StaleNaN`: `0x7ff0000000000002`. |
| Prometheus Relabel Semantics | [prometheus/prometheus `model/relabel/relabel.go`](https://github.com/prometheus/prometheus/blob/v3.16.0/model/relabel/relabel.go) and [`model/labels/labels_common.go`](https://github.com/prometheus/prometheus/blob/v3.16.0/model/labels/labels_common.go) | `v3.16.0` | Anchored dot-all Go RE2 (`^(?s:<regex>)$` via `NewRegexp`), default separator `;`, default regex `(.*)`, default replacement `$1`, `labels.Builder.Set(name, "")` deletes `name`, empty post-relabel label set drops series, UTF-8 label validation mode. |
| Grafana Alloy `prometheus.remote_write` and `prometheus.relabel` | [grafana/alloy `prometheus.remote_write.md`](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/prometheus.remote_write.md), [`prometheus.relabel.md`](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/prometheus.relabel.md), [`rule-block.md`](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/relabel-rules/rule-block.md), [`relabel.go`](https://github.com/grafana/alloy/blob/v1.22.0/internal/component/common/relabel/relabel.go) | `v1.22.0` (verified with local `alloy` `v1.22.0` `fmt` and `validate`) | `endpoint.protobuf_message` accepts `"prometheus.WriteRequest"` (default) and `"io.prometheus.write.v2.Request"`; `prometheus.relabel` accepts `forward_to` and `rule { ... }` with 11 valid actions (`replace`, `keep`, `drop`, `hashmod`, `labelmap`, `labeldrop`, `labelkeep`, `lowercase`, `uppercase`, `keepequal`, `dropequal` - no `set` action). `alloy fmt` uses tab indentation and has no `-t` flag. |
| Grafana Cloud Fleet Management | [grafana/terraform-provider-grafana `resource_pipeline.go`](https://github.com/grafana/terraform-provider-grafana/blob/main/internal/resources/fleetmanagement/resource_pipeline.go) | Current `main` (2026-12-03) | Pipeline fields: `name`, `contents` (Alloy config body), `matchers` (selector expressions over collector `remotecfg.attributes`), `enabled`. |
| Grafana Cloud Adaptive Metrics | [grafana/terraform-provider-grafana-adaptive-metrics `rule.go`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/internal/client/rule.go), [`rules.go`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/internal/client/rules.go), [`docs/resources/rule.md`](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/docs/resources/rule.md) | `v0.4.0` | `AggregationRule` JSON fields: `metric`, `match_type` (`""`/`"exact"`, `"prefix"`, `"suffix"`), `drop`, `drop_labels`, `keep_labels`, `aggregations` (`"sum:counter"`, `"sum"`, `"min"`, `"max"`, `"count"`), `aggregation_interval`, `aggregation_delay`. Rules are specificity-keyed by unique `(metric, match_type)` on `/aggregations/rules` (with `ETag`/`If-Match`). |
| Grafana Cloud Active Series and DPM Billing | [Grafana Cloud active series and DPM documentation](https://grafana.com/docs/grafana-cloud/cost-management-and-billing/understand-your-invoice/metrics-invoice/) | Checked 2026-12-03 | Active series are unique series updated within a rolling 15-20 minute window; billable series equals `max(active_series, dpm / included_dpm)`; monthly usage is billed on the 95th percentile (leaving roughly 36 hours of spike headroom in a 30-day month). |

---

## Proposed Architecture & Technical Plan

Milestone labels (`M1`-`M8`) referenced below are defined in [Milestone Sequence and Thinnest Vertical Slice](#milestone-sequence-and-thinnest-vertical-slice).

### 1. System Overview and Pipeline Seam

`cardiscope` uses a single-process Go architecture with two third-party runtime modules:

```text
  Alloy / Prometheus Sender                 Browser UI / CLI / Exposition Text
             |                                              |
             v                                              v
  +------------------------+                  +----------------------------+
  | Stage 1: Receiver      |                  | Web UI (internal/web)      |
  | (internal/ingest)      |                  | JSON API (internal/api)    |
  | Auth, Host, limits, CT |                  +-------------+--------------+
  +-----------+------------+                                |
              | raw Snappy                                  | exposition text
              |                                             | (POST .../ingest/exposition)
              v                                             |
  +------------------------+ <------------------------------+
  | Stage 2: Decoder       |
  | PRW 2.0/1.0 protowire  |
  | or Exposition parser   |
  +-----------+------------+
              | immutable pipeline.Batch (decode byte permits released here)
              v
  +------------------------+
  | Stage 3: RuleEvaluator |  v1: NopEvaluator (ModePredictOnly)
  | (internal/pipeline)    |  v2: ModeEnforce (non-destructive verdicts)
  +-----------+------------+
              | pipeline.EvaluatedBatch
              v
  +------------------------+
  | Stage 4: Forwarder     |  v1: NopForwarder (Accepted: true)
  | (internal/pipeline)    |  v2: RemoteWriteForwarder
  +-----------+------------+
              | pipeline.ForwardResult
              v
  +------------------------+                  +----------------------------+
  | Stage 5: Catalogue     | <--------------- | Session Store & Auth       |
  | Recorder               |                  | (internal/session)         |
  | (internal/catalogue)   |                  | Scoped tokens, CSRF, Host  |
  +-----------+------------+                  +----------------------------+
              |
              +---> internal/rules (predict + cache)
              +---> internal/redact (egress scrub)
              +---> internal/emit (Alloy, Adaptive Metrics, Markdown)
```

#### Pipeline Contracts (`internal/pipeline`)

To satisfy Goal G7 without adding v2 forwarding logic to v1, `internal/pipeline` defines the shared transfer structs and stage interfaces:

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
    Help       string // scrubbed then UTF-8-safely truncated to 1024 bytes
    Unit       string // scrubbed then UTF-8-safely truncated to 128 bytes
}

// SeriesRecord carries compact v1 summary fields (no per-sample slice allocation).
// A v2 forwarding implementation extends this struct with optional raw sample/histogram slices.
type SeriesRecord struct {
    Labels                  []LabelPair
    Metadata                *MetricMetadata // non-nil for PRW 2.0 per-series metadata
    SampleCount             uint32
    HistogramCount          uint32
    ExemplarCount           uint32
    MinTimestampMs          int64
    MaxTimestampMs          int64
    HasTimestamp            bool
    HasNonStale             bool // false if batch carries only StaleNaN for this series
    LastIsStale             bool // true if final observation in this batch is StaleNaN
    OutOfOrderCount         uint32 // intra-batch out-of-order observations
    DuplicateTimestampCount uint32 // intra-batch duplicate-timestamp observations
}

// Batch is immutable after Stage 2 (Decoder) produces it.
type Batch struct {
    SessionID  string
    Protocol   Protocol
    ReceivedAt time.Time        // server wall-clock ingest timestamp
    Series     []SeriesRecord
    Metadata   []MetricMetadata // PRW 1.0 WriteRequest.metadata and exposition # TYPE/# HELP/# UNIT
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
    SamplesRecorded    uint64
    HistogramsRecorded uint64
    ExemplarsRecorded  uint64
    SeriesOverflowed   uint64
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

1. **No M1 coupling to later milestones:** `internal/pipeline` imports neither `internal/rules` nor `internal/catalogue`. M1 ships `NopEvaluator` (returns `EvaluatedBatch{Input: batch}`), `NopForwarder` (returns `ForwardResult{Accepted: true}`), and `NopRecorder` (sums decoded `SampleCount`, `HistogramCount`, and `ExemplarCount` from `eval.Input.Series` into `RecordResult` so M1 verifies exact PRW 2.0 `Written` headers).
2. **Preview integrity in v2 `ModeEnforce`:** `Batch` is immutable after Stage 2. In v2, `RuleEvaluator` produces a non-destructive `EvaluatedBatch` verdict envelope rather than mutating `Batch` in place. `CatalogueRecorder` always indexes pre-rule ingress series identity alongside post-rule counts, so interactive A/B rule toggling and `internal/rules.Predict` never double-apply non-idempotent rules or lose visibility of dropped metrics.
3. **Retry-safe, diagnostically visible v2 ordering:** `Pipeline.Process` invokes `Stage 3: Evaluator -> Stage 4: Forwarder -> Stage 5: Recorder` (in v1 `NopForwarder` returns immediately with no I/O or allocation). Passing `ForwardResult` into `Recorder.Record` handles all v2 outcomes without hiding failures from operators:
   - `fwd.Accepted == true`: index series identity and commit sample, DPM, and anomaly counters.
   - `!fwd.Accepted && fwd.Retryable` (downstream `429`/`5xx`): index unseen series identities and increment a `downstream_rejected_batches` diagnostic counter, while skipping DPM and duplicate-timestamp increments so Alloy Write-Ahead Log (WAL) retries do not double-count.
   - `!fwd.Accepted && !fwd.Retryable` (downstream `400`): index series identities and anomaly counters so operators can diagnose rejected metrics.
4. **PRW 2.0 `Written` semantics in v2:** In v2 `ModeEnforce`, series dropped by local policy count as accepted in PRW 2.0 `X-Prometheus-Remote-Write-*-Written` headers so upstream senders do not fail the batch as a partial write. Extending `SeriesRecord` with full sample, histogram bucket, and exemplar slices for lossless v2 re-encoding and choosing synchronous versus queued v2 forwarding are deferred to the v2 design.

### 2. Ingest and Protocol Negotiation (`internal/ingest`)

#### Streaming `protowire` Decoding and Two Runtime Dependencies

`cardiscope` fixes its runtime module dependencies in `go.mod` to **exactly two third-party modules**:

1. `google.golang.org/protobuf` (`v1.36.12`) - using `encoding/protowire` for incremental wire decoding of PRW 2.0 (`io.prometheus.write.v2.Request`) and PRW 1.0 (`prometheus.WriteRequest`).
2. `github.com/klauspost/compress` (`v1.20.5`) - using `snappy` for Snappy block decompression.

Using `encoding/protowire` directly into `pipeline.Batch` provides two core benefits:

- **Prevents protobuf memory-amplification DoS:** Standard `proto.Unmarshal` imposes no per-field element caps during decoding; a ~160 KiB Snappy payload expanding to `32 MiB` of 2-byte empty repeated messages allocates ~16 million structs (multiple GiB of RAM) before post-unmarshal `len(...)` checks run. Incremental `protowire` decoding enforces every structural count and byte cap (`timeseries`, `labels`, `label_pairs`, `symbols`, `samples`, `histograms`, `exemplars`, `metadata`) as each wire tag is read and folds per-series sample, histogram, and exemplar counts into compact `SeriesRecord` fields without allocating per-sample slices.
- **Removes codegen tooling drift:** No vendored `.proto` files, `gogoproto` stripping scripts, or `protoc` / `protoc-gen-go` binary pinning are needed to build `cardiscope`.

Wire equivalence across all v1-decoded fields (labels, float sample counts and timestamps, stale markers, metadata, start timestamps, and histogram/exemplar counts) will be verified in M3 by the separate test module `tools/relabeldiff`, which imports upstream `github.com/prometheus/prometheus v0.316.0` and marshals real `prompb.WriteRequest` and `writev2.Request` messages into the `protowire` decoder.

#### HTTP Content Negotiation and Processing Order (`POST /api/v1/write`)

Error responses on `/api/v1/write` use concise `text/plain; charset=utf-8` matching standard Prometheus remote-write receivers and never echo raw label values. Requests execute in this exact order:

0. **Outer middleware (root mux, before routing):** `web.SecurityHeaders` wraps `session.HostGuard` around the root `http.ServeMux`. Whenever authentication is disabled (loopback or `-allow-unauthenticated`), `session.HostGuard` checks the `Host` header against `localhost`, `127.0.0.1`, `::1`, or `-allowed-hosts` on every route except `GET /healthz` and `GET /readyz`; mismatches return `403 Forbidden` with security headers applied.
1. **Drain check:** If the server readiness gate is draining (shutdown in progress), return `503 Service Unavailable` with `Retry-After: 5`.
2. **Method check:** Non-`POST` requests return `405 Method Not Allowed` with `Allow: POST`.
3. **Authentication and `sessionID` resolution** (see [Section 5](#5-sessions-authentication-and-persistence-internalsession)):
   - `Authorization: Basic <base64(session_id:ingest_token)>` authenticates against `session.IngestTokenHash` (constant-time SHA-256 compare).
   - Unauthenticated `POST /api/v1/write` routes to the `default` session only when authentication is disabled; when admin auth is active, unauthenticated requests return `401 Unauthorized`.
   - Unknown session or wrong token consumes one token from the write-auth failure limiter (M7: global `20 req/s`, burst `40`, returning `429 Too Many Requests` when exhausted; otherwise `401 Unauthorized`).
4. **Per-session rate limit and count concurrency admission:** Check the per-session token bucket (`100 req/s`, burst `200`, enabled in M7) and acquire one permit from the global count semaphore (`max_inflight_writes = 64`). On exhaustion, return `429 Too Many Requests` with `Retry-After: 1`.
5. **Content-Type and protocol negotiation:**
   - Parse `Content-Type` with `mime.ParseMediaType`.
   - `application/x-protobuf` with `proto=io.prometheus.write.v2.Request` -> **PRW 2.0**. Validate optional `mode`: omitted, `mode=none`, `mode=stateless`, and `mode=stateless-st` are accepted; any other `mode` value returns `415 Unsupported Media Type`.
   - `application/x-protobuf` with absent `proto` or `proto=prometheus.WriteRequest` -> **PRW 1.0**.
   - Any other `Content-Type` or `proto` returns `415 Unsupported Media Type` with headers:
     - `Accept: application/x-protobuf;proto=io.prometheus.write.v2.Request, application/x-protobuf;proto=prometheus.WriteRequest`
     - `Accept-Encoding: snappy`
   - **PRW 2.0 header rule:** Once PRW 2.0 is negotiated at Step 5, every subsequent `2xx` (except `202`) and `4xx` response includes all three integer headers `X-Prometheus-Remote-Write-Samples-Written`, `X-Prometheus-Remote-Write-Histograms-Written`, and `X-Prometheus-Remote-Write-Exemplars-Written` (`0` on full rejection; exact accepted counts on partial write or success). PRW 1.0 responses omit these headers. Requests rejected before Step 5 (`401`, `403`, `405`, pre-negotiation `429`, `503`) or on Step 5 negotiation failure (`415`) omit `Written` headers.
6. **Content-Encoding check:** Require `Content-Encoding: snappy` (case-insensitive). Missing or unsupported encodings return `415 Unsupported Media Type` with `Accept` and `Accept-Encoding: snappy` (and `Written: 0` headers if PRW 2.0 was negotiated).
7. **Two-pool byte-weighted ingress admission and decompression (`64 MiB` total global budget, zero hold-and-wait deadlock):**
   - **Pool A - Compressed-body pool (`16 MiB` global / `8 MiB` per session):** Reject immediately with `413 Content Too Large` if `r.ContentLength > max_request_bytes` (`8 MiB`). Stream `r.Body` in `64 KiB` chunks up to `max_request_bytes+1`, acquiring byte permits incrementally from Pool A (`100ms` wait timeout -> `429 Too Many Requests` with `Retry-After: 1`). Exceeding `8 MiB` returns `413 Content Too Large`.
   - Call `snappy.DecodedLen(compressed)`. On error return `400 Bad Request`. If `decodedLen > max_decoded_bytes` (`32 MiB`), fail fast with `413 Content Too Large`.
   - **Pool B - Decompressed-decode pool (`48 MiB` global / `32 MiB` per session):** Acquire `decodedLen` permits from Pool B (`100ms` timeout -> `429`) before allocating the decompression buffer, then run `snappy.Decode` (corruption -> `400 Bad Request`).
   - **Immediate staged release:** Release the compressed buffer and its Pool A permits immediately after `snappy.Decode` succeeds (before `protowire` decoding starts). Release Pool B permits immediately after Stage 2 `protowire` decoding returns (before `Pipeline.Process` executes) so downstream v2 I/O never holds decode permits.
8. **Incremental `protowire` decode and structural validation:**
   - **Two-pass PRW 2.0 scan over in-memory `decoded []byte`:** Because protobuf wire order permits `Request.timeseries` (field 5) before `Request.symbols` (field 4) and `TimeSeries.samples`/`histograms` (fields 2-3) before `TimeSeries.metadata` (field 5), the PRW 2.0 decoder performs a first pass reading `symbols` (field 4) and enforcing `max_symbols` / `max_symbol_bytes` / `symbols[0] == ""`, followed by a second pass decoding each `TimeSeries` (field 5) while tracking per-series observation booleans on the stack and validating `stateless` / `stateless-st` constraints once field 5 (`metadata`) is read.
   - **Whole-batch rejections (`400 Bad Request`, zero items written):** malformed protobuf wire data, `timeseries > max_timeseries_per_request` (`20,000`), total decoded label pairs `> max_label_pairs_per_request` (`320,000`), `symbols > max_symbols` (`200,000`), any symbol `> max_symbol_bytes` (`4 KiB`), `samples > max_samples_per_request` (`100,000`), `histograms > max_histograms_per_request` (`20,000`), `exemplars > max_exemplars_per_request` (`20,000`), `metadata > max_metadata_per_request` (`20,000`), PRW 1.0 `metric_family_name > max_label_value_bytes` (`4 KiB`), PRW 2.0 `len(symbols) > 0 && symbols[0] != ""`, `len(labels_refs)` odd, or out-of-range symbol index.
   - **Per-series validation (partial-write semantics):** For each `TimeSeries`, enforce `len(labels) <= max_labels_per_series` (`128`), `len(name) <= max_label_name_bytes` (`1 KiB`), `len(value) <= max_label_value_bytes` (`4 KiB`), valid UTF-8 on names and values, non-empty label names and values, presence of `__name__`, strictly increasing lexicographical order of label names (no duplicates), and PRW 2.0 structural rules:
     - Must contain at least one of `samples`, `histograms`, or `exemplars`; `samples` and `histograms` are mutually exclusive in one `TimeSeries`.
     - In `mode=stateless` and `mode=stateless-st`: must contain at least one `samples` or `histograms` (no exemplar-only series), `Metadata.type` must be non-zero (`!= METRIC_TYPE_UNSPECIFIED`), and `METRIC_TYPE_HISTOGRAM` / `METRIC_TYPE_GAUGEHISTOGRAM` must be transmitted using `histograms` rather than classic float `samples`.
     - In `mode=stateless-st`: every non-stale `Sample` or `Histogram` belonging to `METRIC_TYPE_COUNTER`, `METRIC_TYPE_HISTOGRAM`, or `METRIC_TYPE_SUMMARY` (`_sum` and `_count` series identified by `__name__` suffix) must carry non-zero `Sample.start_timestamp` (field 3) or `Histogram.start_timestamp` (field 17); `StaleNaN` markers, `GAUGE`, `GAUGE_HISTOGRAM`, `INFO`, `STATESET`, and `SUMMARY` quantile series are exempt.
   - **Deterministic partial-invalid handling (both PRW 2.0 and PRW 1.0):** Valid series in the batch are recorded; invalid individual series are skipped and increment `invalidCount`. If `invalidCount > 0`, return `400 Bad Request` with a concise, content-free summary (count and validation class only) plus exact `Written` headers for PRW 2.0 (omitted for PRW 1.0).
   - **Empty and metadata-only requests:** Empty PRW 2.0/1.0 requests (`len(timeseries) == 0 && len(metadata) == 0`) return `204 No Content` (with `0` `Written` headers for PRW 2.0). PRW 1.0 metadata-only requests (`len(timeseries) == 0 && len(metadata) > 0`) pass `Batch.Metadata` through the pipeline to `CatalogueRecorder` and return `204 No Content`.
9. **Sample, histogram, exemplar, stale, and metadata handling:**
   - **Stale markers (`StaleNaN`):** Float samples with `math.Float64bits(v) == 0x7ff0000000000002` and histograms with `math.Float64bits(h.Sum) == 0x7ff0000000000002` set `LastIsStale = true` when they are the final observation for that series in the batch; `HasNonStale` is set `true` if any observation in the batch is non-stale.
   - **Intra-batch and cross-batch timestamps:** During Stage 2 decode, each `SeriesRecord` tracks `MinTimestampMs`, `MaxTimestampMs`, and intra-batch `OutOfOrderCount` / `DuplicateTimestampCount`. In Stage 5, `CatalogueRecorder` checks `rec.MinTimestampMs` against the series' stored `lastSampleTimestampMs` (adding 1 OOO if `<` or 1 duplicate if `==`), adds Stage 2's intra-batch counts, and updates `lastSampleTimestampMs = max(lastSampleTimestampMs, rec.MaxTimestampMs)` without double-counting multi-sample batches.
   - **Histograms and exemplars:** Counted in `HistogramsWritten` and `ExemplarsWritten`. Each native histogram observation counts as 1 data point in the DPM ring and sets `has_native_histogram = true` on the metric. Exemplar-only PRW 2.0 `TimeSeries` (allowed in `none` mode) update `lastSeenAt` on the series and count in `ExemplarsWritten`, adding `0` to the DPM ring. Full bucket spans and exemplar trace IDs are skipped during v1 decoding.
   - **Metadata resolution:** PRW 2.0 attaches `Metadata` (`type`, `help_ref`, `unit_ref`) per `TimeSeries`. PRW 1.0 sends `WriteRequest.metadata` keyed by `metric_family_name`; `CatalogueRecorder` stores family metadata in a bounded per-session `familyMetadata` map (globally capped at `max_family_metadata_global = 25,000`, bytes charged to the unified string budget, unused entries reaped after `activeWindow`), retroactively updating existing metrics and hydrating future metrics by exact match on `__name__` first, then stripping canonical Prometheus suffixes (`_total`, `_bucket`, `_sum`, `_count`, `_created`, `_info`). Phase A `ScrubSecrets` runs on `help` and `unit` **before** UTF-8-safe byte truncation to `1024` and `128` bytes respectively.
10. **Response:** On success (including when series, label-pair, label-name, string, or metric caps route excess series to HLL overflow), return `204 No Content` with exact PRW 2.0 `Written` headers (`RecordResult` includes accepted overflowed items) so upstream Alloy senders do not enter retry loops.

#### Secondary Ingest: Exposition Text (`POST /api/v1/sessions/{id}/ingest/exposition`)

Exposition text ingest ships in M6 to support CUJ 3 and offline testing without running Alloy. Active `/metrics` scraping is deferred to [Future Improvements](#future-improvements) (NG3).

- **Auth and limits:** Shares `max_inflight_writes`, Pool A (`16 MiB` global / `8 MiB` per session) compressed/raw-body byte semaphore, per-session rate limiting (M7), `max_request_bytes` (`8 MiB`), `max_timeseries_per_request` (`20,000`), `max_label_pairs_per_request` (`320,000`), and all per-series label count/byte limits. Accepts Admin or Session Access scope (with CSRF header or Bearer) or Session Ingest scope (`Authorization: Bearer <ingest-token>`). Produces a `pipeline.Batch` (`ProtocolExposition`, with `# TYPE`/`# HELP`/`# UNIT` in `Batch.Metadata`) routed through the same Stages 2-5 pipeline.
- **Accepted `Content-Type`:** Parsed via `mime.ParseMediaType`; accepts media type `text/plain` (Prometheus text exposition 0.0.4, ignoring standard parameters such as `charset=utf-8` or `version=0.0.4`) or `application/openmetrics-text` (OpenMetrics 1.0.0).
- **Parser grammar (`internal/ingest/exposition.go`, pure Go, zero extra dependencies):**
  - Parses `# TYPE <metric> <type>`, `# HELP <metric> <text>`, `# UNIT <metric> <unit>`, and optional `# EOF`.
  - Parses metric lines: unquoted ASCII or Prometheus 3.x / OpenMetrics UTF-8 double-quoted metric and label names (`{"http.requests", "a/b"="c"}`), escaped characters (`\\`, `\"`, `\n`), float values (`NaN`, `+Inf`, `-Inf`), optional timestamps, and skips trailing `# {exemplar} val [ts]` annotations.
  - Timestamp units: under `application/openmetrics-text`, float-second timestamps convert via `int64(math.Round(ts * 1000))`; under `text/plain`, integer timestamps are milliseconds (if a decimal point is present, `int64(math.Round(ts * 1000))`). Omitted timestamps default to `batch.ReceivedAt.UnixMilli()`.
  - Syntax errors return `400 Bad Request` JSON (`invalid_request`) naming the line number and parse error class only; payloads over `8 MiB` return `413 Content Too Large` (`payload_too_large`).
  - Differential tests in `tools/relabeldiff` will verify `internal/ingest/exposition.go` against upstream `github.com/prometheus/common/expfmt` across Prometheus 0.0.4, OpenMetrics 1.0.0, and UTF-8 fixtures.

### 3. Cardinality Engine and Active-Series Estimation (`internal/catalogue`)

`internal/catalogue` stores only the bounded active series index, live monotonic-ID structural maps, a 16-shard reference-counted label-value interner, per-metric metadata and DPM counters, and a decaying HLL overflow ring. Per-label distinct value counts and top-K values are computed lazily on read over active series (see [Alternative B](#alternative-b---cardinality-tracking-eager-per-label-maps--sketches-vs-lazy-exact-aggregation--decaying-overflow-hll)). Lazy aggregation uses zero steady-state per-label RAM and remains exact after active-window evictions and `StaleNaN` removals.

#### Core Structures, Concurrency Barriers, Stable IDs, and Adversarial Memory Bounds

1. **Catalogue lifecycle barrier (`purgeMu` + `closed`) and acyclic leaf-lock discipline:**
   - Each `Catalogue` owns a `purgeMu sync.RWMutex` and `closed bool`. `Record`, `Sweep`, and read queries hold `purgeMu.RLock()` (checking `closed` immediately); `Purge()` and session `Close()`/`Delete()` acquire exclusive `purgeMu.Lock()` to drain all in-flight writers before clearing tables or returning exact global atomic counters. This prevents dangling IDs on `Purge()` and global-counter leaks after session deletion.
   - **Strict lock hierarchy (`purgeMu -> seriesShard -> valueTable`):** `valueTable` is strictly a leaf lock. Readers (`Predict`, `MetricDetail`, `LabelList`, `LabelDetail`) hold `seriesShard.RLock() -> valueTable.RLock()` and copy immutable Go `string` values (and `scrubbed` flags) before unlocking, eliminating ABA slot-reuse races.
   - **Read-first fast path on `Record()`:** Hash incoming raw `(name, value)` bytes with `hash/maphash` and probe `seriesShard.RLock() -> valueTable.RLock()` first. Because `valueTable` never stores unscrubbed Phase A secrets, an exact match on the fast path proves incoming values are already clean and active, updating timestamps and DPM without calling `SecretScrubber` or acquiring any `valueTable` write lock (>99% of steady-state traffic). Only misses (new series, `StaleNaN`, or repeat series containing a raw secret) take the slow path: check series, label-pair, metric, and label-name caps **before** interning unseen strings (routing straight to HLL overflow without mutating `valueTable` if capped).
2. **Sharded series index (`16` shards per session):**
   - Each series is fingerprinted over sorted UTF-8 `(name, value)` string bytes (never internal table IDs) using Go standard-library `hash/maphash` seeded once per session via `maphash.MakeSeed()` (hardware-accelerated, keyed against hash-flooding DoS, no custom hash implementation).
   - Shard index = top 4 bits of the 64-bit hash (`hash >> 60`). Each shard has its own `sync.RWMutex` and `map[uint64][]*seriesEntry` storing compact `[]labelPairID` (`struct { labelID uint32; valueID uint32 }`, strictly `8 bytes/pair`).
3. **Never-reused monotonic structural IDs (`metric_id`, `label_id`) with eviction and caps:**
   - Metric names and label names use strictly monotonic, never-reused `uint32` internal ID counters (`nextMetricID`, `nextLabelID`; serialised as `uint64` in JSON API responses).
   - Unlike append-only tables, drained `metricEntry` records (once `activeSeriesCount == 0` and all 30 DPM buckets reach `0`) and zero-`refCount` `labelEntry` records are deleted during `StaleNaN` and 30-second reaping, releasing their slots and string bytes while never reusing old IDs (a browser tab referencing an evicted ID receives a clean `404`, never silent aliasing to a different metric or label).
   - Capped globally and per session: `max_metrics_per_session = 10,000` / `max_metrics_global = 25,000`, and `max_label_names_per_session = 10,000` / `max_label_names_global = 25,000` (each with dynamic guaranteed per-session floor `min(500, global / (2 * max_sessions))`).
4. **16-shard reference-counted label-value interner (`valueTable`):**
   - High-churn label values are partitioned across 16 independent string shards (hashed by UTF-8 value bytes so shared values deduplicate across series shards).
   - Each interned entry tracks `refCount uint32`, `scrubbed bool` (set when Phase A secret scrubbing altered the value), and a per-shard free list of `uint32` slot IDs.
   - When `refCount` reaches `0` (on synchronous `StaleNaN` deletion or 30-second eviction), delete the entry immediately and decrement session and global string-byte counters in O(1). Memory reclaims on deletion rather than waiting for periodic compaction, avoiding compaction-driven 2x transient heap spikes and cross-shard ID remapping.
5. **Unified string-byte budget and coupled global/per-session hard caps:**
   - **Series budget:** `max_series_per_session = 100,000`, `max_series_global = 250,000`, `max_sessions = 32`. Dynamic guaranteed floor per session: `series_floor = min(4000, max_series_per_session, max_series_global / (2 * max_sessions))` (`3,906` slots/session at defaults; `32 * 3,906 = 124,992 <= 125,000`). Opening a session reserves `series_floor` slots from `max_series_global` (released on delete/expiry); slots above `series_floor` draw atomically from the shared global burst pool (`max_series_global - open_sessions * series_floor`), guaranteeing that at least 50% of `max_series_global` remains available for single-session bursting while no noisy team can starve other sessions.
   - **Label-pair global budget:** Fixed internal cap `max_label_pairs_global = 4,000,000` (`atomic.Int64`; at `8 bytes/pair`, `~32 MiB`). Normal workloads (`250,000` series x `<= 16` labels) stay within the cap; adversarial `128`-label series cap at `31,250` captured series and route excess series to HLL overflow rather than allocating `244+ MiB`.
   - **Unified string-byte budget (covers label values, label names, metric names, `help`, `unit`, and `familyMetadata`):** `max_session_string_bytes = 32 MiB`, `max_string_bytes_global = 96 MiB`, with dynamic floor `string_floor = min(2 MiB, max_session_string_bytes, max_string_bytes_global / (2 * max_sessions))` (`1.5 MiB` at defaults). Enforced on actual allocated live bytes across every string category.
   - **Cap-reached behaviour:** When any series, label-pair, label-name, string-byte, or metric cap is hit, unseen series route to the session's HLL overflow ring, HTTP returns `204 No Content`, and `cap_reached` flips `true` with `cap_reason` (`"series_limit"`, `"label_pair_limit"`, `"label_name_limit"`, `"string_memory"`, or `"metric_limit"`). When `series_limit` is hit, unseen `metricEntry` names still register up to `max_metrics_per_session` / `max_metrics_global` and increment `metricEntry.overflow_samples_total` so operators can identify overflowing metrics even during a single-metric flood.
6. **Decaying HLL overflow ring (`16 KiB` per session):**
   - Pure-Go dense 12-bit HyperLogLog with linear counting (`m = 4096` `uint8` registers = `4 KiB` per bucket, ~100 LoC, zero dependencies).
   - Four rotating buckets (`4 * 4 KiB = 16 KiB`), each spanning `activeWindow / 4` (`5m` at the default `20m` `-active-window`), rotate and clear expired buckets on the 30-second reaper. Register-wise maximum merges active buckets on read to report `overflow_estimated_series` (estimated relative standard error ~1.6%).
7. **Memoised `LabelList` summary:**
   - `Catalogue.LabelList()` caches its compact aggregate result (`[]LabelSummary{labelID, name, distinctValues, metricCount}` - a few KiB, discarding temporary distinct-value sets immediately) keyed by `seriesSetGeneration` behind a single-flight mutex. Pagination, filtering, sorting, and 5-second UI polling of `/labels` read the cached slice without rescanning all active series.
8. **Memory budget estimate (to be verified in M8):**
   - Single-session target (`100,000` series, ~10 labels/series, ~200 metrics): estimated `50-70 MiB` live heap, targeting `< 100 MiB` post-GC `HeapInuse`.
   - Worst-case adversarial multi-session target (`250,000` series or `4,000,000` label pairs `~32 MiB`, `96 MiB` unified strings + ~20% overhead, `25,000` metrics `~10 MiB`, `64 MiB` two-pool ingress): estimated `~260 MiB` peak live + transient heap, designed to stay within `GOMEMLIMIT=400MiB` and a `512 MiB` container.

#### Time Basis, Eviction, Stale Handling, and DPM Calculation

- **Time basis separation:**
  - **Server ingest time (`batch.ReceivedAt`)** governs `firstSeenAt`, `lastSeenAt`, `Catalogue.firstIngestAt`, `Catalogue.lastIngestAt`, the trailing active window (`-active-window`, default `20m`), and the 5-minute DPM ring buckets (`10s` per bucket).
  - **Sample event time (`lastSampleTimestampMs int64`, `hasTimestamp bool`)** tracks millisecond-precision Prometheus timestamps strictly for out-of-order and duplicate-timestamp anomaly counts.
- **Synchronous `StaleNaN` deletion:** When `SeriesRecord.LastIsStale == true`, `CatalogueRecorder` deletes any existing `seriesEntry` synchronously (decrementing `metricEntry.activeSeriesCount`, label-pair count, label/value `refCount`s, and global/session series counters immediately, and incrementing `seriesSetGeneration`). If `!HasNonStale && LastIsStale` arrives for an unseen series, no new `seriesEntry` is inserted. A subsequent non-stale sample re-inserts the series without double-decrementing counters or leaving stale tombstones.
- **30-second reaper (`Catalogue.Sweep(now)`):** Started by `internal/session/store.go` (`Start(ctx)`/`Close()`) from M5 onward. Evicts any `seriesEntry` where `now.Sub(lastSeenAt) > activeWindow`, decrements counters and `refCount`s, increments `seriesSetGeneration`, rotates expired HLL buckets, evicts drained zero-series `metricEntry` records, and reaps stale unmatched `familyMetadata` entries.
- **DPM warm-up and exposition handling:**
  - For streaming sessions (`PRW 2.0` / `PRW 1.0`), per-metric `estimated_dpm = sum(ringBuckets) / elapsedMinutes`, where `elapsedMinutes = clamp(now.Sub(Catalogue.firstIngestAt), 10*time.Second, 5*time.Minute).Minutes()`.
  - For single-upload exposition sessions (`Catalogue.firstIngestAt == Catalogue.lastIngestAt`, zero elapsed window), `estimated_dpm` is returned as JSON `null` (rendered in UI as `N/A - single scrape; paste another scrape or stream for DPM`).
  - Native histograms count as 1 data point per observation; exemplar-only PRW 2.0 `TimeSeries` add `0` data points.

#### Cost-Shape Projections (Alloy versus Adaptive Metrics)

`cardiscope` computes neutral cost-shape metrics without vendor pricing tables:

- **Baseline billable series equivalent:** `max(captured_series, estimated_dpm / included_dpm)` (`included_dpm` defaults to `1.0`, configurable per session; equals `captured_series` when `estimated_dpm` is `null`).
- **Alloy `prometheus.relabel` projection (M3+):**
  - Because the 5-minute DPM ring lives on `metricEntry` (per metric), dropped DPM for each metric is calculated proportionally: `surviving_metric_dpm = metric_dpm * (surviving_pre_collapse_series / active_series)`.
  - `dropped_series` reduce both `after_series` and `alloy_projected_dpm`.
  - `collapsed_series` (caused by `drop_metric_label`, `drop_label`, `keep_labels`, or `replace` collapsing distinct label sets onto one identity) are part of `surviving_pre_collapse_series`: they reduce `after_series` **only** and do **not** reduce `alloy_projected_dpm`, because upstream scrapes continue emitting the same samples and trigger duplicate-timestamp rejections at the receiver.
  - `alloy_billable_series_equiv = max(after_series, alloy_projected_dpm / included_dpm)` (or `after_series` when `estimated_dpm` is `null`).
- **Adaptive Metrics projection (M6+, `null` in M5 `SummaryResponse`):**
  - Computed in M6 alongside `internal/emit/adaptive.go` and cached inside the session's `(rulesRevision, seriesSetGeneration)` cache so one rule-resolution engine drives both JSON emission and steady-state `O(metrics)` `/summary` polling.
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

- **Rule, string, and regex caps:** `len(rules) <= max_rules_per_session` (`200`). User-authored regex fields (`drop_metric` regex, `drop_label`, `keep_labels`, `drop_series`, `keep_series`, `replace`) must be `<= max_regex_length` (`1,024` bytes) and compile under Go RE2. Every non-regex string field (`Comment`, `Metric`, each `Metrics[i]`, `Label`, each `SourceLabels[i]`, `Separator`, `TargetLabel`, `Replacement`) is capped at `<= 4 KiB`, and `len(SourceLabels) <= 16`. `keep_metrics` uses a dedicated cap of `max_keep_metrics_entries = 500` exact metric names (deduplicated and sorted when compiled) rather than the 1,024-byte user regex cap.
- **Explicit AM `Aggregations` validation:** `Rule.Aggregations` is permitted only on `drop_metric_label` rules; every element must be one of the five verified Adaptive Metrics aggregation functions (`"sum:counter"`, `"sum"`, `"min"`, `"max"`, `"count"`). If two enabled `drop_metric_label` rules share `(metric, match_type)` and specify differing non-empty `Aggregations`, `Validate` rejects the ruleset with `422` (`validation_failed`).
- **ID rules:** On `PUT /api/v1/sessions/{id}/rules`, an empty `Rule.ID` auto-generates an RFC 9562 UUIDv4 via `crypto/rand`; duplicate non-empty IDs fail validation with `422 Unprocessable Entity`.
- **Single enabled `keep_metrics` rule and UI "Keep" action:** `Validate` rejects a `RuleSet` containing more than one enabled `keep_metrics` rule (`422`) so sequential `keep` rules never intersect to drop 100% of series. In the UI Catalogue Table, there is no separate hidden mode flag: clicking **Keep** on a currently dropped metric removes or disables the `drop_metric` rule targeting it; clicking **Keep** on a non-dropped metric creates (or appends to) the session's single `keep_metrics` rule (OR semantics) and displays an allowlist-mode banner.
- **No catalogue-coupled `keep_metric_labels` in IR:** Metric Detail provides a UI helper **"Keep only selected labels"** that expands into explicit `drop_metric_label` rules for every currently observed unselected label (excluding `__name__`) and informs the user that labels added by future exporter releases will not be dropped automatically.
- **Dot-all regex anchoring (`^(?s:<regex>)$`):** `internal/rules/relabel.go` compiles every relabel regex as `regexp.Compile("^(?s:" + expr + ")$")`, matching upstream `prometheus/prometheus` `model/relabel/relabel.go` (`NewRegexp`) so `.` matches newlines in multiline label values. Alloy `prometheus.relabel` adds anchoring automatically, so emitted Alloy regexes are unanchored.
- **`__name__` safety:** `drop_metric_label` rejects `label == "__name__"`; `drop_label` rejects any regex matching `"__name__"`; `keep_labels` rejects any regex that does **not** match `"__name__"`; `replace` rejects `target_label == "__name__"` when `Replacement != nil && *Replacement == ""`. If a dynamic `replace` capture clears `__name__` at prediction time, `Predict` treats the series as dropped and records a warning.
- **`$` escaping scope:** When compiling `drop_metric_label`, any `$` in `Rule.Label` is escaped to `$$` in `target_label` so UTF-8 label names containing `$` do not trigger regex capture expansion. User-authored `replace.TargetLabel` and `replace.Replacement` are **not** auto-escaped so capture references (`$1`) work per Prometheus semantics.
- **UTF-8 label validation:** Label names are validated in Prometheus 3.x UTF-8 mode (non-empty valid UTF-8 with no ASCII control characters). Rules referencing non-ASCII/punctuation label names show a compatibility badge in the UI noting pre-3.0 Prometheus targets require `[a-zA-Z_][a-zA-Z0-9_]*`.
- **Relabel engine scope:** `internal/rules/relabel.go` implements strictly the 5 Prometheus relabel actions emitted by the IR (`drop`, `keep`, `replace`, `labeldrop`, `labelkeep`), to be verified differentially against upstream `model/relabel` in `tools/relabeldiff`.

#### Single-Pass Predictor and Memoised Cache (`internal/rules/predict.go`)

- `Predict(cat *catalogue.Catalogue, rs RuleSet, includedDPM float64) Prediction`:
  - Runs deterministically on one goroutine across `cat`'s 16 shards (copying immutable series label strings under `seriesShard.RLock() -> valueTable.RLock()`).
  - **Per-pass interned-ID predicate memoisation:** Within a single `Predict` pass, caches regex results per `(stepIdx, labelID)` for `labeldrop`/`labelkeep` rules and per `(stepIdx, metricID)` for `__name__`-only rules prior to any `__name__`-mutating `replace`, avoiding up to 4 million redundant RE2 calls per `labeldrop`/`labelkeep` rule at `max_label_pairs_global` while preserving exact semantic equivalence with upstream `model/relabel`.
  - Evaluates each active series through the compiled chain once: records per-metric `{active, dropped, survivingPreCollapse, survivingPostCollapse}` counts, records `dropped_by_rule[ruleID]` on the first dropping rule, tracks `lastMutatingRuleID`, and re-fingerprints surviving sorted label pairs with `hash/maphash` into a post-rule identity map. When two or more surviving series share a post-rule fingerprint, increments `collapsed_series`, attributes collapse to `collapsed_by_rule[ruleID]` (using the colliding series' `lastMutatingRuleID`, falling back to the existing map entry's `lastMutatingRuleID` if the second series was unmutated), and collects up to 20 content-free collision examples (metric name, dropped label names, and count only; no label values).
  - **Memoisation:** Each session caches `Prediction` (and M6's `AMProjection`) keyed by `(rulesRevision, seriesSetGeneration)` behind a single-flight mutex (no time-based churn debounce, so `PUT /rules` and `PATCH /sessions/{id}` always return immediate fresh results). Steady-state sample updates that do not change `seriesSetGeneration` reuse the cached per-metric topology and recompute DPM and billable equivalents in `O(metrics)`.

#### Emitters (`internal/emit`)

Package dependencies remain strictly unidirectional (`internal/api -> internal/emit -> internal/rules -> internal/catalogue`; `internal/emit` never imports `internal/api` or `internal/redact`):

1. **Alloy `prometheus.relabel` emitter (`internal/emit/alloy.go` - M3):**
   - Accepts `AlloyOptions`:
     - `ComponentLabel string` (default `"cardiscope_drop"`, validated against `^[a-zA-Z_][a-zA-Z0-9_]*$`).
     - `ForwardTo string` (default `"prometheus.remote_write.default.receiver"`, strictly validated against `^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*\.[a-zA-Z_][a-zA-Z0-9_]*\.receiver$` to prevent Alloy configuration injection).
     - `FleetPipeline bool`, `PipelineName string` (default `"cardiscope-onboarding"`), `Matchers []string` (default `["collector.os=\"linux\""]`).
   - Deterministic control-character handling: `PipelineName` and `Matchers` **reject** (`400`) any `\r`, `\n`, ASCII control characters, or unclosed quotes in `Matchers`; `Rule.Comment` **strips** `\r`, `\n`, and ASCII control characters before rendering as a single `// <comment>` line immediately above its `rule { ... }` block.
   - Formats enabled IR rules in order in Alloy syntax (River format) with tab indentation matching `alloy fmt` byte-for-byte. When zero enabled rules exist, emits a valid empty `prometheus.relabel "<label>" { forward_to = [<forward_to>] }` block.
   - When `FleetPipeline == true`, prepends a Fleet Management header comment naming `PipelineName` and `Matchers`.
2. **Grafana Cloud Adaptive Metrics emitter (`internal/emit/adaptive.go` - M6):**
   - Owns `AggregationRule`, `RuleExpressibility`, `ExpressibilityReport`, and `AMProjection`.
   - `EmitAdaptiveMetrics(rs rules.RuleSet, cat *catalogue.Catalogue, includedDPM float64) ([]AggregationRule, ExpressibilityReport, AMProjection)` computes JSON rules, expressibility diagnostics, and AM cost-shape projections in one pass.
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
3. **Markdown Change Summary emitter (`internal/emit/summary.go` - M6):**
   - Owns decoupled `SummaryInput` and `SummaryMetricRow` structs (populated by `internal/api` from already-redacted summary and top-20 metric data) and exposes:
     `EmitSummary(in SummaryInput, rs rules.RuleSet, alloy string, am []AggregationRule) string`.
   - Respects the session's `redaction_mode` (strict by default; when `"off"`, prepends an explicit warning banner noting that non-secret values are unredacted while Phase A secret scrubbing remains active).
4. **Privacy pre-check placement:** `internal/api` (M5) invokes `redact.ScanRuleLiterals(ruleset)` on `/rules` and `/emit/*` responses and attaches `privacy_warnings` (and `X-Cardiscope-Privacy-Warnings` header on `?download=true`), keeping `internal/emit` free of any M3 -> M4 dependency on `internal/redact`.

### 5. Sessions, Authentication, and Persistence (`internal/session`)

#### Ephemeral Session Model

Every session lives strictly in process memory (`max_sessions = 32` default):

- `UID string` (immutable RFC 9562 UUIDv4 per session incarnation, preventing cross-incarnation cookie hijack if a slug is deleted and recreated)
- `ID string` (`^[a-z0-9][a-z0-9_-]{0,62}$`, URL-safe slug)
- `CreatedAt`, `ExpiresAt time.Time` (`ExpiresAt = CreatedAt.Add(ttl)` fixed from creation; TTL default `-default-session-ttl` = `4h`, range `15m-24h`; the loopback `default` session is exempt from TTL expiry, `POST .../purge` clears its catalogue while keeping the session, and `DELETE .../default` returns `409 Conflict`)
- `IngestTokenHash [32]byte` (SHA-256 of 16-byte `crypto/rand` base64url write-only token; always minted on `POST /api/v1/sessions`, including loopback-created named sessions; zero only on the unauthenticated `default` session)
- `AccessTokenHash [32]byte` (SHA-256 of 16-byte `crypto/rand` base64url session-scoped workbench token; zero in unauthenticated mode)
- `RedactionMode string` (`"strict"` default | `"off"` when permitted)
- `IncludedDPM float64` (default `1.0`, valid range `0.01-1000.0`)
- `Catalogue *catalogue.Catalogue`
- `Rules rules.RuleSet` + `RulesRevision uint64` + memoised `Prediction` & `AMProjection` cache
- `RateLimiter` (standard-library `sync.Mutex` token bucket, fixed `100 req/s`, burst `200`, enabled in M7)

When admin authentication is enabled (`-admin-token-file` or `CARDISCOPE_ADMIN_TOKEN`), no unauthenticated `default` session is created; every session is created explicitly via `POST /api/v1/sessions`.

#### Three-Scope Stateless Capability Authentication (M7)

When `-admin-token-file` or `CARDISCOPE_ADMIN_TOKEN` is configured (minimum `32` bytes after trimming trailing `\r\n`), authentication enforces three distinct scopes with constant-time `subtle.ConstantTimeCompare` over SHA-256 digests:

| Scope | Credential | Permitted Operations | Forbidden Operations |
| :--- | :--- | :--- | :--- |
| **Admin** | `-admin-token-file` / `CARDISCOPE_ADMIN_TOKEN` (Bearer header or login cookie; **Bearer only** on `GET /metrics`) | List/create/delete any session; read/edit/emit/purge/ingest-exposition on any session; `GET /metrics` (Bearer only) | None |
| **Session Access** | Per-session `session_token` returned once on `POST /api/v1/sessions` (Bearer header or login cookie) | Read, edit rules, toggle redaction (unless `-lock-redaction`), emit, paste exposition, and purge **only** `/api/v1/sessions/{id}/*` for its own `{id}`; `GET /api/v1/auth/me` | Listing/reading/editing/deleting any other session; creating or deleting sessions; `GET /metrics` |
| **Session Ingest** | Per-session `ingest_token` returned once on `POST /api/v1/sessions` (HTTP Basic `username=<id>, password=<ingest_token>` on `POST /api/v1/write`, or Bearer on `POST /api/v1/sessions/{id}/ingest/exposition`) | Write PRW or exposition data **only** to its own `{id}` | Reading metrics/labels/rules, emitting configs, toggling redaction, purging, or accessing the UI |

#### Fail-Closed Startup, Host Guard, Browser Login, Cookies, and CSRF

- **Fail-closed startup (M1, extended M7):**
  - Loopback hosts are strictly `127.0.0.1`, `::1`, or `localhost` (empty host `:8080` and `0.0.0.0:8080` are non-loopback).
  - In **M1-M6**, binding any non-loopback address without `-allow-unauthenticated` aborts startup, AND supplying a non-empty `-admin-token-file` or `CARDISCOPE_ADMIN_TOKEN` also fails closed with an error until M7 enables auth.
  - In **M7+**, binding any non-loopback address without either `-admin-token-file`/`CARDISCOPE_ADMIN_TOKEN` or `-allow-unauthenticated` aborts startup with an actionable error naming both `-e CARDISCOPE_ADMIN_TOKEN=...` and `-allow-unauthenticated`. Combining `-allow-unauthenticated` with an admin token, or setting both `-admin-token-file` and `CARDISCOPE_ADMIN_TOKEN`, fails startup with a configuration conflict error.
- **Loopback DNS-rebinding `Host` guard (M1, always active when auth is disabled):**
  - Whenever authentication is disabled (both loopback mode **and** `-allow-unauthenticated`, protecting local Docker `-p 127.0.0.1:8080:8080` runs), `session.HostGuard` requires every HTTP request except `GET /healthz` and `GET /readyz` to carry a `Host` header whose hostname is `localhost`, `127.0.0.1`, `::1`, or matches `-allowed-hosts` (explicit `-allowed-hosts "*"` is required to accept arbitrary hostnames without auth). Mismatches return `403 Forbidden`.
- **Browser UI auth flow and cookie hardening (M7):**
  - Unauthenticated `GET /` in auth mode serves the static login view (`internal/web/login.html.tmpl`) with zero session data; `GET /assets/*` is served unauthenticated (zero session data; obeys `Host` guard when auth is disabled) so `login.html.tmpl` loads CSS and JavaScript under the strict Content Security Policy (CSP).
  - **Decoupled global pre-auth rate limiters:** `POST /api/v1/auth/login` uses a dedicated global token bucket (`20 req/s`, burst `40`, zero per-IP map allocation), separate from the failed-auth limiter on `POST /api/v1/write` (`20 req/s`, burst `40`), so an expired Alloy fleet retrying writes never locks out Admin or team UI logins.
  - `POST /api/v1/auth/login` accepts `{"token": "..."}` (capped at `4 KiB` via `http.MaxBytesReader`), returns `400` (`invalid_request`) if auth is disabled, verifies the token as Admin or Session Access, creates a 32-byte random opaque cookie ID mapped in memory to `{scope, sessionID, sessionUID, expiresAt}`, and sets `Set-Cookie: cardiscope_sid=<opaque>; HttpOnly; SameSite=Strict; Path=/` (adding `; Secure` solely when explicit `-cookie-secure` is enabled; never trusting spoofable `X-Forwarded-Proto`).
  - **Cookie bounds and revocation:** Admin cookie TTL is `8h`; Session Access cookie TTL is `min(8h, session.ExpiresAt)`. Deleting or expiring a session immediately revokes every cookie matching its `sessionUID`. The cookie store is capped at `max_auth_cookies = 1,024`, reserving `64` dedicated Admin slots (evicting oldest Session Access cookies on Session Access overflow so team login churn never locks out Admins) and swept by the 30-second reaper.
  - `GET /api/v1/auth/me` (M5/M7) returns `401` (`code: "unauthenticated"`) when unauthenticated in auth mode, and `200` `AuthMeResponse` otherwise so `app.js` restores the active session on reload without reading `HttpOnly` cookies or calling admin-only `GET /api/v1/sessions`.
  - `POST /api/v1/auth/logout` deletes the cookie entry and clears the cookie (`Max-Age=0`).
  - **No `Authorization: Basic` on UI or management API routes:** HTTP Basic Auth is accepted strictly on `POST /api/v1/write` so cached browser Basic credentials cannot bypass CSRF protection.
- **CSRF rule (M5+):** Every mutating `/api/v1/` endpoint (`POST`, `PUT`, `PATCH`, `DELETE`) except `POST /api/v1/write` requires either an `Authorization: Bearer <token>` header or `X-Cardiscope-CSRF: 1` (exact string `"1"`). JSON-body endpoints additionally require `Content-Type: application/json`; `POST /api/v1/sessions/{id}/ingest/exposition` accepts `text/plain` or `application/openmetrics-text`.
- **Probe and `/metrics` auth:** `GET /healthz` and `GET /readyz` are always unauthenticated. `GET /metrics` (M7) is unauthenticated when auth is disabled and requires an Admin **Bearer token** (never a login cookie) when auth is enabled.
- **Persistence:** None by default. Users explicitly export/import `cardiscope-rules.v1.json` via `GET/PUT /api/v1/sessions/{id}/rules` and download redacted Markdown via `GET /api/v1/sessions/{id}/emit/summary?download=true`.

### 6. Runtime PII Handling and Redaction Layer (`internal/redact`)

Every session derives an ephemeral 32-byte HMAC-SHA256 key (`crypto/rand`) discarded on purge or expiry. Redacted values use the format:

`[redacted:<class>:<12-hex>]`

where `<12-hex>` is the first 6 bytes (48 bits, 12 lowercase hex characters) of `HMAC-SHA256(sessionKey, class + ":" + canonicalRawValue)`. Canonicalisation rules for `canonicalRawValue`: lowercased and whitespace-trimmed for `email` and `host`; `netip.Addr.String()` canonical form for `ip`; raw matched substring for `secret`, `url`, and `id`. At `10,000` distinct values, 48-bit tags keep birthday collision probability below `0.00002%` while preserving referential equality across views within one session. Allowed `<class>` values: `secret`, `url`, `email`, `ip`, `host`, `id`.

No egress `stringID -> redactedString` cache is used in v1: egress redaction runs on the fly over the ~20-200 strings returned per API or export call, avoiding cross-key sensitive-label bypasses (where the same value appears under both a non-sensitive key and a sensitive key in Detector 6) and eliminating cache heap overhead.

#### Two-Phase Detector Split (Intern-Time Secrets versus Egress PII)

1. **Exemptions (apply to Detectors 2-6 only, never to Detector 1 `secret`):** RFC 5737 documentation IP ranges (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`), loopback (`127.0.0.0/8`, `::1`, `localhost`), and RFC 2606 example domains (`example.com`, `*.example.com`, `*.example`, `*.invalid`, `*.test`).
2. **Phase A - Detector 1 `secret` (intern-time on label values, `help`, and `unit`; always active even in `"off"` raw mode):**
   - Runs strictly **built-in high-confidence credential patterns** so non-secret hostnames and label values remain unmodified in `valueTable` for accurate regex rule prediction and raw-mode inspection:
     - JWT shape (`eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}`)
     - AWS access key IDs (`(?:AKIA|ASIA)[0-9A-Z]{16}`)
     - GitHub tokens (`gh[pousr]_[A-Za-z0-9_]{36,}`)
     - Grafana tokens (`gl(?:c|sa|p)_[A-Za-z0-9_+/=-]{20,}`)
     - GCP API keys (`AIza[0-9A-Za-z_-]{35}`)
     - PEM private key headers (`-{5}BEGIN [A-Z ]*PRIVATE KEY-{5}`)
     - URL userinfo credentials: replaces the `userinfo` segment in-place with an RFC 3986-valid unreserved HMAC pseudonym (`redacted-secret-<12-hex>@`, containing no `[` or `]` characters) rather than stripping it. This preserves distinct fingerprints for series differing only in URL credentials AND ensures Go's `net/url.Parse` succeeds in Phase B Detector 2 (converting `redacted-secret-<12-hex>@` to `[redacted:secret:<12-hex>]@` on egress after URL parsing completes).
   - Runs on `help` and `unit` **before** UTF-8-safe byte truncation so credentials straddling the truncation boundary are never partially retained.
   - Any interned value modified by Detector 1 sets `scrubbed = true` on its `valueTable` entry so API detail endpoints report `is_redacted: true` even when `redaction_mode == "off"`.
3. **Phase B - Detectors 2-6 (egress-only in `"strict"` mode on label values and metric `help`):**
   - **Detector 2 (`url`):** Detects `http://`, `https://`, `grpc://`, `ws://`, `wss://`, or `postgres://` URLs via `net/url.Parse`, replaces every query parameter value with `[redacted]` (`?a=[redacted]&b=[redacted]`), strips fragments, runs Detectors 4 (`ip`) and 5 (`host`) on the URL host component, and renders any Phase A `redacted-secret-<12-hex>@` userinfo as `[redacted:secret:<12-hex>]@` (for example, `http://10.0.1.5:8080/metrics?token=abc` becomes `http://[redacted:ip:<12-hex>]:8080/metrics?token=[redacted]`).
   - **Detector 3 (`email`):** Matches RFC 5322-style email address substrings (`<local>@<domain>`) and replaces non-exempt matches with `[redacted:email:<12-hex>]`.
   - **Detector 4 (`ip`):** Checks whole values via `netip.ParseAddr` (`[redacted:ip:<12-hex>]`) and `net.SplitHostPort` (preserving the port suffix: `[redacted:ip:<12-hex>]:9100`), plus a substring scanner for embedded IPv4 addresses/CIDRs (`10.0.0.0/24`) and IPv6 literals, replacing non-exempt matches inline.
   - **Detector 5 (`host` / identifier patterns):** Runs compiled Go RE2 patterns from embedded `internal/redact/identifier-patterns.txt` (copied verbatim in M4 from the maintainer's public [`rknightion/.github`](https://github.com/rknightion/.github) repository at tag `v1.42.2`, commit `47daba3c58a92980a69a843ce966a3d3e6192ab5`, file `vended/privacy/identifier-patterns.txt`, which covers private overlay domains, workstation paths, and personal/account identifiers; UTF-8 lines, `#` comments and blank lines ignored, one RE2 pattern per line) plus a curated FQDN TLD and internal-suffix allowlist (`.com`, `.net`, `.org`, `.io`, `.dev`, `.app`, `.cloud`, `.co`, `.uk`, `.de`, `.fr`, `.eu`, `.gov`, `.edu`, `.internal`, `.local`, `.corp`, `.lan`, `.home`, `.arpa`, `.svc`, `.cluster.local`) so ordinary dotted identifiers such as `orders.api` or `v1.health` do not trigger false positives.
   - **Detector 6 (sensitive label-key catch-all -> `id`):** If the lowercased label name matches `instance`, `host`, `hostname`, `host_name`, `node`, `k8s_node_name`, `pod`, `k8s_pod_name`, `exported_instance`, `client_ip`, `client_address`, `remote_addr`, `user`, `username`, `user_id`, `email`, `account`, `account_id`, `tenant`, `tenant_id`, `customer`, `org`, `url`, `target`, `address`, `peer`, `src`, or `dst`, and the value is not exempt and is not **wholly** a single `[redacted:...]` token (partially scrubbed strings still undergo full redaction), replaces the entire value with `[redacted:id:<12-hex>]`.

Additional redaction invariants:

- **Per-session raw toggle and `-lock-redaction`:** Strict redaction is on by default. Admin or Session Access callers may set `redaction_mode: "off"` via `PATCH /api/v1/sessions/{id}` (showing a persistent UI warning banner) unless the process was started with `-lock-redaction` (`403 Forbidden`). Detector 1 (`secret`) remains active in `"off"` mode.
- **Redacted value-drop UI rule:** In Metric Detail, any top-K row with `is_redacted == true` disables the **Drop series matching value** button with explanatory text (*"Value is redacted; drop the label instead, or switch session to raw mode on an unlocked instance to filter by exact value"*). `cardiscope` never inserts a `[redacted:...]` token into a Rule IR regex and never substitutes a raw value implicitly.
- **Rule literal scanner (`redact.ScanRuleLiterals`):** Owns `redact.RulePrivacyWarning` (`RuleID`, `Field`, `MatchedClass`). Scans every rule's `regex`, `replacement`, `metric`, `metrics`, and `comment` fields through Detectors 1-5 and returns `[]RulePrivacyWarning`. Invoked by `internal/api` (M5+).
- **Content-free logs:** Structured `slog` JSON logs record session IDs, counts, HTTP status codes, and timings only - never raw label values, metric values, or credentials.
- **Pattern sync verification (`TestIdentifierPatternsInSync`):** Always verifies that embedded `internal/redact/identifier-patterns.txt` is non-empty, compiles every pattern under `regexp.Compile`, and passes built-in test vectors. When `.github/privacy/identifier-patterns.txt` is also present in the checkout (after the maintainer's [`rknightion/.github`](https://github.com/rknightion/.github) `vend-sync` workflow copies shared privacy files into enrolled repositories), the test additionally asserts exact byte equality between the two files.

### 7. Versioned JSON API (`/api/v1/`) (`internal/api`)

All `/api/v1/` responses use `application/json; charset=utf-8` except `204 No Content`, `POST /api/v1/write` (`text/plain; charset=utf-8` on errors), and `?download=true` downloads (each download response uses a fixed static filename and includes `X-Cardiscope-Privacy-Warnings: <count>`):

- `GET /api/v1/sessions/{id}/rules?download=true`: `application/json; charset=utf-8`, `Content-Disposition: attachment; filename="cardiscope-rules.v1.json"`, returns **unwrapped** `RuleSet` JSON (round-tripping directly into `PUT /api/v1/sessions/{id}/rules`).
- `GET /api/v1/sessions/{id}/emit/alloy?download=true`: `text/plain; charset=utf-8`, `Content-Disposition: attachment; filename="relabel.alloy"`, returns raw Alloy configuration text.
- `GET /api/v1/sessions/{id}/emit/adaptive-metrics?download=true`: `application/json; charset=utf-8`, `Content-Disposition: attachment; filename="adaptive-metrics-rules.json"`, returns **unwrapped** `[]emit.AggregationRule` JSON ready for Grafana Cloud.
- `GET /api/v1/sessions/{id}/emit/summary?download=true`: `text/markdown; charset=utf-8`, `Content-Disposition: attachment; filename="cardiscope-summary.md"`, returns raw Markdown text.

#### Request Body Size Limits on Management JSON Endpoints

Every JSON-body endpoint wraps `r.Body` in `http.MaxBytesReader` (returning `413` `payload_too_large` on overflow):

- `POST /api/v1/auth/login`: `4 KiB`
- `POST /api/v1/sessions`, `PATCH /api/v1/sessions/{id}`: `64 KiB`
- `PUT /api/v1/sessions/{id}/rules`, `POST /api/v1/sessions/{id}/rules/validate`: `1 MiB`

#### Standard Error Envelope and Error Code Taxonomy

Every non-`2xx` `/api/v1/` JSON response (except `/api/v1/write`) returns `ErrorResponse` (or `ValidationErrorResponse` on `422`):

```json
{"error": {"code": "<error_code>", "message": "<concise content-free message>"}}
```

Fixed `error.code` values: `invalid_request` (`400`), `unauthenticated` (`401`), `forbidden` (`403`), `not_found` (`404`), `method_not_allowed` (`405`), `conflict` (`409`), `payload_too_large` (`413`), `unsupported_media_type` (`415`), `validation_failed` (`422`), `rate_limited` (`429`), `limit_exceeded` (`429`), `draining` (`503`), `internal_error` (`500`). Invalid query parameters (`page < 1`, unknown `sort`, `limit < 1` or `> 200`, `top_k < 1` or `> 100`) return `400` (`invalid_request`).

#### Endpoint Map and Milestone Rollout

Metric and label detail routes use opaque never-reused `uint64` JSON IDs (`metric_id`, `label_id`) so Prometheus 3.x / PRW 2.0 UTF-8 names containing `/`, `?`, `#`, or `%` route reliably and never appear in reverse-proxy access logs. `__name__` is excluded from `GET /labels` and `MetricDetailResponse.labels`. All endpoints below operate without auth whenever authentication is disabled (loopback or `-allow-unauthenticated`), subject to `session.HostGuard` and M5+ CSRF rules.

| Method & Path | Required Scope (Auth Mode) | Milestone | Status & Contract |
| :--- | :--- | :--- | :--- |
| `POST /api/v1/write` | Session Ingest Basic | M1 | PRW 2.0/1.0 ingest; returns `204` (`Written` headers on PRW 2.0), `400`, `401`, `403`, `405`, `413`, `415`, `429`, `503`. |
| `POST /api/v1/sessions/{id}/ingest/exposition` | Admin, Session Access, or Session Ingest | M6 | Accepts `text/plain` or `application/openmetrics-text` (`<= 8 MiB`). Returns `200` `{"series_ingested": int, "metrics_updated": int}`. |
| `GET /api/v1/auth/me` | Public (returns `401` `unauthenticated` if no valid cookie/token in auth mode) | M5 (unauth) / M7 (auth) | Returns `200` `AuthMeResponse` (or `401` `ErrorResponse` in auth mode). |
| `POST /api/v1/auth/login` | Public (CSRF header) | M7 | Body `{"token": "..."}` (`<= 4 KiB`). Returns `200` `AuthMeResponse` + `Set-Cookie` (`400` `invalid_request` when auth is disabled, `401` on invalid token, `429` on pre-auth limit). |
| `POST /api/v1/auth/logout` | Any authenticated (CSRF) | M7 | Revokes and clears login cookie. Returns `204`. |
| `GET /api/v1/sessions` | Admin | M5 (`default`) / M7 (multi) | Returns `200` `{"sessions": [SessionSummary]}`. |
| `POST /api/v1/sessions` | Admin | M7 | Body `CreateSessionRequest` (`id` required, cannot be `"default"`; optional `ttl_seconds` default `-default-session-ttl`, `included_dpm` default `1.0`). Returns `201` `CreateSessionResponse` (`422` `ValidationErrorResponse`, `409` duplicate, `429` `limit_exceeded`). |
| `PATCH /api/v1/sessions/{id}` | Admin or Session Access | M5 (settings) / M7 (auth) | Body `PatchSessionRequest` (pointer fields `redaction_mode`, `included_dpm`). Returns `200` `SessionSummary` (`403` if `-lock-redaction` blocks `"off"`, `422` `ValidationErrorResponse`). |
| `DELETE /api/v1/sessions/{id}` | Admin | M7 | Deletes session, revokes its cookies, frees memory (`409` `conflict` on loopback `default`). Returns `204`. |
| `POST /api/v1/sessions/{id}/purge` | Admin or Session Access | M5 | Clears catalogue, value table, and HLL overflow while keeping session, rules, and tokens. Returns `200` `{"purged": true}`. |
| `GET /api/v1/sessions/{id}/summary` | Admin or Session Access | M5 (AM fields M6) | Returns `200` `SummaryResponse`. |
| `GET /api/v1/sessions/{id}/metrics` | Admin or Session Access | M5 | Query: `?q=<substr>&type=<canonical_metric_type>&sort=series_desc\|series_asc\|name_asc\|dpm_desc&page=1&limit=50`. Returns `200` `{"total": int, "page": int, "limit": int, "items": [MetricRow]}`. |
| `GET /api/v1/sessions/{id}/metrics/{metric_id}` | Admin or Session Access | M5 | Query: `?top_k=20` (`1..100`). Returns `200` `MetricDetailResponse`. |
| `GET /api/v1/sessions/{id}/labels` | Admin or Session Access | M5 | Query: `?q=<substr>&sort=values_desc\|metrics_desc\|name_asc&page=1&limit=50`. Returns `200` `{"total": int, "page": int, "limit": int, "items": [LabelRow]}`. |
| `GET /api/v1/sessions/{id}/labels/{label_id}` | Admin or Session Access | M5 | Query: `?top_k=20` (`1..100`). Returns `200` `LabelDetailResponse`. |
| `GET /api/v1/sessions/{id}/rules` | Admin or Session Access | M5 | Returns `200` `RulesResponse` (or unwrapped `RuleSet` JSON on `?download=true`). |
| `PUT /api/v1/sessions/{id}/rules` | Admin or Session Access | M5 | Body: `RuleSet` (`<= 1 MiB`). Returns `200` `RulesPutResponse` or `422` `ValidationErrorResponse`. |
| `POST /api/v1/sessions/{id}/rules/validate` | Admin or Session Access | M5 | Dry-run validation and prediction without mutating rules (`<= 1 MiB`). Returns `200` `RulesValidateResponse`. |
| `GET /api/v1/sessions/{id}/emit/alloy` | Admin or Session Access | M5 | Query: `?component_label=...&forward_to=...&fleet_pipeline=true&pipeline_name=...&matcher=...&download=true` (`matcher` repeatable). Returns `200` `{"content": string, "privacy_warnings": [redact.RulePrivacyWarning]}` (or raw Alloy `text/plain` on `?download=true`). |
| `GET /api/v1/sessions/{id}/emit/adaptive-metrics` | Admin or Session Access | M6 | Query: `?download=true`. Returns `200` `{"rules": [emit.AggregationRule], "expressibility": emit.ExpressibilityReport, "privacy_warnings": [redact.RulePrivacyWarning]}` (or unwrapped `[]emit.AggregationRule` JSON on `?download=true`). |
| `GET /api/v1/sessions/{id}/emit/summary` | Admin or Session Access | M6 | Query: `?download=true`. Returns `200` `{"markdown": string, "privacy_warnings": [redact.RulePrivacyWarning]}` (or raw `text/markdown` on `?download=true`). |

#### Complete Go/JSON API v1 Schemas

`internal/api` references `emit.AggregationRule`, `emit.ExpressibilityReport`, `emit.RuleExpressibility`, and `redact.RulePrivacyWarning` directly (single-package ownership; no duplicated wire structs):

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
    AuthEnabled     bool   `json:"auth_enabled"`
    Scope           string `json:"scope"` // "loopback" (when auth disabled) | "admin" | "session"
    SessionID       string `json:"session_id,omitempty"`
    RedactionLocked bool   `json:"redaction_locked"`
}

type SessionSummary struct {
    ID              string     `json:"id"`
    RedactionMode   string     `json:"redaction_mode"` // "strict" | "off"
    RedactionLocked bool       `json:"redaction_locked"`
    IncludedDPM     float64    `json:"included_dpm"`
    CreatedAt       time.Time  `json:"created_at"`
    ExpiresAt       *time.Time `json:"expires_at"` // null for loopback default
    CapturedSeries  int64      `json:"captured_series"`
    MetricCount     int        `json:"metric_count"`
}

type CreateSessionRequest struct {
    ID          string   `json:"id"`
    TTLSeconds  *int     `json:"ttl_seconds,omitempty"`
    IncludedDPM *float64 `json:"included_dpm,omitempty"`
}

type CreateSessionResponse struct {
    Session      SessionSummary `json:"session"`
    IngestToken  string         `json:"ingest_token"`
    SessionToken string         `json:"session_token,omitempty"` // omitted when auth is disabled
}

type PatchSessionRequest struct {
    RedactionMode *string  `json:"redaction_mode,omitempty"`
    IncludedDPM   *float64 `json:"included_dpm,omitempty"`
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
}

type SummaryResponse struct {
    Session    SessionSummary    `json:"session"`
    Ingest     IngestSummary     `json:"ingest"`
    Prediction PredictionSummary `json:"prediction"`
}

type MetricRow struct {
    MetricID                  uint64   `json:"metric_id"`
    Name                      string   `json:"name"`
    Type                      string   `json:"type"` // "unknown"|"counter"|"gauge"|"histogram"|"gauge_histogram"|"summary"|"info"|"stateset"
    Help                      string   `json:"help"`
    Unit                      string   `json:"unit"`
    ActiveSeries              int64    `json:"active_series"`
    PercentOfTotal            float64  `json:"percent_of_total"`
    EstimatedDPM              *float64 `json:"estimated_dpm"` // null on single exposition scrape
    AfterSeries               int64    `json:"after_series"`
    HasNativeHistogram        bool     `json:"has_native_histogram"`
    OutOfOrderSamples         uint64   `json:"out_of_order_samples"`
    DuplicateTimestampSamples uint64   `json:"duplicate_timestamp_samples"`
    OverflowSamples           uint64   `json:"overflow_samples"`
}

type TopValue struct {
    Value       string `json:"value"`
    SeriesCount int64  `json:"series_count"`
    IsRedacted  bool   `json:"is_redacted"`
}

type MetricLabelStat struct {
    LabelID        uint64     `json:"label_id"`
    Name           string     `json:"name"`
    DistinctValues int        `json:"distinct_values"`
    TopValues      []TopValue `json:"top_values"`
}

type MetricDetailResponse struct {
    Metric MetricRow         `json:"metric"`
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
    AMProjectedSeries   *int64             `json:"am_projected_series"`      // null in M5; populated M6+
    AMProjectedDPM      *float64           `json:"am_projected_dpm"`         // null in M5 or single exposition scrape
    AMBillableEquiv     *float64           `json:"am_billable_series_equiv"` // null in M5; populated M6+
    DroppedByRule       map[string]int64   `json:"dropped_by_rule"`
    CollapsedByRule     map[string]int64   `json:"collapsed_by_rule"`
    CollisionWarnings   []CollisionWarning `json:"collision_warnings"`
}

type RulesResponse struct {
    RuleSet         rules.RuleSet               `json:"ruleset"`
    Revision        uint64                      `json:"revision"`
    PrivacyWarnings []redact.RulePrivacyWarning `json:"privacy_warnings"`
}

type RulesPutResponse struct {
    RuleSet         rules.RuleSet               `json:"ruleset"`
    Revision        uint64                      `json:"revision"`
    PrivacyWarnings []redact.RulePrivacyWarning `json:"privacy_warnings"`
    Prediction      PredictionSummary           `json:"prediction"`
}

type RulesValidateResponse struct {
    Valid           bool                        `json:"valid"`
    FieldErrors     []FieldError                `json:"field_errors"`
    PrivacyWarnings []redact.RulePrivacyWarning `json:"privacy_warnings"`
    Prediction      *PredictionSummary          `json:"prediction,omitempty"`
}
```

Shared types owned by `internal/emit` and `internal/redact`:

```go
// Owned by internal/redact:
type RulePrivacyWarning struct {
    RuleID       string `json:"rule_id"`
    Field        string `json:"field"`
    MatchedClass string `json:"matched_class"` // secret | url | email | ip | host
}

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

Example `SummaryResponse` (`GET /api/v1/sessions/{id}/summary`, illustrating a 38-metric session where all 4,200 series emit 4 DPM/series: a 2,000-series counter drops `pod` to 500 series, a 1,800-series debug metric is dropped, and 36 metrics with 400 series remain unchanged):

```json
{
  "session": {"id": "default", "redaction_mode": "strict", "redaction_locked": false, "included_dpm": 1.0, "created_at": "2026-12-03T20:00:00Z", "expires_at": null, "captured_series": 4200, "metric_count": 38},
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
  }
}
```

### 8. Embedded Web UI (`internal/web`)

#### Design System, Static Embedded Assets, and Strict CSP

`internal/web` extends the existing scaffold (`internal/web/index.html.tmpl` and `internal/web/web.go`) using Go `html/template` and `go:embed` with zero Node or frontend build tooling:

- **Static embedded assets (no `'unsafe-inline'`):** CSS and plain JavaScript live in `internal/web/assets/app.css` and `internal/web/assets/app.js`, embedded via `go:embed` and served unauthenticated under `/assets/app.css` and `/assets/app.js`. `web.NewHandler` computes an 8-character hex SHA-256 hash internally from the embedded asset bytes at startup and appends `?v=<8-hex-sha256>` (`Cache-Control: public, max-age=31536000, immutable`), ensuring local `dev` rebuilds never serve stale assets. Templates contain no inline `<style>`, `<script>`, or `on*` attributes; interactions bind via `data-*` attributes.
- **Strict CSP (exported `web.SecurityHeaders` wrapping the root mux):**
  `Content-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'`.
  Applied across all UI, probe, and API responses from M5 onward (M1 retains the scaffold CSP until M5 removes inline `<style>`/`<script>` from `index.html.tmpl`), alongside `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`.
- **Visual design system (m7kni Design System v2 console family):**
  - Reuses the `--t2o-*` custom-property block already committed in `internal/web/index.html.tmpl`: light default honouring `prefers-color-scheme: dark` with a `[data-theme]` toggle persisted in `localStorage`; petrol accent (`#1d6a8a` light / `#66aecb` dark), neutral surfaces (`#eef3f6` / `#f6fafb` / `#ffffff` light; `#101618` / `#161d20` / `#1e2529` dark), semantic status colours (`--t2o-ok`, `--t2o-warn`, `--t2o-fail`) always paired with a geometric shape (`■` / `▲` / `●`) and status word, and WCAG 2.1 AA contrast in both themes.
  - **Typography in v1:** Uses the system UI and monospace stacks already declared in `index.html.tmpl` (`--t2o-sans`, `--t2o-mono`). Bundled self-hosted Hanken Grotesk and JetBrains Mono `.woff2` font files are deferred to [Future Improvements](#future-improvements).
- **Routing and live-refresh architecture:**
  - `web.NewHandler(opts web.Options)` accepts `ListenAddr` and `AuthChecker func(*http.Request) (authenticated bool)` (computing the asset hash internally).
  - `GET /` serves the single server-rendered workbench shell (`internal/web/index.html.tmpl`) when authenticated or in unauthenticated mode, or `internal/web/login.html.tmpl` when unauthenticated in auth mode.
  - On load, `app.js` calls `GET /api/v1/auth/me` to establish `scope`, `session_id`, and `redaction_locked`, manages the active tab (`Overview`, `Labels`, `Rules`, `Output`, `Sessions`) via URL hash state, sends `X-Cardiscope-CSRF: 1` on mutating API calls, and polls `/summary` and the active table every `5s` via `setInterval` (paused automatically when `document.hidden` is true or when the user clicks **Pause**, with a manual **Refresh** button). Polling avoids long-lived Server-Sent Events (SSE) streams conflicting with `http.Server.WriteTimeout: 30s`.

#### Workbench Views

1. **Overview & Metric Catalogue:** Persistent top stat strip (Active Series before -> after, Reduction %, Estimated DPM, Alloy versus Adaptive Metrics Billable Series Equivalent, Active Rules, Redaction status badge, overflow banner when `cap_reached == true`). Filterable, sortable table of metrics showing name, type badge, redacted help preview, active series, % of total, DPM, anomaly badges (OOO, duplicates, overflow, native histogram), and **Drop** / **Keep** / **Inspect** row actions. Includes a **Paste Exposition** modal (M6).
2. **Metric Detail (drawer/panel):** Opened via `GET /api/v1/sessions/{id}/metrics/{metric_id}`. Displays full redacted help/unit, per-label exact distinct value count, top-K redacted values, **Drop label on this metric**, **"Keep only selected labels"** helper (expanding into explicit `drop_metric_label` rules), and **Drop series matching value** (enabled only when `is_redacted == false`; disabled with explanation when redacted).
3. **Labels View:** Cross-metric high-cardinality labels ranked by distinct value count and affected metric count, with global `drop_label` rule creation.
4. **Rules Workbench:** Ordered list of IR rules with reorder controls, enable/disable toggle, per-rule drop and collapse impact badges, collision warning callouts, **Export / Import `cardiscope-rules.v1.json`**, and inline validation plus privacy warnings.
5. **Output View:** Three tabs - **Alloy `prometheus.relabel`** (with Fleet Management wrapper options), **Adaptive Metrics JSON** (with `ExpressibilityReport` table and inline aggregation picker for `needs_aggregation_choice` rules, M6), and **Markdown Summary** (M6) - each with **Copy**, **Download**, and privacy warning banners.
6. **Sessions & Settings (M7):** Session selector (Admin sees all; Session Access token sees only its own session), create/purge/delete actions, one-time token display modal on creation, `included_dpm` input, and redaction toggle (disabled when `-lock-redaction` is set).

### 9. Self-Observability, Configuration, and Packaging (`internal/selfobs`, `internal/config`)

#### Health Probes, Readiness Draining, and `/metrics`

- `GET /healthz`: returns `200 OK` `{"status":"ok","version":"<v>"}` unconditionally.
- `GET /readyz`: backed by an `atomic.Bool` readiness gate in `internal/selfobs`. Returns `200 OK` `{"status":"ready"}` while serving and `503 Service Unavailable` `{"status":"draining"}` once `SIGINT`/`SIGTERM` triggers shutdown.
- **Graceful shutdown drain (M1):** On `SIGINT`/`SIGTERM`, `cmd/cardiscope/main.go` flips the readiness gate to draining (`POST /api/v1/write` and `GET /readyz` immediately return `503`), sleeps for `-shutdown-drain-delay` (default `0s` for instant local Ctrl-C exit; `5s` recommended behind load balancers) while keeping the listener open, and then calls `srv.Shutdown` with a `5s` timeout.
- **Observer hook (`internal/selfobs.Observer`, defined in M1, wired to `/metrics` in M7):** `internal/ingest` and `internal/rules` accept a small `Observer` interface (no-op in M1-M6) recording ingest request, sample, and histogram counts and durations plus prediction durations.
- **`GET /metrics` (M7):** Standard-library Prometheus text exposition formatter (~100 LoC in `internal/selfobs/metrics.go`) emitting Go runtime gauges (`go_memstats_heap_inuse_bytes`, `go_memstats_alloc_bytes`, `go_goroutines`) and seven fixed `cardiscope_*` metrics (never carrying tenant label values):
  - `cardiscope_ingest_requests_total{protocol,status}` (`protocol` in `{"prw2","prw1","exposition","unknown"}` where `"unknown"` counts pre-Step-5 rejections; `status` = HTTP status code string e.g. `"204"`, `"400"`)
  - `cardiscope_ingest_samples_total{protocol}`
  - `cardiscope_ingest_histograms_total{protocol}`
  - `cardiscope_ingest_duration_seconds` (buckets `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]`)
  - `cardiscope_active_series` (gauge)
  - `cardiscope_active_sessions` (gauge)
  - `cardiscope_predict_duration_seconds` (buckets `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]`)

#### Authoritative Configuration Surface (`internal/config`)

Precedence (highest to lowest): **CLI flags > flat `CARDISCOPE_*` environment variables > built-in defaults**. Using standard-library `flag.FlagSet` plus flat environment variables avoids storing secrets in a general-purpose configuration file and keeps `go.mod` free of a YAML dependency. All 14 CLI flags plus the environment-only `CARDISCOPE_ADMIN_TOKEN` setting are parsed and validated in M1 (with M1-M6 rejecting non-empty admin-token settings fail-closed until M7 enables auth); durations use `time.ParseDuration`.

| CLI Flag | Environment Variable | Go Type | Default | Constraint / Active Milestone |
| :--- | :--- | :--- | :--- | :--- |
| `-version` | - | `bool` | `false` | Print version and exit (Scaffold / M1). |
| `-listen` | `CARDISCOPE_LISTEN` | `string` | `127.0.0.1:8080` | `host:port`; non-loopback fails closed without auth or `-allow-unauthenticated` (M1). |
| `-allow-unauthenticated` | `CARDISCOPE_ALLOW_UNAUTHENTICATED` | `bool` | `false` | Explicit opt-in for unauthenticated non-loopback bind; conflicts with admin token (M1). |
| `-allowed-hosts` | `CARDISCOPE_ALLOWED_HOSTS` | `string` | `""` | Comma-separated extra allowed `Host` values (or `*`) when auth is disabled (M1). |
| `-shutdown-drain-delay` | `CARDISCOPE_SHUTDOWN_DRAIN_DELAY` | `duration` | `0s` | `0s-60s`; delay returning `503` before `srv.Shutdown` (M1). |
| `-log-level` | `CARDISCOPE_LOG_LEVEL` | `string` | `info` | `debug` \| `info` \| `warn` \| `error` (M1). |
| `-max-series-per-session` | `CARDISCOPE_MAX_SERIES_PER_SESSION` | `int` | `100000` | `100-500000` (M2). |
| `-max-series-global` | `CARDISCOPE_MAX_SERIES_GLOBAL` | `int` | `250000` | `>= max-series-per-session`, `<= 1000000` (M2). |
| `-active-window` | `CARDISCOPE_ACTIVE_WINDOW` | `duration` | `20m` | `1m-2h` (M2). |
| `-lock-redaction` | `CARDISCOPE_LOCK_REDACTION` | `bool` | `false` | Disables raw-mode toggle process-wide (M4/M5). |
| `-max-sessions` | `CARDISCOPE_MAX_SESSIONS` | `int` | `32` | `1-128` (M7). |
| `-default-session-ttl` | `CARDISCOPE_DEFAULT_SESSION_TTL` | `duration` | `4h` | `15m-24h` (M7). |
| `-admin-token-file` | `CARDISCOPE_ADMIN_TOKEN_FILE` | `string` | `""` | File path holding `>= 32`-byte admin token after trimming `\r\n`; fails closed in M1-M6; conflicts with `CARDISCOPE_ADMIN_TOKEN` (M7). |
| - | `CARDISCOPE_ADMIN_TOKEN` | `string` | `""` | Container env alternative (`>= 32` bytes; no CLI flag so token stays out of `ps`); fails closed in M1-M6 (M7). |
| `-cookie-secure` | `CARDISCOPE_COOKIE_SECURE` | `bool` | `false` | Set `Secure` attribute on login cookies (M7). |

Fixed internal safety constants (compiled constants in `internal/config`, not CLI flags in v1):

- **Ingest byte and wire caps:** `max_request_bytes = 8 MiB`, `max_decoded_bytes = 32 MiB`, `max_inflight_writes = 64`, `compressed_pool_global = 16 MiB` (`8 MiB`/session), `decoded_pool_global = 48 MiB` (`32 MiB`/session), `max_timeseries_per_request = 20,000`, `max_label_pairs_per_request = 320,000`, `max_labels_per_series = 128`, `max_symbols = 200,000`, `max_symbol_bytes = 4 KiB`, `max_samples_per_request = 100,000`, `max_histograms_per_request = 20,000`, `max_exemplars_per_request = 20,000`, `max_metadata_per_request = 20,000`, `max_label_name_bytes = 1 KiB`, `max_label_value_bytes = 4 KiB`, `max_help_bytes = 1,024`, `max_unit_bytes = 128`.
- **Catalogue memory caps:** `max_metrics_per_session = 10,000`, `max_metrics_global = 25,000`, `max_label_names_per_session = 10,000`, `max_label_names_global = 25,000`, `max_family_metadata_global = 25,000`, `max_label_pairs_global = 4,000,000`, `max_session_string_bytes = 32 MiB`, `max_string_bytes_global = 96 MiB`.
- **Rule and API caps:** `max_rules_per_session = 200`, `max_regex_length = 1,024`, `max_rule_field_bytes = 4 KiB`, `max_rule_source_labels = 16`, `max_keep_metrics_entries = 500`, `max_login_body_bytes = 4 KiB`, `max_session_body_bytes = 64 KiB`, `max_rules_body_bytes = 1 MiB`, `default_included_dpm = 1.0`.
- **Auth and rate-limit caps:** `max_auth_cookies = 1,024` (`64` reserved Admin slots), `admin_cookie_ttl = 8h`, `session_rate_limit = 100 req/s` (burst `200`), `login_rate_limit = 20 req/s` (burst `40`), `write_auth_fail_rate_limit = 20 req/s` (burst `40`).

#### Packaging and Release

- Single static `CGO_ENABLED=0` binary for `linux/{amd64,arm64}`, `darwin/{amd64,arm64}`, and `windows/amd64` built by GoReleaser (`.goreleaser.yaml`).
- Multi-arch `gcr.io/distroless/static-debian13:nonroot` container image (`Dockerfile`), with `GOMEMLIMIT=400MiB` recommended in `Dockerfile` comments for `512 MiB` containers.
- Automated releases use `release-please` and `publish.yml` via the maintainer's OpenBao (secrets broker) `broker-token` GitHub App token service once the repository becomes public.

---

## Risks & Limits

### Security Threat Table

| ID | Threat | Mitigation |
| :--- | :--- | :--- |
| T1 | Snappy decompression bomb, concurrent body buffering, or protobuf repeated-field OOM bomb on `/api/v1/write`, `/ingest/exposition`, or management JSON routes | `Content-Length` pre-check (`8 MiB`), chunked body reads under disjoint Pool A (`16 MiB`) and Pool B (`48 MiB`) byte semaphores with staged release, `snappy.DecodedLen` pre-check (`32 MiB`), incremental `protowire` decoding enforcing all repeated-field and `max_label_pairs_per_request` caps before allocation, `http.MaxBytesReader` on management JSON endpoints, and `GOMEMLIMIT=400MiB`. |
| T2 | High-cardinality, wide-label, metadata-only, or high-churn memory exhaustion across sessions | Per-session (`100k`) and global (`250k`) two-tier series caps with dynamic floor, `max_label_pairs_global = 4,000,000`, `max_metrics_global = 25,000`, `max_label_names_global = 25,000`, `max_family_metadata_global = 25,000` with reaper eviction, `96 MiB` unified ref-counted string cap across all string categories, `purgeMu` lifecycle barrier, lazy per-label aggregation, memoised `LabelList`, and decaying `16 KiB` HLL overflow ring. |
| T3 | PII or credentials exposed in UI, API, logs, or exported files | Default-on redaction with 48-bit ephemeral HMAC pseudonyms, Phase A intern-time built-in secret scrubbing (including RFC 3986-safe HMAC-pseudonymised URL userinfo), `help`/`unit` scrubbing before truncation, disabled value-drop buttons on redacted rows, `-lock-redaction` display/export guardrail, `ScanRuleLiterals` pre-check, opaque `metric_id`/`label_id` URLs, and content-free `slog` logging. |
| T4 | Cross-team session data access, leaked Alloy token escalation, or cookie hijack on slug reuse | Three distinct stateless token scopes (Admin, Session Access, write-only Session Ingest), constant-time SHA-256 comparison, per-incarnation `sessionUID` cookie binding with immediate revocation, `max_auth_cookies = 1,024` with `64` reserved Admin slots, and decoupled global login and write-auth-failure rate limiters. |
| T5 | Stored XSS via untrusted metric names, help text, or label values in the UI | Go `html/template` auto-escaping, static embedded `/assets/app.css` and `/assets/app.js` with `textContent` DOM rendering, and strict CSP (`default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'`). |
| T6 | Regex Denial of Service (ReDoS) or Alloy River configuration injection | Go `regexp` (RE2 linear-time engine), `max_regex_length = 1,024`, `max_rules_per_session = 200`, strict `ComponentLabel` and `ForwardTo` validation, and control-character rejection/stripping on comments, pipeline names, and matchers. |
| T7 | CSRF or loopback DNS rebinding triggering raw mode or session purge | `HttpOnly; SameSite=Strict` cookies (`-cookie-secure` for TLS), no Basic Auth on management routes, mandatory `X-Cardiscope-CSRF: 1` or `Authorization: Bearer` on all mutating `/api/v1/` routes, and strict `Host` validation active whenever auth is disabled (including `-allow-unauthenticated`). |
| T8 | Unauthenticated non-loopback network exposure | Default `-listen 127.0.0.1:8080`; fail-closed startup refusing non-loopback listeners unless `-admin-token-file` / `CARDISCOPE_ADMIN_TOKEN` or explicit `-allow-unauthenticated` is set (and refusing admin-token flags in M1-M6 before auth is implemented). |

### Scalability, Accuracy, and Operational Limits

- **Captured-series prediction ceiling:** Rule prediction evaluates captured active series (`<= 100,000` per session). When `cap_reached == true`, predicted before/after counts apply strictly to captured series; the UI displays an explicit cap banner showing `overflow_estimated_series` from the HLL ring and per-metric `overflow_samples` counts, and warns that predictions exclude overflow series.
- **Proportional per-metric DPM assumption:** Because DPM rings are tracked per metric rather than per series, `drop_series` and `keep_series` rules estimate dropped DPM proportionally (`metric_dpm * dropped_series / active_series`). If a single metric mixes series with markedly different scrape intervals, dropped DPM is an approximation rather than an exact per-series sum.
- **Process restart loses all state:** Because v1 is ephemeral in memory, restarting `cardiscope` drops all active sessions, catalogues, login cookies, and unsaved rules. Operators should download `cardiscope-rules.v1.json` before stopping long review sessions.
- **Single-scrape exposition DPM:** One-shot exposition paste cannot measure sample rate; `estimated_dpm` and `am_projected_dpm` are returned as `null` until multiple scrapes or a Remote-Write stream arrive.
- **Upstream specification and schema drift:** Prometheus Remote-Write 2.0 is at `v2.0-rc.6`, and Grafana Cloud Adaptive Metrics rule schemas can evolve. Automated CI checks (`tools/relabeldiff` and `alloy validate` against pinned Prometheus `v0.316.0` and Alloy `v1.22.0`) detect regressions when those dependencies are bumped; Grafana Cloud Adaptive Metrics API changes require manual schema review against upstream provider releases.
- **Redaction and `-lock-redaction` boundary:** Default-on redaction covers built-in credential shapes, URLs, emails, IPs, curated hostnames/internal suffixes, `identifier-patterns.txt`, and common sensitive label keys, but cannot detect arbitrary free-form personal text under unrecognised label keys. Furthermore, `-lock-redaction` is a display and export guardrail against accidental leakage rather than a cryptographic isolation boundary against authorised rule-engine callers (who can still test `drop_series` regexes against non-secret strings in `valueTable`; Phase A intern-time secret scrubbing prevents recovery of recognised credentials even via regex probing). Operators handling high-sensitivity telemetry should review exported rules and summaries before committing to public repositories.

---

## Testing Strategy

1. **Unit and table-driven tests (`internal/*`):** Standard-library `testing` only, `-race` enabled. Cover `config` parsing and conflict/fail-closed guards, `protowire` PRW 2.0 and 1.0 wire edge cases, `stateless`/`stateless-st`, two-pool byte semaphores, `catalogue` sharding/ref-counting/fast-path/`purgeMu`/floor fairness/HLL decay/PRW 1.0 metadata backfill, `rules` validation/`^(?s:...)` relabel/prediction/caching, `redact` Phase A secret scrub/Phase B URL+egress detectors/sync, `session` token scoping/cookies/CSRF/`Host` guard/decoupled rate limiting, `api` schemas/error codes/`MaxBytesReader`/`?download=true`, `web` strict CSP/assets/templates, and `selfobs` `/healthz`/`/readyz`/`/metrics`.
2. **Differential verification (`tools/relabeldiff`):** Separate Go module importing `github.com/prometheus/prometheus v0.316.0` (`model/relabel`, `prompb`, `prompb/io/prometheus/write/v2`) and `github.com/prometheus/common v0.74.0` (`expfmt`), with `replace github.com/rknightion/cardiscope => ../..`. Verifies:
   - Identical surviving labels and drop verdicts between `internal/rules` and upstream `model/relabel` across 10,000+ deterministic and seeded random cases (including multiline values exercising `(?s:...)`).
   - Identical v1-decoded `pipeline.Batch` fields (labels, float sample counts and timestamps, stale markers, metadata, start timestamps, and histogram/exemplar counts) between `internal/ingest` `protowire` decoders and upstream marshalled PRW 2.0 and 1.0 structs.
   - Matching parsed series and metadata between `internal/ingest/exposition.go` and `prometheus/common/expfmt`.

   Wired explicitly into `just tools-check` and `.github/workflows/ci.yml` (root `./...` does not descend into nested Go modules).
3. **Emitter validation against Alloy CLI (`internal/emit/alloy_test.go`):** Golden tests verify exact byte-for-byte `alloy fmt` formatting and execute `alloy validate` on a synthetic harness using pinned Alloy `v1.22.0`. Under `CI=true` or `CARDISCOPE_REQUIRE_ALLOY=1`, a missing `alloy` binary fails the test rather than skipping.
4. **Fuzz testing (`internal/ingest/fuzz_test.go`, `internal/redact/fuzz_test.go`):** Native Go fuzz targets (`FuzzDecodePRW2`, `FuzzDecodePRW1`, `FuzzParseExposition`, `FuzzRedactValue`) with checked-in seed corpora exercised during `just check` and bounded 15s local runs via `just fuzz`.
5. **Live Alloy end-to-end test (`test/e2e/alloy_e2e_test.go`, build tag `//go:build e2e`):** Builds `./cmd/cardiscope` into `t.TempDir()`, spawns a local mock `/metrics` server, `cardiscope`, and a Grafana Alloy `v1.22.0` process configured with `prometheus.scrape` -> `prometheus.remote_write` (tested in both PRW 2.0 and 1.0 modes), applies rules via `/api/v1/`, reloads Alloy with the emitted `prometheus.relabel` block, and verifies that surviving active series match `cardiscope`'s prediction.
6. **Memory, prediction latency, and ingest throughput suite (`internal/rules/budget_test.go`, `internal/ingest/bench_test.go`, build tag `//go:build loadbudget`):** Runs without `-race` via `just bench-load`. `TestBudget100k` asserts post-GC `runtime.MemStats.HeapInuse < 100 MiB` and p95 prediction latency `< 250 ms` on `100,000` standard-shape series (plus adversarial `128`-label, `10,000`-metric, and `catalogue.LabelList` polling heap checks). `BenchmarkPredict100k` and `BenchmarkIngestPRW2` report allocation and throughput metrics against the Non-Functional Requirements (NFR) target of `>= 50,000 samples/sec` (verified from benchmark output rather than as a failing CI gate). Container RSS under `250,000` global series is verified manually in a `512 MiB` container soak run before tagging v1.0.0.

---

## Alternatives Considered

### Alternative A - PRW Wire Decoding (`prometheus/prometheus` vs `client_golang/exp/api/remote` vs `protoc-gen-go` vs `protowire`)

- **Option 1 - Import `github.com/prometheus/prometheus` directly:** Pulls 100+ transitive modules (TSDB, PromQL, cloud service discovery SDKs), adds an estimated >25 MiB to the static binary, and widens `govulncheck` surface.
- **Option 2 - Import `github.com/prometheus/client_golang/exp/api/remote`:** Smaller dependency graph (~20 modules) with maintained PRW 1.0/2.0 structs, but resides under an experimental `exp/` package path and decodes via `proto.Unmarshal`, which lacks pre-allocation repeated-field caps against 2-byte repeated-message OOM payloads.
- **Option 3 - Generate Go structs with `protoc-gen-go` from vendored `.proto` files:** Keeps dependencies low, but requires maintaining `protoc`, `protoc-gen-go`, and `gogoproto`-stripping scripts and still needs a separate pre-validation pass to prevent `proto.Unmarshal` memory amplification.
- **Chosen - Direct streaming `google.golang.org/protobuf/encoding/protowire`:** Enforces all structural count and byte caps before allocation, avoids intermediate struct trees, removes all `protoc` build tooling, keeps runtime dependencies at two modules, and verifies wire parity across all v1-decoded fields against upstream structs in `tools/relabeldiff`.

### Alternative B - Cardinality Tracking (Eager Per-Label Maps + Sketches vs Lazy Exact Aggregation + Decaying Overflow HLL)

- **Option 1 - Sketches only (HLL per metric and label):** Minimal memory, but cannot evaluate regex rules or detect label-drop series collisions accurately.
- **Option 2 - Bounded series index + eager per-`(metric, label)` value maps, per-label HLL, and Space-Saving top-K:** Allocates an estimated 300-400 MiB on wide 128-label metrics and drifts permanently after 20-minute window evictions because monotonic sketches cannot decrement.
- **Chosen - Bounded sharded series index + lazy exact per-label aggregation + decaying overflow HLL ring:** Zero steady-state per-label memory, exact sliding-window eviction, memoised `LabelList` summary, and decaying overflow estimation.

### Alternative C - Relabel Engine (Import `prometheus/prometheus/model/relabel` vs Pure-Go Engine + Differential Verification)

- **Option 1 - Import upstream `model/relabel` directly:** Pulls the full `prometheus/prometheus` module tree into the shipping binary.
- **Chosen - Pure-Go 5-action relabel engine in `internal/rules` to be verified differentially in `tools/relabeldiff`:** Keeps the binary small and dependency-minimal while testing parity against upstream `model/relabel` on 10,000+ cases in CI.

### Alternative D - Multi-Session Authentication (Single Admin Token vs Stateless Three-Scope Capability Tokens)

- **Option 1 - Single global admin token + write-only ingest tokens:** Simpler, but cannot isolate two teams using the UI simultaneously on a shared staging host (breaks CUJ 2).
- **Option 2 - User accounts and OIDC/RBAC:** Adds external IdP configuration, persistent state, and operator overhead out of proportion for an ephemeral preview tool.
- **Chosen - Stateless three-scope capability tokens (Admin, Session Access, Session Ingest) with `HttpOnly; SameSite=Strict` cookie login:** Isolates teams on shared hosts with zero database and zero external dependencies.

### Alternative E - String Interning & Catalogue Concurrency (Monolithic Compacting Table vs Ref-Counted Sharded Value Table + Live Monotonic Structural IDs)

- **Option 1 - Single per-session `sync.RWMutex`:** Holding `RLock` during a prediction scan (estimated 50-150 ms under load) blocks all incoming writers under Go's writer-preferring `RWMutex`, stalling Alloy WAL shards.
- **Option 2 - Append-only unified `stringTable` with periodic compaction:** Forces stop-the-world cross-shard ID remapping, creates 2x transient heap spikes, and corrupts REST `metric_id`/`label_id` URLs.
- **Chosen - 16-shard `maphash` series index + live monotonic never-reused `uint32` structural IDs + 16-shard leaf-locked ref-counted `valueTable` + `purgeMu` barrier + memoised `Predict`/`LabelList` caches:** Reclaims churned strings immediately in O(1), avoids steady-state write-lock thrash via read-first probes, keeps REST IDs stable, and minimises writer lock contention.

### Alternative F - Web UI Stack (SPA Bundle vs Embedded `html/template` + Static Embedded CSS/JS)

- **Option 1 - React/TypeScript SPA:** Adds Node toolchain, npm lockfile supply-chain surface, and build complexity.
- **Option 2 - Inline `<style>` and `<script>` inside templates:** Forces `script-src 'unsafe-inline'` in CSP, weakening XSS defence-in-depth on untrusted exporter strings.
- **Chosen - Single Go binary using `go:embed` with `html/template` shell + static embedded `/assets/app.css` and `/assets/app.js`:** Zero Node build step and strict CSP without `'unsafe-inline'`.

### Alternative G - Secondary Ingest (Active `/metrics` Scraping in v1 vs Exposition Paste Only)

- **Option 1 - Ship active HTTP scraping in v1:** Enables pulling `/metrics` URLs directly, but introduces SSRF surface (link-local metadata endpoints, internal port scanning, DNS rebinding, and additional TLS and auth configuration) before the core Remote-Write workflow is proven.
- **Chosen - Ship exposition text paste/upload in v1 and defer active scraping to post-v1:** Delivers offline testing and CUJ 3 without SSRF risk, keeping the `pipeline.Batch` seam ready for a future guarded scraper.

---

## Non-Functional Requirements

- **Memory targets (single-session heap gated by `TestBudget100k` in M8; multi-session container RSS verified in pre-v1.0.0 container soak run):** `< 100 MiB` post-GC `HeapInuse` at `100,000` active series (~10 labels/series); `<= 512 MiB` total container RSS across `250,000` global series and concurrent ingest with `GOMEMLIMIT=400MiB`.
- **Latency and throughput targets (M8 via `just bench-load`):** `p95 < 250 ms` for rule prediction over `100,000` active series on 2 vCPU (gated by `TestBudget100k`); sustained `>= 50,000 samples/sec` PRW 2.0 ingest throughput on 2 vCPU (measured and reported by `BenchmarkIngestPRW2`).
- **Binary size target (to be verified on `just build`):** Static `CGO_ENABLED=0` binary `<= 25 MiB`.
- **Availability and shutdown:** `SIGINT`/`SIGTERM` transitions `/readyz` and `/api/v1/write` to `503` for `-shutdown-drain-delay`, followed by `5s` graceful HTTP shutdown.
- **Accessibility and theme parity:** Embedded UI meets WCAG 2.1 AA contrast in both light and dark themes, supports full keyboard navigation, and pairs every semantic status colour with a distinct shape and word.

---

## Additional Resources

- [Prometheus Remote-Write 2.0 Specification (`v2.0-rc.6`)](https://github.com/prometheus/docs/blob/main/docs/specs/prw/remote_write_spec_2_0.md)
- [Prometheus Remote-Write 1.0 Specification (`v1.0`)](https://github.com/prometheus/docs/blob/main/docs/specs/prw/remote_write_spec.md)
- [Prometheus `model/relabel` Reference (`v3.16.0`)](https://github.com/prometheus/prometheus/blob/v3.16.0/model/relabel/relabel.go)
- [Grafana Alloy `prometheus.remote_write` Reference (`v1.22.0`)](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/prometheus.remote_write.md)
- [Grafana Alloy `prometheus.relabel` Reference (`v1.22.0`)](https://github.com/grafana/alloy/blob/v1.22.0/docs/sources/reference/components/prometheus/prometheus.relabel.md)
- [Grafana Cloud Adaptive Metrics Rule Schema (`v0.4.0`)](https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/blob/v0.4.0/docs/resources/rule.md)
- [Grafana Cloud Fleet Management Pipelines](https://grafana.com/docs/grafana-cloud/send-data/fleet-management/)
- [Grafana Cloud Active Series and DPM Billing](https://grafana.com/docs/grafana-cloud/cost-management-and-billing/understand-your-invoice/metrics-invoice/)
- [Maintainer Shared CI and Privacy Hub (`rknightion/.github`)](https://github.com/rknightion/.github)
- [cardiscope Repository Scaffold (`README.md`)](../README.md)
- [cardiscope Security Policy (`SECURITY.md`)](../SECURITY.md)

---

## Future Improvements

Deferred explicitly to post-v1 issues (`needs-triage`):

1. **Bounded Raw Sample and Native Histogram Viewer (v2 priority per OQ1, `#15`):** Opt-in ring buffer storing the last N samples per series for live spot-checking of metric values and histogram buckets.
2. **v2 In-Flight Rule Enforcement and Remote-Write Forwarding (`#14`):** Implement `ModeEnforce` in `internal/rules` and a downstream PRW 2.0 and 1.0 `RemoteWriteForwarder` behind `internal/pipeline.Forwarder` (extending `SeriesRecord` with full sample, histogram, and exemplar fields for lossless re-encoding) so `cardiscope` can act as an inline filter proxy during onboarding cutovers.
3. **Active `/metrics` URL Scraper (SSRF-Hardened):** Pull-mode scraping reusing `internal/ingest/exposition.go`, guarded by private-CIDR / link-local egress policy, DNS-rebind protection, and opt-in host allowlists.
4. **Dedicated Visual Design Pass and Self-Hosted `.woff2` Fonts:** Bundle Hanken Grotesk and JetBrains Mono `.woff2` assets via `go:embed` (adding `font-src 'self'` to CSP) and perform a dedicated console polish pass.
5. **Cardinality-Preserving Redacted Offline Catalogue Snapshots:** Weighted, cardinality-preserving redacted catalogue export/import for offline rule experimentation beyond exposition paste and Markdown summaries.
6. **Per-Metric Stratified Overflow Sampling:** Add bounded per-metric overflow HLL sketches or soft per-metric caps if operators encounter single-metric floods starving discovery of smaller metrics inside a session.
7. **Optional YAML Config File and OTLP/HTTP Self-Telemetry:** Add `-config` YAML loading or OTLP/HTTP metric push if operator feedback requests them beyond CLI flags, env vars, and `/metrics` scraping.
8. **Additional Emitters:** OpenTelemetry Collector `filter`/`transform` processor emitter and Terraform `grafana_adaptive_metrics_rule` HCL emitter.
9. **Kubernetes Deployment Manifests / Helm Chart (deferred per OQ2, `#22`) and Native TLS (`-tls-cert`, `-tls-key`):** Support direct TLS termination and cluster packaging once real container deployments identify concrete requirements.

---

## Detailed Implementation Plan

### Existing Repository Scaffold

The repository `main` branch contains a compiling Go 1.27.4 scaffold (zero external dependencies; gated by `just check` and GitHub Actions CI, baseline commit `31649b4`):

- `cmd/cardiscope/main.go` and `cmd/cardiscope/main_test.go`: `flag.FlagSet` parsing `-listen` (default `127.0.0.1:8080`) and `-version`, JSON `slog` logger, `http.Server` timeouts (`ReadHeaderTimeout: 10s`, `ReadTimeout: 30s`, `WriteTimeout: 30s`, `IdleTimeout: 60s`), and `SIGINT`/`SIGTERM` shutdown.
- `internal/version/version.go`: `Version`, `Commit`, `Date`, `String()`.
- `internal/web/web.go`, `internal/web/index.html.tmpl`, `internal/web/web_test.go`: `go:embed` placeholder page with m7kni design system v2 console-family `--t2o-*` tokens and dark-mode toggle, unexported `withSecurityHeaders`, `GET /healthz`, `GET /readyz`, and `GET /{$}`.
- Build and packaging configuration: `justfile` (core recipes `setup`, `fmt`, `fmt-check`, `lint`, `vet`, `test` with `CGO_ENABLED=1 -race`, `tidy-check`, `audit`, `build` with `CGO_ENABLED=0`, `check-fast`, `check`, plus helper recipes `tidy`, `run`, `image`, `clean`), `Dockerfile` (`CMD ["-listen", "0.0.0.0:8080"]`), `.gitignore` (allowlist `*` with explicit `!` paths; `tools/` and `test/` not yet in the allowlist), `.golangci.yml`, `.goreleaser.yaml` (building `linux/{amd64,arm64}`, `darwin/{amd64,arm64}`, `windows/amd64`), and `LOOP.md` (repository autonomous-loop policy declaring `guarded-paths` requiring human review).
- GitHub Actions workflows: SHA-pinned `.github/workflows/ci.yml` (`changes`, `check`, `docker-build`, `zizmor`, aggregated by `ci-success`), `actionlint.yml`, `privacy-sweep.yml`, `pr-metadata.yml`, and workflows gated on `github.event.repository.private == false` (`codeql.yml`, `dependency-review.yml`, `scorecard.yml`, `publish.yml`, `release-please.yml`).

### Milestone Sequence and Thinnest Vertical Slice

Implementation is divided into **8 sequential one-PR milestones (M1-M8)**. Each milestone must compile, pass `just check`, and uphold fail-closed security invariants with no dependency on later milestones. **M1-M5** form the thinnest privacy-safe end-to-end vertical slice for local loopback preview (ingest -> bounded catalogue -> Rule IR and Alloy emitter -> default-on PII redaction -> API and embedded UI).

| Milestone | Scope | Exit Gate & Required Checks |
| :--- | :--- | :--- |
| **M1** | Config (`internal/config`), 5-stage pipeline interface (`internal/pipeline`), readiness gate and `Observer` hook (`internal/selfobs`), exported `web.SecurityHeaders` and probe extraction (`internal/web`), loopback `Host` guard (`internal/session/hostguard.go`), `LOOP.md` `guarded-paths` update, streaming `protowire` PRW 2.0 and 1.0 receiver (`internal/ingest`), fail-closed startup checks, and router/drain wiring (`cmd/cardiscope`) | `just check` (targeted packages: `CGO_ENABLED=1 go test -race ./internal/config ./internal/pipeline ./internal/selfobs ./internal/ingest ./internal/session ./internal/web ./cmd/cardiscope`) must verify PRW 2.0 and 1.0 negotiation, `415`, `Written` headers, two-pool byte semaphores, `protowire` allocation-bomb rejection, `503` draining, `403` `Host` guard, and non-loopback / premature admin-token refusal. |
| **M2** | Bounded sharded cardinality engine (`internal/catalogue`): `maphash` 16-shard index, `purgeMu` barrier, leaf-locked 16-shard ref-counted `valueTable` with read-first fast path, monotonic never-reused `uint32` `metric_id`/`label_id`, dynamic floors and unified string/label-pair/label-name/metric/family-metadata caps, four-bucket decaying HLL overflow ring, lazy per-label stats and memoised `LabelList`, PRW 1.0 `familyMetadata` backfill, `ReceivedAt` eviction, `lastSampleTimestampMs` anomalies, synchronous `StaleNaN`, clamped DPM ring | `just check` (targeted: `CGO_ENABLED=1 go test -race ./internal/catalogue`) must verify cap enforcement, cross-session floor fairness, immediate zero-refcount reclamation, `purgeMu` concurrency safety, HLL decay, lazy exact top-K, `LabelList` caching, and PRW 1.0 suffix metadata backfill. |
| **M3** | Rule IR, validator, pure-Go 5-action `^(?s:...)` relabel engine, single-pass predictor and cache (`internal/rules`), Alloy `prometheus.relabel` emitter (`internal/emit/alloy.go`), differential module (`tools/relabeldiff`), `just tools-check`, `LOOP.md` fmt fix, and pinned Alloy `v1.22.0` in CI | `just check` (targeted: `CGO_ENABLED=1 go test -race ./internal/rules`) must verify validation, merged `keep_metrics`, `*string` replacement/separator, `$` escaping, and Alloy cost-shape calculations; `just tools-check` must verify 10,000+ differential `model/relabel` cases and PRW 2.0 and 1.0 decode parity; `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -race ./internal/emit/...` must verify `alloy fmt`, `alloy validate`, and `ForwardTo` injection rejection. |
| **M4** | Runtime PII redaction layer (`internal/redact`): embedded `identifier-patterns.txt` copied from `rknightion/.github` `v1.42.2`, Phase A intern-time built-in secret scrub (RFC 3986-safe HMAC URL userinfo, `scrubbed` bit), Phase B egress detectors (URL, email, whole and substring IP, curated host TLD/internal suffixes and `identifier-patterns.txt`, sensitive label keys), 12-character hex HMAC pseudonyms, `help` redaction, `ScanRuleLiterals` | `just check` (targeted: `CGO_ENABLED=1 go test -race ./internal/redact`) must verify all six detector classes (Phase A secret plus Phase B URL, email, IP, host, and sensitive key), RFC 5737/loopback exemptions, Phase A -> Phase B URL round-trip parsing, `ScanRuleLiterals`, and `TestIdentifierPatternsInSync`. |
| **M5** | Default-session store with 30-second catalogue sweep and CSRF middleware (`internal/session`), core JSON API v1 (`internal/api`: read, rules, preview, Alloy emit, purge, `GET /api/v1/auth/me`, `ScanRuleLiterals`, `-lock-redaction` `403`, `?download=true`), embedded Web UI (`internal/web`: static `/assets/app.css` and `/assets/app.js` with content-hash `?v=`, CSP without `'unsafe-inline'`, 5 workbench views, 5s polling, disabled value-drop on redacted rows), and M5 `SessionResolver`/`SecretScrubber` wiring (**Thinnest vertical slice complete**) | `just check` (targeted: `CGO_ENABLED=1 go test -race ./internal/session ./internal/api ./internal/web ./cmd/cardiscope`) must verify full local PRW -> catalogue -> rules -> Alloy flow, opaque `metric_id`/`label_id` UTF-8 `/` routing, CSRF enforcement, `-lock-redaction` `403`, exact strict CSP header, and default-on PII redaction on API responses. |
| **M6** | Adaptive Metrics (AM) emitter and AM cost-shape projection (`internal/emit/adaptive.go`), Markdown summary emitter (`internal/emit/summary.go` with decoupled `SummaryInput`), exposition text parser (`internal/ingest/exposition.go` and `expfmt` parity in `tools/relabeldiff`), and API/UI wiring for `/ingest/exposition`, `/emit/adaptive-metrics`, `/emit/summary`, and AM fields in `SummaryResponse` | `just check` (targeted: `CGO_ENABLED=1 go test -race ./internal/emit ./internal/ingest ./internal/api ./internal/web ./cmd/cardiscope`) must verify AM rule merging, order-dependent and specificity-overlap warnings, `SUMMARY` `sum:counter`, histogram `le` warnings, exposition parsing and CSRF checks, `null` DPM on one-shot pastes, and AM projections; `just tools-check` must verify `expfmt` differential parity. |
| **M7** | Multi-session CRUD and TTL expiry, three-scope stateless capability auth, `sessionUID`-bound cookie login/logout with reserved Admin quota, decoupled global login/write-fail rate limiters and per-session rate limiters (`internal/session`), standard-library `/metrics` exposition (`internal/selfobs/metrics.go`), `-admin-token-file` and `CARDISCOPE_ADMIN_TOKEN` enforcement (`internal/config`, `cmd/cardiscope`, `Dockerfile` comments), and UI Login and Sessions views | `just check` (targeted: `CGO_ENABLED=1 go test -race ./internal/config ./internal/session ./internal/selfobs ./internal/api ./internal/web ./cmd/cardiscope`) must verify cross-session isolation, ingest-token privilege boundaries, Basic Auth rejection on management routes, CSRF enforcement, cookie revocation, `-admin-token-file` fail-closed startup, and `/metrics` Bearer auth. |
| **M8** | Live Alloy E2E suite (`test/e2e/alloy_e2e_test.go`, `//go:build e2e`), Go fuzz targets and seed corpora (`internal/ingest/fuzz_test.go`, `internal/redact/fuzz_test.go`), `//go:build loadbudget` memory/latency/throughput suite (`internal/rules/budget_test.go`, `internal/ingest/bench_test.go`), `just fuzz` and `just bench-load`, and public-safe Alloy examples (`examples/alloy-remote-write-v2.alloy`, `examples/alloy-remote-write-v1.alloy`, `examples/fleet-management-pipeline.alloy`) | `just check` (runs checked-in fuzz seed corpora); `just tools-check`; `just fuzz` (local pre-merge check); `just bench-load` (must pass `TestBudget100k` `< 100 MiB` heap and `< 250 ms` p95 prediction without `-race`, and report `BenchmarkIngestPRW2`); `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -tags=e2e -race ./test/e2e/...` (must verify emitted `prometheus.relabel` blocks match `internal/rules` keep/drop predictions under live Alloy PRW 2.0 and 1.0). |

### Target Files to Create / Modify

Every repository-relative file path (and generated fuzz corpus directory) is listed with its action (`Create` or `Modify`) and milestone tags.

#### 1. Root Build, Dependency, Ignore, Documentation, and CI Files
- `go.mod` (`Modify` - M1): add `google.golang.org/protobuf v1.36.12` and `github.com/klauspost/compress v1.20.5` only.
- `go.sum` (`Create` - M1): generated checksums for the two approved modules.
- `.gitignore` (`Modify` - M1, M3, M8): remove unused `!proto/`, `!proto/**`, and `!config.example.yaml` in M1; add `!tools/`, `!tools/**` in M3; add `!test/`, `!test/**` in M8.
- `Dockerfile` (`Modify` - M1, M7): retain `CMD ["-listen", "0.0.0.0:8080"]` (which fails closed unless `-allow-unauthenticated` or an admin token is configured); document `GOMEMLIMIT=400MiB` and `-allow-unauthenticated` in comments in M1 and add `CARDISCOPE_ADMIN_TOKEN` container usage in M7.
- `LOOP.md` (`Modify` - M1, M3): update `guarded-paths` from `internal/auth/` to `internal/session/` in M1; replace `alloy fmt -t` with `alloy fmt` diff check in M3.
- `justfile` (`Modify` - M3, M8):
  - M3: add `tools-check` (`cd tools/relabeldiff && CGO_ENABLED=1 go test -race ./...`).
  - M8: add `bench-load` (`go test -tags=loadbudget -v -run TestBudget100k -bench 'BenchmarkPredict100k|BenchmarkIngestPRW2' -benchmem ./internal/rules ./internal/ingest`) and `fuzz` running the four single-target commands sequentially:
    `go test -run=^$ -fuzz=^FuzzDecodePRW2$ -fuzztime=15s ./internal/ingest`,
    `go test -run=^$ -fuzz=^FuzzDecodePRW1$ -fuzztime=15s ./internal/ingest`,
    `go test -run=^$ -fuzz=^FuzzParseExposition$ -fuzztime=15s ./internal/ingest`, and
    `go test -run=^$ -fuzz=^FuzzRedactValue$ -fuzztime=15s ./internal/redact`.
- `.github/workflows/ci.yml` (`Modify` - M3, M8):
  - M3: inside the existing `check` job, **before** `just check </dev/null`, install pinned Grafana Alloy `v1.22.0` from `https://github.com/grafana/alloy/releases/download/v1.22.0/alloy-linux-amd64.zip` verified against SHA-256 `62d177feb18c9b6ffd636c8273aa82a6afc75a507d096ff951749df23c3176f9`, place `alloy` on `PATH`, export `CARDISCOPE_REQUIRE_ALLOY=1`, and add a `just tools-check </dev/null` step.
  - M8: inside the existing `check` job (already aggregated by `ci-success`), add `just bench-load </dev/null` and `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -tags=e2e -race ./test/e2e/...` steps.

#### 2. Configuration (`internal/config` - M1, M7)
- `internal/config/config.go` (`Create` - M1, `Modify` - M7): `Config` struct with all 14 CLI flags, flat `CARDISCOPE_*` env bindings (including env-only `CARDISCOPE_ADMIN_TOKEN`), and fixed internal safety constants, `Parse(args, getenv)`, `IsLoopbackHost`, and startup validation (M1 rejects non-loopback without `-allow-unauthenticated` and fails closed if `-admin-token-file` or `CARDISCOPE_ADMIN_TOKEN` is non-empty; M7 enables `>= 32`-byte trimmed token loading and mutual-exclusion conflict errors).
- `internal/config/config_test.go` (`Create` - M1, `Modify` - M7): test flag > env > default precedence, invalid ranges/durations, loopback detection (accepts `127.0.0.1`, `::1`, `localhost`; rejects empty host and non-loopback hosts), fail-closed non-loopback and premature admin-token rejection (M1), and M7 token file trimming/length/conflict errors.

#### 3. Pipeline Seam (`internal/pipeline` - M1)
- `internal/pipeline/pipeline.go` (`Create` - M1): all Go structs, canonical `MetricType.String()` values, and interfaces from [Section 1](#1-system-overview-and-pipeline-seam), `NopEvaluator`, `NopForwarder`, `NopRecorder` (returning decoded counts in `RecordResult`), and `Pipeline.Process(ctx, batch)` invoking `Evaluator -> Forwarder -> Recorder(ctx, eval, fwd)`.
- `internal/pipeline/pipeline_test.go` (`Create` - M1): test stage ordering, `ForwardResult` propagation on accepted/retryable/non-retryable outcomes, `NopRecorder` counts, and verdict pass-through.

#### 4. Ingest and Wire Decoders (`internal/ingest` - M1, M6, M7, M8)
- `internal/ingest/prw2.go` (`Create` - M1): two-pass in-memory `protowire` decoder for `io.prometheus.write.v2.Request` (`4=symbols`, `5=timeseries`; `TimeSeries`: `1=labels_refs`, `2=samples`, `3=histograms`, `4=exemplars`, `5=metadata`; `Sample.start_timestamp=3`; `Histogram.start_timestamp=17`), enforcing all structural and `max_label_pairs_per_request` caps before allocation, `symbols[0] == ""`, sorted UTF-8 labels, `samples`/`histograms` mutual exclusion, `stateless`/`stateless-st` checks (including native-histogram mandate), and `StaleNaN`.
- `internal/ingest/prw1.go` (`Create` - M1): incremental `protowire` decoder for `prometheus.WriteRequest` (`1=timeseries`, `3=metadata`) enforcing structural and `metric_family_name` caps and passing batch `Metadata` into `pipeline.Batch`.
- `internal/ingest/semaphore.go` (`Create` - M1): global count (`64`) plus disjoint Pool A compressed-body (`16 MiB` global / `8 MiB` per session) and Pool B decompressed (`48 MiB` global / `32 MiB` per session) byte-weighted semaphores with `100ms` wait timeout.
- `internal/ingest/handler.go` (`Create` - M1, `Modify` - M7): HTTP handler for `POST /api/v1/write` implementing [Section 2](#2-ingest-and-protocol-negotiation-internalingest) Steps 1-10, `SessionResolver` interface (wired to loopback stub in M1, `internal/session.Store` in M5, multi-session Basic Auth and decoupled write-auth-failure + per-session rate limiters in M7), `selfobs.Observer` hook, PRW 2.0 `Written` headers on post-Step-5 `2xx`/`4xx`, `text/plain` errors, and `503` on drain.
- `internal/ingest/ingest_test.go` (`Create` - M1, `Modify` - M7): test PRW 2.0 and 1.0 negotiation, `mode=none`/`stateless`/`stateless-st`/`415`, Snappy and `protowire` repeated-field allocation-bomb rejection, two-pool byte semaphores (including valid `32 MiB` decoded payloads without self-deadlock), partial-write `400` and exact `Written` headers, metadata-only PRW 1.0 `204`, `503` drain, and M7 Basic Auth and rate limiting.
- `internal/ingest/exposition.go` (`Create` - M6): pure-Go Prometheus 0.0.4 and OpenMetrics 1.0.0 parser with UTF-8 quoting, `# TYPE`/`# HELP`/`# UNIT`/`# EOF` into `Batch.Metadata`, exemplar skipping, and `int64(math.Round(ts * 1000))` float-second handling.
- `internal/ingest/exposition_test.go` (`Create` - M6): valid/invalid exposition fixtures, UTF-8 names, OpenMetrics float seconds, `NaN`/`+Inf`/`-Inf`, and `413` limit.
- `internal/ingest/fuzz_test.go` (`Create` - M8): `FuzzDecodePRW2`, `FuzzDecodePRW1`, `FuzzParseExposition`.
- `internal/ingest/testdata/fuzz/**` (`Create` - M8, generated corpus directory): initial seed corpora for the three ingest fuzz targets.
- `internal/ingest/bench_test.go` (`Create` - M8, `//go:build loadbudget`): `BenchmarkIngestPRW2` reporting PRW 2.0 decode and ingest throughput (`samples/s`) against the `>= 50,000 samples/sec` NFR target.

#### 5. Cardinality Engine (`internal/catalogue` - M2)
- `internal/catalogue/valuetable.go` (`Create` - M2): leaf-locked 16-shard reference-counted label-value interner with `scrubbed` flag, dynamic per-session string-byte floor and `96 MiB` global cap (shared with structural names and `familyMetadata`), O(1) zero-refcount deletion, and optional `SecretScrubber` hook (wired in M5).
- `internal/catalogue/hll.go` (`Create` - M2): pure-Go dense 12-bit HLL (`4,096` registers) and four-bucket decaying overflow ring (`activeWindow / 4` per bucket, `16 KiB` per session).
- `internal/catalogue/catalogue.go` (`Create` - M2): `purgeMu` lifecycle barrier, read-first fast path on `Record`, 16-shard `maphash` series index, monotonic never-reused `uint32` `metric_id`/`label_id` maps with eviction and caps (`max_metrics_global = 25,000`, `max_label_names_global = 25,000`), two-tier atomic global series budget with dynamic floor, `max_label_pairs_global = 4,000,000`, bounded PRW 1.0 `familyMetadata` backfill (`max_family_metadata_global = 25,000`), `Record(ctx, eval, fwd)`, synchronous `StaleNaN` deletion, `Sweep(now)`, `Purge()`, `Close()`, lazy `MetricDetail` / `LabelDetail`, and generation-memoised `LabelList`.
- `internal/catalogue/catalogue_test.go` (`Create` - M2): test sharded `-race` writes/reads, `purgeMu` safety under concurrent `Purge()`/`Close()`, dynamic series/string/metric/label-name floor fairness, `max_label_pairs_global`, immediate zero-refcount reclamation, HLL decay across custom `-active-window`, lazy exact counts after eviction, `StaleNaN` delete and reinsert (plus stale-only unseen series no-op), intra-batch and cross-batch out-of-order and duplicate millisecond timestamps, PRW 1.0 metadata-only backfill, and clamped DPM warm-up.

#### 6. Rule IR, Relabel Engine, and Predictor (`internal/rules` - M3, M8)
- `internal/rules/ir.go` (`Create` - M3): `RuleSet`, `Rule` (`*string` `Separator` and `Replacement`), `Validate` (rejecting `__name__` drops, non-`__name__` `keep_labels`, empty-replacement `__name__` `replace`, duplicate IDs, `> 1` enabled `keep_metrics`, invalid/conflicting `Aggregations`, and oversized string/regex fields; enforcing `500`-metric `keep_metrics` cap), pure `Compile` with `$` -> `$$` escaping strictly on `drop_metric_label.label`.
- `internal/rules/relabel.go` (`Create` - M3): pure-Go 5-action Prometheus relabel evaluator (`drop`, `keep`, `replace`, `labeldrop`, `labelkeep`) compiling regexes with `^(?s:<regex>)$`.
- `internal/rules/predict.go` (`Create` - M3): single-pass `Predict` with per-pass interned-ID predicate memoisation, metric-proportional Alloy DPM projection, collision attribution (with fallback to existing entry's `lastMutatingRuleID`), `selfobs.Observer` duration hook, and `(rulesRevision, seriesSetGeneration)` single-flight cache.
- `internal/rules/rules_test.go` (`Create` - M3): test validation errors, `*string` empty replacement round-trip, merged `keep_metrics` OR semantics, `(?s:...)` multiline matching, `$` escaping, collision attribution, Alloy cost-shape calculations, and immediate cache refresh on rule edits.
- `internal/rules/budget_test.go` (`Create` - M8, `//go:build loadbudget`): `TestBudget100k` (asserts post-GC `HeapInuse < 100 MiB` and p95 prediction `< 250 ms` on 100k standard series, plus adversarial 128-label, 10k-metric, and `catalogue.LabelList` polling heap checks) and `BenchmarkPredict100k`.

#### 7. Differential Verification Module (`tools/relabeldiff` - M3, M6)
- `tools/relabeldiff/go.mod` (`Create` - M3): separate module requiring `github.com/prometheus/prometheus v0.316.0` (matches release `v3.16.0` without `/v3` path suffix) and `github.com/prometheus/common v0.74.0`, with `replace github.com/rknightion/cardiscope => ../..`.
- `tools/relabeldiff/go.sum` (`Create` - M3): generated module checksums.
- `tools/relabeldiff/relabel_diff_test.go` (`Create` - M3): 10,000+ differential cases comparing `internal/rules` against upstream `model/relabel`, plus PRW 2.0 and PRW 1.0 decode parity against upstream `prompb` protobuf types.
- `tools/relabeldiff/exposition_diff_test.go` (`Create` - M6): differential parity between `internal/ingest/exposition.go` and `prometheus/common/expfmt`.

#### 8. Emitters (`internal/emit` - M3, M6)
- `internal/emit/alloy.go` (`Create` - M3): `AlloyOptions`, strict `ComponentLabel` and `ForwardTo` validation, deterministic control-character rejection (`PipelineName`, `Matchers`) and stripping (`Rule.Comment`), tab-formatted Alloy syntax output, empty-ruleset handling, and Fleet Management wrapper comments.
- `internal/emit/alloy_test.go` (`Create` - M3): golden tests plus `alloy fmt` and `alloy validate` execution (hard fail if `alloy` absent under `CI=true` or `CARDISCOPE_REQUIRE_ALLOY=1`) and injection-rejection tests.
- `internal/emit/testdata/alloy_basic.golden`, `internal/emit/testdata/alloy_fleet.golden`, `internal/emit/testdata/alloy_utf8.golden` (`Create` - M3): golden Alloy outputs.
- `internal/emit/adaptive.go` (`Create` - M6): owns `AggregationRule`, `RuleExpressibility`, `ExpressibilityReport`, `AMProjection`, and `EmitAdaptiveMetrics(rs, cat, includedDPM)` with rule merging, shadowing, order-dependent and specificity-overlap warnings, `SUMMARY` `sum:counter` / `needs_aggregation_choice` quantiles, histogram `le` warning, and `1.0`-DPM AM cost-shape calculations.
- `internal/emit/adaptive_test.go` (`Create` - M6) and `internal/emit/testdata/adaptive_basic.golden` (`Create` - M6): test merging, shadowing, order-dependent and overlap warnings, all metric types, and AM cost-shape calculations.
- `internal/emit/summary.go` (`Create` - M6): owns `SummaryInput` and `SummaryMetricRow` (zero dependency on `internal/api`) and exposes `EmitSummary(in SummaryInput, rs rules.RuleSet, alloy string, am []AggregationRule) string`.
- `internal/emit/summary_test.go` (`Create` - M6) and `internal/emit/testdata/summary_basic.golden` (`Create` - M6): verify Markdown sections, redaction-mode warning banner, and redacted output.

#### 9. Runtime PII Redaction (`internal/redact` - M4, M8)
- `internal/redact/identifier-patterns.txt` (`Create` - M4): copied verbatim from `rknightion/.github` `v1.42.2` (`47daba3c58a92980a69a843ce966a3d3e6192ab5`) `vended/privacy/identifier-patterns.txt`.
- `internal/redact/redact.go` (`Create` - M4): owns `RulePrivacyWarning`, Phase A built-in `ScrubSecrets` (JWT, AWS, GitHub, Grafana, GCP, PEM, RFC 3986-safe `redacted-secret-<12-hex>@` URL userinfo before truncation), Phase B egress classifiers (URL with `net/url.Parse`, email, whole and substring IP, curated host TLD/internal suffixes and embedded `identifier-patterns.txt`, sensitive label keys skipping only wholly redacted tokens), 12-character hex HMAC pseudonymiser with `canonicalRawValue`, `RedactHelp`, and `ScanRuleLiterals`.
- `internal/redact/redact_test.go` (`Create` - M4): test all six detector classes, exemptions, `ip:port`, Phase A URL userinfo round-tripping through Phase B `net/url.Parse`, `ScanRuleLiterals`, and `TestIdentifierPatternsInSync`.
- `internal/redact/fuzz_test.go` (`Create` - M8): `FuzzRedactValue`.
- `internal/redact/testdata/fuzz/**` (`Create` - M8, generated corpus directory): seed corpus for redaction fuzzer.

#### 10. Sessions, Scoped Auth, CSRF, Host Guard, and Rate Limiting (`internal/session` - M1, M5, M7)
- `internal/session/hostguard.go` (`Create` - M1): loopback DNS-rebinding `Host` header validation middleware (enforced whenever auth is disabled, exempting only `GET /healthz` and `GET /readyz`, returning `403 Forbidden`).
- `internal/session/store.go` (`Create` - M5, `Modify` - M7): ephemeral session store (`default` session wired with M4 `ScrubSecrets` and 30-second catalogue sweep goroutine `Start(ctx)`/`Close()` in M5; multi-session CRUD with `sessionUID`, fixed `ExpiresAt` TTL expiry, atomic dynamic floors, and per-session token-bucket rate limiter in M7).
- `internal/session/csrf.go` (`Create` - M5): CSRF middleware (`Authorization: Bearer` or `X-Cardiscope-CSRF: 1` on all mutating `/api/v1/` routes except `/api/v1/write`).
- `internal/session/auth.go` (`Create` - M7): three-scope constant-time SHA-256 token verification, `sessionUID`-bound `HttpOnly; SameSite=Strict` cookie state (`max_auth_cookies = 1,024` with `64` reserved Admin slots and oldest-Session-Access eviction, `8h` Admin TTL, `-cookie-secure`, immediate session-delete revocation), decoupled global login (`20 req/s`) and write-auth-fail (`20 req/s`) rate limiters, and Admin Bearer-only guard for `/metrics`.
- `internal/session/session_test.go` (`Create` - M1, `Modify` - M5, M7): test `Host` guard and `/healthz`/`/readyz` exemption (M1); `default` session, 30-second sweep, and CSRF middleware across `POST`/`PUT`/`PATCH`/`DELETE` including a synthetic `text/plain` route (M5); and cross-session isolation, ingest-token privilege boundary, Basic Auth rejection on management routes, cookie revocation and Admin slot reservation, and decoupled `429` rate limiters (M7).

#### 11. Versioned JSON API (`internal/api` - M5, M6, M7)
- `internal/api/api.go` (`Create` - M5, `Modify` - M6, M7): `/api/v1/` HTTP handlers implementing all endpoints, Go/JSON schemas, `http.MaxBytesReader` caps, and `?download=true` + `X-Cardiscope-Privacy-Warnings` contracts in [Section 7](#7-versioned-json-api-apiv1-internalapi), invoking `internal/redact` (label values, help text, `ScanRuleLiterals`), sharing `ingest` Pool A semaphore and pipeline for `/ingest/exposition` (M6), wiring `internal/emit/adaptive.go` and `summary.go` via `emit.SummaryInput` (M6), and owning `/api/v1/auth/*` and `/api/v1/sessions` handlers backed by `internal/session` (M7).
- `internal/api/api_test.go` (`Create` - M5, `Modify` - M6, M7): test every endpoint schema, `ErrorResponse` and `ValidationErrorResponse` taxonomy, `413` body limits, opaque `metric_id`/`label_id` with UTF-8 `/` names, pagination/sorting, `-lock-redaction` `403`, `?download=true` unwrapped envelopes and filenames, default-on PII redaction, M6 exposition upload CSRF and parsing, and M7 auth endpoints.

#### 12. Embedded Web UI (`internal/web` - M1, M5, M6, M7)
- `internal/web/web.go` (`Modify` - M1, M5, M7): M1 extracts `/healthz` and `/readyz` registration to `internal/selfobs` and exports `SecurityHeaders` (preserving scaffold CSP until M5); M5 updates `SecurityHeaders` to the strict CSP without `'unsafe-inline'`, embeds `assets/app.css` and `assets/app.js` with internally computed startup SHA-256 asset hash, and introduces `NewHandler(opts Options)`; M7 embeds `login.html.tmpl` and gates `GET /` on `AuthChecker`.
- `internal/web/index.html.tmpl` (`Modify` - M5, M6, M7): replace inline `<style>`/`<script>` with `/assets/app.css?v=...` and `/assets/app.js?v=...` references and implement the 5-tab workbench shell.
- `internal/web/login.html.tmpl` (`Create` - M7): static token login view (zero session data).
- `internal/web/assets/app.css` (`Create` - M5, `Modify` - M6, M7): extracted `--t2o-*` design tokens and workbench styles (extended for M6 exposition modal/AM table and M7 login/sessions views).
- `internal/web/assets/app.js` (`Create` - M5, `Modify` - M6, M7): plain JavaScript for `GET /api/v1/auth/me` bootstrap, tab navigation, 5s visibility-aware polling, rule workbench, disabled value-drop on redacted rows, copy/download, Paste Exposition and AM/Summary tabs (M6), and login/logout and Sessions view (M7).
- `internal/web/web_test.go` (`Modify` - M1, M5, M7): M1 removes moved `/healthz`/`/readyz` assertions (tested in `selfobs_test.go`) and tests `SecurityHeaders`; M5 asserts exact strict CSP header (including `img-src 'self' data:` and `connect-src 'self'`, without `'unsafe-inline'`), static assets, and content-hash query; M7 tests unauthenticated login view versus authenticated workbench view.

#### 13. Self-Observability and Entrypoint (`internal/selfobs`, `cmd/cardiscope` - M1, M5, M6, M7)
- `internal/selfobs/probes.go` (`Create` - M1): `Readiness` (`atomic.Bool`), `Observer` interface (`NopObserver`), `HandleHealthz`, `HandleReadyz`.
- `internal/selfobs/metrics.go` (`Create` - M7): standard-library Prometheus text formatter implementing `Observer` and `HandleMetrics` for the 7 `cardiscope_*` metrics plus `go_memstats_heap_inuse_bytes`, `go_memstats_alloc_bytes`, and `go_goroutines`.
- `internal/selfobs/selfobs_test.go` (`Create` - M1, `Modify` - M7): test `200 -> 503` readiness transition and valid Prometheus text exposition on `/metrics`.
- `cmd/cardiscope/main.go` (`Modify` - M1, M5, M6, M7): own top-level `http.ServeMux` wrapped outermost with `web.SecurityHeaders`, then `session.HostGuard` (when auth is disabled); mount `/healthz`, `/readyz`, `/api/v1/write`, and `/` in M1; wire `internal/session.Store` (starting 30s sweep and `ScrubSecrets`), CSRF middleware, `internal/api`, and `/assets/*` in M5; wire exposition Pool A semaphore and pipeline in M6; wire `internal/session` auth, `/metrics`, and `selfobs.Metrics` observer in M7; preserve `-version`, print local URL and Alloy snippet to `stdout` on loopback startup, and implement `-shutdown-drain-delay` before `srv.Shutdown`.
- `cmd/cardiscope/main_test.go` (`Modify` - M1, M5, M6, M7): test `-version`, loopback startup banner, fail-closed non-loopback and premature admin-token exit, `Host` guard `403` with security headers, `503` drain transition, and end-to-end HTTP wiring.

#### 14. End-to-End Tests and Public-Safe Examples (`test/e2e`, `examples` - M8)
- `test/e2e/alloy_e2e_test.go` (`Create` - M8, `//go:build e2e`): builds `./cmd/cardiscope` into `t.TempDir()` and runs live Grafana Alloy `v1.22.0` -> `cardiscope` PRW 2.0 and 1.0 E2E tests verifying that emitted `prometheus.relabel` blocks match `internal/rules` keep/drop predictions under live Alloy.
- `examples/alloy-remote-write-v2.alloy` (`Create` - M8): RFC 5737 / `example.com` Alloy PRW 2.0 sender config.
- `examples/alloy-remote-write-v1.alloy` (`Create` - M8): RFC 5737 / `example.com` Alloy PRW 1.0 sender config.
- `examples/fleet-management-pipeline.alloy` (`Create` - M8): RFC 5737 / `example.com` Fleet Management pipeline example.

### Verification Plan

Run these checks before merging each applicable milestone PR (stdin from `/dev/null` for `just`):

1. **Full repository gate (every PR):** `just check </dev/null` (runs `just` recipes `fmt-check`, `lint`, `vet`, `test` [`CGO_ENABLED=1 go test -race ./...`], `tidy-check`, `audit` [`govulncheck ./...`], and `build` [`CGO_ENABLED=0` static binary and `go build ./...`]).
2. **Workflow lint (whenever `.github/workflows/*.yml` changes):** `.github/workflows/actionlint.yml` runs `actionlint` in CI; run `actionlint` locally before pushing workflow edits.
3. **Differential verification gate (M3+):** `just tools-check </dev/null` (runs `CGO_ENABLED=1 go test -race ./...` inside `tools/relabeldiff`, verifying `model/relabel`, PRW 2.0 and PRW 1.0 decode parity against upstream `prompb` protobuf types, and M6 `expfmt` parity).
4. **Alloy emitter and live E2E gates (M3+, M8):** `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -race ./internal/emit/...` (M3+; requires `alloy` `v1.22.0` on `PATH` locally; CI installs it from a SHA-256-verified archive) and `CARDISCOPE_REQUIRE_ALLOY=1 CGO_ENABLED=1 go test -tags=e2e -race ./test/e2e/...` (M8).
5. **Memory and prediction latency gate plus reported throughput benchmark (M8):** `just bench-load </dev/null` (runs `//go:build loadbudget` without `-race`: `TestBudget100k` fails if `HeapInuse >= 100 MiB` or p95 prediction `>= 250 ms`; `BenchmarkPredict100k` and `BenchmarkIngestPRW2` report allocation and throughput metrics for manual verification against the `>= 50,000 samples/sec` NFR target).
6. **Fuzzing check (M8):** `just fuzz </dev/null` (local pre-merge check running the four bounded 15s single-target fuzz invocations; CI runs the checked-in regression seed corpora on every `just check`).
7. **Privacy and secret hygiene (every PR):** `.github/workflows/privacy-sweep.yml` runs on every pull request in CI. Before pushing, run `python3 .github/privacy/sweep --staged` when `.github/privacy/sweep` is present in the checkout (after `vend-sync` enrolment), and run `gitleaks git` locally (requires `gitleaks` on `PATH`).
