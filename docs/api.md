---
title: HTTP API
description: The routes of the cardiscope HTTP API, with their methods and what each one does.
kind: reference
reader: integrator
---

# HTTP API

The API is served under `/api/v1/`. This page lists the routes. Request and response fields are
recorded in [Section 7 of the design](design.md#7-versioned-json-api-apiv1-internalapi), which is a
design record, so trust the build you run if the two differ.

Which credential each caller sends is on
[Who sends which credential where](deployment.md#who-sends-which-credential-where). A `POST`,
`PUT`, `PATCH` or `DELETE` without a Bearer token needs the `X-Cardiscope-CSRF: 1` header.
`POST /api/v1/write` does not. The Prometheus routes under `/api/v1/prom/` need it only when
authentication is on or a login cookie is sent.

## Sending data

| Method and path | Does |
| --- | --- |
| `POST /api/v1/write` | Receives Remote-Write 2.0 or 1.0 |
| `POST /api/v1/ingest/exposition` | Receives exposition text |
| `POST /api/v1/scrape` | Scrapes a URL once (needs `-scrape-enabled`) |
| `GET /api/v1/scrape/targets`, `POST /api/v1/scrape/targets` | Lists or adds interval scrape targets |
| `DELETE /api/v1/scrape/targets/{target_id}` | Removes a target |

## Reading the catalogue

| Method and path | Does |
| --- | --- |
| `GET /api/v1/summary` | Totals and the effect of the current rules |
| `GET /api/v1/metrics` | Lists metrics |
| `GET /api/v1/metrics/{metric_id}` | One metric |
| `GET /api/v1/labels` | Lists label names |
| `GET /api/v1/labels/{label_id}` | One label name |
| `POST /api/v1/labels/values` | Searches captured label values within selected metrics |

Metric detail, label value searches, rule validation, and draft previews and exports share two
concurrent workspace slots. Further requests wait for a slot. A metric detail request returns
`503 unavailable` if its context ends while waiting or before the detail can be returned.

Send `{"metrics":["traffic_total","errors_total"],"label":"interface","search":"uplink"}` to
search values. Metric names are exact; `search` is an optional case-sensitive substring. Results
are ordered by value and support `page` and `limit`. Each entry counts the captured series across
the selected metrics, not samples. The `""` entry counts both missing and explicitly empty labels.
Search can find values outside the top-value lists, also on an imported snapshot. Check
`coverage.truncated`: other values can exist outside a capped capture. Pages on a live capture can
shift as its series change. If the capture changes during a search or an import is in progress,
the request returns `409 conflict`; retry the search.

Select 1 to 500 metric names and a label other than `__name__`. Names must be non-empty UTF-8
without ASCII control characters and at most 4096 bytes each. Pages start at 1; the default page
size is 50 and the maximum is 200.

## Rules and exports

| Method and path | Does |
| --- | --- |
| `GET /api/v1/rules`, `PUT /api/v1/rules` | Reads or replaces the rules |
| `POST /api/v1/rules/validate` | Checks rules without saving them |
| `POST /api/v1/rules/trace` | Traces the saved rules on one captured series |
| `POST /api/v1/rules/scoped-values` | Builds an unsaved literal value filter for selected metrics |
| `POST /api/v1/rules/preview` | Previews an unsaved candidate against the capture |
| `POST /api/v1/rules/preview/emit/{target}` | Exports an unsaved candidate from its preview |
| `GET /api/v1/emit/alloy` | Grafana Alloy config |
| `GET /api/v1/emit/relabel-yaml` | Prometheus relabel YAML for saved rules |
| `GET /api/v1/emit/otel` | OpenTelemetry Collector config |
| `GET /api/v1/emit/adaptive-metrics` | Adaptive Metrics JSON |
| `GET /api/v1/emit/terraform` | Terraform HCL |
| `GET /api/v1/emit/summary` | Markdown change summary |

### Relabel traces

For the API, POST a JSON object containing the original `labels` from a Before row, including
`__name__`, for example `{"labels":{"__name__":"route_total","route":"blue"}}`. The result
names the saved `rules_revision`, lists each matching step with its `before` and `after` labels,
and includes any keep gate that rejected the series. The final `outcome` is `kept`, `mutated`, or
`dropped`, before considering collapse with other series. If the series is no longer active, the
trace returns `404 not_found`. Overlarge traces return `422 trace_limit_exceeded` rather than a
partial result.

The prediction's `mutated_by_rule` counts surviving input series whose labels changed at that
rule. A series can count for more than one rule. These counts are before collapse and do not
measure a reduction in series.

### Literal value filters

Send the same `metrics` and `label` used to search, with `mode` (`include` or `exclude`) and
`values`, an array of up to 500 literal strings. Send the returned JSON to a draft preview or
keep its rules together and in order when adding them to another ruleset. The filter drops whole
series, not labels. Regex punctuation in a value is literal. Within the selected metrics:

- `include` keeps only listed values and drops new, unlisted ones.
- `exclude` drops listed values and keeps new, unlisted ones.
- Missing and empty both match `""`. With an empty list, include keeps none and exclude keeps all.

Unselected metrics pass through unchanged, even when they carry the same label. A selection that
cannot fit in one relabel expression returns `422 validation_failed`; narrow it before retrying.
The filter uses a [joined-source `drop_series` rule](rules-and-exports.md#rules), except when an
empty exclude list returns no rules.

### Unsaved candidates

Send `{"ruleset":{"schema_version":1,"rules":[...]}}` as JSON to preview a draft. The result
contains a `preview_id`, coverage, summary counts, Adaptive Metrics expressibility, and a page of
per-metric counts, affecting rules and estimated data points per minute (DPM). A null DPM means
there was not enough information to estimate it. A collision reduces the distinct output identities
(`after_series`), not the count of surviving inputs (`surviving_pre_collapse`) crossing the wire.
The summary lists up to 20 metrics with collisions and says if that list was truncated.

Pages are ordered by metric name and use the same pagination as the catalogue search. Send the
same JSON and `preview_id` query parameter for later pages. Use the same body and ID for a POST export,
with `alloy`, `adaptive-metrics` or `terraform` as the target. Alloy and Terraform return `content`;
Adaptive Metrics returns structured `rules`. The render options are the same as the saved exports,
except that draft exports always return JSON. For Adaptive Metrics and Terraform, `partial` flags
capture limits or translation warnings, and `expressibility` explains the affected rules. An Alloy
export renders the whole rule chain; incomplete capture coverage is still shown separately.

A frozen imported capture works without sample history. The server does not store drafts, and
previewing or exporting does not change the workspace. A changed capture, candidate or server
returns `409 stale_preview`; start again at page 1. Invalid rules return `422 validation_failed`.

To [preview both rollout stages](rules-and-exports.md#previewing-a-two-stage-rollout), add an
`aggregation_ruleset` in the same rule format. `ruleset` then feeds Alloy only and
`aggregation_ruleset` feeds Adaptive Metrics and Terraform only. The `pipeline` object returns
`observed`, `sent` and `post_aggregation` totals, plus the `filters` and the translated
`aggregation_rules`. If the combined projection is not safe to report, `post_aggregation` is null
and `withheld_reasons` says why. Submit both rulesets when getting a later page or export.

## Workspace and sign-in

| Method and path | Does |
| --- | --- |
| `PATCH /api/v1/workspace` | Sets included DPM or forwarding enforcement |
| `POST /api/v1/workspace/reset` | Clears captured data |
| `GET /api/v1/workspace/snapshot` | Downloads a [snapshot](snapshots.md) |
| `POST /api/v1/workspace/import` | Loads a snapshot |
| `GET /api/v1/auth/me` | Reports whether sign-in is needed and scraping is on |
| `POST /api/v1/auth/login` | Signs in |
| `POST /api/v1/auth/logout` | Signs out |

## History and PromQL

| Method and path | Does |
| --- | --- |
| `POST /api/v1/history/series` | Series with their latest values and rule outcome |
| `GET /api/v1/prom/api/v1/query`, `POST /api/v1/prom/api/v1/query` | Instant query |
| `GET /api/v1/prom/api/v1/query_range`, `POST /api/v1/prom/api/v1/query_range` | Range query |
| `GET /api/v1/prom/api/v1/series`, `POST /api/v1/prom/api/v1/series` | Matching series |
| `GET /api/v1/prom/api/v1/labels`, `POST /api/v1/prom/api/v1/labels` | Label names |
| `GET /api/v1/prom/api/v1/label/{name}/values` | Label values |
| `GET /api/v1/prom/api/v1/query_exemplars`, `POST /api/v1/prom/api/v1/query_exemplars` | Exemplars |
| `GET /api/v1/prom/api/v1/metadata` | Metric metadata |

How to use the query routes is on [History and querying](history-and-querying.md). `GET /healthz`,
`GET /readyz` and `GET /metrics` sit outside `/api/v1/`. See
[Health and self-observability](deployment.md#health-and-self-observability).
