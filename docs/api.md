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

## Rules and exports

| Method and path | Does |
| --- | --- |
| `GET /api/v1/rules`, `PUT /api/v1/rules` | Reads or replaces the rules |
| `POST /api/v1/rules/validate` | Checks rules without saving them |
| `GET /api/v1/emit/alloy` | Grafana Alloy config |
| `GET /api/v1/emit/otel` | OpenTelemetry Collector config |
| `GET /api/v1/emit/adaptive-metrics` | Adaptive Metrics JSON |
| `GET /api/v1/emit/terraform` | Terraform HCL |
| `GET /api/v1/emit/summary` | Markdown change summary |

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
