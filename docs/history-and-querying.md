---
title: History and querying
description: Query cardiscope's rolling sample history with PromQL, point a Grafana data source at it, and read per-series rule outcomes through the API.
kind: guide
reader: user
---

# History and querying

When `-history-retention` is non-zero (the default is `1h`, up to `24h`), `cardiscope` keeps a rolling
window of samples on local scratch disk. The charts in the workbench read it, and so does a read-only
Prometheus HTTP API v1 subset.

History never survives a restart. See [Sample history on disk](configuration.md#sample-history-on-disk)
for where it lives and how it is sized.

## Prometheus HTTP API

The API is served under `/api/v1/prom/api/v1/*`. It supports `query`, `query_range`, `series`,
`labels`, `label/{name}/values`, `query_exemplars` and `metadata`.

Pass `rule_mode=after` (the default is `before`) to evaluate a query through the workspace's current
relabel rules. That shows what a PromQL query would return once your drop and keep rules are live.
`metadata` always serves live catalogue metadata.

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/v1/prom/api/v1/query \
  --data-urlencode 'query=up'
```

## Grafana data source

Add a Prometheus data source and set its URL to `http://127.0.0.1:8080/api/v1/prom` for a local
instance, or `https://cardiscope.example.com/api/v1/prom` for a shared one. When authentication is
enabled, add the custom HTTP header `Authorization: Bearer <token>`.

## Per-series inspection

`POST /api/v1/history/series` returns canonically sorted series with their latest float, native
histogram and exemplar payloads plus the rule outcome for each series. It needs the
`X-Cardiscope-CSRF: 1` header or an `Authorization: Bearer` header.

For `rule_mode=after`, rules that do not change labels can be evaluated while scanning, retaining
only the requested page. Rules that change labels can collapse or reorder series, so cardiscope
retains and sorts the surviving identities within the query memory budget before paging.

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/v1/history/series \
  -H 'Content-Type: application/json' \
  -H 'X-Cardiscope-CSRF: 1' \
  -d '{"rule_mode":"before","limit":20}'
```
