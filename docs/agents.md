---
title: For coding agents
description: How a coding agent installs, runs, verifies and operates cardiscope for a user - decisions to make first, exact commands for each setup, success checks and common failures.
---

# For coding agents

This page is for an AI coding agent that has been asked to **stand up or operate cardiscope** for a
person. It gives you the decisions to take, the exact commands, and how to prove it works. If you are
asked to change cardiscope's code instead, stop here and read
[`AGENTS.md`](https://github.com/rknightion/cardiscope/blob/main/AGENTS.md) and
[`CONTRIBUTING.md`](https://github.com/rknightion/cardiscope/blob/main/CONTRIBUTING.md).

`cardiscope` is one Go binary with an embedded web UI. It receives Prometheus remote-write (or a pasted
`/metrics` snapshot), holds the series and label cardinality in memory, previews keep, drop and relabel
rules, and exports the result as Grafana Alloy, OpenTelemetry Collector, Grafana Cloud Adaptive Metrics
and Terraform config. It has no database and no account. One process is one workspace.

## Decide first

Pick the setup from what the user has said. Ask only when it is genuinely unclear, and ask once.

| The user wants | Setup | Authentication |
| --- | --- | --- |
| To see it working, with nothing of their own to send yet | [Docker Compose demo](#docker-compose-demo) | None, loopback only |
| To try it with a `/metrics` snapshot or an existing Alloy or Prometheus | [Single container](#single-container) or [binary](#binary) | None, loopback only |
| A shared instance for a team | [Shared host](#shared-host) | One token, plus TLS |

If the user has not said who will reach it, assume **loopback only** and say so. Never choose
`-allow-unauthenticated` for anything other people can reach.

Before you start, check what is true on the machine: `docker version` for the container routes, and that
port `8080` is free (`curl -s -o /dev/null http://127.0.0.1:8080/healthz` should fail to connect). If
the port is taken, change the left side of the `ports` mapping, for example `127.0.0.1:18080:8080`, and
use that port in every command below.

## Docker Compose demo

This starts `cardiscope` and Grafana Alloy. Alloy scrapes both containers and sends Remote-Write 2.0
into `cardiscope`, so real series appear with no setup. From a clone of the repository:

```bash
cd examples/docker-compose
docker compose up -d
```

Without a clone, save the two files from [Getting started](getting-started.md#run-with-docker-compose)
into an empty directory and run the same command there. Stop it with `docker compose down`.

## Single container

```bash
docker run -d --name cardiscope -p 127.0.0.1:8080:8080 --memory=512m -e GOMEMLIMIT=400MiB \
  ghcr.io/rknightion/cardiscope:latest -listen 0.0.0.0:8080 -allow-unauthenticated -max-series=250000
```

`-allow-unauthenticated` is acceptable here only because the published port is bound to
`127.0.0.1`. Use a version tag such as `ghcr.io/rknightion/cardiscope:<version>` when the user wants a
reproducible install. The memory figures size a 250,000-series workspace; see
[Sizing memory](configuration.md#sizing-memory) for larger ones.

## Binary

Download an archive from [GitHub Releases](https://github.com/rknightion/cardiscope/releases) and run
`./cardiscope`. It listens on `127.0.0.1:8080` with no authentication. To build from source you need
Go (the version in `go.mod`) and [`just`](https://github.com/casey/just): `just build </dev/null`, then
`./bin/cardiscope`.

## Shared host

A listener that is not loopback refuses to start without a token. Create one of at least 32 bytes in a
file the process can read, without printing it:

```bash
umask 077
head -c 48 /dev/urandom | base64 | tr -d '=+/\n' > cardiscope-auth-token
```

Then start `cardiscope` with the file, and either native TLS or a reverse proxy that terminates TLS:

```bash
cardiscope -listen 0.0.0.0:8443 \
  -auth-token-file ./cardiscope-auth-token \
  -tls-cert /path/to/tls.crt -tls-key /path/to/tls.key
```

Behind a reverse proxy, leave out `-tls-cert` and `-tls-key` and pass `-cookie-secure`. The container form,
with a disk-backed history volume, is in [Deployment](deployment.md#docker-compose-shared-staging).

Do not paste the token into chat, logs, issues or commands. Tell the user the file path and let them
read it. Senders send it as a Bearer token, or as the Basic password (any username) on
`POST /api/v1/write` only. The file is re-read every 30 seconds, so rotating it needs no restart.

## Verify it works

Run these and read the output. A running process is not proof that it works.

```bash
curl -fsS http://127.0.0.1:8080/healthz    # {"status":"ok",...}
curl -fsS http://127.0.0.1:8080/readyz     # {"status":"ready"}
```

Then prove it catalogues something. With the Compose demo, wait about 15 seconds and check that the
series count is above zero:

```bash
curl -fsS http://127.0.0.1:8080/api/v1/summary | grep -o '"captured_series":[0-9]*'
```

With a single container or binary, nothing has been sent yet, so the count is `0`. Send cardiscope's own
metrics to it as a smoke test:

```bash
curl -fsS http://127.0.0.1:8080/metrics | curl -fsS -X POST http://127.0.0.1:8080/api/v1/ingest/exposition \
  -H 'Content-Type: text/plain' -H 'X-Cardiscope-CSRF: 1' --data-binary @-
```

A `200` reply with `series_ingested` above zero is the pass. Open `http://127.0.0.1:8080/` and the
Overview shows the metrics. In shared mode, add `-H "Authorization: Bearer $(cat cardiscope-auth-token)"`
from a shell where printing is safe, and use the HTTPS address.

## Point a sender at it

Grafana Alloy sends Remote-Write 2.0 to `POST /api/v1/write`:

```alloy
prometheus.remote_write "cardiscope" {
	endpoint {
		url              = "http://127.0.0.1:8080/api/v1/write"
		protobuf_message = "io.prometheus.write.v2.Request"
	}
}
```

Alloy v1.22.0 and later needs `--stability.level=experimental` to send Remote-Write 2.0. Prometheus
servers, Remote-Write 1.0, authentication and the opt-in scraper are in
[Sending metrics](sending-metrics.md).

## Use the API

The whole workbench is available under `/api/v1/`, so an agent can read results and set rules without
the browser. Responses are JSON.

| To | Call |
| --- | --- |
| See totals and the effect of the current rules | `GET /api/v1/summary` |
| List metrics by series count | `GET /api/v1/metrics?sort=series_desc&limit=20` |
| Rank labels by distinct values | `GET /api/v1/labels?sort=values_desc&limit=20` |
| Read the rules and their revision | `GET /api/v1/rules` |
| Replace the rules | `PUT /api/v1/rules` with `If-Match: "<revision>"` |
| Check rules without saving them | `POST /api/v1/rules/validate` |
| Export config | `GET /api/v1/emit/alloy`, `/otel`, `/adaptive-metrics`, `/terraform`, `/summary` (add `?download=true` for a raw file) |

A rule set is `{"schema_version":1,"rules":[...]}`. For example, this drops every label named `user_id`:

```bash
curl -fsS -X PUT http://127.0.0.1:8080/api/v1/rules \
  -H 'If-Match: "0"' -H 'Content-Type: application/json' -H 'X-Cardiscope-CSRF: 1' \
  -d '{"schema_version":1,"rules":[{"id":"drop-user-id","kind":"drop_label","enabled":true,"regex":"user_id"}]}'
```

The `If-Match` value is the `revision` from `GET /api/v1/rules`. The reply carries the new revision and a
prediction of the series before and after. Rule kinds and fields are in
[Rules and exports](rules-and-exports.md). The route-by-route contract is
[Section 7 of the design](design.md#7-versioned-json-api-apiv1-internalapi), and PromQL over recent
history is in [History and querying](history-and-querying.md).

## When it fails

| You see | Cause | Fix |
| --- | --- | --- |
| `refusing to bind non-loopback address` at startup | Listening beyond loopback with no token | Set `-auth-token-file`, or bind `127.0.0.1` and publish the container port on `127.0.0.1` |
| `403` `disallowed Host header` | No auth, and the `Host` is not loopback | Browse to `127.0.0.1` or `localhost`, or add the name to `-allowed-hosts`. In Compose, Alloy reaches it as `cardiscope`, which is why the example sets `-allowed-hosts=cardiscope` |
| `403` `missing CSRF header or bearer token` | A `POST`, `PUT` or `PATCH` with no credential header | Add `X-Cardiscope-CSRF: 1`, or send the Bearer token |
| `401` `unauthenticated` | Token mode and no valid credential | Send `Authorization: Bearer <token>`. The Basic form works on `/api/v1/write` only |
| `428` or `412` on `PUT /api/v1/rules` | Missing or stale `If-Match` | Read `GET /api/v1/rules` again and send its `revision` |
| `422` with `field_errors` on rules | A rule is invalid | Read `rule_id`, `field` and `message` in the reply and fix that field |
| Series stop appearing, or a banner names a metric | A series cap was reached | Raise `-max-series` with memory, or see [the per-metric cap](configuration.md#the-per-metric-cap) |
| The workbench is empty after a restart | By design: data and history live only in memory and scratch disk | Send metrics again. Export rules before stopping |
| Docker pull fails on `:latest` | No stable release has that tag yet | Use a version tag from the [package page](https://github.com/rknightion/cardiscope/pkgs/container/cardiscope) |

## Limits to respect

- **It is a preview tool, not storage.** Everything is lost on restart. Tell the user before you
  restart it, and export rules first.
- **One workspace per process.** Two groups that must not see each other's data need two instances.
- **Treat shown data as sensitive.** Metric names and label values appear as received in the UI, API
  and exports. Do not copy them into issues or chat. The process's own logs never contain them.
- **Run `cardiscope -help`** for the flags of the exact build. If this site and the binary disagree,
  the binary wins.

## Where to go next

- [Getting started](getting-started.md) for the human walkthrough of the same setups.
- [Configuration](configuration.md) for every flag and environment variable.
- [Deployment](deployment.md) and [Security](security.md) before anything is shared.
- [Workbench](workbench.md) and [Rules and exports](rules-and-exports.md) for what to do with the data.
