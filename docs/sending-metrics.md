---
title: Sending metrics
description: Send Prometheus Remote-Write 2.0 or 1.0 from Grafana Alloy to cardiscope, paste or post a metrics snapshot, or scrape a metrics URL.
kind: guide
reader: integrator
---

# Sending metrics

`cardiscope` catalogues whatever reaches it. Pick the route that matches what you already have:

| Situation | Use |
| --- | --- |
| Already running Grafana Alloy or Prometheus | Add a Remote-Write endpoint pointing at `POST /api/v1/write` |
| Quick check on one `/metrics` URL, no extra software | Paste or post an exposition snapshot |
| Previewing an exporter directly without standing up Alloy | Enable the opt-in active scraper |
| Reviewing cardinality from a cluster you cannot reach live | Import an [offline snapshot](snapshots.md) |

## From Grafana Alloy

`cardiscope` accepts Prometheus Remote-Write 2.0 (`io.prometheus.write.v2.Request`) and 1.0
(`prometheus.WriteRequest`) at `POST /api/v1/write`. Add a `prometheus.remote_write` block that points
at your instance:

```alloy
prometheus.remote_write "cardiscope" {
	endpoint {
		url              = "http://127.0.0.1:8080/api/v1/write"
		protobuf_message = "io.prometheus.write.v2.Request"
	}
}
```

Grafana Alloy v1.22.0 and later needs the `experimental` stability level (the
`stability.level` flag) to send Remote-Write 2.0. For Remote-Write 1.0 senders, set
`protobuf_message = "prometheus.WriteRequest"`, or omit `protobuf_message`.

When authentication is enabled, send the shared token as `bearer_token`, or as the `basic_auth`
password with any username. See [Who sends which credential where](deployment.md#who-sends-which-credential-where).

Complete example pipelines live in the
[`examples/`](https://github.com/rknightion/cardiscope/tree/main/examples) directory:

- `docker-compose/` for a local `cardiscope` and Grafana Alloy stack that streams live metrics out
  of the box.
- `alloy-remote-write-v2.alloy` for Remote-Write 2.0 with native histograms.
- `alloy-remote-write-v1.alloy` for Remote-Write 1.0.
- `fleet-management-pipeline.alloy` for deploying exported `prometheus.relabel` rules in Fleet
  Management.

## From Prometheus

Point a standard Prometheus server at `POST /api/v1/write` in `prometheus.yml`:

```yaml
remote_write:
  - url: http://127.0.0.1:8080/api/v1/write
    # On Prometheus 3.x, add the line below to send Remote-Write 2.0 with native histograms:
    # protobuf_message: io.prometheus.write.v2.Request
```

When authentication is enabled on `cardiscope`, add `authorization: { credentials_file: ... }` or
`basic_auth` with the shared token as the password.

## Without Alloy: paste or post exposition

To preview metrics without running Alloy, open the UI, click **Paste metrics**, and paste raw
Prometheus text (`0.0.4`) or OpenMetrics (`1.0`) exposition from any `/metrics` endpoint.

You can also push a snapshot over HTTP:

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/v1/ingest/exposition \
  -H 'Content-Type: text/plain' \
  -H 'X-Cardiscope-CSRF: 1' \
  --data-binary @metrics.txt
```

Use `Content-Type: application/openmetrics-text` for OpenMetrics payloads. With authentication
enabled, add the shared token as a Bearer header.

Pasted and posted snapshots are preview only. They are never forwarded downstream.

## Active metrics URL scraping (opt-in)

Active scraping is off by default (`-scrape-enabled=false`). Turn it on with an explicit allowlist
(`-scrape-allow-hosts`) when you want to preview an exporter directly, through the **Scrape URL**
dialog or the `/api/v1/scrape` endpoints, without standing up Alloy.

- **A loopback exporter on your workstation.** Pin the exact address and port, so `cardiscope` cannot
  scrape itself:

  ```bash
  ./bin/cardiscope -scrape-enabled -scrape-allow-private -scrape-allow-hosts 127.0.0.1:9100
  ```

- **A shared staging host.** Token authentication is required on a non-loopback listener:

  ```bash
  ./bin/cardiscope \
    -listen 0.0.0.0:8080 \
    -auth-token-file /run/secrets/cardiscope-auth-token \
    -cookie-secure \
    -scrape-enabled \
    -scrape-allow-private \
    -scrape-allow-hosts '*.staging.example.com:9100,198.51.100.0/24'
  ```

The scraper is built to be safe to point at a network. It is limited to authenticated callers (or
loopback), never follows HTTP redirects, ignores `HTTP_PROXY` and `HTTPS_PROXY`, and checks every
resolved IP once at dial time, which closes DNS rebinding. It always blocks cloud metadata, link-local,
multicast, NAT64, Teredo and 6to4 ranges. Interval targets (5 to 3600 seconds, up to 64) live only in
memory, and they read through their own 8 MiB pool so a slow scrape never starves
`POST /api/v1/write`.
