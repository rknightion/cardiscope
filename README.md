# cardiscope

**Prometheus remote-write metric preview and drop-rule workbench.**

`cardiscope` is a single static Go binary with an embedded web UI. Point Grafana Alloy (or any
Prometheus remote-write sender) at it with live scrape data to inspect what metrics, labels, and
series counts are arriving, test keep and drop rules interactively against the real series set,
preview active-series reductions before anything reaches a paid backend, and generate copy-ready
rules for Alloy `prometheus.relabel` and Grafana Cloud Adaptive Metrics.

> **Personal project notice:** `cardiscope` is an independent open-source personal project under
> `rknightion`. It is not affiliated with, endorsed by, or a product of Grafana Labs.

## Status

Currently in **design and initial scaffold**. The compiling skeleton serves liveness (`/healthz`),
readiness (`/readyz`), and an embedded placeholder UI (`/`). See [`docs/design.md`](./docs/design.md) and the repository issues for the
delivery milestones.

## Quick start

Build and run locally with Go 1.27+:

```bash
just build
./bin/cardiscope -listen 127.0.0.1:8080
```

Or run directly in development:

```bash
just run
```

Open `http://127.0.0.1:8080/` in a browser, or verify health:

```bash
curl -fsS http://127.0.0.1:8080/healthz
```

## Example Grafana Alloy sender snippet

Once the remote-write receiver lands (see the issue tracker), point an Alloy pipeline at a
`cardiscope` session endpoint using either Remote-Write 2.0 or 1.0:

```alloy
prometheus.remote_write "preview" {
	endpoint {
		url              = "https://cardiscope.example.com/api/v1/write"
		protobuf_message = "io.prometheus.write.v2.Request"

		basic_auth {
			username = "preview-session"
			password = sys.env("CARDISCOPE_TOKEN")
		}
	}
}
```

For Remote-Write 1.0 senders, omit `protobuf_message` (Alloy defaults to
`"prometheus.WriteRequest"`).

## Development

```bash
just setup       # install pinned tools into .tools/ and download modules
just check-fast  # format check, go vet, race tests, and build
just check       # full local and CI gate
```

## Security and data handling

`cardiscope` displays incoming metric names, labels, and values as-is so you can inspect live
traffic accurately and author exact keep, drop, and relabel rules. Preview state stays ephemeral in
memory by default and is never written to disk unless you explicitly export rules or summaries.
`cardiscope` binds to loopback (`127.0.0.1:8080`) with `Host` header validation by default, refuses
unauthenticated non-loopback binds unless explicitly overridden, and keeps its own logs and error
responses free of raw label values. See [`SECURITY.md`](./SECURITY.md) for vulnerability reporting
and operational security boundaries.

## Licence

Licensed under the Apache License, Version 2.0 (`Apache-2.0`). See [`LICENSE`](./LICENSE).
