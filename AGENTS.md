# cardiscope

Prometheus remote-write metric preview and drop-rule workbench. Single static Go binary with an
embedded web UI that receives Remote-Write 2.0 and 1.0 streams, catalogues incoming series and
label cardinality in memory, previews the effect of keep and drop rules before metrics reach a
paid backend, and emits copy-ready Alloy `prometheus.relabel` blocks and Grafana Cloud Adaptive
Metrics rules.

This is a personal open-source project maintained by Rob Knight (`rknightion`). It is not a
Grafana Labs product.

<!-- BEGIN vended: rknightion/.github -->
<!-- Placeholder: populated automatically by rknightion/.github vend-sync once enrolled. -->
<!-- END vended: rknightion/.github -->

## Task interface

The task surface is `justfile`. Run `just` with stdin from `/dev/null`.

- `just check` is the full gate enforced in pull request CI.
- `just check-fast` is the fast pre-push gate.
- `just setup` installs pinned tools into `.tools/` and downloads modules.

## Repository facts

- **Go toolchain**: standard-library `testing` only; no third-party assertion libraries; no Node
  or frontend build step.
- **UI**: server-rendered Go `html/template` embedded via `go:embed`, following the m7kni design
  system v2 console family (petrol accent, light default honouring `prefers-color-scheme`, dark
  mode toggle, semantic status colour paired with shape and word, AA contrast in both themes).
- **Privacy by default**: incoming label values can carry sensitive data (hostnames, IP addresses,
  user names, emails). Keep received data ephemeral in memory by default, never write raw samples
  to disk unless explicitly exported, and redact sensitive values by default on any output leaving
  the process.
- **Work tracking**: GitHub issues and managed labels only (`ready` is the queue). Do not add
  `specs/`, `decisions.md`, roadmap, ledger, or checklist files. `docs/design.md` is the single
  settled architectural design document.
- **No organisation names**: never name a customer, prospect or other organisation that
  prompted this work anywhere public. `just forbidden-words` enforces a private list.
- **Public-safe history**: never commit personal data, real hostnames, real IP addresses, emails,
  account IDs, or credentials. Use `example.com`, RFC 5737 documentation addresses
  (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`), and invented metric names in examples
  and fixtures.
- **Loop facts**: see `LOOP.md`.
