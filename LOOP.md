# Loop: cardiscope
tier: standard
gate: just check
ci-required: ci-success
grafana-stack: none
tracker: github
landing: pr
guarded-paths:
  - .github/workflows/
  - .github/privacy/
  - internal/auth/
  - internal/redact/
  - internal/ingest/

Issues and pull requests are public-bound: no personal data, customer names, real hostnames,
addresses, emails, or account IDs anywhere in code, docs, issues, or pull requests.

## Queue

- The queue is open GitHub issues labelled `ready`:
  `gh issue list -R rknightion/cardiscope --state open --label ready`.
- Never queue an issue labelled `needs-owner`, `needs-triage`, `blocked`, or `blocked-upstream`.
- Keep exactly one status label on every open issue.
- Only the main thread or run root writes issues and labels via `gh`. A lane returns the issue
  changes and evidence it needs.

## Checks

- Run `just check-fast </dev/null` locally while iterating; `just check </dev/null` is the full
  gate enforced in CI.
- Keep pull requests small and scoped to one issue. Put `Closes #N` and `Evidence: <command and
  result>` on separate lines in the pull request body (or `Task: none, <reason>` when there is no
  issue or when editing `.github/workflows/`).

## Traps

- Relabel semantics must match Prometheus `model/relabel` exactly (RE2 anchored with `^(?s:...)$`,
  default separator `;`, default replacement `$1`). Never guess relabel behaviour; verify against
  the differential test suite.
- Generated Alloy `prometheus.relabel` output must pass `alloy fmt -t` and `alloy validate`.
- Never log or emit raw incoming label values in self-telemetry or error messages.
