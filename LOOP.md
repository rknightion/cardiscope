# Loop: cardiscope
tier: standard
gate: just check
ci-required: ci-success, pr-metadata-success, pr-text
ci-budget: 5m
grafana-stack: none
tracker: github
landing: pr
guarded-paths: .github/privacy/**, .github/workflows/publish.yml, .github/workflows/edge-publish.yml, .github/workflows/auto-rc.yml, .github/workflows/release-please.yml, internal/workspace/**, internal/history/**, internal/forward/**, LOOP.md

Issues and pull requests are public-bound: no personal data, customer names, real hostnames,
addresses, emails, or account IDs anywhere in code, docs, issues, or pull requests.

## Focused red proof

Run the same selector on the pushed comparator and fix commits in parallel. Set `ref` to each
commit SHA. Check that the comparator fails at the intended assertion and the fix passes.
For example, to run one test in `./internal/limit`:

```sh
gh workflow run red-proof.yml -f ref="$ref" -f package=./internal/limit -f run_pattern='^TestBytePoolTryAcquire$'
```

## Queue

- The queue is open GitHub issues labelled `ready`:
  `gh issue list -R rknightion/cardiscope --state open --label ready`.
- Never queue an issue labelled `needs-owner`, `needs-triage`, `blocked`, or `blocked-upstream`.
- Keep exactly one status label on every open issue.

## Checks

- Run `just check-fast </dev/null` locally while iterating; `just check </dev/null` is the full
  gate enforced in CI.
- Keep pull requests small and scoped to one issue. Put `Closes #N` and `Evidence: <command and
  result>` on separate lines in the pull request body (or `Task: none, <reason>` when there is no
  issue or when editing `.github/workflows/`).

## Traps

- Never name a customer, prospect or other organisation that prompted this work, in code,
  fixtures, docs, commits, branches, issues or pull requests. `just forbidden-words` checks the
  tree and history against a private list. Before posting an issue, comment or pull request
  body, write it to a file and run `just forbidden-words <file>`. Never print, copy or guess
  the list.

- Relabel semantics must match Prometheus `model/relabel` exactly (RE2 anchored with `^(?s:...)$`,
  default separator `;`, default replacement `$1`). Never guess relabel behaviour; verify against
  the differential test suite.
- Generated Alloy `prometheus.relabel` output must pass an `alloy fmt` zero-diff check and `alloy validate`.
- Never log or emit raw incoming label values in self-telemetry or error messages.
