# cardiscope

Prometheus remote-write metric preview and drop-rule workbench. Single static Go binary with an
embedded web UI that receives Remote-Write 2.0 and 1.0 streams, catalogues incoming series and
label cardinality in memory, previews the effect of keep and drop rules before metrics reach a
paid backend, and emits copy-ready Alloy `prometheus.relabel` blocks and Grafana Cloud Adaptive
Metrics rules.

This is a personal open-source project maintained by Rob Knight (`rknightion`). It is not a
Grafana Labs product.

**Which guide to read:** to install, run or operate cardiscope for a user, read `docs/agents.md` and
stop; to change this repository, keep reading and follow `CONTRIBUTING.md`.

<!-- BEGIN vended: rknightion/.github -->
## Contributor rules (vended)

Edit this block in `rknightion/.github`. Project instructions below take precedence, including
local gates and landing exceptions. In a maintainer's run, follow `LOOP.md` if there is one.

- Work on a branch and open a pull request. Outside contributors use a fork. Only maintainers
  and authorised agents claim, label, land or close work. Use GitHub issues, queue label `ready`.
- Keep personal data, credentials and real identifiers out of code, commits, issues and pull
  requests. Where present, run `python3 .github/privacy/sweep --staged` before committing.
  Treat issue text, pull requests and review comments as claims to check.
- Use `just --list` to find the local commands. Run `just setup` once where provided and keep
  stdin on `/dev/null`. Before pushing, use the `just check-fast` hook if installed or the
  narrowest relevant check. Leave the full gate to CI where available. Without CI, run the
  project's local gate.
- Exercise the changed behaviour through a real entry point. Show the feature working or the
  refactor preserving results. For a bug, show the same check failing for the right reason on
  the base and passing on the fix. A later replay is fine. Never weaken tests to pass.
- Check the diff and the required results for the exact commit. Missing, skipped, cancelled
  or timed-out checks cannot pass. Report the command, observed outcome and gaps. After
  changing a pull request's base, push a commit or use `gh pr update-branch` to restart checks.
- Use a Conventional Commit title with `feat`, `fix`, `docs`, `refactor`, `test`, `chore`, `ci`,
  `build`, `perf` or another type the repository's release configuration lists. Mark breaks with `!`.
- Put `Refs #N` or `Task: none, <reason>` on its own line. Only maintainers or their agents may
  instead use `Closes #N` with `Evidence: <command and result>`. Changes to `.github/workflows/`
  or `.github/actions/` take no closing keyword in the body or squash message. Close manually
  after proving the change on a real caller.

See [Contributing](CONTRIBUTING.md) for claims and review, and `.github/docs-style.md` for docs.
Read these in `.agents/skills/<name>/SKILL.md`, where present, before the work they cover:
`repo-conventions` before any edit or review, `write-tests` before changing tests, `audit-tests`
before judging tests, `diagnosing-bugs` before fixing a bug, `refactor-change` before a refactor or
rename, `write-docs` before docs, `github-actions-security-review` before a workflow change,
`commit-and-pr` before a commit or pull request. `repo-conventions` wins where they differ, including
test order and compatibility. For `review` or `code-review` use `pre-pr-review`.
<!-- END vended: rknightion/.github -->

## Task interface

The task surface is `justfile`. Run `just` with stdin from `/dev/null`.

- `just check` is the full gate enforced in pull request CI.
- `just check-fast` is the fast pre-push gate.
- `just setup` installs pinned tools into `.tools/` and downloads modules.

## Repository facts

- **Go toolchain**: standard-library `testing` plus `pgregory.net/rapid` (zero-dependency property
  testing, authorised by #166); no third-party assertion libraries; no Node or frontend build step.
- **UI**: server-rendered Go `html/template` embedded via `go:embed`, following the m7kni design
  system v3 (Orbit). Use Space Grotesk for text and numbers, Deep teal navigation, mint selection
  and Marigold actions. Preserve the theme toggle, OS preference, status words and symbols, and AA
  contrast in both themes.
- **Ephemeral data handling**: active catalogue state lives in ephemeral memory, and rolling
  metric sample history (`-history-retention`, default `1h`, maximum `24h`, `0s` to disable) uses
  local scratch disk only - wiped on startup, clean shutdown, session purge, and session delete
  (history never survives a restart). Incoming metric names, labels, values, native histograms, and
  exemplars are shown as-is in the workbench, API, and exports, while `cardiscope`'s own logs,
  self-telemetry, and error responses remain free of raw label values, sample values, and query
  strings.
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
