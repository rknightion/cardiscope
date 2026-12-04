# cardiscope - task surface for this repository.
#
# `just check` is the full gate. Tool versions are pinned here and installed
# repo-locally into .tools/ (gitignored) by `just setup`.

set shell := ["bash", "-euo", "pipefail", "-c"]

binary := "cardiscope"
version := env('VERSION', `git describe --tags --always --dirty 2>/dev/null || echo dev`)
commit := env('COMMIT', `git rev-parse --short HEAD 2>/dev/null || echo none`)
build_date := env('BUILD_DATE', `date -u +%Y-%m-%dT%H:%M:%SZ`)
ldflags := "-s -w -X github.com/rknightion/cardiscope/internal/version.Version=" + version + " -X github.com/rknightion/cardiscope/internal/version.Commit=" + commit + " -X github.com/rknightion/cardiscope/internal/version.Date=" + build_date

export GOFLAGS := env('GOFLAGS', '-mod=readonly')

tools := justfile_directory() / ".tools"

# renovate: datasource=github-releases depName=golangci/golangci-lint
golangci_lint_version := "v2.15.0"

# renovate: datasource=go depName=golang.org/x/vuln
govulncheck_version := "v1.10.0"

# Show the task surface
default:
    @just --list

# Install pinned gate tools into .tools/ and download Go modules
setup: _tools
    go mod download

# Format Go sources and this justfile in place
[group('dev')]
fmt: _tools
    {{ tools }}/golangci-lint fmt
    just --fmt

# Verify formatting without mutating files
[group('check')]
[no-exit-message]
fmt-check: _tools
    {{ tools }}/golangci-lint fmt --diff
    just --fmt --check

# Run go vet
[group('check')]
[no-exit-message]
vet:
    go vet ./...

# Run golangci-lint
[group('check')]
[no-exit-message]
lint: _tools
    {{ tools }}/golangci-lint run --allow-parallel-runners ./...

# Run the test suite with the race detector
[group('check')]
[no-exit-message]
test filter="":
    if [ -n '{{ filter }}' ]; then CGO_ENABLED=1 go test -race -run '{{ filter }}' ./...; else CGO_ENABLED=1 go test -race ./...; fi

# Run differential relabel and wire-decode verification tests in tools/relabeldiff
[group('check')]
[no-exit-message]
tools-check:
    cd tools/relabeldiff && CGO_ENABLED=1 go test -race ./...

# Run load-budget tests and throughput benchmarks without the race detector
[group('check')]
[no-exit-message]
bench-load:
    go test -tags=loadbudget -v -run 'TestBudget100k|TestCombinedBudget100k' -bench 'BenchmarkPredict100k|BenchmarkIngestPRW2|BenchmarkIngestPRW2WithHistory' -benchmem ./internal/rules ./internal/ingest ./internal/session

# Run the three ingest fuzz targets sequentially (15s each)
[group('check')]
[no-exit-message]
fuzz:
    go test -run=^$ -fuzz=^FuzzDecodePRW2$ -fuzztime=15s ./internal/ingest
    go test -run=^$ -fuzz=^FuzzDecodePRW1$ -fuzztime=15s ./internal/ingest
    go test -run=^$ -fuzz=^FuzzParseExposition$ -fuzztime=15s ./internal/ingest

# Fail if go.mod or go.sum need tidying
[group('check')]
[no-exit-message]
tidy-check:
    go mod tidy -diff

# Tidy go.mod and go.sum in place
[group('dev')]
tidy:
    go mod tidy

# Scan dependencies for known vulnerabilities
[group('check')]
[no-exit-message]
audit: _tools
    {{ tools }}/govulncheck ./...

# Refuse privately listed words in the tree, history and any extra files; prints locations only
[group('check')]
[no-exit-message]
[positional-arguments]
forbidden-words *files:
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{ justfile_directory() }}'
    # The term list is private and never committed: CI passes it from a repository secret,
    # maintainers keep it in the gitignored scripts/forbidden-words.local of the main checkout.
    pattern="${FORBIDDEN_WORDS_PATTERN:-}"
    if [ -z "$pattern" ]; then
        list="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")/scripts/forbidden-words.local"
        if [ -f "$list" ]; then
            pattern="$(grep -vE '^[[:space:]]*(#|$)' "$list" | paste -sd'|' -)"
        fi
    fi
    if [ -z "$pattern" ]; then
        if [ "${FORBIDDEN_WORDS_REQUIRED:-}" = true ]; then
            echo "forbidden-words: the term list is required and missing" >&2
            exit 2
        fi
        echo "forbidden-words: skipped, no private term list here"
        exit 0
    fi
    rc=0
    grep -qiE -e "$pattern" </dev/null || rc=$?
    if [ "$rc" -ne 1 ]; then
        echo "forbidden-words: invalid term list" >&2
        exit 2
    fi
    found=0
    report() {
        # A path that matches the list is itself private.
        local where="$1" rc=0
        grep -qiE -e "$pattern" <<<"$where" || rc=$?
        [ "$rc" -eq 1 ] || where="a path that matches"
        echo "forbidden-words: match in $where" >&2
        found=1
    }
    # Succeeds on a match, fails on none, and stops the recipe when the search itself fails.
    matches() {
        local rc=0
        grep -aiE -e "$pattern" "$@" >/dev/null || rc=$?
        if [ "$rc" -gt 1 ]; then
            echo "forbidden-words: a search failed, nothing is proved clean" >&2
            exit 2
        fi
        return "$rc"
    }
    # Never print matched text: CI logs are public.
    rc=0
    hits="$(git grep --untracked -I -n -i -E -e "$pattern")" || rc=$?
    if [ "$rc" -gt 1 ]; then
        echo "forbidden-words: the tree search failed" >&2
        exit 2
    fi
    if [ -n "$hits" ]; then
        while IFS= read -r hit; do report "$hit"; done <<<"$(cut -d: -f1,2 <<<"$hits")"
    fi
    names="$(git ls-files --cached --others --exclude-standard)"
    if matches <<<"$names"; then report "a file name"; fi
    commits="$(git rev-list HEAD 2>/dev/null || true)"
    for commit in $commits; do
        text="$(git show --format='%an%n%ae%n%B' --no-textconv "$commit")"
        if matches <<<"$text"; then report "commit $commit"; fi
    done
    branch="$(git branch --show-current)"
    meta="$(printf '%s\n' "$branch" "${GITHUB_HEAD_REF:-}" "${PR_TITLE:-}" "${PR_BODY:-}")"
    if matches <<<"$meta"; then report "the branch name or pull request text"; fi
    for extra in "$@"; do
        if [ ! -f "$extra" ] || [ ! -r "$extra" ]; then
            echo "forbidden-words: a file to check cannot be read" >&2
            exit 2
        fi
        if matches -- "$extra"; then report "$extra"; fi
    done
    if [ "$found" -ne 0 ]; then exit 1; fi
    echo "forbidden-words: clean"

# Fast pre-push gate: format, vet, race tests, and build
[group('check')]
check-fast: forbidden-words fmt-check vet test build

# Full local and CI gate
[group('check')]
check: forbidden-words fmt-check lint vet test tidy-check audit build

# Compile every package and build bin/cardiscope
[group('build')]
build:
    go build ./...
    CGO_ENABLED=0 go build -trimpath -ldflags '{{ ldflags }}' -o 'bin/{{ binary }}' ./cmd/{{ binary }}
    size=$(wc -c < 'bin/{{ binary }}'); [ "$size" -le 26214400 ] || { echo "bin/{{ binary }} exceeds 25 MiB ($size bytes)" >&2; exit 1; }

# Build and run the local development server
[group('dev')]
run addr="127.0.0.1:8080": build
    ./bin/{{ binary }} -listen '{{ addr }}'

# Build the container image locally
[group('build')]
image tag="cardiscope:dev":
    docker build --build-arg 'VERSION={{ version }}' --build-arg 'COMMIT={{ commit }}' --build-arg 'BUILD_DATE={{ build_date }}' -t '{{ tag }}' .

# Remove build output and repo-local tools
[group('dev')]
clean:
    rm -rf '{{ tools }}' bin dist coverage.out

[private]
_tools:
    @mkdir -p '{{ tools }}'
    @{ test -x '{{ tools }}/golangci-lint' && '{{ tools }}/golangci-lint' version >/dev/null 2>&1; } || curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/{{ golangci_lint_version }}/install.sh | sh -s -- -b '{{ tools }}' {{ golangci_lint_version }}
    @{ test -x '{{ tools }}/govulncheck' && '{{ tools }}/govulncheck' -version >/dev/null 2>&1; } || GOBIN='{{ tools }}' go install golang.org/x/vuln/cmd/govulncheck@{{ govulncheck_version }}
