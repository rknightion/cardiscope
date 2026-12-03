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
        echo "forbidden-words: match in $1" >&2
        found=1
    }
    # Never print matched text: CI logs are public.
    while IFS= read -r hit; do
        # A path that matches the list is itself private.
        if grep -qiE -e "$pattern" <<<"$hit"; then hit="a file whose name matches"; fi
        report "$hit"
    done < <(git grep --untracked -I -n -i -E -e "$pattern" | cut -d: -f1,2)
    if git ls-files --cached --others --exclude-standard | grep -qiE -e "$pattern"; then report "a file name"; fi
    while IFS= read -r commit; do
        if git show --format='%an%n%ae%n%B' --no-textconv "$commit" | grep -aiE -e "$pattern" >/dev/null; then
            report "commit $commit"
        fi
    done < <(git rev-list HEAD)
    if printf '%s\n' "$(git branch --show-current)" "${GITHUB_HEAD_REF:-}" "${PR_TITLE:-}" "${PR_BODY:-}" | grep -iE -e "$pattern" >/dev/null; then
        report "the branch name or pull request text"
    fi
    for extra in {{ files }}; do
        if grep -aiE -e "$pattern" -- "$extra" >/dev/null; then
            if grep -qiE -e "$pattern" <<<"$extra"; then extra="a file whose name matches"; fi
            report "$extra"
        fi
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
