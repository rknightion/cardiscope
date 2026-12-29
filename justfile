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

# renovate: datasource=go depName=github.com/golangci/golangci-lint/v2
golangci_lint_version := "v2.16.0"
golangci_lint_dir := tools / "golangci-lint-" + golangci_lint_version

# renovate: datasource=go depName=golang.org/x/vuln
govulncheck_version := "v1.11.0"
govulncheck_dir := tools / "govulncheck-" + govulncheck_version

# renovate: datasource=go depName=github.com/go-gremlins/gremlins
gremlins_version := "v0.10.2"
gremlins_dir := tools / "gremlins-" + gremlins_version

# Checksum-pinned emitter validators and frontend linter: omit `# renovate:` so
# version and SHA-256 pins are always updated together.
otelcol_contrib_version := "0.166.0"
terraform_version := "1.17.3"
tf_am_provider_version := "0.4.0"
biome_version := "2.6.10"

# Show the task surface
default:
    @just --list

# Install pinned gate tools and emitter validators into .tools/ and download Go modules
setup: _tools _emit_tools
    go mod download

# Install pinned emitter validator CLIs and provider mirror into .tools/
[group('dev')]
setup-validators: _emit_tools

# Format Go sources, frontend JS and this justfile in place
[group('dev')]
fmt: _tools
    '{{ golangci_lint_dir }}/golangci-lint' fmt
    {{ tools }}/biome format --write
    just --fmt

# Verify formatting without mutating files
[group('check')]
[no-exit-message]
fmt-check: _tools
    '{{ golangci_lint_dir }}/golangci-lint' fmt --diff
    {{ tools }}/biome format
    just --fmt --check

# Run go vet
[group('check')]
[no-exit-message]
vet:
    go vet ./...
    cd tools/relabeldiff && go vet ./...

# Run golangci-lint and Biome lint
[group('check')]
[no-exit-message]
lint: _tools
    '{{ golangci_lint_dir }}/golangci-lint' run --allow-parallel-runners ./...
    cd tools/relabeldiff && '{{ golangci_lint_dir }}/golangci-lint' run --allow-parallel-runners ./...
    {{ tools }}/biome lint --error-on-warnings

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

# Compile what `check`, `tools-check`, `bench-load` and the e2e suite compile, running no tests, so
# CI can save the Go caches for a tree its pull request already tested
[group('check')]
[no-exit-message]
check-warm-cache: vet
    CGO_ENABLED=1 go test -race -exec=true ./...
    cd tools/relabeldiff && CGO_ENABLED=1 go test -race -exec=true ./...
    go test -tags=loadbudget -exec=true ./internal/rules ./internal/ingest ./internal/workspace ./internal/catalogue
    CGO_ENABLED=1 go test -tags=e2e -race -exec=true ./test/e2e/...
    CGO_ENABLED=0 go build ./...

# Install, lint and bundle the standalone video project
[group('check')]
[working-directory('tools/video')]
video-check:
    npm ci
    npm run lint
    npm run build

# Run load-budget tests and throughput benchmarks without the race detector
[group('check')]
[no-exit-message]
bench-load:
    go test -tags=loadbudget -v -run 'TestBudget100k|TestCombinedBudget100k|TestOverflowSketchHeap' -bench 'BenchmarkPredict100k|BenchmarkIngestPRW2|BenchmarkIngestPRW2WithHistory' -benchmem ./internal/rules ./internal/ingest ./internal/workspace ./internal/catalogue

# Owner-run 1M-series gates (#117, #19, #110, #18, #142): workspace memory, Predict p95, Adaptive Metrics drop_metric_label p95, history seal, history query p95, per-metric overflow flood and snapshot export and load; minutes and several GiB, not a CI step
[group('check')]
[no-exit-message]
bench-load-1m:
    go test -tags=loadbudget -count=1 -p 1 -v -timeout 60m -run 'TestBudget1M|TestPredict1M|TestAdaptiveMetrics1M|TestHistory1M|TestOverflowFlood1M|TestSnapshot1M' ./internal/workspace ./internal/rules ./internal/emit ./internal/history ./internal/catalogue ./internal/snapshot

# Run the ingest, snapshot loader, and rule fuzz targets sequentially (15s each)
[group('check')]
[no-exit-message]
fuzz:
    go test -run=^$ -fuzz=^FuzzDecodePRW2$ -fuzztime=15s ./internal/ingest
    go test -run=^$ -fuzz=^FuzzDecodePRW1$ -fuzztime=15s ./internal/ingest
    go test -run=^$ -fuzz=^FuzzParseExposition$ -fuzztime=15s ./internal/ingest
    go test -run=^$ -fuzz=^FuzzLoadSnapshot$ -fuzztime=15s ./internal/snapshot
    go test -run=^$ -fuzz=^FuzzDecodeAndValidateRuleSet$ -fuzztime=15s ./internal/rules
    go test -run=^$ -fuzz=^FuzzEvalRelabel$ -fuzztime=15s ./internal/rules

# Run diff-scoped mutation testing on internal/rules against base (default origin/main)
[group('check')]
[no-exit-message]
mutate-diff base="origin/main": _install-gremlins
    #!/usr/bin/env bash
    set -euo pipefail
    changed="$(
        {
            git diff --name-only {{ quote(base) }} -- 'internal/rules/*.go' ':!internal/rules/*_test.go'
            git ls-files --others --exclude-standard -- 'internal/rules/*.go' ':!internal/rules/*_test.go'
        } | sort -u
    )"
    if [ -z "$changed" ]; then
        echo "mutate-diff: no changed production Go files in internal/rules against {{ base }} (0 mutants); pass"
        exit 0
    fi
    report="$(mktemp)"
    trap 'rm -f "$report"' EXIT
    cpus="$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)"
    if [ "$cpus" -ge 4 ]; then
        workers=2
        test_cpu=$((cpus / 2))
        if [ "$test_cpu" -gt 4 ]; then test_cpu=4; fi
    else
        workers=1
        test_cpu="$cpus"
    fi
    set +e
    RAPID_NOFAILFILE=1 {{ gremlins_dir }}/gremlins unleash \
        --diff {{ quote(base) }} \
        --threshold-efficacy 75 \
        --fail-on timed-out,errored \
        --test-selection \
        --map-workers "$workers" \
        --workers "$workers" \
        --test-cpu "$test_cpu" \
        --output "$report" \
        ./internal/rules
    status=$?
    set -e
    if [ "$status" -eq 10 ] && [ -s "$report" ]; then
        zero="$(python3 -c 'import json, sys; d = json.load(open(sys.argv[1])); ms = [m for f in d.get("files", []) for m in f.get("mutations", [])]; print("yes" if all(m.get("status") == "SKIPPED" for m in ms) else "no")' "$report")"
        if [ "$zero" = "yes" ]; then
            echo "mutate-diff: 0 mutants in diff against {{ base }}; pass"
            exit 0
        fi
    fi
    exit "$status"

# Fail if go.mod or go.sum need tidying
[group('check')]
[no-exit-message]
tidy-check:
    go mod tidy -diff
    cd tools/relabeldiff && go mod tidy -diff

# Tidy go.mod and go.sum in place
[group('dev')]
tidy:
    go mod tidy
    cd tools/relabeldiff && go mod tidy

# Scan dependencies for known vulnerabilities
[group('check')]
[no-exit-message]
audit: _tools
    '{{ govulncheck_dir }}/govulncheck' ./...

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

# Run the 1M-series single-workspace container soak: 2 GiB, GOMEMLIMIT=1600MiB, 4 vCPU (override DURATION/SCALE/DISK_CAP_BYTES/SYNTHKIT_*)
[group('soak')]
soak duration=env('DURATION', '3h') scale=env('SCALE', '1.0') disk_cap=env('DISK_CAP_BYTES', '3221225472') image=env('SOAK_IMAGE', 'cardiscope:soak'): build
    just image '{{ image }}'
    go run ./cmd/soak main -image '{{ image }}' -binary 'bin/{{ binary }}' -duration '{{ duration }}' -scale '{{ scale }}' -disk-cap-bytes '{{ disk_cap }}'

# Run a fast 1m 10%-scale (100k-series) main soak smoke check
[group('soak')]
soak-smoke image=env('SOAK_IMAGE', 'cardiscope:soak'):
    just soak 1m 0.10 536870912 '{{ image }}'

# Supplemental #1: pre-populated 96-block (100k series) PromQL fan-in soak
[group('soak')]
soak-fanin duration=env('DURATION', '10m') series=env('SERIES', '100000') blocks=env('BLOCKS', '96') image=env('SOAK_IMAGE', 'cardiscope:soak'):
    just image '{{ image }}'
    go run ./cmd/soak fanin -image '{{ image }}' -duration '{{ duration }}' -series '{{ series }}' -blocks '{{ blocks }}'

# Fault #1: --read-only rootfs unwritable default fallback
[group('soak')]
soak-fault-readonly image=env('SOAK_IMAGE', 'cardiscope:soak'):
    just image '{{ image }}'
    go run ./cmd/soak fault-readonly -image '{{ image }}'

# Fault #2: Linux tmpfs-backed /tmp automatic cap clamping
[group('soak')]
soak-fault-tmpfs image=env('SOAK_IMAGE', 'cardiscope:soak'):
    just image '{{ image }}'
    go run ./cmd/soak fault-tmpfs -image '{{ image }}'

# Fault #3: tight loopback ext4 genuine ENOSPC degradation and purge recovery
[group('soak')]
soak-fault-enospc image=env('SOAK_IMAGE', 'cardiscope:soak'):
    just image '{{ image }}'
    go run ./cmd/soak fault-enospc -image '{{ image }}'

# Fault #4: SIGKILL crash-restart wipe and foreign-file fail-closed refusal
[group('soak')]
soak-fault-crash image=env('SOAK_IMAGE', 'cardiscope:soak'):
    just image '{{ image }}'
    go run ./cmd/soak fault-crash -image '{{ image }}'

# Fault #5: concurrent 15s range queries during purge and graceful SIGTERM
[group('soak')]
soak-fault-shutdown image=env('SOAK_IMAGE', 'cardiscope:soak'):
    just image '{{ image }}'
    go run ./cmd/soak fault-shutdown -image '{{ image }}'

# Run all five container fault-injection checks sequentially
[group('soak')]
soak-faults image=env('SOAK_IMAGE', 'cardiscope:soak'):
    just image '{{ image }}'
    go run ./cmd/soak fault-readonly -image '{{ image }}'
    go run ./cmd/soak fault-tmpfs -image '{{ image }}'
    go run ./cmd/soak fault-enospc -image '{{ image }}'
    go run ./cmd/soak fault-crash -image '{{ image }}'
    go run ./cmd/soak fault-shutdown -image '{{ image }}'

# Remove build output and repo-local tools
[group('dev')]
clean:
    rm -rf '{{ tools }}' bin dist coverage.out

[private]
_tools: _biome_tool
    @mkdir -p '{{ golangci_lint_dir }}' '{{ govulncheck_dir }}'
    @test -x '{{ golangci_lint_dir }}/golangci-lint' || GOBIN='{{ golangci_lint_dir }}' go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@{{ golangci_lint_version }}
    @test -x '{{ govulncheck_dir }}/govulncheck' || GOBIN='{{ govulncheck_dir }}' go install golang.org/x/vuln/cmd/govulncheck@{{ govulncheck_version }}

[private]
_biome_tool:
    #!/usr/bin/env bash
    set -euo pipefail
    tools_dir='{{ tools }}'
    biome_ver='{{ biome_version }}'
    os="$(uname -s | tr '[:upper:]' '[:lower:]')"
    arch="$(uname -m)"
    case "$arch" in
        x86_64 | amd64) arch="amd64" ;;
        aarch64 | arm64) arch="arm64" ;;
    esac
    case "${os}_${arch}" in
        linux_amd64)
            biome_asset="biome-linux-x64"
            biome_sha="9a81ccc455f1705939cd3220f8b5bc77cd726e2ab81cb7e9e60ecf1b1421bfc6"
            ;;
        linux_arm64)
            biome_asset="biome-linux-arm64"
            biome_sha="3ffda97c1aaaf5bb7a5feb769a5ecd33abacc6bba2fd0ee78eefc97f73fdb823"
            ;;
        darwin_amd64)
            biome_asset="biome-darwin-x64"
            biome_sha="9c30ff311ce77153e89357f8149fcdaf8241290269f727250a08a334e94d4fdc"
            ;;
        darwin_arm64)
            biome_asset="biome-darwin-arm64"
            biome_sha="2021b7210f3c6325b815ad53b2dbc6a51cad3938780968b938e992039abe24a4"
            ;;
        *)
            echo "biome: unsupported platform ${os}/${arch} (supported: linux/darwin amd64/arm64)" >&2
            exit 1
            ;;
    esac
    mkdir -p "$tools_dir"
    biome_bin="${tools_dir}/biome"
    biome_stamp="${tools_dir}/.biome-version"
    biome_want="${biome_ver}-${os}_${arch}"
    if [ ! -x "$biome_bin" ] || [ "$(cat "$biome_stamp" 2>/dev/null || true)" != "$biome_want" ]; then
        tmpdir="$(mktemp -d)"
        trap 'rm -rf -- "$tmpdir"' EXIT
        tmp_bin="${tmpdir}/biome"
        curl -fsSL -o "$tmp_bin" \
            "https://github.com/biomejs/biome/releases/download/%40biomejs%2Fbiome%40${biome_ver}/${biome_asset}"
        if command -v sha256sum >/dev/null 2>&1; then
            printf '%s  %s\n' "$biome_sha" "$tmp_bin" | sha256sum -c - >/dev/null
        elif command -v shasum >/dev/null 2>&1; then
            printf '%s  %s\n' "$biome_sha" "$tmp_bin" | shasum -a 256 -c - >/dev/null
        else
            echo "biome: neither sha256sum nor shasum found" >&2
            exit 1
        fi
        mv "$tmp_bin" "$biome_bin"
        chmod +x "$biome_bin"
        printf '%s\n' "$biome_want" > "$biome_stamp"
    fi

[private]
_install-gremlins:
    @mkdir -p '{{ gremlins_dir }}'
    @test -x '{{ gremlins_dir }}/gremlins' || GOBIN='{{ gremlins_dir }}' go install github.com/go-gremlins/gremlins/cmd/gremlins@{{ gremlins_version }}

[private]
_emit_tools:
    #!/usr/bin/env bash
    set -euo pipefail
    tools_dir='{{ tools }}'
    otel_ver='{{ otelcol_contrib_version }}'
    tf_ver='{{ terraform_version }}'
    tf_am_ver='{{ tf_am_provider_version }}'

    os="$(uname -s | tr '[:upper:]' '[:lower:]')"
    arch="$(uname -m)"
    case "$arch" in
        x86_64 | amd64) arch="amd64" ;;
        aarch64 | arm64) arch="arm64" ;;
    esac

    case "${os}_${arch}" in
        linux_amd64)
            otel_sha="928cb39c115d428c53211818b7e33cd8b26810b8896dc74e0bd13b8d1457c391"
            tf_sha="c020da3e2b9e6ab1484119034bfe4233aa2b1669fc10e2455edded020ccd0510"
            tf_am_sha="9d70d826e6c851965a808c27b78ccc176a908a70d959f2417b6c3ec3c0e71bc8"
            ;;
        linux_arm64)
            otel_sha="595e0f99e24d6e161f6fb4a0deea28ac18c4b93c5a4ee482fd3c0f85cbf15582"
            tf_sha="f776c79bfd8ab9c2ddef36a2a2c27b8b44f9cd0ab56f7e6ce1e39e5884a985db"
            tf_am_sha="0321daf23aebd5ee42677a19b11bbd18737299bdcaddf7a462424187c0d24789"
            ;;
        darwin_amd64)
            otel_sha="7cfc362e71824d6103b8a2486b04223e50268083f6519568eb399bfc2c4358cd"
            tf_sha="f5dc415ff9368b0856f3c97c90191bf4715f9f9cfcbd6e9c9926515cd1f9f2c4"
            tf_am_sha="92ae740ec3eebfe3507f71bc2d25877eaea86d39b4b384a79d168109e8cfd760"
            ;;
        darwin_arm64)
            otel_sha="b7d9e47c0a09572eebc314ddebcea8773608bd3910d06164c57eb46bbc09adad"
            tf_sha="1ec818694f4905a016f34daf131ea6e8a058d1c8fb031eca3b63a19d1f22d184"
            tf_am_sha="5fb9faf4772ef77118cd87fe98dd069164f594bd39707389e096d35a735e5626"
            ;;
        *)
            echo "setup-validators: skipping on unsupported platform ${os}/${arch} (supported: linux/darwin amd64/arm64)"
            exit 0
            ;;
    esac

    verify_sha256() {
        local expected="$1" file="$2"
        if command -v sha256sum >/dev/null 2>&1; then
            printf '%s  %s\n' "$expected" "$file" | sha256sum -c - >/dev/null
        elif command -v shasum >/dev/null 2>&1; then
            printf '%s  %s\n' "$expected" "$file" | shasum -a 256 -c - >/dev/null
        else
            echo "setup-validators: neither sha256sum nor shasum found" >&2
            exit 1
        fi
    }

    mkdir -p "$tools_dir"
    tmpdir="$(mktemp -d)"
    trap 'rm -rf -- "$tmpdir"' EXIT

    otel_bin="${tools_dir}/otelcol-contrib"
    otel_stamp="${tools_dir}/.otelcol-contrib-version"
    otel_want="${otel_ver}-${os}_${arch}"
    if [ ! -x "$otel_bin" ] || [ "$(cat "$otel_stamp" 2>/dev/null || true)" != "$otel_want" ]; then
        otel_tgz="${tmpdir}/otelcol-contrib.tar.gz"
        curl -fsSL -o "$otel_tgz" \
            "https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/v${otel_ver}/otelcol-contrib_${otel_ver}_${os}_${arch}.tar.gz"
        verify_sha256 "$otel_sha" "$otel_tgz"
        mkdir -p "${tmpdir}/otel"
        tar -xzf "$otel_tgz" -C "${tmpdir}/otel" otelcol-contrib
        mv "${tmpdir}/otel/otelcol-contrib" "$otel_bin"
        chmod +x "$otel_bin"
        printf '%s\n' "$otel_want" > "$otel_stamp"
    fi

    tf_bin="${tools_dir}/terraform"
    tf_stamp="${tools_dir}/.terraform-version"
    tf_want="${tf_ver}-${os}_${arch}"
    if [ ! -x "$tf_bin" ] || [ "$(cat "$tf_stamp" 2>/dev/null || true)" != "$tf_want" ]; then
        tf_zip="${tmpdir}/terraform.zip"
        curl -fsSL -o "$tf_zip" \
            "https://releases.hashicorp.com/terraform/${tf_ver}/terraform_${tf_ver}_${os}_${arch}.zip"
        verify_sha256 "$tf_sha" "$tf_zip"
        mkdir -p "${tmpdir}/tf"
        unzip -q -o "$tf_zip" terraform -d "${tmpdir}/tf"
        mv "${tmpdir}/tf/terraform" "$tf_bin"
        chmod +x "$tf_bin"
        printf '%s\n' "$tf_want" > "$tf_stamp"
    fi

    tf_am_root="${tools_dir}/tf-mirror/registry.terraform.io/grafana/grafana-adaptive-metrics"
    tf_am_dir="${tf_am_root}/${tf_am_ver}/${os}_${arch}"
    tf_am_bin="${tf_am_dir}/terraform-provider-grafana-adaptive-metrics_v${tf_am_ver}"
    tf_am_stamp="${tools_dir}/.tf-am-provider-version"
    tf_am_want="${tf_am_ver}-${os}_${arch}"
    if [ ! -x "$tf_am_bin" ] || [ "$(cat "$tf_am_stamp" 2>/dev/null || true)" != "$tf_am_want" ]; then
        tf_am_zip="${tmpdir}/tf-am-provider.zip"
        curl -fsSL -o "$tf_am_zip" \
            "https://github.com/grafana/terraform-provider-grafana-adaptive-metrics/releases/download/v${tf_am_ver}/terraform-provider-grafana-adaptive-metrics_${tf_am_ver}_${os}_${arch}.zip"
        verify_sha256 "$tf_am_sha" "$tf_am_zip"
        rm -rf -- "$tf_am_root"
        mkdir -p "$tf_am_dir"
        unzip -q -o "$tf_am_zip" -d "$tf_am_dir"
        chmod +x "$tf_am_bin"
        printf '%s\n' "$tf_am_want" > "$tf_am_stamp"
    fi
