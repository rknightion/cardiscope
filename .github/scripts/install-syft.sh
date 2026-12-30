#!/usr/bin/env bash
set -euo pipefail

# The shared binaries job runs on Linux amd64. Update the version and
# release asset SHA-256 together.
version=1.42.3
sha256=0d6be741479eddd2c8644a288990c04f3df0d609bbc1599a005532a9dff63509
archive="syft_${version}_linux_amd64.tar.gz"

bin=$(mktemp -d "${RUNNER_TEMP}/syft.XXXXXXXX")
cd "$bin"
curl -fsSL --retry 3 "https://github.com/anchore/syft/releases/download/v${version}/${archive}" > "$archive"
printf '%s  %s\n' "$sha256" "$archive" | shasum -a 256 -c -
tar -xzf "$archive" syft
rm "$archive"
chmod +x syft
printf '%s\n' "$bin" >> "$GITHUB_PATH"
