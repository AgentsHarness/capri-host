#!/usr/bin/env bash
# Package the standalone binary and the optional Pi extension into the CLI
# archive, on every platform.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
binary="${1:?usage: make-cli-zip.sh path/to/Capri-host-version-os-arch}"
stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT
cp "$binary" "$stage/capri-host"
chmod +x "$stage/capri-host"
zip -qj "$stage/cli.zip" "$stage/capri-host" "$ROOT/extensions/pi-approval.ts"
mv "$stage/cli.zip" "$binary.zip"
