#!/usr/bin/env bash
# Keep the standalone binary for existing installers. The CLI archive also
# carries the optional Pi extension beside the executable, on every platform.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
binary="${1:?usage: make-cli-zip.sh path/to/Capri-host-version-os-arch}"
stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT
cp "$binary" "$stage/capri-host"
chmod +x "$stage/capri-host"
zip -qj "$stage/cli.zip" "$stage/capri-host" "$ROOT/extensions/pi-approval.ts"
mv "$stage/cli.zip" "$binary.zip"
