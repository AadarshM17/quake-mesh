#!/usr/bin/env bash
# Prints the CHANGELOG.md section for a tag, used as the GitHub release notes.
# A pre-release tag (v1.0.0-rc.1) uses the section of its base version, so a
# test tag can only be cut once that version's heading exists.
# Usage: scripts/release-notes.sh v1.0.0
set -euo pipefail
cd "$(dirname "$0")/.."

tag="${1:?usage: scripts/release-notes.sh vX.Y.Z[-pre]}"
base="${tag#v}"
base="${base%%-*}"
notes="$(awk -v v="$base" '
  index($0, "## [" v "] - ") == 1 { on = 1; next }
  on && /^## \[/ { exit }
  on && /^\[#[0-9]+\]: / { next }
  on { print }
' CHANGELOG.md)"
if [ -z "$(echo "$notes" | tr -d '[:space:]')" ]; then
  echo "release-notes.sh: CHANGELOG.md has no ## [$base] section" >&2
  exit 1
fi
echo "$notes"
