#!/usr/bin/env bash
# Renders the real output of `quakectl run` and `quakectl bench` as a
# terminal-style PNG with headless Chrome. Usage: scripts/screenshot.sh [chrome-binary]
set -euo pipefail
cd "$(dirname "$0")/.."
chrome="${1:-${CHROME:-google-chrome}}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

{
  echo '$ go run ./cmd/quakectl run'
  go run ./cmd/quakectl run
  echo
  echo '$ go run ./cmd/quakectl bench'
  go run ./cmd/quakectl bench
} > "$tmp/out.txt"

python3 - "$tmp/out.txt" "$tmp/page.html" <<'PY'
import html, sys
text = open(sys.argv[1]).read()
open(sys.argv[2], "w").write(f"""<!doctype html><meta charset="utf-8">
<style>body{{margin:0;background:#1e1e1e}}
pre{{margin:0;padding:20px 24px;color:#d4d4d4;font:15px/1.45 Menlo,'DejaVu Sans Mono',monospace}}</style>
<pre>{html.escape(text)}</pre>""")
PY

lines=$(wc -l < "$tmp/out.txt")
height=$(( lines * 22 + 50 ))
"$chrome" --headless --disable-gpu --hide-scrollbars --window-size=900,"$height" \
  --screenshot="$PWD/docs/quakectl-run.png" "file://$tmp/page.html" >/dev/null 2>&1
echo "wrote docs/quakectl-run.png"
cat "$tmp/out.txt"
