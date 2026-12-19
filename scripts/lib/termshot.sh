# Sourced by the screenshot scripts. Renders a plain-text terminal
# transcript as a PNG with headless Chrome: lines starting with "$ " are
# commands, "# " lines are comments, everything else is program output.

# find_chrome prints the Chrome binary to use: $1, then $CHROME, then
# google-chrome or chromium on PATH, then the macOS app bundle.
find_chrome() {
  local c
  for c in "${1:-}" "${CHROME:-}" google-chrome chromium chromium-browser \
           "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"; do
    [ -n "$c" ] || continue
    if command -v "$c" >/dev/null 2>&1 || [ -x "$c" ]; then
      echo "$c"
      return 0
    fi
  done
  echo "no Chrome found: pass its path as an argument or set CHROME" >&2
  return 1
}

# render_png chrome transcript.txt out.png
render_png() {
  local chrome="$1" txt="$2" png="$3" dir
  dir="$(mktemp -d)"
  python3 - "$txt" "$dir/page.html" "$dir/size" <<'PY'
import html, sys
lines = open(sys.argv[1], encoding="utf-8").read().rstrip("\n").split("\n")
rows = []
for line in lines:
    esc = html.escape(line)
    if line.startswith("$ "):
        rows.append(f'<span class="cmd">{esc}</span>')
    elif line.startswith("# "):
        rows.append(f'<span class="note">{esc}</span>')
    else:
        rows.append(esc)
open(sys.argv[2], "w", encoding="utf-8").write(f"""<!doctype html><meta charset="utf-8">
<style>body{{margin:0;background:#1e1e1e}}
pre{{margin:0;padding:20px 24px;color:#d4d4d4;font:15px/22px Menlo,'DejaVu Sans Mono',monospace}}
.cmd{{color:#9cdcfe}} .note{{color:#6a9955}}</style>
<pre>{chr(10).join(rows)}</pre>""")
# 15px Menlo and DejaVu Sans Mono advance about 9.03px per character.
width = int(max(len(l) for l in lines) * 9.1) + 60
height = len(lines) * 22 + 44
open(sys.argv[3], "w").write(f"{width},{height}")
PY
  "$chrome" --headless --disable-gpu --hide-scrollbars --window-size="$(cat "$dir/size")" \
    --screenshot="$png" "file://$dir/page.html" >/dev/null 2>&1
  rm -rf "$dir"
  [ -s "$png" ] || { echo "Chrome wrote no $png" >&2; return 1; }
}
