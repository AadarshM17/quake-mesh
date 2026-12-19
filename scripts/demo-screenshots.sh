#!/usr/bin/env bash
# Captures the two demo screenshots from real runs:
#
#   docs/quakectl-top.png    quakectl top during the January 2024 replay into
#                            the 5-node docker compose cluster: n5 is stopped
#                            after 500 events and restarted after 750
#   docs/quakectl-chaos.png  quakectl chaos --seed 7 --partition 2/3
#
# Each PNG is rendered from a plain-text transcript that is written next to
# it (docs/quakectl-top.txt, docs/quakectl-chaos.txt).
#
# Usage: scripts/demo-screenshots.sh [--text-only] [chrome-binary]
#   --text-only  write the transcripts only (no Chrome needed; CI uses this)
#
# Needs Go, Docker with compose, python3 and, without --text-only, Chrome.
# It replaces whatever runs as the compose project: `docker compose down`
# first, so the cluster starts empty, and again at the end.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/termshot.sh

text_only=0
if [ "${1:-}" = "--text-only" ]; then
  text_only=1
  shift
fi
chrome=""
if [ "$text_only" = 0 ]; then
  chrome="$(find_chrome "${1:-}")"
fi

tmp="$(mktemp -d)"
cleanup() {
  docker compose down >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT

go build -o "$tmp/quakectl" ./cmd/quakectl
q() { "$tmp/quakectl" "$@"; }

# --- quakectl chaos ----------------------------------------------------------
chaos="docs/quakectl-chaos.txt"
{
  echo '$ quakectl chaos --seed 7 --partition 2/3'
  q chaos --seed 7 --partition 2/3
} > "$chaos"
echo "wrote $chaos"

# --- quakectl top during the replay -------------------------------------------
docker compose down >/dev/null 2>&1 || true
docker compose up -d --build >/dev/null 2>&1

top="docs/quakectl-top.txt"
run() { # echo a command into the transcript, then run it quietly
  echo "\$ $*"
  "$@" >/dev/null 2>&1
}
{
  echo '# 5-node docker compose cluster (N=3 W=2 R=2), started empty; the first'
  echo '# 1,000 events of the USGS January 2024 M2.5+ query, in origin-time order'
  echo '$ quakectl replay -wait 60s -count 500'
  q replay -wait 60s -count 500
  run docker compose stop n5
  # Give gossip time to declare n5 dead before the next writes.
  echo '$ sleep 5'
  sleep 5
  echo '$ quakectl replay -from 500 -count 250 -through n1,n2,n3,n4'
  q replay -from 500 -count 250 -through n1,n2,n3,n4
  echo '$ quakectl top -n 1'
  q top -n 1
  echo
  run docker compose start n5
  echo '$ quakectl replay -from 750'
  q replay -from 750
  # Poll until every pair's roots agree and no node is owed a write.
  start=$(date +%s)
  frame=""
  for _ in $(seq 1 120); do
    frame="$(q top -n 1)"
    if grep -q '10/10 pairs agree' <<<"$frame" && ! grep -Eq ' [1-9][0-9]*  http' <<<"$frame"; then
      break
    fi
    sleep 1
  done
  echo "\$ quakectl top -n 1   # polled once a second; this frame came $(( $(date +%s) - start ))s after the replay ended"
  echo "$frame"
} > "$top"
echo "wrote $top"

if [ "$text_only" = 1 ]; then
  cat "$top" "$chaos"
  exit 0
fi
render_png "$chrome" "$top" "$PWD/docs/quakectl-top.png"
render_png "$chrome" "$chaos" "$PWD/docs/quakectl-chaos.png"
echo "wrote docs/quakectl-top.png docs/quakectl-chaos.png"
