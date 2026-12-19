#!/usr/bin/env bash
# Cross-builds quakectl and fetchusgs for every release target, stamps each
# binary with the version, packs one archive per target (with the README,
# CHANGELOG and the committed extract, so `quakectl run` works from the
# unpacked directory) into dist/ and writes SHA256SUMS. Usage: scripts/release.sh v1.0.0
# TARGETS overrides the target list, e.g. TARGETS="linux/amd64" for one.
set -euo pipefail
cd "$(dirname "$0")/.."

version="${1:?usage: scripts/release.sh vX.Y.Z[-pre]}"
case "$version" in
  v[0-9]*.[0-9]*.[0-9]*) ;;
  *) echo "release.sh: version $version is not vX.Y.Z" >&2; exit 1 ;;
esac
targets="${TARGETS:-linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64}"
dist="${DIST:-dist}"

rm -rf "$dist"
mkdir -p "$dist"
for target in $targets; do
  goos="${target%/*}"
  goarch="${target#*/}"
  ext=""
  [ "$goos" = windows ] && ext=".exe"
  name="quake-mesh_${version}_${goos}_${goarch}"
  dir="$dist/$name"
  mkdir -p "$dir"
  for cmd in quakectl fetchusgs; do
    CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" go build -trimpath \
      -ldflags "-s -w -X main.version=$version" \
      -o "$dir/$cmd$ext" "./cmd/$cmd"
  done
  cp README.md CHANGELOG.md "$dir/"
  mkdir -p "$dir/testdata"
  cp testdata/usgs_2024-01_m2.5_first1000.geojson "$dir/testdata/"
  if [ "$goos" = windows ]; then
    (cd "$dist" && zip -qr "$name.zip" "$name")
  else
    tar -C "$dist" -czf "$dist/$name.tar.gz" "$name"
  fi
  rm -rf "$dir"
  echo "built $name"
done
sum="sha256sum"
command -v sha256sum >/dev/null || sum="shasum -a 256"
(cd "$dist" && shopt -s nullglob && $sum *.tar.gz *.zip > SHA256SUMS)
echo "wrote $dist/SHA256SUMS"
