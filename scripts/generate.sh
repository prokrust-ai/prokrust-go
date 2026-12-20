#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
export GOWORK=off
case "${1:-}" in
  --check|"") ;;
  *) echo "usage: scripts/generate.sh [--check]" >&2; exit 2 ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
revision=$(python3 -c 'import json; print(json.load(open("sdk.lock.json"))["control"]["revision"])')
commit=$(python3 -c 'import json; print(json.load(open("sdk.lock.json"))["control"]["commit"])')
curl -fsSL --retry 3 "https://codeload.github.com/prokrust-ai/control-proto/tar.gz/$revision" -o "$tmp/source.tgz"
tar -xzf "$tmp/source.tgz" -C "$tmp"
src="$tmp/control-proto-$revision"
if [ "$(cat "$src/buf.commit")" != "$commit" ]; then
  echo "Control schema pin does not match sdk.lock.json" >&2
  exit 1
fi
buf generate "$src/proto" --output "$tmp"
if [ "${1:-}" = --check ]; then
  diff -ru gen "$tmp/gen"
else
  mkdir -p gen
  cp -R "$tmp/gen/." gen/
fi
