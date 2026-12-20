#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
export GOWORK=off
./scripts/generate.sh --check
go mod tidy -diff
unformatted=$(gofmt -l ./*.go model examples)
if [ -n "$unformatted" ]; then
  echo "Run gofmt on:" >&2
  echo "$unformatted" >&2
  exit 1
fi
go vet ./...
go test -race ./...
