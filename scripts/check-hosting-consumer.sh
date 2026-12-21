#!/usr/bin/env bash
# Build the entire integration suite outside Whistle's internal import tree.
# A pre-release run uses local modules. A tagged run resolves published versions.
set -euo pipefail
cd "$(dirname "$0")/.."
repo=$PWD
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp -R server/integration/. "$work/"
cd "$work"
export GOWORK=off
go mod init example.com/whistle-host
base=github.com/anaregdesign/whistle
if [[ -n ${WHISTLE_SERVER_VERSION:-} ]]; then
    go get "$base/server/hosting@$WHISTLE_SERVER_VERSION"
else
    go mod edit "-require=$base/server@v0.0.0"
    for dir in server pb sdks/go sdks/go/direct; do
        go mod edit "-replace=$base/$dir=$repo/$dir"
    done
fi
go mod tidy
if [[ -n ${WHISTLE_SERVER_VERSION:-} ]]; then
    test "$(go list -m -f '{{.Version}}' "$base/server")" = "$WHISTLE_SERVER_VERSION"
    test -z "$(go list -m -f '{{if .Replace}}{{.Path}}{{end}}' all)"
fi
if [[ $# == 1 ]]; then
    go test -mod=readonly -c -o "$1" .
else
    go test -mod=readonly -count=1 -v -run '^TestHostingConsumer$' . | tee "$work/results"
    grep -q '^--- PASS: TestHostingConsumer ' "$work/results"
fi
