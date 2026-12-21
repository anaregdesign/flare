#!/usr/bin/env bash
# Run after lake build. Compare every generated decision to the public
# lifecycle, real trust check, typed loader and Direct admission pools.
set -euo pipefail
cd "$(dirname "$0")/.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
(
    cd formal
    lake env leanchecker Hosting
    lake env lean -DwarningAsError=true --run ../scripts/verify-hosting.lean > "$out/hosting" || {
        cat "$out/hosting" >&2
        exit 1
    }
)
cat server/internal/config/testdata/hosting.tsv \
    sdks/go/direct/internal/connectapi/testdata/hosting.tsv \
    server/hosting/testdata/hosting.tsv > "$out/expected"
diff -u "$out/expected" "$out/hosting"
go test -count=1 -race -v -run '^Test(Hosting.*|ReadyAcrossWorkerChanges|DrainAndConcurrentClose|SharedAdmission|PullPressurePreservesSettlementAndOperatorAdmission)$' \
    ./server/hosting ./server/internal/config ./sdks/go/direct/internal/connectapi | tee "$out/tests"
for name in HostingLifecycle HostingTrust HostingScope HostingPools ReadyAcrossWorkerChanges \
            DrainAndConcurrentClose SharedAdmission PullPressurePreservesSettlementAndOperatorAdmission; do
    grep -q "^--- PASS: Test$name " "$out/tests"
done
