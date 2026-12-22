#!/usr/bin/env bash
# Compare the verified model and the real Broker with one fresh corpus.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

(
  cd formal
  lake build
  lake env leanchecker PushContinue
  lake env lean -DwarningAsError=true --run Differential.lean > "$tmp/cases"
)
WHISTLE_LEAN_CASES="$tmp/cases" go test -tags leandiff -race -count=1 -v \
  -run '^TestLeanSettlement$' ./sdks/go/direct/internal/broker | tee "$tmp/result"
# go test exits successfully when a filter silently selects no tests.
grep -q '^--- PASS: TestLeanSettlement ' "$tmp/result"
