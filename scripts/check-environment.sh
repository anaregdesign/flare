#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
out=$(mktemp)
trap 'rm -f "$out"' EXIT
(
  cd formal
  lake env leanchecker Configuration
  lake env lean -DwarningAsError=true --run ../scripts/verify-configuration.lean > "$out" || { cat "$out" >&2; exit 1; }
)
diff -u server/internal/config/testdata/configuration.tsv "$out"
go test -count=1 -v ./server/internal/config -run '^Test(Configuration|SensitiveSetting|SeedGrammar)' -args -check-config-reference
