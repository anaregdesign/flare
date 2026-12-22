#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 scripts/check-specification.py
python3 scripts/check-push-continue.py
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
(
  cd formal
  lake env leanchecker Authentication
  lake env lean -DwarningAsError=true --run ../scripts/verify-authentication.lean > "$out/identities" || { cat "$out/identities" >&2; exit 1; }
)
diff -u sdks/go/direct/internal/identity/testdata/authentication.tsv "$out/identities"
go test -count=1 -v -run '^TestAuthenticationVectors$' ./sdks/go/direct/internal/identity | tee "$out/test"
grep -q '^--- PASS: TestAuthenticationVectors ' "$out/test"
