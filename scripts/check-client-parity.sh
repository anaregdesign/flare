#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
testdir=${1:?pass the repository-relative Go test directory}
out=$(mktemp)
trap 'rm -f "$out"' EXIT
python3 scripts/check-client-contract.py
if ! (
  cd formal
  lake env lean -DwarningAsError=true --run ../scripts/verify-client-parity.lean
) > "$out"; then
  cat "$out" >&2
  exit 1
fi
diff -u "$testdir/testdata/client-parity.tsv" "$out"
echo "Verified seven ClientParity claims and both six-step traces."
