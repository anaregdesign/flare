#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
sdk=$PWD
consumer=$(mktemp -d)
trap 'rm -rf -- "$consumer"' EXIT
case "${1:-}" in
    "") artifact="$consumer/$(npm pack --silent --pack-destination "$consumer")" ;;
    anaregdesign-whistle-sdk@*|/*) artifact=$1 ;;
    *) artifact="$sdk/$1" ;;
esac
cp test/{client.test.mjs,push.test.mjs,partition.tsv,server.mjs,pki.mjs,consumer.ts} "$consumer/"
cp test/tls.mjs "$consumer/tls.test.mjs"
cd "$consumer"
printf '%s\n' '{"private":true,"type":"module"}' > package.json
npm install --ignore-scripts --no-fund --no-audit "$artifact"
"$sdk/node_modules/.bin/tsc" --target es2023 --module nodenext --strict --noEmit consumer.ts
node --test ./*.test.mjs
bun test ./
