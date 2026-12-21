#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
sdk=$PWD
consumer=$(mktemp -d)
trap 'rm -rf -- "$consumer"' EXIT
if [[ $# == 0 ]]; then
    npm pack --pack-destination "$consumer"
    package=("$consumer"/*.tgz)
else
    package=("$1")
fi
cp test/{client.test.mjs,push.test.mjs,server.mjs,tls.mjs,consumer.ts} "$consumer/"
cd "$consumer"
printf '%s\n' '{"private":true,"type":"module"}' > package.json
npm install --ignore-scripts --no-fund --no-audit "${package[@]}"
"$sdk/node_modules/.bin/tsc" --target es2023 --module nodenext --strict --noEmit consumer.ts
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -x509 -nodes -days 1 \
    -subj /CN=localhost -addext subjectAltName=IP:127.0.0.1 -keyout key.pem -out cert.pem
node --test ./*.test.mjs tls.mjs
