#!/usr/bin/env bash
# Exercise the Server or Direct SDK against three fresh Hitch voters.
set -euo pipefail
umask 077
cd "$(dirname "${BASH_SOURCE[0]}")/.."

endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
if [[ ${DOCKER_HOST:-$endpoint} != unix://* || $endpoint != unix://* ]]; then
    echo 'The integration check requires a local Docker daemon.' >&2
    exit 1
fi

export GOOS=linux CGO_ENABLED=0
GOARCH=$(docker version --format '{{.Server.Arch}}')
export GOARCH
WHISTLE_FIXTURE_INCARNATION=$(openssl rand -hex 16)
export WHISTLE_FIXTURE_MORE_GRANTS=
WHISTLE_FIXTURE_POLICY=$(cat deploy/compose/messaging.json)
work=$(mktemp -d "${TMPDIR:-/tmp}/whistle-test.XXXXXXXX")
WHISTLE_FIXTURE_DIR=$(cd "$work" && pwd -P)
export WHISTLE_FIXTURE_DIR WHISTLE_FIXTURE_INCARNATION WHISTLE_FIXTURE_POLICY
compose=(docker compose --project-name "whistle-test-$WHISTLE_FIXTURE_INCARNATION" --file deploy/compose/compose.yaml)
if [[ -n ${HITCH_FIXTURE_SUBNET:-} ]]; then
    compose+=(--file deploy/compose/subnet.yaml)
fi
started=false
cleanup() {
    local status=$?
    if [[ $started == true ]]; then
        if [[ $status != 0 ]]; then
            "${compose[@]}" logs --tail=40 >&2 || true
        fi
        "${compose[@]}" down --volumes || status=1
    fi
    rm -rf -- "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

runner=(run --rm -T)
test_name=TestHitch
timeout=300s
if [[ ${WHISTLE_TEST_DIRECT:-} == 1 ]]; then
    if [[ -n ${WHISTLE_TEST_IMAGE:-} || -n ${WHISTLE_BENCH_N:-} || ${WHISTLE_TEST_NODE:-} == 1 ]]; then
        echo 'Run the Direct fixture separately from image, Node and benchmark checks.' >&2
        exit 1
    fi
    test_name=TestDirectHitch
    WHISTLE_FIXTURE_MORE_GRANTS=",coordinator/whistle-fixture=whistle.roster,operator/ops=whistle.flint,operator/ops=whistle.roster"
    # Place equal source and private lanes in 33 independent Keyspaces.
    # These declarations are deliberately unrelated to the ordinary fixture.
    WHISTLE_FIXTURE_POLICY=${WHISTLE_FIXTURE_POLICY%]}
    for id in {0..32}; do
        n=1
        if [[ $id == 31 ]]; then n=129; elif [[ $id == 32 ]]; then n=257; fi
        WHISTLE_FIXTURE_MORE_GRANTS+=",coordinator/whistle-fixture=whistle.space-$id"
        for topic in jobs retry-pull; do
            printf -v definition ',{"keyspace":"whistle.space-%d","id":"%s","partitions":%d,"publishers":["whistle-fixture"],"groups":{"pull":["whistle-fixture"]},"retention_bytes":8388608,"retain_until_ack":true}' "$id" "$topic" "$n"
            WHISTLE_FIXTURE_POLICY+="$definition"
        done
    done
    WHISTLE_FIXTURE_POLICY+=']'
fi
if [[ -n ${WHISTLE_BENCH_N:-} ]]; then
    test_name=TestHitchBenchmark
    timeout=1h
    runner+=(-e "WHISTLE_BENCH_N=$WHISTLE_BENCH_N" -e "WHISTLE_BENCH_DLQ_PAIRS=${WHISTLE_BENCH_DLQ_PAIRS:-1}")
    if [[ -n ${WHISTLE_BENCH_BACKLOG_PARTITIONS:-} ]]; then
        case "$WHISTLE_BENCH_BACKLOG_PARTITIONS" in
            1|4) ;;
            *) echo 'WHISTLE_BENCH_BACKLOG_PARTITIONS must be 1 or 4' >&2; exit 1 ;;
        esac
        # Keep the mounted policy and all three voters identical, including
        # both private Topics. Whistle checks the digest on startup.
        WHISTLE_FIXTURE_POLICY=$(sed "s/\"partitions\": 1/\"partitions\": $WHISTLE_BENCH_BACKLOG_PARTITIONS/g" deploy/compose/messaging.json)
        runner+=(-e "WHISTLE_BENCH_BACKLOG_PARTITIONS=$WHISTLE_BENCH_BACKLOG_PARTITIONS")
    fi
fi
if [[ -n ${WHISTLE_TEST_IMAGE:-} ]]; then
    compose+=(--file deploy/compose/image.yaml)
elif [[ $test_name != TestDirectHitch ]]; then
    go build -mod=readonly -o "$work/whistle" ./server/cmd/whistle
    chmod 755 "$work/whistle"
    runner+=(--volume "$WHISTLE_FIXTURE_DIR/whistle:/whistle:ro")
fi
if [[ ${WHISTLE_TEST_NODE:-} == 1 ]]; then
    if [[ -n ${WHISTLE_TEST_IMAGE:-} || -n ${WHISTLE_BENCH_N:-} ]]; then
        echo 'Run the Node.js fixture separately from image checks and benchmarks.' >&2
        exit 1
    fi
    # Share the Go fixture's loopback listener without publishing any ports.
    test_name=TestNode
    export WHISTLE_TEST_IMAGE=node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e
    compose+=(--file deploy/compose/image.yaml)
    runner+=(--user node -e WHISTLE_TEST_NODE=1)
    if [[ ! -f sdks/node/dist/index.js || ! -d sdks/node/node_modules ]]; then
        echo 'Run npm ci and npm run build in sdks/node first.' >&2
        exit 1
    fi
    for path in package.json dist node_modules test/hitch.mjs; do
        runner+=(--volume "$PWD/sdks/node/$path:/sdks/node/$path:ro")
    done
fi
if [[ $test_name == TestDirectHitch ]]; then
    scripts/check-hosting-consumer.sh "$WHISTLE_FIXTURE_DIR/integration.test"
else
    go test -mod=readonly -c -o "$work/integration.test" ./server/integration
fi
chmod 755 "$work/integration.test"

credentials() {
    local role usage san dir out=$1 issuer=$2
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
        -subj "/CN=$issuer" -config /dev/null -addext basicConstraints=critical,CA:TRUE \
        -addext keyUsage=critical,keyCertSign -keyout "$work/ca.key" -out "$work/ca.pem"
    while read -r role usage san; do
        dir="$out/$role"
        mkdir "$dir"
        cp "$work/ca.pem" "$dir/ca.pem"
        openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -config /dev/null \
            -subj "/CN=$role" -keyout "$dir/key.pem" -out "$work/request.csr"
        openssl x509 -req -in "$work/request.csr" -CA "$dir/ca.pem" -CAkey "$work/ca.key" \
            -set_serial "0x$(openssl rand -hex 16)" -days 1 -out "$dir/cert.pem" -extfile /dev/stdin <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=$usage
subjectAltName=$san
EOF
        # Each nonroot container sees only its own mount beneath the private parent.
        chmod 755 "$dir"
        chmod 644 "$dir"/*.pem
    done
}
credentials "$work" Hitch-Integration <<EOF
store-1 serverAuth,clientAuth DNS:store-1,URI:hitch://store/1
store-2 serverAuth,clientAuth DNS:store-2,URI:hitch://store/2
store-3 serverAuth,clientAuth DNS:store-3,URI:hitch://store/3
coordinator clientAuth URI:hitch://coordinator/whistle-fixture
assignment-admin clientAuth URI:hitch://operator/ops
EOF

# The fixture runs the Server and all application clients in a single private
# container. Never mount CA signing keys or trust Hitch's CA for application RPCs.
mkdir -m 755 "$work/app"
credentials "$work/app" Whistle-Integration <<EOF
server serverAuth IP:127.0.0.1,DNS:localhost
publisher clientAuth URI:spiffe://whistle.test/publisher
pull clientAuth URI:spiffe://whistle.test/pull
reader clientAuth URI:spiffe://whistle.test/reader
operator clientAuth URI:spiffe://whistle.test/operator
restricted clientAuth URI:spiffe://whistle.test/restricted
push-operator clientAuth URI:spiffe://whistle.test/push-operator
metrics clientAuth URI:spiffe://whistle.test/metrics
ambiguous clientAuth URI:spiffe://whistle.test/publisher,URI:spiffe://whistle.test/metrics
no-uri clientAuth DNS:localhost
invalid-uri clientAuth URI:spiffe://whistle.test/*
EOF
credentials "$work/app" OtherProduct-Integration <<EOF
foreign-publisher clientAuth URI:spiffe://whistle.test/publisher
foreign-metrics clientAuth URI:spiffe://whistle.test/metrics
EOF
credentials "$work/app" Untrusted-Integration <<EOF
untrusted clientAuth URI:spiffe://whistle.test/publisher
EOF
printf '%s\n' "$WHISTLE_FIXTURE_POLICY" > "$work/coordinator/messaging.json"
chmod 644 "$work/coordinator/messaging.json"

started=true
"${compose[@]}" up --detach store-1 store-2 store-3
"${compose[@]}" "${runner[@]}" integration -test.v -test.timeout="$timeout" -test.run="^${test_name}$" | tee "$work/result"
# A missing or accidentally skipped live test must fail CI.
grep -q "^--- PASS: $test_name " "$work/result"
if [[ $test_name == TestDirectHitch ]]; then
    "${compose[@]}" "${runner[@]}" -e WHISTLE_TEST_SCALE=1 \
        integration -test.v -test.timeout=120s -test.run='^TestScaleHitch$' | tee "$work/scale"
    grep -q "^--- PASS: TestScaleHitch " "$work/scale"

    # A separate test process acts as the external deployment controller.
    # The application and normal consumer fixtures never mount this credential.
    "${compose[@]}" "${runner[@]}" -e WHISTLE_TEST_ROSTER=1 \
        --volume "$WHISTLE_FIXTURE_DIR/assignment-admin:/admin:ro" \
        integration -test.v -test.timeout=120s -test.run='^TestManagedHitch$' | tee "$work/roster"
    grep -q "^--- PASS: TestManagedHitch " "$work/roster"
fi
