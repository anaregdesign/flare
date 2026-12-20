#!/usr/bin/env bash
# Build Flare and exercise the actual binary against three fresh Hitch voters.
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
FLARE_FIXTURE_INCARNATION=$(openssl rand -hex 16)
FLARE_FIXTURE_POLICY=$(cat deploy/compose/messaging.json)
work=$(mktemp -d "${TMPDIR:-/tmp}/flare-test.XXXXXXXX")
FLARE_FIXTURE_DIR=$(cd "$work" && pwd -P)
export FLARE_FIXTURE_DIR FLARE_FIXTURE_INCARNATION FLARE_FIXTURE_POLICY
compose=(docker compose --project-name "flare-test-$FLARE_FIXTURE_INCARNATION" --file deploy/compose/compose.yaml)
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
if [[ -n ${FLARE_BENCH_N:-} ]]; then
    test_name=TestHitchBenchmark
    timeout=1h
    runner+=(-e "FLARE_BENCH_N=$FLARE_BENCH_N" -e "FLARE_BENCH_DLQ_PAIRS=${FLARE_BENCH_DLQ_PAIRS:-1}")
    if [[ -n ${FLARE_BENCH_BACKLOG_PARTITIONS:-} ]]; then
        case "$FLARE_BENCH_BACKLOG_PARTITIONS" in
            1|4) ;;
            *) echo 'FLARE_BENCH_BACKLOG_PARTITIONS must be 1 or 4' >&2; exit 1 ;;
        esac
        # Keep the mounted policy and all three voters identical, including
        # both private Topics. Flare checks the digest on startup.
        FLARE_FIXTURE_POLICY=$(sed "s/\"partitions\": 1/\"partitions\": $FLARE_BENCH_BACKLOG_PARTITIONS/g" deploy/compose/messaging.json)
        runner+=(-e "FLARE_BENCH_BACKLOG_PARTITIONS=$FLARE_BENCH_BACKLOG_PARTITIONS")
    fi
fi
if [[ -n ${FLARE_TEST_IMAGE:-} ]]; then
    compose+=(--file deploy/compose/image.yaml)
else
    go build -mod=readonly -o "$work/flare" ./server/cmd/flare
    chmod 755 "$work/flare"
    runner+=(--volume "$FLARE_FIXTURE_DIR/flare:/flare:ro")
fi
go test -mod=readonly -c -o "$work/integration.test" ./server/integration
chmod 755 "$work/integration.test"

credentials() {
    local role usage san dir
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
        -subj /CN=Flare-Integration -config /dev/null -addext basicConstraints=critical,CA:TRUE \
        -addext keyUsage=critical,keyCertSign -keyout "$work/ca.key" -out "$work/ca.pem"
    while read -r role usage san; do
        dir="$work/$role"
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
    done <<EOF
store-1 serverAuth,clientAuth DNS:store-1,URI:hitch://store/1
store-2 serverAuth,clientAuth DNS:store-2,URI:hitch://store/2
store-3 serverAuth,clientAuth DNS:store-3,URI:hitch://store/3
coordinator clientAuth URI:hitch://coordinator/flare-fixture
EOF
}
credentials
printf '%s\n' "$FLARE_FIXTURE_POLICY" > "$work/coordinator/messaging.json"
chmod 644 "$work/coordinator/messaging.json"

started=true
"${compose[@]}" up --detach store-1 store-2 store-3
"${compose[@]}" "${runner[@]}" integration -test.v -test.timeout="$timeout" -test.run="^${test_name}$" | tee "$work/result"
# A missing or accidentally skipped live test must fail CI.
grep -q "^--- PASS: $test_name " "$work/result"
