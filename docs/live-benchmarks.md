# Live SDK benchmarks

Run the [fixed-count workload](../server/integration/benchmark_test.go)
from the repository root with Go, OpenSSL and local Docker Compose.
The [runner](../scripts/check-hitch.sh) builds Whistle and the test client,
creates three fresh Hitch voters with temporary credentials, and removes
the fixture and its volumes on exit. Without `WHISTLE_BENCH_N` it runs the
usual integration test. Each invocation starts a fresh log.

```bash
set -eo pipefail
run=$(mktemp -d)
WHISTLE_BENCH_N=48 WHISTLE_BENCH_DLQ_PAIRS=0 scripts/check-hitch.sh | tee "$run/fanout.log"
for partitions in 1 4; do
  WHISTLE_BENCH_N=96 WHISTLE_BENCH_BACKLOG_PARTITIONS=$partitions \
    scripts/check-hitch.sh | tee "$run/backlog-$partitions.log"
done
sed -n 's/^WHISTLE_BENCH //p' "$run"/*.log > "$run/results.jsonl"
```

Set `WHISTLE_BENCH_N` to 1–500 new messages **per scenario**.
`WHISTLE_BENCH_DLQ_PAIRS` defaults to 1 and accepts 0–30. Each pair adds at least
30 seconds of retry delays. Use 0 to skip DLQ. The benchmark timeout is one
hour. If Docker has exhausted its default address pools, set
`HITCH_FIXTURE_SUBNET` to an unused private subnet.

## Fan-out and replay

One Whistle process serves one Topic partition and two independent Groups.
The SDK and HTTP Push receiver use loopback. Whistle uses mTLS to the
three [Stores](../deploy/compose/compose.yaml). Each Publish RPC contains
one Message with deterministic pseudo-random data. A Pull consumer drains
messages in Hitch order, with one Pull and one Ack per publication. The
Push receiver decodes each delivery and normally returns HTTP 204.

| Scenario | Data bytes | Publish concurrency | Question and timing |
| --- | ---: | ---: | --- |
| `small` | 1,024 | 1 | How quickly does one job complete? Pull immediately after Publish returns. |
| `ready` | 1,024 | 1 | How much time is spent waiting for a head? Probe scoped GetEvent with 5 ms pauses until READY, then Pull. Probes count toward end-to-end latency. |
| `burst` | 1,024 | Up to 4 | What happens to a short burst? Wait for every Publish in a window before consuming it. |
| `large` | 262,144 | 1 | What does maximum data size cost? Repeat the small sequence. |
| `pipeline` | 1,024 | Up to 4 | Can one consumer keep up? Publishers continue submitting distinct IDs while the consumer runs. There is no window barrier. |
| `contended` | 1,024 | 4 | How expensive are producer retries? Race four identical requests per ID, require one acceptance and three matching duplicate decisions, then consume once. |
| `push-retry` | 1,024 | 1 | How does a failing receiver affect the other Group? Reject the first head once with HTTP 503, then accept its retry and all following messages. Check attempt identities, deadline and history. |

The harness matches deliveries to producer results by publication ID, verifies
payloads, origins and offsets, then checks both native cursors. Each
`-replay-query` phase makes six sequential calls per publication. It repeats
Publish and Ack, looks up GetEvent by publication and original Event ID,
reads one two-record Pull history page and checks GetProgress on the drained
Pull partition.

Each `dlq` pair publishes two new 1 KiB messages. The worker fails each
five times, replaying each Nack. It reads each entry with and without its
payload, pages through the two open entries one at a time, redrives the
first and discards the second. Both decisions are replayed. The redriven
message gets a separate Pull and Ack. Pull timings include real retry
delays of 1, 2, 4 and 8 seconds.

A full run creates `7 × N + 2 × pairs` unique publications. The replay
phases add `7 × N` duplicate Publish requests and `contended` adds another
`3 × N`. For N = 48 and no DLQ pairs that gives 336 new publications,
480 duplicates and 816 Publish RPCs. The Push receiver sees 337 attempts.

## Backlog drain

Setting `WHISTLE_BENCH_BACKLOG_PARTITIONS` to 1 or 4 selects only the
[backlog scenario](../server/integration/backlog_benchmark_test.go).
The runner sets the same partition count on the source and both private
Topics. Up to four publishers submit **N total** distinct 1 KiB messages.
Push runs normally. Pull starts only after GetProgress reports all N messages
appended and unsettled across the partitions. The harness runs one Pull/Ack
loop per nonempty partition and checks both Groups through the final offset
on every partition, including empty ones. This mode skips replay and DLQ.

`PartitionMessages` gives the actual distribution in partition order.
Routing can vary between fresh logs. Compare the busiest partition as well
as total N. `PullDrain` measures wall time from the end of prefill checks
through the latest Ack. Divide N by this interval in seconds to isolate
drain throughput. The full `Seconds` also includes publishing and waiting
for relay. A comparison changes both the number of partitions and the
available consumer parallelism.

## Reading a row

- `Latency` gives sample counts, mean and nearest-rank p50 and p95 in
  milliseconds. A single observation such as `PullDrain` has no tail
  distribution. Each measured RPC must succeed and return a valid result.
  Keep only runs that finish with PASS.
- `PublishToAck` spans the accepted Publish call's start to the return
  of Ack. `PublishToPush` ends when the receiver finishes decoding the
  successful attempt, before HTTP 204. These overlap other operations.
  `PushTail` is the extra time between the last Pull Ack and the last
  successful Push arrival, or zero if Push finished earlier.
- `Seconds` for fan-out and backlog ends at the last Pull Ack, even if
  a producer reply or a Push arrives later. `NewPublicationsPerSecond`
  divides unique publications by that interval. It measures progress
  through Pull Ack. The DLQ phase includes final cursor checks and
  replay phases have zero new publications.
- `Push` gives the server's HTTP sender count and total seconds per
  response class. `PushRetryOvershoot` measures the second reservation
  time minus the committed retry deadline on the broker clock. This
  excludes the required one-second delay. The harness checks for exactly
  one 5xx in `push-retry` and one 2xx per new publication in every phase.
- `PullWaits` and `PullWaitSeconds` count and time server polling pauses.
  Compare `small` with `ready`, including `GetEvent.probe` and
  `PublishToAck` to account for the control's additional cost.
- `Storage` gives Prometheus count and elapsed-second deltas by
  `source.operation`, including cursor checks and retry history reads.
  `StorageNonOK` breaks out unsuccessful calls by `source.operation.result`.
  A conflict can retry successfully inside a single RPC. In `contended`,
  divide `Publish.apply` calls by **4 × N**, including duplicates.
  `Mutations` counts keys written or deleted by confirmed Apply calls.
  One Apply can involve several Hitch RPCs. Background Receive includes
  waits. Operations can overlap and span phase boundaries.

Keep raw JSONL and profiles outside the checkout. Compare repeated runs
with the same harness, Go version, Store image, CPU and memory limits,
counts and host load. Use a median across runs and inspect the range. The
fixed order includes cold calls and growing history. The local fixture
does not model cross-region latency, multiple Whistle replicas, sustained
open-loop traffic or production capacity.
