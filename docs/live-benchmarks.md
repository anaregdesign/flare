# Live SDK benchmarks

Run the [fixed-count workload](../server/integration/benchmark_test.go)
from the repository root with Go, OpenSSL and local Docker Compose.
The [runner](../scripts/check-hitch.sh) builds Whistle and the test client,
creates three fresh Hitch voters with temporary credentials, and removes
the fixture and its volumes on exit. Without `WHISTLE_BENCH_N` it runs the
usual integration test.

```bash
set -o pipefail
run=$(mktemp -d)
WHISTLE_BENCH_N=32 WHISTLE_BENCH_DLQ_PAIRS=2 scripts/check-hitch.sh | tee "$run/log" &&
  sed -n 's/^WHISTLE_BENCH //p' "$run/log" > "$run/results.jsonl"
```

Set `WHISTLE_BENCH_N` to 1–500 new messages **per fan-out scenario**.
`WHISTLE_BENCH_DLQ_PAIRS` defaults to 1 and accepts 0–30. Each pair adds at least
30 seconds of retry delays. Use 0 for a faster run without DLQ coverage.
The benchmark timeout is one hour. If the default Docker address pools are
exhausted, set `HITCH_FIXTURE_SUBNET` to an unused private subnet.

## Workload

One Whistle process serves one Topic partition and two independent Groups.
The Go SDK and HTTP Push receiver use loopback. Whistle uses mTLS to the
three [Stores](../deploy/compose/compose.yaml). Each Publish RPC contains
one Message. All four fan-out scenarios use deterministic pseudo-random
payload bytes and distinct producer IDs. The worker drains each window
in Hitch order, with one Pull and one Ack per publication. The Push
receiver decodes each delivery and returns HTTP 204.

| Scenario | Data bytes | Concurrent Publish calls | Timing detail |
| --- | ---: | ---: | --- |
| `small` | 1,024 | 1 | Pull immediately after Publish returns. |
| `ready` | 1,024 | 1 | Probe scoped GetEvent with 5 ms pauses until READY, then Pull. Probes count toward end-to-end latency. |
| `burst` | 1,024 | up to 4 | Wait for every Publish in a window before consuming it. |
| `large` | 262,144 | 1 | Same sequence as small with the maximum data size. |

After each scenario, wait for both native cursors to catch up. The
corresponding `-replay-query` phase then makes six sequential calls per
existing publication. It repeats Publish and Ack, looks up GetEvent by
publication and original Event ID, reads one two-record Pull history page
and checks GetProgress on the drained Pull partition.

Each `dlq` pair publishes two new 1 KiB messages. The worker fails each
five times, replaying each Nack. It reads each entry with and without its
payload, pages through the two open entries one at a time, redrives the
first and discards the second. Both decisions are replayed. The redriven
message gets a separate Pull and Ack. Pull timings include real retry
delays of 1, 2, 4 and 8 seconds. Altogether the run creates
`4 × N + 2 × pairs` unique publications and the same number of duplicate
Publish requests as fan-out messages (`4 × N`).

## Reading a row

- `Latency` reports the validated sample count, arithmetic mean and
  nearest-rank p50 and p95 in milliseconds per SDK operation. A measured
  RPC error, unexpected delivery or invalid result fails the run. Use
  only successful runs. A one-call percentile is just that observation.
- `PublishToAck` spans the start of Publish to the return of Ack.
  `PublishToPush` ends at the receiver after decoding, before HTTP 204.
  These overlap SDK calls. `Seconds` measures the phase wall time. The
  fan-out clock ends after the last Pull Ack, before final cursor checks.
  The DLQ clock includes final cursor checks. `NewPublicationsPerSecond`
  divides new messages by this time and is zero in replay/query phases.
- `PullWaits` and `PullWaitSeconds` are the number and total duration of
  server polling pauses. Compare `small` with `ready` to distinguish
  this wait from the reservation itself. Include `GetEvent.probe` and
  inspect `PublishToAck` when evaluating the control's additional cost.
- `Storage` gives Prometheus count and elapsed-second deltas by
  `source.operation` across the phase and cursor checks. Calls refer to
  the Whistle storage interface. One Apply can involve several Hitch RPCs.
  `Mutations` counts keys written or deleted by confirmed Apply calls.
  Divide by the matching RPC count to compare work per request. Multiple
  variants of an RPC share one storage source. Background worker activity,
  including Receive waits, can overlap other calls and span phase boundaries.

Keep the JSONL output outside the checkout. Compare repeated runs with the
same commit or identified change, image, Go version, CPU and memory limits,
counts and host load. The fixed order includes cold calls and growing
history. This fixture measures a single local partition under closed-loop
load. It does not establish production throughput or multi-partition scaling.
