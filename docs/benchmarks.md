# Benchmark the Whistle API

Choose the measurement boundary before comparing changes. Both suites check
outcomes and fail on unexpected results. Use the same revision of the harness,
Go toolchain, CPU settings and fixture configuration on both sides. Record
the commit, machine, concurrency, payload size, sample count and any failures
with the investigation. Keep transient results and profiles outside the tree.

## Broker cost per call

```sh
go test ./sdks/go/direct/internal/broker -run '^$' -bench '^BenchmarkBroker$' \
  -benchmem -benchtime=250ms -count=3
```

[BenchmarkBroker](../sdks/go/direct/internal/broker/benchmark_test.go) exercises the
eleven RPC methods listed below. It uses the test Store, a fixed decision clock,
one caller, no background workers and no Prometheus collectors. Each timed operation
makes one broker call and checks its result. New decisions start from the
same pre-decision snapshot, refreshed in batches of 32 outside the timer.
The batch is a fixture optimization. Each Publish submits one Message.
Read and replay cases reuse prepared state. Pull starts with a bound head.

| RPC | Comparisons |
| --- | --- |
| Publish | New and duplicate 1 KiB or 256 KiB messages, and a 64-byte ID with 1 KiB data |
| Pull | 1 KiB and 256 KiB deliveries |
| Ack | First decision and saved result for 1 KiB and 256 KiB messages |
| Discard | First decision and saved result |
| Nack | First and fifth failures, each with replay |
| GetProgress | Active lease and settled head awaiting native ACK |
| GetEvent | 1, 16 and 48 Subscriptions, pending or bound, lookup by publication or original event ID |
| ListDeliveryHistory | First 1, 10 or 100 records of 106 revisions over nine cycles |
| ListDeadLetters | First 1, 10 or 100 entries of 101 open dead letters |
| GetDeadLetter | Metadata alone and with 1 KiB or 256 KiB payload |
| Redrive | First decision and replay at both payload sizes |

Read `ns/op`, `B/op` and `allocs/op` along with nonzero logical Store calls
(`get/op`, `scan/op`, `inspect/op`, `apply/op`) and `write-keys/op` (puts
plus deletes submitted). `get-bytes/op` sums the lengths of values returned
by Get, excluding keys, revisions, Scan results and wire overhead. A missing
key contributes one Get and zero bytes. Compare Ack across payload sizes to
detect a second body fetch. An active attempt carries the body revision
needed for guarded deletion. A duplicate Publish still updates its bucket clock.
The in-memory Store copies writes and scans and sorts a map. Its timings
include those costs and exclude network traffic, durability and real backoff.
Compare runs of a single workload. Use the median across repeats and inspect
variance before claiming a speedup. CI executes each case once for correctness
without a timing threshold.

For a profile of one page size, write the test binary and profile together.

```sh
out=$(mktemp -d)
go test ./sdks/go/direct/internal/broker -run '^$' \
  -bench '^BenchmarkBroker$/^ListDeliveryHistory$/^page=100$' \
  -benchtime=4s -cpuprofile "$out/history.cpu" -o "$out/broker.test"
go tool pprof -list ListDeliveryHistory "$out/broker.test" "$out/history.cpu"
```

CPU profiles include setup, GC and runtime work outside the timer. Compare
cumulative samples for specific lines with the enclosing function.

## SDK latency and delivery throughput

Run the [three-Store scenarios](live-benchmarks.md) with Docker to include
Connect, a Whistle Server, actual Hitch operations, HTTP Push, long polls and
retry delays. The harness reads [Prometheus metrics](metrics.md) between
phases to separate RPC storage calls from worker activity and polling time.
Compare concurrent retries of the same producer ID with distinct messages,
measure the effect of a rejected Push on both Groups, or prefill the same
number of messages and drain them over one or four partitions.
