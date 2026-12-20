# Verification of the Whistle design

The [contract](specification.md) is modeled by five Lean 4.36.0 modules.
Run from the repository root with the pinned Lean toolchain.

```sh
cd formal
lake build
for module in Publication Dispatch Recovery Transport Whistle; do
  lake env leanchecker "$module" || exit 1
done
```

A clean local build and module checks passed on 2026-12-17. The 80 theorem
declarations include two private helpers. The 78 public theorems report
only Lean's standard propext, Quot.sound and Classical.choice axioms in
aggregate. No placeholder proofs or custom axioms are used.

| Module | Core results | Scope |
| --- | --- | --- |
| [Publication](../formal/Publication.lean) | `never_twice_in_window`, `collection_time_independent`, `unique_ids`, `retained_through_retries` | For every serialized sequence in a fixed bucket, acceptance times for the same producer key are separated by at least seven days. Retry does not slide expiry. A stale collector cannot delete a replacement. The obligation list is proof history only. |
| [Dispatch](../formal/Dispatch.lean) | `trace_safe`, `deadline`, `last_failure`, `terminal_immutable` | One cycle. Reservation numbers are contiguous, only an authorized outcome can close an attempt, expiry wins at equality, and the fifth failure settles as dead. |
| [Recovery](../formal/Recovery.lean) | `coexist`, `pinned_trace`, `one_decision`, `handoff`, `bounded_trace`, `gc_only_resolved`, `retained_after_resolution` | Multiple entries coexist. Redrive or discard decides each open cycle at most once. The audit trail is append-only until logical GC. Unresolved payload and origin survive. A private obligation remains queued until receipt. |
| [Transport](../formal/Transport.lean) | `only_settled_head_advances`, `resume_cleanup`, `last_ack_window`, `trace_safe`, `group_isolation` | Native single-event Hitch assignment, replay, lease expiry, cleanup and cursor safety on a protected, unfiltered log. |
| [Whistle](../formal/Whistle.lean) | `aligned_trace`, `retirement_requires_evidence`, `no_resurrection`, `lost_reply`, `replacement_isolation`, `cleanup_lag` | Connects the dispatch and lifecycle projections at the guarded KV decision. With a matching physical head, retirement requires success or a held entry with five failures. A settled offset cannot reopen after history GC. |

## Boundary cases

The executable proofs in Whistle.lean cover HTTP 503 at seconds 0, 1, 3,
7 and 15. The fifth failure leaves ten history records, one reservation and
one closing record per attempt. The operator redrives at second 16. A new
Hitch event arrives at 17, a new attempt starts at 18 and the old reply at
19 has no effect. HTTP 204 at 20 resolves with fourteen records. Collection
one second before the 30-day boundary preserves the row. Collection at the
boundary removes it.

The duplicate external effect example permits a receiver to process an
attempt while its reply is lost. A second invocation can process the same
event after expiry and backoff. Only one success is recorded. Application
idempotency must cover both attempts. The proof shows two eligible calls,
without assuming knowledge of a remote system's internal state.

## Implementation checks

[CI](../.github/workflows/ci.yml) runs the module checks above for pull
requests and main. It checks the SHA-256 of the pinned Lean distribution
and rejects proof placeholders and custom axioms. The
[release workflow](../.github/workflows/release.yml) reuses these checks
before publishing an image.

| Check | Evidence |
| --- | --- |
| `go test -race ./...` | [Broker tests](../server/internal/broker) exercise concurrent reservations, ambiguous Apply outcomes, stale receipts, retry boundaries, competing operator actions, scope isolation and cleanup after history expiry. Time advances through an injected clock for the 7-day and 30-day boundaries. Virtual time also covers local bind notifications, remote progress, interrupted waits and retry scheduling. |
| Query tests | [GetEvent tests](../server/internal/broker/query_test.go) interleave descriptor reads with expiry and binding. [History page tests](../server/internal/broker/history_page_test.go) compare the chosen prefix with full Protobuf serialization at length and token boundaries. |
| Buf lint, format and regeneration diff | Generated Go messages and Connect handlers match the [wire schema](../pb/proto/whistle/v1/whistle.proto). |
| [Image integration](../scripts/check-hitch.sh) | A public SDK client talks to the actual Server with three Hitch voters, a loopback Push endpoint, a Server restart, autonomous lease expiry, multiple dead letters, redrive and discard. This runs separately from the unit tests. |
| [Metrics](metrics.md) | Go tests check scrape authorization, label bounds, admission pressure, saved outcomes, Pull timing and queue freshness. Image integration parses the authenticated scrape. Sampling and latency are outside the Lean model. |
| [API benchmarks](benchmarks.md) | CI exercises every broker scenario once and checks the SDK fan-out and four-partition backlog workloads with small counts. Timings have no pass threshold. Run repeated measurements separately. |
| [Subscriber tests](../examples) | A local SMTP sink and simulated Jobs API check dispatch and error handling without sending real mail or running a cloud Job. |

### Local coordination and guarded writes

[Publish tests](../server/internal/broker/publish_test.go) cover cancellation
while waiting on a bucket, independent buckets, a competing replica and
overlapping Group bindings. A local wait for the first binding is capped at
200 ms. Even a woken Group reads its own cursor and checks the shared descriptor
before creating a new row. Normal binding uses an absence guard on the row.
Redrive still reads and validates the queued lifecycle.

[Settlement tests](../server/internal/broker/lifecycle_test.go) exercise
concurrent identical replies at the lease boundary and a changed payload
revision. A fresh Pull decision requires the saved result to be absent.
Success deletes the exact body revision guarded at reservation. A replay
still verifies its caller and reads the saved decision.
[Push worker tests](../server/internal/broker/worker_test.go) advance virtual
time through retries and lost replies. A confirmed settlement for the same
frame supplies the durable prefix for native ACK. A late HTTP response, an
uncertain Apply and a wake signal cannot supply that evidence. These tests
check implementation details outside the Lean model.

## Assumptions and limits

- Model steps represent serialized successful guarded transactions. A lost
  reply can leave the old or new state. Hitch supplies atomicity, an immutable
  log, durable obligations and fresh transport IDs. Restore and routing
  migrations are outside a fixed history.
- Digests and identifiers abstract collision-free equality. A receipt is a
  scoped capability. Its abstract owner includes the private invocation
  identity. Authentication, nonce generation, token protection, exact
  saved-result serialization and physical key layouts need implementation
  tests.
- Time uses monotone decision clocks, whole seconds and no overflow.
  History collection models logical removal. Disk reclamation and page
  consistency require separate checks.
- Operator authorization, eligibility for the chosen lane, ingress matching
  to a queued cycle and transaction recovery are preconditions. Recovery
  actions are projections of authorized commands. Dispatch validates attempt
  ownership, timing and mode. Their correspondence is proved per cycle.
- These results are safety statements. They do not establish network
  liveness, eventual success, sufficient capacity, a correct Go implementation
  or exactly-once external effects. The release gates in the contract remain
  separate from this design review.
