# Push Continue

[Issue #58](https://github.com/anaregdesign/whistle/issues/58) gives a
Push subscriber a way to report durable partial work and receive
the same publication again. This extends the [service contract](specification.md#push).
The [sender](../sdks/go/direct/internal/push/sender.go) parses the response
and the [broker](../sdks/go/direct/internal/broker/lifecycle.go)
checks progress under the active lease.

## Glossary

Use the [delivery glossary](specification.md#glossary) for W01–W15.
The table gives the additional meanings in this contract. The numbers
in the last column refer to WH-CONT requirements and the names to
[Whistle.PushContinue](../formal/PushContinue.lean).

| ID | Term | Meaning | Use and model |
| --- | --- | --- | --- |
| C01 | Push | One HTTP POST of a Delivery to a configured subscriber. | 01–04, `Frame` |
| C02 | publication | One accepted Message with its immutable identity, origin, bytes and message expiry (W01), scoped here to one Namespace and Subscription. | 02–04, `Job` |
| C03 | cycle | Original delivery sequence numbered zero or a new sequence after authorized Redrive of a held dead letter. | 02–04, `Head.cycle` |
| C04 | attempt | One durable reservation, numbered from one in a cycle. The pair of cycle and attempt orders delivery IDs for a publication. | 02–04, `Head.attempt` |
| C05 | checkpoint | Unsigned 64-bit ordinal of work durably recorded by the subscriber. Zero means no reported work. | 01–04, `Head.progress` |
| C06 | Continue | An accepted request for another attempt after a strictly higher checkpoint. Independent of the pagination token W10. | 01–04, `Outcome.more` |
| C07 | marker | Single response header `Whistle-Continue` carrying a checkpoint. | 01, 03, `marker` |
| C08 | continuation limit | Maximum number of accepted Continue responses in one cycle. Zero disables Continue. | 01–03, `Policy.limit` |
| C09 | failure count | Number of charged closures in the cycle, including uncertain attempts closed on lease expiry for a live publication. | 02–04, `Head.failures` |
| C10 | failure budget | Number of failures allowed by `max_attempts` including the failure that opens a dead letter. | 03, `Policy.retry.attempts` |
| C11 | settlement | Durable success, message expiry or transfer to the dead-letter queue (DLQ) that advances the settled prefix (W11) for this physical head. | 02–04, `watermark` |
| C12 | admission | Permission to reserve the due physical head under pause, spacing, capacity and expiry rules. | 02, 04, `check` |
| C13 | success | A timely 2xx response committed under the active lease. | 01–04, `Settlement.Phase.acked` |
| C14 | timely | Observed strictly before both Push timeouts with a live guarded decision before the lease deadline (W03) and within W15. | 01, 04, `PushObservation.reason`, `PushObservation.current` |
| C15 | settlement right | Volatile permission held by the original winning invocation to submit a single observed Push outcome. | 04, `Head.canSettle` |
| C16 | Apply | One guarded atomic storage transaction. An uncertain Apply may or may not have committed. | 02, 04, `PushRead.reply` |
| C17 | delivery ID | Identity of a reservation bound to one publication, Subscription, cycle and attempt. | 02, 04, `owns` |
| C18 | owner nonce | Private proof of the winning invocation, distinct from a public delivery ID. | 02, 04, `Head.owner` |
| C19 | Redrive | Authorized action on an open dead letter before message expiry that queues a new cycle on the private lane. | 02, 03, `redrive` |
| C20 | physical head | Earliest unsettled offset in a Subscription, lane and partition. | 02, 04, `watermark` input |
| C21 | offer | The `Whistle-Progress` request header containing a canonical decimal checkpoint, including zero. | 01, `Head.progress` |
| C22 | idempotency | A repeated application operation has the same durable result as one operation. | 04, subscriber assumption |

## Requirements

**WH-CONT-01** A Push Subscription opts in with an integer
`max_continuations` from 1 through 65535. Omission or zero disables it.
Reject invalid values and enabling it on Pull. An enabled sender includes
one offer with the last broker checkpoint,
initially zero. Keep the Delivery body unchanged. Only ask for Continue
in response to that offer.

Return HTTP 409 with the marker. After HTTP field parsing, require one
value of 1–20 ASCII decimal digits, no sign, separators or leading zeros,
in the range 1 through 18446744073709551615. Field names follow HTTP
case rules. Reject repeated fields and comma lists. Ignore trailers and
response bodies. A timely 409 grants Continue exactly when enabled,
the marker is valid, the checkpoint increases and the continuation limit
has room. All other non-2xx responses retain the failure path. Every
timely 2xx, including 202 even with a marker, still requests success.
Never return 2xx for partial work. A proxy must preserve response status.
A dropped marker on 409 or a sender without support can spend a retry
but cannot acknowledge the publication.

**WH-CONT-02** Require the active delivery ID, cycle, owner nonce,
current guarded revision, head and lease for each decision. In one guarded
Apply, close the attempt with a distinct Continue history outcome, release
its active permit, replace its expiry index with one due entry for the same
head, and persist the checkpoint and incremented Continue count. Keep the
same publication, payload reference, lane, partition, offset and settled
prefix. Use the decision time as the due time. No new publish or native ACK
(W12) occurs. The next reservation requires fresh [admission](flow-control.md#limits)
and increments the attempt. Allocate its own delivery ID and nonce.
Redrive preserves the checkpoint and publication, increments the cycle,
starts both counts and the attempt number at zero and uses the new private
head. Earlier delivery IDs stay invalid.

**WH-CONT-03** For enabled Push, charge the failure budget by failure
count. Continue neither consumes nor resets it. Apply the existing
[backoff](delivery-policy.md#retry-by-subscription) to the new failure
count. The last live failure opens the DLQ atomically. A missing, equal,
lower or invalid checkpoint or exhausted continuation limit on 409
charges one failure. A final 2xx remains possible at the limit. Keep
message expiry fixed, including zero for no expiry. This bounds attempts
per cycle by the sum of both limits, at most 65567. Fail closed on counter
overflow. Pause or storage unavailability can still delay settlement.

**WH-CONT-04** Use the [Push deadlines](delivery-policy.md#push-deadline)
and [settlement rules](specification.md#push). Keep the parsed marker with
the observed Push outcome (W13) through every confirmed conflict (W14).
Retry only the guarded Apply with fresh reads and the original cutoff.
Stop on cancellation, stale ownership, exhausted budget or uncertain Apply.
Reconcile a lost Apply reply against durable state. A restart or a new
transport owner cannot send from a recovered active reservation. If no
result survives, wait for expiry. A timeout or transport error can close
as an ordinary failure while the lease is live. At the lease deadline
only the expiry worker can close. Message expiry takes priority over DLQ.
Pause blocks new reservations while allowing closures and expiry.

The subscriber commits its checkpoint and effects idempotently before
replying. On receipt, compare the broker checkpoint with durable state
under the same publication identity. If ahead locally, replay the saved
checkpoint on 409 or return 2xx for already completed work. If equal,
perform the next bounded unit. If behind locally, stop and report failure.
Fence concurrent application writes independently. The broker cannot
verify actual work, prevent duplicate effects or recover a lost application
record. A subscriber can lie with increasing numbers until the limit.

## Compatibility and rollout

Upgrade receivers first. Both [Go](../sdks/go/push.go) and
[Node.js](../sdks/node/src/delivery.ts) accept attempts 1 through 65567
on Push and 1 through 32 on Pull. The broker enforces the configured
limits. Compare `(cycle, attempt)` lexicographically. Multiplying the cycle
by 32 aliases attempt 33 of cycle zero with attempt one of cycle one.
Reject Redrive at the maximum `uint64` cycle.

On a new Keyspace with Continue enabled the manifest pins
`continue-v1` and the continuation limit. All replicas must agree.
Older writers and a change of limit fail the manifest check. Disabled
subscriptions retain the original binding and storage format. Drain and
reconcile the old Keyspace before switching. Keep readers available for
its retained history. A rollback requires draining enabled work, including
open dead letters, and isolating that Keyspace from old binaries.
Never delete the manifest to change a setting.

With Continue enabled, [SubscriptionStatus and HistoryRecord](../pb/proto/whistle/v1/whistle.proto)
expose `checkpoint`, `continuation_count` and `failure_count`.
These fields are zero when disabled. A Continue writes `STATE_CONTINUED`
to history with HTTP 409, an unspecified reason and `retry_at` equal to
the decision time. The live head is `STATE_RETRY_WAITING` until the
next reservation or expiry. The committed history record at its exact
revision can confirm a lost Apply reply. If the read is inconclusive,
recover by inspecting the durable head and settled prefix.

## Accepted and rejected examples

| Requirement | Accepted | Rejected or stopped |
| --- | --- | --- |
| WH-CONT-01 | At checkpoint zero, an enabled timely 409 with one marker of 1 advances. A timely 202 settles. | A missing marker, duplicate values, `01`, `+1`, overflow or a 409 with Continue disabled charges one failure. |
| WH-CONT-02 | Close attempt 1, keep the same offset and issue attempt 2 only after admission. | A replay from attempt 1 or an older cycle cannot change the new attempt or advance the settled prefix. |
| WH-CONT-03 | With failure budget 2 and continuation limit 33, accept checkpoints 1 through 33 then a 204 on attempt 34. | A further 409 spends a failure. A 500, a Continue, then a repeated checkpoint exhausts budget 2 and opens the DLQ. |
| WH-CONT-04 | A confirmed conflict followed by a committed decision with a lost reply leaves exactly one higher checkpoint. | An uncertain uncommitted Apply, restart and replay leave the attempt active without a settlement right. At lease expiry charge a failure or resolve message expiry. |

## Verification

| Requirement | Proven in the model | Tested behavior |
| --- | --- | --- |
| WH-CONT-01 | `exact_more`, `success_iff`, `disabled`, `marker_bound`, `Examples.protocol` | [Subscription policy](../sdks/go/direct/policy_test.go), [sender](../sdks/go/direct/internal/push/sender_test.go), [Go](../sdks/go/continue_test.go) and [Node.js](../sdks/node/test/push.test.mjs) check field validation and attempt limits. |
| WH-CONT-02 | `committed_more`, `continuation`, `fresh`, `trace`, `ack_requires_settlement`, `no_retire`, `overflow` | [Hitch tests](../server/integration/hitch_test.go) check immutable bytes, 68 history revisions and live native ACK. [Broker tests](../sdks/go/direct/internal/broker/continue_test.go) check Redrive and permits. |
| WH-CONT-03 | `initial`, `preserves`, `bounded_attempt`, `exhausted`, `stalled`, `Examples.long_run`, `Examples.interleaved` | [HTTP comparison](../sdks/go/direct/internal/broker/continue_differential_test.go) checks all 34 attempts, failures, restart, backoff, limit and unchanged expiry. |
| WH-CONT-04 | `conflict`, `no_blind_retry`, `uncertain_stop`, `stays_fenced`, `dispatch_fence`, `duplicate`, `old_attempt`, `old_cycle`, `late`, `paused`, `elapsed`, `Examples.uncertainty`, `Examples.cutoff`, `Examples.lost_then_restart` | [Recovery tests](../sdks/go/direct/internal/broker/continue_test.go) race dispatch, change the pause revision, lose replies on both sides of Apply and reopen against the same Store. |

**Proven** covers the executable model and its finite traces. One
`Action.reply` consumes the settlement right after the entire
guarded loop, even when nothing commits. Restart, loss or transfer of
that invocation removes this volatile right. A transport assignment
change alone grants no new right. The durable lease remains until a
valid close. `unknown true` and `unknown false` describe actual storage
outcomes hidden from the caller. Only the expiry worker can close a
lease left active by a lost invocation.

**Tested** examples evaluate the Lean definitions. Run
`scripts/check-differential.sh` and `scripts/check-hitch.sh` as described
in the [verification record](verification.md#verification-commands). Run
`lake build`, `lake env lean -DwarningAsError=true Verify.lean` and
`lake env leanchecker -v PushContinue` in `formal`.

**Assumed** inputs include authenticated field lists, stable policy,
a bound physical head in one scope, effective clock floors in milliseconds,
retained monotonic cutoffs, authorized Redrive, fresh owner nonces,
atomic guarded persistence and admission under the existing flow rules.
`PushRead.active` includes the matching guarded head and revision.
`Job` tracks logical publication identity even after physical release.
`Nat` abstracts checked arithmetic. The model checks bounds on the cycle,
checkpoint and attempt.

**Unverified** areas include third-party proxies, in-place migration,
application durability, idempotency, fairness, arbitrary process and
network faults, memory consumption and progress under sustained load.
