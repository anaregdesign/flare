# Scheduled publication

This section of the [Whistle contract](specification.md) covers one-shot
publication under [Issue #22](https://github.com/anaregdesign/whistle/issues/22).
Use the [contract glossary](specification.md#glossary).
All times are UTC Unix milliseconds. Decisions use the maximum of trusted
service time and the persisted clock floor for the decision.

## Admission and lookup

`Message.not_before` is inclusive and `Message.expires_at` is exclusive.
Both are signed 64-bit integers. Zero omits the respective bound. Reject
negative values. Include both fields in the immutable Message digest.

After validation and Topic publisher authorization, check the seven-day
dedup slot **before** testing current eligibility. An identical live replay
returns the original publication ID and admission times with `duplicate=true`,
even after cancellation or message expiry. Different content in a live slot
returns `ALREADY_EXISTS`. For a new admission reject a nonzero
`expires_at` at or before either `not_before` or the decision time with
`INVALID_ARGUMENT`.

Only the Topic publisher can call `LookupPublish(topic, id)`. Return the
same `PublishResponse` as an identical live replay. An absent or expired
slot returns `NOT_FOUND`. If a lookup first observes expiry, guard the
bucket and slot and persist the advanced bucket clock before returning
that result. A clock rollback cannot restore a slot. Never extend the
window. An ID reused after seven days can refer to a new publication
while the original is still scheduled. Keep the original `publication_id`
for status and cancellation.

## Release and cancellation

For work due now, admission emits one Hitch Publication as usual. For
future work the same guarded admission stores the descriptor, raw
deterministic Message bytes and a due index entry keyed by time and
publication ID. It emits no Hitch Publication and occupies no partition
offset. Later work can proceed. No ordering by admission time or exact
execution time is guaranteed.

A bounded sweep checks the current descriptor, due key and payload
against the original publication ID. At or after `not_before`, while
the TTL is live, one guarded Apply changes the descriptor to awaiting
relay, emits one Hitch Publication bound to that descriptor, and
removes the staged payload and due key. Pass the original expiry
and a clock floor at least as recent as release to each bound lifecycle.
An ambiguous commit requires reconciliation. A stale sweep cannot emit
another publication.

Only the Topic publisher can call `CancelScheduled(publication_id)`.
Cancellation can win after the due time if promotion has not committed.
Guard the same pending descriptor, remove the body and due key, and
record `STATE_CANCELED`, the publication ID, decision time and server-derived
actor `publisher`. Return the saved result on authorized replay. Reject
an already released or TTL-expired publication with `FAILED_PRECONDITION`.
An unknown or collected ID returns `NOT_FOUND`.

At or after a pending publication's TTL, expiry takes precedence over
both promotion and cancellation. A sweep, cancellation or status/history
read that observes this boundary must resolve it as `STATE_TTL_EXPIRED`
and remove the body and due key without emitting a publication. Once
released, the [delivery rules](specification.md#4-delivery-and-completion)
govern TTL independently per Subscription.

## Visibility and retention

`GetEvent` reports the bounds, cancellation time and actor when present,
and the current state for each authorized Subscription. Until release,
all share `STATE_SCHEDULED`, `STATE_CANCELED` or `STATE_TTL_EXPIRED`.
There is no Origin or attempt history before relay. Pre-release cancellation
and message expiry retain the descriptor and saved decision for 30 days
from the terminal decision. Remove logical visibility at the exclusive
boundary, even on reads that race physical cleanup. Return `NOT_FOUND`
afterward. `STATE_EXPIRED` denotes history expiry for a Subscription
whose peers may still be visible.
