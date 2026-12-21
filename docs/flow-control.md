# Subscription flow control

These rules extend the [delivery contract](specification.md).
Each Subscription has its own durable reservation count,
[shared reservation clock](specification.md#glossary) and pause decision.
They apply across all replicas, partitions and lanes of that Subscription.

## Limits

Set limits on a Subscription in `WHISTLE_NAMESPACES`. Use identical limits
on every replica. Treat changes as coordinated policy changes.

| Field | Omitted | Accepted values |
| --- | --- | --- |
| `max_in_flight` | 0 | Integer 0–512. Zero disables the additional concurrency limit. |
| `min_interval` | Disabled | Go duration from 1 ms through 24 h in whole milliseconds. |

Reject null and invalid values. The existing limit of one active attempt per
lane and partition still applies. Count every committed active attempt,
including lost replies and attempts awaiting expiry processing.

For Pull and Push, guard every reservation against the shared Subscription
state, including its absence. Initially the Subscription is running at
revision zero with no active attempts or time restriction.

1. When checking a ready or retrying head, settle it at message expiry
   even while paused. Either the lifecycle clock or the shared reservation
   clock can establish expiry. Apply the [TTL rules](delivery-policy.md#message-lifetime)
   before waiting for the retry due time. No new attempt consumes capacity.
2. For a live retry, wait until the lifecycle clock reaches its retry due
   time. A later reservation in another lane cannot make a live retry due.
3. Use the maximum of both clocks for admission. Wait while paused, at a
   positive concurrency limit or before `next_allowed_at`. Consume no
   attempt or retry budget while blocked.
4. In the reservation transaction increment the count, advance the shared
   reservation clock and set `next_allowed_at` to this reservation time plus
   `min_interval`, or zero when disabled. Equality permits the next reservation. Idle time
   earns no extra capacity. The spacing applies to reservation decisions.
   Network dispatch and external effects can occur later.
5. Decrement the count exactly once in the transaction closing that active
   attempt, including retries, dead letters and expiry. Extension, replay
   and expiry without an active attempt leave the count unchanged.

Use UTC Unix milliseconds. Fail closed on overflow, inconsistent state or
a failed guard. Reconcile uncertain commits before acting. Keep clocks
synchronized. A fast clock can delay later reservations.

## Inspection and pause

`GetSubscription(subscription)` returns the name, `paused`, control
`revision`, `max_in_flight`, `min_interval_millis` (zero when disabled),
`in_flight` and `next_allowed_at`. Allow the Topic publisher and the
Subscription's history reader, Pull consumer and operators.

Only a Subscription operator can call
`SetPaused(subscription, paused, expected_revision, operation_id)`.
Use a fresh ID of 1–256 visible ASCII characters per command. Authenticate
each call, including replays. Scope the ID to the Subscription.

- For a new ID, require the current control revision or return
  `FAILED_PRECONDITION`. Commit the flag, incremented revision and audit
  receipt together, even when the requested flag already matches.
  Delivery activity does not change the control revision.
- Return the Subscription, saved flag, new revision, server-derived actor,
  operation ID and recording time. Floor each new audit timestamp at the
  last reservation and the most recent control receipt. Control activity
  leaves reservation spacing unchanged. Keep the latest 64 successful commands
  per Subscription across restarts. A replay with the same actor, expected
  revision and flag returns its original receipt without changing current
  state. Conflicting use of a retained ID returns `ALREADY_EXISTS`.
  After eviction, the original expected revision is stale.
- A pause blocks new reservations, including retries and redrives. An
  already reserved attempt can dispatch, extend its Pull lease or finish.
  Publication, expiry and settlement continue. Resume preserves the
  count, retry due times and rate limit. Backlog during a pause can
  eventually cause publisher backpressure.
