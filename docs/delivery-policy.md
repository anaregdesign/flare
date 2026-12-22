# Delivery policy

These rules extend the [publication and delivery contract](specification.md).
Use the [contract glossary](specification.md#glossary).
All deadlines are exclusive UTC Unix milliseconds. Use the guarded decision
clock for admission and lifecycle changes. Check arithmetic for overflow.

## Retry by Subscription

In `WHISTLE_NAMESPACES`, each Subscription may supply a `retry` object. Apply
defaults to omitted fields independently. Reject null, out-of-range values,
fractional milliseconds and a maximum below the initial delay.

| Field | Default | Accepted values |
| --- | --- | --- |
| `max_attempts` | 5 | Integer 1–32, counting failures in each cycle |
| `initial_backoff` | `"1s"` | Go duration from 1 ms through 24 h |
| `max_backoff` | `"8s"` | Go duration from `initial_backoff` through 24 h |
| `multiplier` | 2 | Integer 1–16 |
| `jitter` | `false` | Boolean |

[Push Continue](push-continue.md) uses a separate continuation limit on
the Subscription. It preserves the failure count and never extends a
message lifetime. Without Continue, each unsuccessful attempt of a live
message spends one failure.

For failure 1 the base delay is `initial_backoff`. For each later failure
multiply the previous **base** by `multiplier` and cap at `max_backoff`.
With jitter enabled, sample an integer millisecond delay from
`[ceil(base / 2), base]`. Otherwise use the base. Persist the resulting
retry due time with the closing decision. A restart, duplicate response or
another replica must use that saved time. On the last failure, enter the
DLQ atomically. With the defaults, retries follow 1, 2, 4 and 8 seconds
after each of the first four failures.

## Message lifetime

`Message.expires_at` is immutable and participates in the producer digest.
Zero means no expiry. Apply the [admission rules](scheduling.md#admission-and-lookup)
before release. An identical live replay returns the original publication
decision even after message expiry.

For each Subscription, cap the initial 30-second lease and every extension
at message expiry. Check expiry before dispatch and before any guarded
success, failure or further reservation. At or after expiry, resolve an
unsettled head as `STATE_TTL_EXPIRED` even if the attempt budget would
otherwise be exhausted. Record the outcome, release the payload reference
and settle the offset atomically before native ACK. Apply this rule to
both lanes, including a head first observed after message expiry. Cap the
retry due time at message expiry. When checking a reservation, the shared
reservation clock can establish message expiry even while the lifecycle
clock is behind. A live retry still waits for its retry due time on the
lifecycle clock. See the [decision order](flow-control.md#limits).

Keep resolved history for 30 days. `STATE_EXPIRED` refers to history expiry. An already open dead letter keeps its payload after
message expiry. Reject a new Redrive at or after expiry, allow authorized
Discard and preserve recorded operator decisions. A redrive authorized
before expiry retains the original deadline.

## Push deadline

At dispatch set `Delivery.push_deadline` to the earlier of the lease
deadline and the send start plus the configured HTTP timeout. Bound the
request by it. Pull leaves this field zero. A Push success requires a
2xx response observed by the sender strictly before `push_deadline` and
a guarded decision strictly before `Delivery.deadline`. Use the send start as a floor for the response
time and carry that observation forward as a floor for the guarded close,
even if the local clock regresses. A late response cannot confirm delivery. A timeout leaves the external effect uncertain.

Measure the configured HTTP timeout with a monotonic clock from the start
of dispatch, including request encoding. The request also ends at the
earlier of `push_deadline` and exhaustion of the
[Push settlement budget](specification.md#glossary). The sender may use
the remaining lease after the request ends to record the observed Push
outcome. A confirmed conflict permits a new [guarded settlement](specification.md#push)
of that outcome within the same budget. Never send the request again to
resolve a storage conflict.

## Pull extension

`ExtendLease(receipt, deadline)` uses an absolute positive deadline. Check
the authenticated Pull owner, exact active attempt and unexpired lease
on every call. Reject targets beyond five minutes from the original
reservation or beyond message expiry. Return the later of the current
and requested deadlines. A request already covered by a live lease is a
read with no new history revision.

For an increase, persist the deadline and update the expiry index in the
same guarded decision. Keep the original receipt, reservation time, attempt
number and retry budget. Expiry workers recheck the current attempt and
deadline. A stale index entry cannot expire a renewed lease. No extension
can reopen a closed or expired attempt or renew a native Hitch assignment.
