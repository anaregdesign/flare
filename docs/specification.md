# Whistle external specification

This contract covers the [Protobuf API](../pb/proto/whistle/v1/whistle.proto),
[Go SDK](../sdk), [Server](../server) and [deployment](configuration.md).

The [v0.3 delivery decisions](delivery-plan.md) and the linked scheduling,
flow and delivery policy specifications are part of this contract.

## 1. Service boundary

Whistle is a general-purpose asynchronous Pub/Sub service alongside Flashlight.
Both use the public Hitch Direct SDK over mTLS. Whistle needs a dedicated
Keyspace, coordinator identity and no CDC. No Flashlight, SMTP, application
database or cloud provider participates in a Whistle transaction.

    Publisher → Whistle.Publish → Hitch atomic Apply → durable obligation
                                                       ↓ relay
    Hitch Topic partition → protected Group → Whistle delivery lease → Pull or Push
                                                 ↓
                            guarded result + history + settlement + optional DLQ
                                                 ↓
                                     Hitch ACK and eventual log trim

A Topic has one or more named Subscriptions. Each receives a released
publication independently. Each Subscription selects Pull or Push. Consumers
share its work. An ordered unit is one (Subscription, lane, partition).
The normal lane reads the source Topic. The redrive lane reads a separate
private Topic with exactly that Subscription as its sole Group. A lane
has at most one active attempt per partition. Append order holds within
each lane and partition. There is no ordering guarantee across them or by
publisher wall time. An explicit redrive is new work on its own lane.

Provision the routing table before traffic. Use the [Hitch Store image](../deploy/compose/compose.yaml)
and [SDK module](../go.mod) pinned for this release. Grant the Whistle
coordinator its [dedicated Keyspace](configuration.md#hitch-bootstrap) on
every Store. Use fixed partitions, unfiltered protected bootstrap Groups and
`retain_until_ack`. Use a unique private Topic per Subscription, with the
same partition count as its source. A requeued event can hash to a different
partition. Use disjoint names and operator-managed grants. Reject aliases,
missing Groups, mismatched grants/configuration, mutable policy overrides,
and any redrive Topic exposed as a publish target. Check the operator's
manifest against the provisioned policy and verify available live Group
fields using Inspect. Match the full bootstrap PolicyDigest because
Inspect alone cannot enumerate publisher grants, other Groups or CDC.
Pin the deployment history. A restore or topology migration requires a
coordinated stop, a new history namespace for new IDs, fencing of old
receipts and reconciliation of outstanding obligations and external effects.

[Hitch policy limits](https://github.com/anaregdesign/hitch/blob/v0.18.0/store/internal/messaging/policy.go)
apply to the whole cluster. Count other workloads, original Topics and
private Topics together against 64 Topics. A Topic supports at most 128
bootstrap Groups and 256 partitions. Each partition has at most 1,572,864
retained bytes. Provision room for the largest encoded event including
internal metadata. Refuse startup if a legal event could never fit. Bound
in-flight requests, worker concurrency, response sizes and page sizes.
Reserve separate admission for ACKs, recovery and operations. Authenticate
every RPC and require TLS outside literal loopback development. Grant
Publish per Topic, Pull/Ack/Nack per Pull Subscription, history reads per
Topic or Subscription, and operator actions separately. Reauthorize each
request including saved-result replays. Reject public Pull or ACK on Push
Subscriptions. Never expose private transport grants to callers.

## 2. Identities and data

Use the following logical fields for Protobuf/Connect and the Go SDK.
Push uses the Protobuf JSON representation of Delivery, with base64 bytes,
lowerCamelCase names and decimal strings for 64-bit integers.

| Record | Required fields | Semantics |
| --- | --- | --- |
| Message | `topic: string`, `id: string`, `data: bytes`, `not_before`, `expires_at` | Producer input. ID is scoped to the Topic during the deduplication window. |
| PublishResponse | `topic`, `id`, `publication_id`, `admitted_at`, `dedup_expires_at`, `duplicate: bool` | Durable source decision. Relay, delivery and completion may still be pending. |
| Origin | `event_id: bytes`, `partition: uint32`, `offset: uint64`, `published_at`, `appended_at` | Original Hitch event, transport publication time and partition append time. Stable across fan-out, retry and redrive. Available after relay is observed. |
| Delivery | `message`, `publication_id`, `origin`, `subscription`, `lane`, `transport_event_id`, `partition`, `offset`, `cycle`, `attempt`, `delivery_id`, `deadline`, `push_deadline` | Current transport and attempt plus original identity. No ACK credential. |
| Receipt | `subscription`, `lane`, `partition`, `consumer`, `publication_id`, `cycle`, `delivery_id`, `ack_token: bytes` | Whistle capability scoped to one active Pull attempt. Pass back unchanged. |
| Attempt history | `publication_id`, `origin`, `subscription`, `lane`, current transport coordinates, `cycle`, `attempt`, `delivery_id`, `mode`, `reserved_at`, `deadline`, outcome, optional `finished_at`, `reason_code`, `http_status`, `retry_at`, `lease_extended` | An open reservation is visible before dispatch. An immutable closing record supplies the outcome. |
| DeadLetter | `dead_letter_id`, `publication_id`, `subscription`, `cycle`, `origin`, final delivery reference, `failed_at`, `reason_code`, `revision`, state | The unresolved entry also owns a durable copy or reference to the immutable Message. Metadata lists omit the body. |
| Operator action | `dead_letter_id`, `expected_revision`, `operation_id`, action, reason code, authenticated actor, decision time | Durable, scoped and auditable. Server derives actor and time. |

Use lane NORMAL or REDRIVE and mode PULL or PUSH. Reject unspecified values.
Encode opaque publication, delivery, operation and dead-letter IDs as bounded
ASCII strings (1–256 bytes). Use collision-free length-prefixed tuples or
fixed-width binary components encoded in unpadded base64url. A NUL delimiter
is also unambiguous between canonical IDs whose grammars exclude NUL. The operator
supplies operation IDs. Event IDs are 32-byte values, revision is a
monotonically increasing uint64 per lifecycle, attempt is uint32 and
timestamps are int64. A revision and a Hitch KV precondition are distinct.
History uses the logical revision. Check both before changing a row.

Message also accepts optional strings `source`, `type`, `content_type`,
`correlation_id`, `causation_id` and `traceparent`, plus an `attributes`
string map. Treat them as untrusted. Use correlation for a workflow,
causation for a predecessor reference and traceparent for tracing. Do not
derive authorization or retry behavior from these fields. Topic, Message ID,
Subscription and Consumer use the Hitch grammar
`[0-9A-Za-z][0-9A-Za-z._/-]{0,63}`. Require 1 to 262,144 data bytes and at
most 16 KiB of other encoded Message bytes, including framing. Reject
unknown fields. Bound the internal transport envelope to 320 KiB and the
encoded public single-message request or response to 512 KiB. The byte
limit also applies to pages. Choose the largest positive page prefix that
fits. Do not split a single record.

- The server allocates a unique opaque `publication_id` for each accepted
  publication. Encode history namespace, bucket and serial injectively.
  The 32-byte Hitch Event ID becomes known asynchronously. Store both
  references. The Whistle decision clock supplies admitted_at, Hitch
  SourceUnixMillis supplies published_at and AcceptedUnixMillis supplies
  appended_at. Treat the last two as observations, never as expiry clocks.
  On the normal lane the transport and origin coordinates match.
- The original cycle is 0. Each successful redrive increments it exactly
  once. Attempts start at 1 in every cycle. A fresh `delivery_id` identifies
  one durable reservation across lost replies. Scope it by publication,
  Subscription, cycle and attempt. Never reuse one for another attempt.
  Each dead-letter ID uniquely encodes publication, Subscription and cycle.
- External times are UTC Unix milliseconds. All elapsed durations below are
  fixed SI seconds, independent of calendar time. Offset and cycle counters
  are unsigned 64-bit. Fail closed on overflow. Default-policy Lean examples use seconds.
  The scheduling, retry, flow and settlement projections use milliseconds.
  All use unbounded natural counters.

## 3. Publish and deduplication

For a fixed `(topic, id)`, the deduplication window is exactly
`[admitted_at, admitted_at + 604800 seconds)`. No operation extends it.
Compute a SHA-256 digest of all immutable producer fields, including metadata and
payload, using deterministic serialization of the validated Message with
fixed field ordering, normalized omitted defaults and sorted map keys.
Exclude transport and server-generated fields. Pin the codec for the lifetime
of the Keyspace. Keep independent bucket clocks and serials, with stable
routing by the high byte of SHA-256 of an unambiguous length-prefixed key.

| Observed slot | Decision | Durable effect |
| --- | --- | --- |
| Absent or expired | Accepted, new publication ID | One guarded Apply replaces the slot, increments the serial, creates the descriptor and either stages future work or emits one Hitch Publication. |
| Live, same digest | Duplicate success | Return the original ID and times. No new obligation. |
| Live, different digest | ALREADY_EXISTS | Preserve the original decision. |

Gate the bucket clock and slot on the same observed revisions, including
absence. A collector removes an expired slot only if its expected publication
ID and revision still match. Do not delete a newer slot, delivery, history
or DLQ entry. A retried Publish at the exact boundary can create a new
publication even if the old event is still being processed. This is independent
of GC timing. Use a fresh producer ID for each intended new event. Never
automatically retry an ambiguous Publish beyond its window. For an unknown
outcome reconcile the prepared Hitch operation and the original key.
Within the window a client may retry the identical Message. A late duplicate
business request needs an application-level idempotency key.

The publication descriptor records the intended Subscriptions, acceptance
time and opaque identity. It survives expiry of the dedup slot. Record the
original Event ID to publication mapping under a guarded first observation.
The index and descriptor live until the last Subscription history has expired.
Each lifecycle clock starts at or after the release clock. A fresh
Keyspace starts all serials at zero. The first accepted serial is one. A guarded duplicate or conflict decision
may advance the bucket clock but never changes the ID, serial or deadline.
Never confuse a reused producer ID with a lookup of old delivery history.

### Periodic publication

A source Topic may enable one periodic producer through
[`tick_interval`](configuration.md#periodic-ticks). Omission disables it.
For a positive whole-second interval `n` from 1 through 86,400 and a UTC
sample in Unix seconds, let `s = floor(sample / n) * n`. Each replica
attempts the current slot at startup and on observing a later slot. It
keeps at most one call in flight per enabled Topic with a five-second
context budget. Recompute the slot after each call. Skip missed slots
and wait for a later slot after a failed or unconfirmed call. In-process
clock rollback cannot move that producer to an earlier slot.

Use the configured Topic's publisher grant and the ordinary guarded
Publish decision. The Message ID is `whistle.tick.v1/<n>/<s>` in canonical
decimal. Set `source` to `whistle`, `type` to `whistle.tick.v1`, and
`content_type` to `application/json`. Encode data as the UTF-8 bytes of
`{"interval_seconds":<n>,"slot_start_ms":<s times 1000>}` in that order,
without whitespace. Leave all other producer metadata unset. On enabled
Topics reject external Publish IDs beginning with `whistle.tick.v1/` as
INVALID_ARGUMENT. The prefix and metadata confer no authority.

The same Topic, interval and slot give identical producer inputs across
replicas and restarts. The normal seven-day deduplication window applies.
Tick production is best effort. Once accepted, a tick has all the delivery,
history and retention obligations of any other publication. Timer settings
do not change the transport topology. A receiver must tolerate missed,
repeated and late wake-ups and maintain its own durable work schedule.
Whistle has no access to application records or business deadlines.

Scheduled messages follow [the guarded release protocol](scheduling.md).

## 4. Delivery and completion

Released work starts awaiting relay. Apply the [admission gate](flow-control.md)
and [delivery policy](delivery-policy.md) at each head.
When a protected Group presents its head, check the durable settled prefix
and bind that head to its immutable source. Record the active payload in KV
before relying on it for retry or recovery. A missing, malformed or mismatched
identity stops processing without advancing the cursor. Re-reading the same
head cannot create another active row. Preserve the same history across
every cycle. The following transitions are guarded by scope, exact current
revision, cycle, phase and attempt identity.

| Current state | Input | Atomic result |
| --- | --- | --- |
| Ready or retrying at message expiry | TTL check | Settle as TTL_EXPIRED without another reservation, including during pause. |
| Live, due and admitted | Reserve | Issue a unique lease, increment attempt and append a reservation before sending bytes. |
| Active before deadline | Matching Pull Ack or timely Push HTTP 200–299 | Append success, settle this offset and release Whistle's payload reference. |
| Active before deadline | Matching Nack, HTTP non-2xx, or transport failure | Close once. Retry after the delay below or enter DLQ at the configured limit. |
| Active at or after deadline | Expiry worker | Close once as unknown outcome. Resolve elapsed TTL first, otherwise apply the same retry budget. |
| Active | Wrong receipt, mode, owner, cycle, expired client response, or early expiry worker | Reject without closing or consuming a new attempt. |
| Held in DLQ | Authorized Redrive before message expiry | Audit and enqueue exactly one new cycle to the private Topic. |
| Held in DLQ | Authorized Discard | Audit, resolve as discarded and release the payload reference. |
| Queued for redrive | Matching private transport arrival | Bind the new transport, preserve origin and start the new cycle ready with zero attempts. |

Every contender creates a fresh private random nonce before reservation.
Bind the worker and nonce verifier to the winning revision. Only the original
winning invocation may dispatch once after confirming its own still-live
reservation. Matching a public attempt number or delivery ID alone is
insufficient after an ambiguous Apply. A loser or restarted worker cannot
dispatch from that reservation. Disable automatic transport retries. A late
external effect remains possible even if an invocation checks immediately
before sending.

A reservation starts a **30-second Whistle lease** capped by message expiry.
The lease includes dispatch, processing and settlement. Only the active
Pull owner can request a bounded [extension](delivery-policy.md#pull-extension). Only the server can expire it.
A disconnect does not establish failure. Once an attempt is reserved, loss
of the worker or an uncertain send consumes that attempt at expiry. A
confirmed transport failure can close early with unknown external outcome.
The history distinguishes receiver rejection, transport uncertainty and
expiry. A storage error or an unconfirmed reservation never authorizes a
second dispatch. Reconcile by revision and delivery ID. After restart leave
an active reservation alone until its result or expiry. Recovery scans durable
due and expiry indexes in bounded batches, including when no subscriber polls.

By default failures 1–4 set a durable retry due time of 1, 2, 4 or 8 seconds
respectively after the decision. A worker must wait until due. Close the
last allowed failure of a live message as a dead letter in the **same KV transaction** as the attempt outcome,
open entry, payload retention, index and settled prefix. Record the failure
and DLQ transition as one closure with one new history revision. There is
no further attempt in that cycle. If persistence is unavailable, keep the head protected,
back off internally and reconcile. A critical resource error cannot become
a false ACK. Reserve capacity for recovery and impose backpressure on new
publishes when exhausted.

### Pull

`Pull(subscription, lane, partition, consumer)` waits at most 15 seconds
and returns either an empty result or a Delivery and its Receipt. Clients
poll both lanes to receive redrives. No reservation is created without a
live Pull request. A due scan only makes Pull work eligible and can close
expired attempts. Use stable, distinct live Consumer IDs.

After a local bind commits, the Server can wake a waiting Pull for that
Subscription, lane and partition. Notifications are hints. Periodic checks
cover remote binds and missed signals. For a retry, the Server can use the
remaining delay on the current head to schedule its next check. Every wake
requires a fresh guarded reservation before delivery. No wait extends the
original poll budget.

No second Pull can reclaim an outstanding attempt. The receipt contains a
fresh 32-byte secret distinct from the native Hitch token. Keep a bound
verifier only in protected state. Exclude it from history and logs.
Retain the protected verifier and request fingerprint for saved-result
reads until history expiry. Bind each to actor and scope.

`Ack(receipt)` follows durable processing. `Nack(receipt, reason_code)`
reports a failed attempt. Return disposition, settled prefix at that
decision, and retry time or dead-letter reference when applicable. Repeating
an identical, authenticated, already-recorded decision returns the saved
result while history exists, including after its lease expires. It cannot
mutate state. Reject a conflicting or stale decision. An expired attempt
without a prior successful decision cannot be acknowledged. Lost replies
are reconciled against the recorded outcome. Unknown outcomes are never
proof that no effect occurred.

### Push

POST Delivery to a fixed HTTPS URL with an endpoint-specific bearer or
Google ID token for its configured audience. Do not follow redirects.
Only literal loopback development endpoints may use HTTP. Bound each
request to the remaining lease and a configured 1–20 seconds, default 10.
A 2xx observed before push_deadline permits settlement only while the lease is valid. No receiver
response can bypass the KV decision. Never put Whistle receipts in the body.

## 5. Durable history and physical ACK

Use a native Subscribe credit of one event, MaxInFlight of one range and a
byte credit covering the largest legal frame. ACK the complete range. Whistle
instances use unique native Consumer identities independent of public
Consumers. Never forward a native receipt. Never use native Nack or allow
an administrative seek or a second writer on a managed route.

The authoritative state is Whistle KV. The Hitch Group holds the unretired
suffix. Only Whistle holds the native token. Its assignment and 30-second
native deadline are independent of the Whistle lease. A native lease change
does not cancel an active application attempt. A new owner re-reads the same
KV state and cannot reissue that attempt.

Maintain one permanent `settled_next` per physical scope, starting at 0
on a fresh log. A native delivery below it is cleanup only, even after
history GC. At equality, use a guarded transaction to bind the original head or match
the queued redrive cycle. Never open a missing row from a private Topic. A gap
above it requires a fresh consistent observation and then a stop if unresolved.
Success, durable TTL expiry or a complete DLQ decision at the head advances it by exactly one.
Retry, operator actions and GC never advance it. A worker must revalidate
the prefix and KV binding to the same head on every application decision.
A live result requires the Whistle lease holder. Only the expiry worker may
close without that holder after expiry.
The current native assignment is checked for transport cleanup only.
No storage of a secret in the audit trail is needed for cleanup.

After and only after confirmed settlement, ACK the native range. If the
native token expired or the ACK reply was lost, inspect progress and reacquire
as needed. Suppress any repeat of the settled work and retire the same offset
with a live token. Full payload protection and durable disposition precede
reclamation. A terminal event on the normal lane might still be in the DLQ
or in a redrive cycle. Treating all retired offsets as successes would be wrong.

| Failure point | Recovery rule |
| --- | --- |
| Before or during reservation | Inspect exact head and revision. No dispatch until committed, never resend an ambiguous invocation for that reservation. |
| Receiver applied effect but reply was lost | Mark unknown. A later attempt can repeat the effect. |
| Whistle Apply result uncertain | Resolve the exact operation or observe its unique durable decision. Never guess, advance or submit a conflicting result. |
| Settlement committed before native ACK | Read the persisted prefix, suppress external delivery and finish native cleanup. |
| Redrive committed before relay | The protected publication obligation and queued row survive. Recover by operation ID. |
| GC races with an old worker | Require observed state and prefix. Reject stale writes. A removed row never reopens from an old transport replay. |

Hitch's [native quarantine](https://github.com/anaregdesign/hitch/blob/v0.18.0/docs/design/subscriptions.md)
holds a single failure per Group partition. A second poison event can block
the head. AckWithEffects requires anchor-shard locality and forbids a new
Publication. Whistle uses multiple durable DLQ records, guarded ordinary Apply
transactions and post-commit native cleanup. There is no assumed atomic
transaction across these two steps. Keep all checks and mutations in a
single decision within Hitch limits (128 combined, 512 KiB per value,
4 MiB encoded request). Check point revisions and absence for every
preimage. Split physical GC into batches only after logical expiry. History
records and indexes are separate keys, never a growing blob in the head.

## 6. Query and operator contract

| RPC | Result and access |
| --- | --- |
| `LookupPublish(topic, id)` | Publisher lookup of the live seven-day admission decision. |
| `CancelScheduled(publication_id)` | Topic publisher, before promotion only. |
| `GetSubscription(subscription)` | Scoped readers inspect the shared admission gate. |
| `SetPaused(subscription, paused, expected_revision, operation_id)` | Subscription operator CAS with saved replay and bounded audit. |
| `ExtendLease(receipt, deadline)` | Pull owner, absolute deadline up to five minutes from reservation and no later than TTL. |
| `GetProgress(subscription, lane, partition)` | Publisher or corresponding subscriber reader. Report partition count, Hitch next and end offsets, settled_next, active attempt, retry due time and physical oldest pending age (may include cleanup lag). |
| `GetEvent(oneof publication_id, original_event_id)` | Topic publisher or scoped history reader. Use exactly one ID. Publication lookup works from acceptance. An original Event ID is searchable after binding, otherwise NOT_FOUND. A private transport ID is not a lookup key. Return origin when bound, dedup expiry, schedule bounds, cancellation metadata and visible current Subscription states. |
| `ListDeliveryHistory(publication_id, subscription, page_size, page_token)` | Authorized reader. Return reservation, extension, closure, DLQ, redrive, arrival and discard records in ascending per-entry revision order. |
| `ListDeadLetters(subscription, page_size, page_token)` | Subscription operator. List unresolved metadata in stable (failure time, ID) key order. |
| `GetDeadLetter(dead_letter_id)` | Operator. Return metadata and current revision. Separate payload-read grant required for body access. |
| `Redrive(dead_letter_id, expected_revision, operation_id, reason_code)` | Subscription operator. Return recorded action and queued cycle. |
| `Discard(dead_letter_id, expected_revision, operation_id, reason_code)` | Subscription operator with discard grant. Irreversible, audited action. Return recorded disposition. |

GetProgress reads one partition, with fresh checks around the read to
avoid mixing revisions. For a consistent cut require
`hitch_next ≤ settled_next ≤ end_offset`. The difference between settled
and Hitch next is at most one. `end_offset - settled_next` counts unfinished
appended events in this lane. It excludes pre-relay obligations and DLQ
entries already taken out of the lane. Report cleanup lag separately.
A Subscription may have several independent unresolved DLQ entries.

Each DLQ operator command is bound to the authenticated actor, action, reason,
entry, expected revision and unique operation ID within that entry.
Validate exact open state and cycle by CAS. Concurrent redrive and discard
are mutually exclusive. An exact replay returns the committed result while
retained, a changed command cannot reuse the same operation ID, and a stale
revision cannot act on a later cycle. Retain the original record when it
leaves the open index. A redrive atomically commits an immutable action
record, increments the cycle, resets attempts and emits the original
immutable contents to the private Topic with its new cycle and original
identity. Bind the Hitch Publication to the same lifecycle key mutated
by this Apply. Immediate Publish or later promotion binds to the descriptor key. The original Topic and its other Groups are untouched. Do not
rewind any offset. Validate the queued cycle and payload before admitting
the new transport. Repeated failure produces a distinct open entry.

History is append-only until expiry. A reserved attempt is evidence of
permission to deliver, never proof that a handler ran. Outcomes distinguish
ACK, explicit NACK, HTTP rejection with numeric status, transport unknown,
lease timeout, DLQ and operator decisions. Exclude credentials, tokens,
payloads, raw headers, URLs, exception bodies and arbitrary error strings.
Accept only RETRY_REQUESTED, DEPENDENCY_FAILURE or INVALID_DATA from
Pull Nack, REMEDIATED or RETRY_APPROVED for Redrive, and DUPLICATE,
OBSOLETE or UNPROCESSABLE for Discard. Derive HTTP_REJECTED,
TRANSPORT_UNKNOWN and LEASE_EXPIRED on the server. All failure codes
consume one attempt, including INVALID_DATA. No code bypasses the budget.

Use 50 records by default,
1–100 per page, and cap encoded bytes. Bind opaque authenticated page
tokens to access scope, query and last key. Reauthorize each request.
Include the continuation token in the encoded page budget when more
records remain. Pin a history high-water revision at the first page. Return a stale-page
error if history expires between pages. Live DLQ pages may reflect concurrent
changes. GetEvent lists independently observed states, with their revisions.
There is no cross-subscription snapshot. A bind racing the query can
supply the publication Origin while a Subscription still shows its earlier
awaiting-relay state.

Use INVALID_ARGUMENT for malformed inputs or unsupported enum values,
UNAUTHENTICATED for missing credentials and PERMISSION_DENIED for denied
operations. Use FAILED_PRECONDITION for stale attempts, invalid page state
and wrong lifecycle state, ABORTED for a lost revision race, NOT_FOUND
for an unknown or expired identity, and ALREADY_EXISTS for conflicting
ID reuse. Retryable capacity and outage failures are RESOURCE_EXHAUSTED
and UNAVAILABLE. Return UNKNOWN when the commit outcome cannot be
established. A client-side timeout can also mask a commit.

## 7. Time, retention and safety assumptions

| State | Lifetime |
| --- | --- |
| Dedup slot | Exactly 7 days from Whistle admission, independent of delivery and history. |
| Scheduled, awaiting relay, active, retrying, queued or held | Retain pending work until resolution. An optional message TTL prevents new delivery and settles elapsed heads. |
| Open DLQ | Preserve payload and all prior cycles until authorized action. No implicit discard. |
| Success, cancellation, TTL expiry or discard | Release the application payload reference immediately. Preserve all cycles of metadata and saved decisions for the affected Subscription for 30 days (2,592,000 seconds) from that final resolution. |
| Settlement and ID allocation | Keep permanent per-scope prefixes, bucket serials and clock floors through ordinary GC. |

The end of each retention interval is exclusive. Enforce history expiry on
all reads, saved replies, indexes and page tokens even if the sweeper is
behind. Do not make an expired history visible again after a clock rollback.
Persist clock advances used to observe expiry or logical tombstones. At
the history boundary remove logical visibility with a guarded transition. Expired
history lookups return NOT_FOUND. Mark the Subscription expired in the
shared descriptor until the last history expires, then remove the shared
lookup references. GC cannot remove an active or held row, change a cursor,
delete another publication or affect its redrive. Physical reclamation,
Hitch log trim, MVCC and backup expiry are separate from logical retention.
Long outages and unbounded redrive cycles can consume storage. Monitor
oldest pending age, backlog, open DLQ, disk, cleanup lag and GC lag.

Use trusted service UTC and persisted nondecreasing clock floors within
the guarded decision domains (publish bucket, schedule, Subscription and delivery lifecycle).
Use the maximum of the saved floor and observed time. A deadline is tested
at guarded decision time and a late commit response does not change the
stored decision. Validate revisions and re-evaluate time on a new attempt
after contention. The SDK has no wall-clock predicate evaluated at commit.
A fast clock can shorten real elapsed time. Stop issuing time-sensitive
decisions on known clock faults. Apply, ACK and operator errors with uncertain
outcomes must never be blindly replayed as new operations.

The delivery contract is bounded retry with durable dead lettering.
Under a stable quorum, sufficient capacity, available consumers and fair
retries, eligible work is attempted until confirmed, expired or dead-lettered, provided that admission resumes.
Crashes can exhaust reservations without any successful handler invocation.
The same external effect can also occur more than once. Deduplicate external
effects by application key or by (publication ID, Subscription), consistently
across retries and redrives. A reused producer ID alone is insufficient
across windows. Keep a source outbox if an application change must reliably
produce a publication. Whistle cannot atomically commit SMTP or cloud effects.

## 8. Operational metrics

A dedicated mounted bearer credential enables [Prometheus](metrics.md) on
the API listener. Keep scrapes independent of RPC admission, transport
cleanup and storage access. Sample shared progress with bounded work and
report its observation time. Limit labels to configured resources, methods,
pools, indexes and fixed result classes. Exclude message and operation IDs,
tokens, payloads, URLs, consumer names and error text.

Record RPC results separately from confirmed lifecycle changes. A saved
settlement or operator response cannot add a second transition. Metrics
are process-local observations. Durable state and history remain authoritative
across crashes, sampling delays and lost replies.

## 9. Subscriber examples and exit criteria

A private [Cloud Run service](https://docs.cloud.google.com/run/docs/authenticating/service-to-service)
can accept an authenticated Push and invoke the
[Jobs API](https://docs.cloud.google.com/run/docs/reference/rest/v2/projects.locations.jobs/run)
for a configured Job. Accepting its Operation and completing that Job are
different outcomes. A 2xx here acknowledges dispatch. A Flint-style
subscriber can instead resolve a safe work reference, check eligibility
and invoke an SMTP client. Both are examples outside the broker.

Before release, verify Go and schema conformance, replay after restart,
private Push authentication, fan-out, concurrent ACK/NACK/timeout races,
multiple simultaneous DLQ entries, redrive isolation, ambiguous Apply and
native ACK, stale cleanup after both GC boundaries, role checks and
pagination. Exercise the public SDK against three real Hitch voters.
Require Lean and Go checks in CI and verify the tagged consumer and image.
[Verification scope](verification.md)
