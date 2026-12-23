# Whistle service contract

## Scope

Whistle delivers messages from a Topic to its Subscriptions by Pull or Push. The application decides who may submit or consume a job.

[Issue #41](https://github.com/anaregdesign/whistle/issues/41) tracks the authentication change and documentation checks.

Every operation names a [Namespace](namespace.md). A single endpoint can serve
the same Topic and Subscription names across independent histories.

## Common glossary

The [Go SDK glossary](../sdks/go/contract.md#glossary) defines Client,
Direct, Remote and trusted host. The [environment](environment.md) defines
the product prefix and setting scope. [Authentication](authentication.md#glossary)
defines the application identity and grant. [Prometheus](prometheus.md)
defines handler and admission measurements. The [hosting glossary](hosting.md#glossary) covers shared listeners and readiness. The [delivery glossary](#glossary) covers product terms. The [Continue glossary](push-continue.md#glossary) defines checkpoints and failure counts.

## Requirements

| IDs | Contract | Responsibility |
| --- | --- | --- |
| GO-01 to GO-06 | [Go SDK](../sdks/go/contract.md) | Bind the caller and execution route. Share behavior across Direct and Remote. |
| WH-CONT-01 to WH-CONT-04 | [Push Continue](push-continue.md) | Keep one publication through bounded units of durable subscriber progress. |
| WH-CAP-01 to WH-CAP-03 | [Registration and live membership](scaling.md) | Bound registration and preserve history and ownership. |
| WH-RUN-01 to WH-RUN-03 | [Registration and live membership](scaling.md) | Bound registration and preserve history and ownership. |
| WH-MANY-01 to WH-MANY-04 | [Event-driven delivery](receiver.md) | Bound frame credit, park slow members and recover from stale ownership. |
| WH-HO-01 to WH-HO-04 | [Assignment handoff](handoff.md) | Release after drain, wait for ownership and request an acquisition Tick. |
| WH-NS-01 to WH-NS-05 | [Namespaces](namespace.md) | Bind clients, derive storage, isolate histories and schedule bounded workers. |
| WH-EVT-01 to WH-EVT-06 | [Worker scheduling and RPC-only replicas](hosting.md) | Keep per-prefix recovery, shared Push admission, cursor reads and role-selected sampling separate. |
| WH-HOST-01 to WH-HOST-06 | [Hosting](hosting.md) | Reuse the Server configuration and supervise delivery on a shared listener. |
| CFG-01 to CFG-07 | [Environment](environment.md) | Load and validate the command settings before startup. |
| AUTH-01 to AUTH-03 | [Authentication](authentication.md) | Bind one verified URI SAN to exact grants. Leave user authorization to the application. |
| MET-01 to MET-04 | [Prometheus](prometheus.md) | Prefix product metrics and separate RPC observations from admission. |
| OPS-01 to OPS-02 | [Health probes](prometheus.md#health-probes) | Check liveness and readiness on the private HTTP listener. |
| DOC-01 to DOC-03 | [Verification](verification.md) | Keep the contract, checks and README navigable in the same order across products. |

## Accepted and rejected examples

- **Accepted** — A publisher submits a job to its Topic. A worker pulls from its assigned Subscription.
- **Rejected** — A history reader cannot settle a delivery. An outbound Push bearer cannot authenticate an incoming RPC.

See the [identity examples](authentication.md#accepted-and-rejected-examples)
for missing credentials and ambiguous names.

## Verification

The [verification record](verification.md) maps the requirements to Lean
claims, executable tests, assumptions and remaining limits.

## Provisioning

Provision empty Keyspaces, the full cluster policy and [client URI grants](authentication.md).
Use the [generated reference](configuration.md) for settings and [Prometheus](prometheus.md) for probes.

## Product contract

This contract covers the [Protobuf API](../pb/proto/whistle/v1/whistle.proto),
[Go SDK](../sdks/go/contract.md), [Node.js SDK](../sdks/node), [Server](../server), [environment contract](environment.md) and [deployment](configuration.md).

The [v0.3 delivery decisions](delivery-plan.md) and the linked scheduling,
flow and delivery policy specifications are part of this contract.

## Glossary

These terms apply to delivery, retention and pagination in sections 4–7
and in the linked policy documents. Times are UTC Unix milliseconds
unless a duration is specified. Capitalized RPC names and wire fields
retain the spellings in the [schema](../pb/proto/whistle/v1/whistle.proto).

| ID | Term | Meaning | Lean and Go |
| --- | --- | --- | --- |
| W01 | message expiry | Exclusive `Message.expires_at` (TTL). Zero disables this bound. An elapsed head settles as `STATE_TTL_EXPIRED`. | `DeliveryPolicy.Live`, `lifecycle.TTL` |
| W02 | history expiry | Exclusive end of 30 days from final resolution. A removed Subscription history can appear as `STATE_EXPIRED` alongside a retained peer. | `History.collect`, `lifecycle.Expires`, `descriptor.HistoryEnd` |
| W03 | lease deadline | Exclusive end of one Whistle attempt. Capped by message expiry. | `DeliveryPolicy.extend`, `lifecycle.Deadline` |
| W04 | lifecycle clock | Maximum of the current service time and the persisted decision time of one publication and Subscription, subject to any later observation carried by the decision. | `Settlement.checkIdle` input `now`, `lifecycle.Clock` |
| W05 | shared reservation clock | Last committed reservation time across both lanes and every partition of one Subscription. Initially zero. | `Flow.State.clock`, `flowState.Clock` |
| W06 | retry due time | First eligible lifecycle clock reading after backoff, capped by message expiry. Equality with expiry permits settlement only. | `DeliveryPolicy.failure`, `lifecycle.Due`, `retry_at` |
| W07 | Pull budget | 15 seconds of monotonic elapsed time from the start of polling. Bounds new reservation submissions. | `Settlement.pullSubmissions`, `Broker.reserveBefore` |
| W08 | history revision | Consecutive record number from 1 within one publication and Subscription, across cycles. | `History.page`, `HistoryRecord.Revision` |
| W09 | pinned revision | Inclusive last history revision visible to a paginated query, fixed on its first page. Zero means no records. | `History.page` input `high`, `page.High` |
| W10 | continuation token | Authenticated position after the last returned key. A history token also carries the pinned revision. | `History.page` input `cursor`, `page.After`, `page_token` |
| W11 | settled prefix | Contiguous physical offsets below `settled_next` for a Subscription, lane and partition. Authorizes native ACK. | `Settlement.watermark`, `cursor.Next` |
| W12 | native ACK | Hitch cleanup of the settled range with the current transport token. The Pull consumer submits a Whistle `Ack` using its Receipt. | `Transport.retire`, `Broker.process` |
| W13 | observed Push outcome | HTTP status, parsed marker, reason and observation time from one dispatch of one delivery. A transport error can leave the external effect unknown. | `Settlement.pushTrace`, `outcome`, `Broker.send` |
| W14 | confirmed conflict | A changed revision invalidated a read or guard. No settlement write from this transaction could have committed. An uncertain Apply is excluded. | `Settlement.pushTrace`, `storage.ErrConflict` |
| W15 | Push settlement budget | Monotonic time remaining to start a guarded settlement. Starts when the worker selects the reservation and includes confirmation and dispatch. A later clock observation can shorten it. Clock rollback cannot extend it. | `Settlement.PushObservation.cutoff`, `pushLease.live`, `Broker.updateSettlement` |

## 1. Service boundary

Whistle is a general-purpose asynchronous Pub/Sub service alongside Flashlight.
Whistle uses the public Hitch Direct SDK over mTLS. Whistle needs a dedicated
Keyspace per Namespace, a coordinator identity and no CDC. No Flashlight, SMTP, application
database or cloud provider participates in a Whistle transaction.

At startup, the Server applies [CFG-01 through CFG-07](environment.md)
to its [declared settings](configuration.md#environment). Whistle supports
Hitch Direct only. The Server resolves mounted files and supplies an explicit
`direct.Config` to the Go SDK. The SDK validates routes and grants independently
of the host's environment.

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
and [Hitch SDK version](../sdks/go/direct/go.mod) pinned for this Server release. Grant the Whistle
coordinator its [dedicated Keyspace](configuration.md#hitch-bootstrap) on
every Store. Pin routing revisions, unfiltered protected bootstrap Groups and
`retain_until_ack`. Use a unique private Topic per Subscription, with the
same partition count as its source. A requeued event can hash to a different
partition. Use disjoint names and operator-managed grants. Reject aliases,
missing Groups, mismatched grants/configuration, unsafe Group policy overrides,
and any redrive Topic exposed as a publish target. Check the operator's
manifest against the provisioned policy and verify available live Group
fields using InspectMany. Match each binding to the authorized TopicMetadata
definition. Verify every Namespace's routing manifest before serving.
Use [WH-CAP-03](scaling.md) for quiescent partition expansion. Never reset
history after a failed check.

Apply explicit configuration and transport budgets. Reserve room for
the largest encoded event including
internal metadata. Refuse startup if a legal event could never fit. Bound
in-flight requests, worker concurrency, response sizes and page sizes.
Reserve separate admission for ACKs, recovery and operations. Require [mTLS](authentication.md)
for every RPC, including loopback. Grant
Publish per Topic, Pull/Ack/Nack per Pull Subscription, history reads per
Topic or Subscription, and operator actions separately. Reauthorize each
request including saved-result replays. Reject public Pull or ACK on Push
Subscriptions. Never expose private transport grants to callers.

## 2. Identities and data

Use the following logical fields for Protobuf/Connect and both SDKs.
Push uses the Protobuf JSON representation of Delivery, with base64 bytes,
lowerCamelCase names and decimal strings for 64-bit integers.

| Record | Required fields | Semantics |
| --- | --- | --- |
| Message | `topic: string`, `id: string`, `data: bytes`, `not_before`, `expires_at` | Producer input. ID is scoped to the Topic during the deduplication window. |
| PublishResponse | `topic`, `id`, `publication_id`, `admitted_at`, `dedup_expires_at`, `duplicate: bool` | Durable source decision. Relay, delivery and completion may still be pending. |
| Origin | `event_id: bytes`, `partition: uint32`, `offset: uint64`, `published_at`, `appended_at` | Original Hitch event, transport publication time and partition append time. Stable across fan-out, retry and redrive. Available after relay is observed. |
| Delivery | `message`, `publication_id`, `origin`, `subscription`, `lane`, `transport_event_id`, `partition`, `offset`, `cycle`, `attempt`, `delivery_id`, `deadline`, `push_deadline` | Current transport and attempt plus original identity. No ACK credential. |
| Receipt | `subscription`, `lane`, `partition`, `consumer`, `publication_id`, `cycle`, `delivery_id`, `ack_token: bytes` | Whistle capability scoped to one active Pull attempt. Pass back unchanged. |
| Attempt history | `publication_id`, `origin`, `subscription`, `lane`, current transport coordinates, `cycle`, `attempt`, `delivery_id`, `mode`, `reserved_at`, `deadline`, outcome, optional `finished_at`, `reason_code`, `http_status`, `retry_at`, `lease_extended`, `checkpoint`, `continuation_count`, `failure_count` | An open reservation is visible before dispatch. An immutable closing record supplies the outcome. |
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
Use the history revision for the audit trail. Guard changes with the
relevant logical state and Hitch KV preconditions.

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
  publication. Encode the history ID, bucket and serial injectively.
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
  The scheduling, retry, flow, settlement and history projections use milliseconds.
  All use unbounded natural counters. The SDK model uses signed millisecond
  timestamps so it can also check malformed negative values.

### Node.js SDK

The [Node.js API](../sdks/node/README.md) implements all 16
`whistle.v1` RPCs and decodes HTTP Push bodies
([Issue #31](https://github.com/anaregdesign/whistle/issues/31)).
It adds no broker state or wire fields.

- **NODE-1**. Each method accepts a plain request object using lowerCamelCase
  field names. Preserve bytes and 64-bit integers exactly. Reject unknown
  properties such as `not_before` before publishing. Use the bound mTLS client certificate
  for every call. No redirects or automatic retries.
- **NODE-2**. A Pull reply is empty or carries both a Delivery and a Receipt.
  Both must match the requested Subscription, lane and partition. The Receipt
  must match the Consumer, publication, cycle and delivery ID and carry a
  32-byte ACK token. Reject a nonzero Push deadline.
- **NODE-3**. In both modes require `0 ≤ notBefore < deadline` and cap
  `deadline` at a nonzero `expiresAt`. Push additionally requires
  `notBefore < pushDeadline ≤ deadline`. Equality with the lease deadline
  is valid. The receiver authenticates the HTTP request and checks its route.
  The SDK checks structural bounds without consulting a local clock.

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

A Topic may also request an [acquisition Tick](handoff.md) on a new Assignment.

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
| Ready or retrying at message expiry | Either the lifecycle clock or the shared reservation clock reaches TTL during reservation checks | Settle as `STATE_TTL_EXPIRED` without another reservation, even before the retry due time or during pause. |
| Live, due and admitted | Reserve | Issue a unique lease, increment attempt and append a reservation before sending bytes. |
| Active before the lease deadline | Matching Pull Ack or timely Push HTTP 200–299 | Append success, settle this offset and release Whistle's payload reference. |
| Active before the lease deadline | Timely [Continue](push-continue.md) with room and a higher checkpoint | Record `STATE_CONTINUED`, keep the head due and preserve the failure count. |
| Active before the lease deadline | Matching Nack, any other HTTP non-2xx, or transport failure | Close once. Retry after the delay below or enter DLQ at the configured limit. |
| Active at or after the lease deadline | Expiry worker | Close once as unknown outcome. Resolve elapsed TTL first, otherwise apply the same retry budget. |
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

`Pull(subscription, lane, partition, consumer)` starts one Pull budget after
validation. Use its absolute deadline for reads, waits and conflict retries.
Check it again immediately before submitting a guarded reservation. At or
after 15 seconds return an empty result without a new submission. An earlier
caller cancellation or deadline takes precedence. For an Apply already
submitted, keep the caller context for the result and any reconciliation.
A confirmed, still-live reservation can therefore return a Delivery and its
Receipt after the Pull budget. The budget does not bound RPC response time.

Clients poll both lanes to receive redrives. A due scan can make work
eligible or close expired attempts. Only a live Pull request can start a
Pull reservation. Use stable, distinct live Consumer IDs.

The per-Subscription in-flight count is shared by all partitions and both
lanes. Concurrent Pull and settlement calls can race on this guarded state
even when they address different partitions. After bounded internal retries,
a confirmed lost revision race can return `ABORTED`. This response carries
no new delivery or receipt. Retry Pull with the same scope and Consumer
under the caller's remaining deadline. Use bounded backoff with jitter
and reduce concurrent reservations if conflicts persist. For a settlement
retry, reuse the exact receipt, operation and reason. Never repeat the
application effect just because settlement needs confirmation. Do not treat
`UNKNOWN` or a timeout as a confirmed conflict.

After a local bind commits, the Server can wake a waiting Pull for that
Subscription, lane and partition. Notifications are hints. Periodic checks
cover remote binds and missed signals. For a retry, the Server can use the
remaining delay on the current head to schedule its next check. Every wake
requires a fresh guarded reservation before delivery. No wait extends the
original Pull budget.

No second Pull can reclaim an outstanding attempt. The receipt contains a
fresh 32-byte secret distinct from the native Hitch token. Keep a bound
verifier only in protected state. Exclude it from history and logs.
Retain the protected verifier and request fingerprint for saved-result
reads until history expiry. Bind each to actor and scope.

`Ack(receipt)` follows durable processing. `Nack(receipt, reason_code)`
reports a failed attempt. Return disposition, settled prefix at that
decision, and retry due time or dead-letter reference when applicable. Repeating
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
A 2xx observed before `push_deadline` permits settlement only while the
lease is valid. No receiver response can bypass the KV decision. Never
put Whistle receipts in the body.

With [Continue](push-continue.md) enabled, attach the checkpoint in
`Whistle-Progress`. A timely 409 with a valid `Whistle-Continue` marker
can close partial work. Only a final successful response permits success.
Keep the parsed marker with the original observation through retries.

Only after a [confirmed conflict](#glossary) may the worker retry the guarded
KV settlement of the **same observed Push outcome**. Keep the original
delivery, owner nonce, HTTP status, reason and observation time. Never
repeat the HTTP request as part of settlement. Recheck the active attempt,
owner, head, flow and lease deadline on each try. The retry consumes no
additional delivery attempt. Only a committed decision can release capacity
or advance the settled prefix.

Stop starting settlement writes on cancellation, at the lease deadline or
when the Push settlement budget runs out. Include reads and backoff in
that budget. Let an Apply already in flight resolve under its original
caller context. An uncertain Apply must be reconciled and never authorizes
a blind retry. If the worker loses the result, an active attempt still
follows the normal expiry policy. A later attempt may repeat an external
effect. See [Push timing](delivery-policy.md#push-deadline) and
[#30](https://github.com/anaregdesign/whistle/issues/30).

## 5. Durable history and physical ACK

Use a native Subscribe credit of one event, MaxInFlight of one range and a
byte credit covering the largest legal frame. ACK the complete range. Whistle
instances use unique native Consumer identities independent of public
Consumers. Never forward a native receipt. Never use native Nack or allow
an administrative seek or a second writer on a managed route.

The authoritative state is Whistle KV. The Hitch Group holds the unretired
suffix. Only Whistle holds the native token. Its [Assignment](handoff.md#glossary) and 30-second
native deadline are independent of the Whistle lease. A native lease change
does not cancel an active application attempt. A new owner re-reads the same
KV state and cannot reissue that attempt.

Maintain one permanent `settled_next` per physical scope, starting at 0
on a fresh log. A native delivery below it is cleanup only, even after
history GC. At equality, use a guarded transaction to bind the original head or match
the queued redrive cycle. Never open a missing row from a private Topic. A gap
above it requires a fresh consistent observation and then a stop if unresolved.
Success, durable message expiry or a complete DLQ decision at the head advances it by exactly one.
Retry, operator actions and GC never advance it. A worker must revalidate
the prefix and KV binding to the same head on every application decision.
A live result requires the Whistle lease holder. Only the expiry worker may
close without that holder after expiry.
The current Assignment is necessary for transport cleanup. Observing a new
Assignment can trigger an acquisition Tick. Neither observation nor release
establishes application settlement.
No storage of a secret in the audit trail is needed for cleanup.

Issue a native ACK only after confirmed settlement. A successful guarded
close for the same frame can supply the settled prefix directly. A stale
result, an uncertain Apply or a local wake signal requires fresh evidence.
If the native token expired or the ACK reply was lost, inspect progress and reacquire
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

Hitch's [native quarantine](https://github.com/anaregdesign/hitch/blob/v0.23.0/docs/design/subscriptions.md)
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

Use 50 records by default, 1–100 per page. Bind each continuation token
to access scope, query and last key. Reauthorize each request. Count the
token toward the encoded page budget whenever more records remain.

For `ListDeliveryHistory`, fix the pinned revision on page one. Ignore
later appends. Read consecutive history revisions through that bound or
one record beyond the requested count, whichever comes first. A complete
scan can serve the page as of the initial visibility check. If any required
revision is missing, including between short scans, recheck visibility.
After history expiry return `FAILED_PRECONDITION` for a continuation and
`NOT_FOUND` for a direct lookup. Fail closed on a gap in live history.
Never present an incomplete scan as the final page. Live DLQ pages may
reflect concurrent changes. GetEvent lists independently observed states,
with their revisions.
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
| Success, cancellation, message expiry or discard | Release the application payload reference immediately. Preserve all cycles of metadata and saved decisions for the affected Subscription for 30 days (2,592,000 seconds) from that final resolution. |
| Settlement and ID allocation | Keep permanent per-scope prefixes, bucket serials and clock floors through ordinary GC. |

The end of each retention interval is exclusive. Enforce history expiry on
all reads, saved replies, indexes and continuation tokens even if the
sweeper is behind. Carry the first observation of history expiry into the
guarded removal and across conflict retries. Confirm logical removal before
reporting expiry. A clock rollback or restart cannot restore visibility.
Direct lookups of expired history return NOT_FOUND. Mark the Subscription
expired in the shared descriptor until the last history expires, then
remove the shared lookup references. GC cannot remove an active or held row, change a cursor,
delete another publication or affect its redrive. Physical reclamation,
Hitch log trim, MVCC and backup expiry are separate from logical retention.
Long outages and unbounded redrive cycles can consume storage. Monitor
oldest pending age, backlog, open DLQ, disk, cleanup lag and GC lag.

Use trusted service UTC and persisted nondecreasing clock floors within
the guarded decision domains (publish bucket, schedule, Subscription and delivery lifecycle).
Use the maximum of the saved floor and observed time. At each reservation
check, either the lifecycle clock or the shared reservation clock can
establish message expiry. Only the lifecycle clock makes a live retry due.
The [flow rules](flow-control.md#limits) give the decision order.
Test deadlines at guarded decision time. A late commit response does
not change the stored decision. Validate revisions and re-evaluate time on a new attempt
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

A dedicated client URI grant enables [Prometheus](metrics.md) on
the API listener. Keep scrapes independent of RPC admission, transport
cleanup and storage access. Sample shared progress with bounded work and
report its observation time. Limit labels to configured resources, methods,
pools, indexes and fixed result classes. Exclude message and operation IDs,
tokens, payloads, URLs, consumer names and error text.

Follow the [shared Prometheus contract](prometheus.md) for handler and
admission metrics. Count only decoded Connect calls as executing handlers.
Direct and Remote share the actual admission semaphores. Report a full
pool as `overloaded` under one of `calls`, `pull`, `settlements` and
`operations`. Preserve the separate broker and storage families.
Set `WHISTLE_HEALTH_ADDR` to serve [GET and HEAD probes](configuration.md#operations) on a separate private HTTP listener.
Liveness is independent of storage. Readiness returns 503 if the
ping fails or is canceled, the worker run stops or the Server drains. Probe responses are empty and uncached.

Record RPC results separately from confirmed lifecycle changes. A saved
settlement or operator response cannot add a second transition. Metrics
are process-local observations. Durable state and history remain authoritative
across crashes, sampling delays and lost replies.

## 9. Subscriber examples and exit criteria

A private [Cloud Run service](https://docs.cloud.google.com/run/docs/authenticating/service-to-service)
can accept an authenticated Push and invoke the
[Jobs API](https://docs.cloud.google.com/run/docs/reference/rest/v2/projects.locations.jobs/run)
for a configured Job. Accepting its Operation and completing that Job are
different outcomes. A 2xx here acknowledges dispatch. A mail
subscriber can check eligibility, invoke an SMTP client and report
success after acceptance. Both are examples outside the broker.

Before release, verify Go and schema conformance, replay after restart,
private Push authentication, fan-out, concurrent ACK/NACK/timeout races,
multiple simultaneous DLQ entries, redrive isolation, ambiguous Apply and
native ACK, stale cleanup after both GC boundaries, role checks and
pagination. Exercise the public SDK against three real Hitch voters.
Require Lean and Go checks in CI. Verify a fresh consumer of each tagged
Go module and the image published by the Server tag.
[Verification scope](verification.md)
