# Whistle v0.3.0 delivery decisions

[Issue #22](https://github.com/anaregdesign/whistle/issues/22) covers the
following additions to the [external contract](specification.md). The
terms follow the [contract glossary](specification.md#glossary). The
scope is a generic broker. Subscriber-specific business deadlines and
side effects stay with the application.

| Phase | Decision | Safety requirement |
| --- | --- | --- |
| 1 | [Periodic publication](specification.md#periodic-publication) | Use the current slot only. Skipping a tick never drops an accepted publication. |
| 2 | [Scheduling and cancellation](scheduling.md) | Stage future work outside the transport. Exactly one guarded change can release it to Hitch. |
| 3 | [Retry, lifetime and deadlines](delivery-policy.md) | A lease protects one attempt. Both HTTP response time and the guarded close matter. |
| 4 | [Flow control](flow-control.md) | All lanes, partitions and replicas share admission and release accounting per Subscription. |
| 5 | [Operator control](flow-control.md), [lookup](scheduling.md) and [lease extension](delivery-policy.md) | Reauthorize every operation. An absolute extension cannot revive a lease. |

## Decision order

1. Validate types, bounds and authority. For an existing producer key,
   reconcile the immutable request within the seven-day window before
   testing a new admission against the current clock. The producer key
   can be reused after that window, even while the original is scheduled.
   Address cancellation by publication ID.
2. Atomically create the ordinary transport obligation or stage the future
   body and due index. No transport offset exists before promotion. At
   promotion, check the saved version, due time and TTL together. A released
   publication follows physical append order in each partition. A later
   immediate Publish can pass one still waiting for its scheduled time.
3. At each physical head, bind the immutable message and its TTL. An expired
   ready or retrying head must settle even while paused, rate-limited or
   without a Pull caller. An active lease expires at or before the TTL.
   Recovery always rechecks the observed head, attempt, version and timer.
4. At a reservation check, message expiry on either the shared reservation
   clock or the lifecycle clock wins before pause or retry. A live retry
   needs its retry due time on the lifecycle clock and admission under
   the [flow rules](flow-control.md#limits). Persist the reservation, lease
   timer and active count in one guarded transaction. An extension changes the deadline and timer,
   preserving that reservation and its one unit of capacity.
5. A live, authorized outcome or expiry of the exact current attempt closes
   it once. Apply TTL before retry or DLQ. Remove its timer and return shared
   capacity in the same transaction. A saved Ack, Nack, failed guard or
   stale timer cannot return capacity. A retry retains the head. Success,
   message expiry and a committed DLQ advance the settled prefix. A new
   redrive must still satisfy TTL and uses the independent redrive lane.
6. Only a durable settled prefix allows native ACK. A redelivered settled range
   requires cleanup only. Schedule cancellation and expiry before promotion
   have no native ACK. Keep the seven-day producer window independent of
   30-day terminal history retention and the operator audit buffer.

## Ambiguities resolved during modeling

- Waiting for the original due time at an already appended head would
  block ready messages. Promotion creates the transport event only when due.
- The five-failure model is a default instance. A one-attempt policy goes
  directly to DLQ on failure. TTL wins at equality even on the last attempt.
  The original history expiry marker cannot represent message expiry.
- A pause blocks new reservations, including retries and redrives. It
  cannot stop settlement, expiration, operator repair or physical cleanup.
- The Push HTTP deadline includes authorization and network time. It
  cannot extend the lease. A timely HTTP response still needs a live
  guarded settlement. No asynchronous callback is implied by HTTP 202.
- An unbounded rate setting still participates in pause and active-count
  accounting. Bounds apply to live broker reservations. External work
  can continue after loss of a lease.

## Storage and rollout

The v0.3 broker records a versioned route manifest including normalized
retry, rate and concurrency settings. All replicas must agree. The initial
v0.3 installation uses a fresh dedicated Whistle Keyspace and matching
Hitch bootstrap policy. An older manifest must fail closed. Do not reuse
an older Keyspace with active leases that lack shared accounting. Before
transition, stop publishers, drain accepted work, resolve open dead letters
and preserve audit and deduplication evidence. Fence old workers. For a
new history, reconcile uncertain publishes and outstanding application
work before redirecting publishers. Never blindly replay a producer key
across histories. Changing a pinned policy requires coordinated migration.
Endpoint secrets and tick interval remain startup settings. Deploy the
v0.3 SDK and Push receivers together with the Server. Receivers require
the effective HTTP deadline. The sender uses the broker's single deadline
for both credentials and transport.

## Verification boundary

The models assume serialized guarded transactions, trusted clocks,
valid credentials, exact immutable encoding and overflow rejection. They
do not prove successful delivery, an external effect, clock accuracy,
or equivalence to executable Go code. Check those interfaces with the
[verification plan](verification.md). Keep v0.3 on the single
`whistle.v1` schema and ship SDK, Server and bindings together.
