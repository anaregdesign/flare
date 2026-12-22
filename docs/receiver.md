# Event-driven delivery

[Whistle #51](https://github.com/anaregdesign/whistle/issues/51) uses
[Hitch SubscribeMany](https://github.com/anaregdesign/hitch/issues/199)
to wait for normal delivery. The former 350 ms stream rotation, 100 ms
idle delay and 250 ms Inspect scan are removed.

## Glossary

Use the [Namespace glossary](namespace.md#glossary) for delivery scope,
the [handoff glossary](handoff.md#glossary) for Assignment, epoch, release
and acquisition Tick, and the [hosting glossary](hosting.md#glossary) for
worker run and readiness.

| ID | Term | Meaning | Use |
| --- | --- | --- | --- |
| MR01 | receiver | One long-lived Camp Task per Whistle worker run, using the Hitch Direct SDK to receive across Keyspaces. | WH-MANY-01, WH-MANY-02, WH-MANY-03, WH-MANY-04 |
| MR02 | member | One fixed index in a receiver, bound to one delivery scope and one unique Consumer. | WH-MANY-01, WH-MANY-02, WH-MANY-03, WH-MANY-04 |
| MR03 | frame credit | One place in the bounded set of outstanding deliveries, independent of the event and byte limits. | WH-MANY-02, WH-MANY-03 |
| MR04 | park | Return frame credit and drop the body while suspending one member. The returned function resumes it from durable Group progress. | WH-MANY-03, WH-MANY-04 |

## Requirements

**WH-MANY-01** Register one receiver across all configured Namespaces
before starting Camp. Standalone and shared hosts register the same work.
An RPC-only host starts none. Each source and private redrive partition
of each Subscription contributes a distinct member. Keep the existing
limits of 32 Namespaces and 256 delivery scopes per Namespace. Accept a
nonempty list of up to 8192 members. Reject overflow before activation.
Never truncate, merge scopes or start an extra pool to fit a configuration.

One set can cover at most eight distinct Store destinations across all
members. Each destination needs at least one event, one frame credit and
328,192 bytes. The SDK resolves these routes when opening the set and
after routing changes. If the SDK reports `InvalidArgument` on open or
receive, stop the pool with a visible configuration error. Do not retry
an invalid plan indefinitely. Registration checks the member count before
activation. Route feasibility depends on the live cluster.

**WH-MANY-02** The receiver opens one logical SubscribeMany set with one
event and one native range per member. Use a fresh inspection at open to
pin each epoch and verify the incarnation. Wait for startup backlog and
committed changes inside Hitch. An empty frame can prompt an acquisition
Tick. Return its frame credit without binding or acknowledging an event.
No idle timeout closes the set and no periodic Inspect scan discovers work.
Keep independent queue sampling, lease renewal and expiry, retry and
scheduled delivery deadlines and maintenance recovery. A sample confers
no delivery authority. For a bound head, a settlement check can confirm
a remote ACK and allow native progress. It cannot trigger a new bind.

**WH-MANY-03** Reserve one receiver slot and 8 MiB in Camp. Limit the
set to eight events, eight outstanding frames and 4 MiB of body credit.
One MiB is 1,048,576 bytes. Allow 328,192 bytes per member. Keep
frame credit through a bounded bind under one worker. Pass each body to
its member task. A blocked bind cannot stop the receiver from accepting
data for other members with spare frame credit. When a worker is available,
their binds can proceed independently. On successful bind, park the member
and keep only the transport identity and resume
function while awaiting settlement. A failed bind must also drop its body
and delay replay without blocking unrelated members. No persistent worker,
goroutine, physical stream or timer per scope. Scope metadata and Camp
deadline entries can grow with registration. Hitch owns bounded physical
streams per Store, credit enforcement and fair delivery of eligible work.
See [Pull conflicts](specification.md#pull) for retries when multiple
partitions update shared Subscription state.

**WH-MANY-04** Validate member indexes and complete event ranges before
binding. Reinspect a fenced member before refreshing its opening epoch.
A receiver failure must close the old set before a bounded retry. On
reconnect, park a repeated head behind any active local work. Recheck
the durable [settled prefix](specification.md#5-durable-history-and-physical-ack)
before native ACK. Neither park nor resume acknowledges work. A stale token
requires a fresh delivery. On shutdown interrupt the receiver, join admitted
work and follow [Assignment handoff](handoff.md). Release no Assignment
while a receive callback could still acquire it. When closing the set, drop
queued bodies and join active binds before opening a replacement.

## Accepted and rejected examples

- WH-MANY-01. Two Namespaces with four scopes each share one receiver.
  Reject an empty set and 8193 members.
- WH-MANY-02. Waiting idle for 30 seconds produces no extra open or scan
  for delivery. A later remote publication needs no local wake.
- WH-MANY-03. Eight held Pull heads return all frame credits. A ninth
  member can deliver while all eight application attempts remain active.
- WH-MANY-04. After an ambiguous bind, resume the same head. A confirmed
  settled prefix permits cleanup only. Reject an index outside the set
  and a malformed event without an ACK.
