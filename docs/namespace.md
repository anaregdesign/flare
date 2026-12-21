# Whistle Namespace contract

[Issue #47](https://github.com/anaregdesign/whistle/issues/47) tracks this
**breaking change**. A publisher will be able to use the Topic `orders` in
both `flint` and `preview` through the same endpoint. Each Namespace keeps
its own delivery history.

## Scope

At [main, 6812ecb](https://github.com/anaregdesign/whistle/commit/6812ecbf55f9d98b26d1d957965098bf93ceeb89),
[Server v0.10.0](hosting.md) and Direct v0.9.0 use one
`WHISTLE_HITCH_KEYSPACE` per Runtime. The [16 RPCs](../pb/proto/whistle/v1/whistle.proto)
have no Namespace field. Today a valid `Publish` for `orders` uses the
Runtime's configured Keyspace. The target rejects that same request until
the caller selects a Namespace.

Start with empty, explicitly provisioned Keyspaces. Update `whistle.v1` in
place. Delete compatibility-only SDK methods, API paths, settings, adapters,
aliases, fallback routing, dual reads and dual writes. Ship the SDKs,
generated bindings, Server and workers together.

## Glossary

Use the [delivery glossary](specification.md#glossary) for the lease deadline,
continuation token, settled prefix and native ACK. The [hosting glossary](hosting.md#glossary)
defines the routing manifest, readiness and recovery delay. The
[authentication glossary](authentication.md#glossary) defines grants and mTLS.
The [Go SDK glossary](../sdks/go/contract.md#glossary) defines Direct,
Remote, Runtime and Server.
The [Camp glossary](https://github.com/anaregdesign/camp/blob/937d008a51b0f63c72fc5014b4fa1bbfb50dc9b0/docs/specification.md)
defines SharedWorkerPool, Task, Step and Wake. The [service boundary](specification.md#1-service-boundary)
defines Topic, Subscription, Group and the normal and redrive lanes.

| ID | Term | Meaning | Used in |
| --- | --- | --- | --- |
| WN01 | Namespace | Explicit logical name for a set of Topics, Subscriptions and private redrive Topics in Whistle. | WH-NS-01 to WH-NS-05 |
| WN02 | Keyspace | Dedicated Hitch storage name derived from the fixed product name and one Namespace. | WH-NS-01, WH-NS-05 |
| WN03 | history ID | Random value stored as `manifest.Namespace` when a routing manifest is created. Forms part of each publication ID. | WH-NS-03, WH-NS-05 |
| WN04 | delivery scope | One Namespace, Subscription, lane and partition in one history. | WH-NS-03, WH-NS-04 |
| WN05 | Receipt | Whistle proof of one Pull attempt. The Hitch token for native ACK stays inside Whistle. | WH-NS-03 |

## Requirements

**WH-NS-01** Whistle owns registration, validation and Keyspace selection.
Resolve a registered `namespace` to exactly `whistle.<namespace>`. For example,
`flint` selects `whistle.flint`. Match the entire Namespace against
`^[a-z][a-z0-9-]*$` using ASCII. The eight bytes of `whistle.` leave 56 bytes
within Hitch's 64-byte limit. Reject empty or duplicate registrations before
serving. Expose each resolved Keyspace once to the host for collision checks.

Environment and Application have no role in the target name, lookup or
ownership. Two callers selecting `flint` on the same cluster address the same
data. Do not infer a prefix from a certificate, endpoint, request header or
deployment setting. Do not trim, fold case, truncate, alias or default names.

**WH-NS-02** Require the logical Namespace on every operation, including
`LookupPublish`, `Ack`, `ExtendLease`, history queries and operator actions.
Apply the same rule in Direct and Remote, the Go and Node.js SDKs and the
standalone and hosted Server. Reject missing, malformed and unregistered names
before touching broker data, even with one registration. Never accept a
physical Keyspace in place of a Namespace.

Keep [AUTH-01 through AUTH-03](authentication.md). The calling service
authorizes its users. Whistle checks the existing service identity and
operation and resource grants on every request, including retries. Selecting
a Namespace gives no additional permission. Add no Namespace access list,
credential or authorization service. Keep exactly scoped Hitch grants on the
registered Keyspaces and share connections under the same endpoint and identity.

**WH-NS-03** Keep the [bootstrap rules](configuration.md#hitch-bootstrap)
for each Keyspace. Validate the complete cluster policy. Require unique Topic
names and unique Subscription names within each Namespace, including across
source Topics. Each Subscription uses its name as the Group and has one
private redrive Topic with matching partitions. Keep Push destinations and
outbound credentials with their configured route. A receiver handling repeated
names must be able to distinguish the originating Namespace. Reject ordinary
publication to private Topics. Count both lanes against 256 delivery scopes per Namespace.
Count all Topics, including private and unrelated Topics, against the cluster
limit of 64.

The history ID is independent of the logical Namespace. Deduplicate by
Topic and `Message.id` within that history. Preserve the
[seven-day window](specification.md#3-publish-and-deduplication)
starting at admission and excluding its end. Reconcile a lost reply using
`LookupPublish` in the original Namespace. Never automatically replay an
uncertain publication at or after expiry.

Bind each Receipt and continuation token to the originating Namespace,
history and operation scope. Keep existing checks on the caller and delivery
attempt or query. A replica change alone leaves a valid proof usable.
An identical authenticated `Ack` retry can recover its saved result after
the lease deadline while history remains. A conflicting decision or an
expired attempt without a saved decision cannot settle the delivery.

**WH-NS-04** Follow [Camp #1](https://github.com/anaregdesign/camp/issues/1)
and its [NS-12 through NS-14 scheduling rules](https://github.com/anaregdesign/camp/blob/937d008a51b0f63c72fc5014b4fa1bbfb50dc9b0/docs/specification.md).
The host owns one SharedWorkerPool when running background work. Register
the same bounded operations in standalone and hosted modes. Whistle supplies
opaque Task identities that distinguish Namespaces, histories, operations
and delivery scopes. Camp sees scheduling keys and callbacks. Whistle owns the data,
Hitch Direct connections and delivery decisions.

A Step releases its slot after persisting a delivery for Pull or recording
a delayed retry. Acquire send capacity before reserving a Push attempt.
Preserve the [maintenance deadlines and recovery delay](hosting.md#separate-replicas).
A Wake triggers a fresh check. Rotate bounded receive opportunities and
inspect uncovered scopes fairly. A pending head awaiting settlement must
not monopolize reception. Keep the Hitch Consumer stable for the assignment
when Steps change workers. A Hitch takeover alone cannot invalidate an active
Whistle attempt. Issue a native ACK only for a confirmed settled prefix using
a valid transport token.

Use storage readiness on RPC-only replicas. With workers enabled, check the
same live pool and required registrations before and after the storage check.
Drain stops admission and fails readiness. Join active work before releasing
connections. A borrower never closes the pool.

## Initialization and restart

**WH-NS-05** Provision the dedicated Keyspace, grants and bootstrap policy
for each new Namespace. Confirm that the Keyspace and delivery state are
empty before initializing a [routing manifest](../sdks/go/direct/internal/broker/broker.go).
Generate a random history ID and signing key. Record them with the topology
and cluster incarnation in one guarded write. If two replicas race to open
the same Namespace, both must use the single committed manifest. Resolve a
lost reply by checking the durable decision before serving.

On restart, verify the manifest, topology, cluster incarnation and Group
progress before accepting work. Keep the history ID, signing key and delivery
history. The Group may lag the settled prefix while native ACK is pending.
Reject a Group ahead of it. Refuse partial or inconsistent state, including a
missing manifest alongside delivery records. Never replace the history ID
with the logical Namespace or reset progress after a failed check.

## Accepted and rejected examples

| Requirement | Accept | Reject |
| --- | --- | --- |
| WH-NS-01 | Register 56 lowercase `a` bytes, yielding exactly 64 bytes. | A 57-byte Namespace, `Flint`, `a.b`, `a_b`, leading space or a duplicate. |
| WH-NS-02 | A granted publisher selects `flint` explicitly. | Omission, an unknown name or an unauthorized operation. No writes or progress changes. |
| WH-NS-03 | Use `orders`, Subscription `ship` and ID `42` in both Namespaces. Observe independent publications. Retry `Ack` on another replica in the original history. | A second `ship` in `flint`, or use of its Receipt or continuation token in `preview`. Neither history changes. |
| WH-NS-04 | With one execution slot, serve `preview` while a bound delivery in `flint` awaits Pull. Recover a missed Wake after restart. | Increasing from one to ten Namespaces creates dedicated workers, readers, timers or connections at fixed endpoints and credentials, or a stale owner advances a Group. |
| WH-NS-05 | Start two replicas on one fresh Namespace. Restart both and recover the same publication ID within the window. | Competing history IDs, a mismatched manifest or Group progress ahead of the settled prefix. |

## Verification

The [current evidence](verification.md) covers the deployed contract.
WH-NS-01 through WH-NS-05 remain **unverified**. Model name resolution,
history isolation and settlement in Lean. Compare the same cases against
Go and Node.js. Test two replicas with live Hitch in standalone and hosted
modes, including lost replies, worker takeover, a full queue, concurrent
initialization and restart. Inspect both histories and Group positions after
rejection.

These checks assume correct external user authorization, provisioned Hitch
grants and eventual storage availability. The wire representation and
registration settings need separate implementation review.
