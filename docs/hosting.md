# Hosting Whistle

[Issue #43](https://github.com/anaregdesign/whistle/issues/43) starts at
[168f167](https://github.com/anaregdesign/whistle/commit/168f16703ac759bf9cae01e86f7db00f64bbd527).
A Go host can serve all 16 Whistle RPCs on its own TLS listener with the
same configuration, grants and admission pools as the standalone Server.

## Glossary

Use the [service glossary](specification.md#common-glossary) for Client,
Handler, Direct, Remote, grant, worker, admission and drain.

| ID | Term | Meaning | Used in |
| --- | --- | --- | --- |
| WH01 | host | Process responsible for the listener, signals and shutdown. | WH-HOST-01, WH-HOST-06 |
| WH02 | hosting package | Public Go package in the Server module that connects the host to one Direct Runtime. | WH-HOST-01, WH-HOST-05 |
| WH03 | product roots | Client CA certificates loaded for Whistle, independent of the listener's combined trust roots. | WH-HOST-03 |
| WH04 | worker run | One activation of the pool with the required Whistle registrations. | WH-HOST-05, WH-HOST-06 |
| WH05 | readiness | Decision at the end of a bounded storage check during one active worker run. | WH-HOST-05, WH-HOST-06 |
| WH06 | listener settings | Server address, optional HTTP probe address, serving certificate and private key. | WH-HOST-01 |
| WH07 | routing manifest | Durable record checked or initialized by Direct when opening the broker. | WH-HOST-02, WH-HOST-06 |
| WH08 | RPC-only replica | Runtime that serves requests without a local worker run. | WH-EVT-02, WH-EVT-03 |
| WH09 | storage readiness | Successful bounded Hitch ping on an open Runtime before drain. | WH-EVT-02 |
| WH10 | maintenance pass | Bounded check of only the due maintenance prefixes, with at most 32 rows per prefix. | WH-EVT-01 |
| WH11 | change notification | Local hint about the earliest deadline written by a confirmed transaction, retained separately per prefix. | WH-EVT-01 |
| WH12 | recovery cutoff | Monotonic deadline for an independent prefix check: five seconds after idle work, one second after due work or failure. | WH-EVT-01 |
| WH13 | maintenance prefix | One of `lease`, `ttl`, `retry`, `schedule`, `schedule-gc`, `dedup-gc`, `history-gc`, `purge`. | WH-EVT-01 |
| WH14 | Push permit | Runtime-local admission to try one new Push reservation, shared across every Namespace; distinct from durable Subscription flow control and a Camp Worker. | WH-EVT-04 |
| WH15 | cursor observation | One settled-prefix read reusable only in the same conflict-free, read-only Step. | WH-EVT-05 |
| WH16 | mounted scrape endpoint | Host-selected nonnil handler obtained through `Metrics()` before worker registration for mounting on a serving listener. | WH-EVT-06 |
| WH17 | Worker count | Configured Camp `Limits.Workers`, passed unchanged by the host, denoted W. | WH-EVT-04 |

## Requirements

**WH-HOST-01** The host passes a stable lookup to the hosting package.
`Load` reads the [product settings](configuration.md#environment), including
the client CA and optional metrics grants. Only `LoadServer` reads listener settings. Preserve the [field rules](environment.md) in both modes.

**WH-HOST-02** Require three distinct Hitch Direct seeds and the coordinator
identity for all registered [Namespaces](namespace.md). Preserve the complete cluster messaging
policy and original Topics JSON. Direct checks grants and the routing manifest.
Reject Gateway, duplicate fields and inconsistent grants before serving.
Keep credentials out of diagnostics.

**WH-HOST-03** Apply [AUTH-01 through AUTH-03](authentication.md) to RPCs
and metrics. A verified client leaf must also chain to the product roots.
The same URI from another CA alone grants no access. A Pull grant alone
cannot publish. Outbound Push credentials and receipts confer no identity.
Expose metrics separately with independent grants. With no scrape grants,
leave the route absent.

**WH-HOST-04** Preserve Direct admission. At 32 simultaneous Pull calls,
one more HTTP Pull receives 503. A valid Ack and operator action still
succeed with available capacity. Cancellation releases the occupied slot
when the Handler returns. Count each event once.

**WH-HOST-05** Opening the hosting package Runtime starts no listener or
worker. Permit one worker run at a time. Report its return to the host.
For `Ready` require the same live worker run before and after a successful
Hitch ping within the caller deadline and at most two seconds. A canceled
run, exit, timeout or drain fails readiness. Preserve [OPS-01](prometheus.md#health-probes)
with separate private HTTP probes on the standalone Server.

**WH-HOST-06** On shutdown the host stops its callers and calls `Drain`.
Stop new RPCs, fail readiness, cancel pending Pull calls and the worker run.
Allow admitted unary calls other than Pull to finish during HTTP shutdown.
The host joins the worker run and calls `Close` even after partial startup.
Repeated close releases the owned Hitch client only once. Reopen against
the existing routing manifest, which may survive failed startup. Resolve a
lost Publish reply by producer ID with `LookupPublish` in its deduplication
window before considering an exact retry.

## Separate replicas

[Issue #45](https://github.com/anaregdesign/whistle/issues/45) updates
[23137a0](https://github.com/anaregdesign/whistle/commit/23137a0208d66f768022438f8cea3acab230632e).

**WH-EVT-01** Run a maintenance pass over all eight prefixes when workers start.
Thereafter scan only due prefixes, at most 32 rows each. Each maintenance prefix retains
its own earliest pending change notification and monotonic recovery cutoff. Request recovery
five seconds after an idle check and one second after due work or failure.
Earlier hints can advance that cutoff; later hints cannot extend it, including
after clock rollback. Retain hints racing a scan, including a write to an
already visited prefix, and rotate the first prefix among equally due checks.
These bounds exclude storage time and pool admission. Recheck durable state
before acting. An early or repeated hint cannot release a scheduled publication
before its deadline. Recover missing hints, remote writes and restart through
independent prefix scans. A schedule hint must not reset other prefixes'
recovery cutoffs. Preserve the existing
[delivery and retention rules](specification.md#product-contract).

**WH-EVT-02** An RPC-only replica uses `StorageReady` for storage readiness.
Require a successful ping within the caller deadline and at most two
seconds. Reject cancellation, drain and close even during the ping.
Supervise `RunWorkers` on a separate Runtime and require `Ready` there.
Storage readiness alone cannot establish delivery progress. The standalone
Server still requires its local worker run.

**WH-EVT-03** Use the same Namespace set, policy, routing manifest,
product roots and grants on the RPC-only replica and its worker. Keep
separate histories in distinct derived Keyspaces. Reject a different policy
or unauthorized caller. A worker can deliver a publication from another
replica. Require confirmed settlement before the Hitch Ack.

**WH-EVT-04** Pass the Worker count W unchanged to `RegisterWorkers(pool, workers)`.
Reject nonpositive counts. Direct shares `max(1, W-1)` Push permits across
every broker in that Runtime; standalone workers use their own configured
Camp limits and the same rule. Try without blocking before reserving an
attempt. Hold the permit through synchronous send and settlement in the charged
Step and release exactly once on every exit. Refusal consumes no attempt,
history or retry budget. Return the Worker and request a `Next` check within
500 ms. Wake waiting heads in rotation on release. Bind, maintenance and
native ACK do not require a Push permit. Even on refusal, check for remote
settlement and ACK only a settled prefix with the current transport token.
Preserve Subscription limits, lane order, leases and uncertain-outcome
reconciliation. With W=1, progress is sequential after completion or timeout.
With W>1, permits leave a Worker available; progress still assumes adequate
other capacities, fair scheduling, terminating Steps and responsive dependencies.

**WH-EVT-05** Reuse a cursor observation only within one conflict-free,
read-only Step. Discard it after a write, failed or uncertain operation,
conflict retry or Step return. An unchanged remote-active head requires at
most two broker Gets per 500 ms check, and observing its settled prefix
requires one Get and one native ACK. This is not a cache across Steps.

**WH-EVT-06** Register queue sampling only with workers, scrape grants and
a mounted scrape endpoint. A worker-only host never obtains `Metrics()`,
even when it copies the serving replica's grants. Obtain and mount the
handler before registering workers in `all`; later handler selection does
not change the fixed task roster. Sampling and opted-in publication Ticks
are separate Camp Tasks. No autonomous task runs before pool activation,
on an RPC-only replica or after join.

## Use the hosting package

Install `github.com/anaregdesign/whistle/server/hosting@v0.17.0`. The
[Go example](../server/hosting/example_test.go) shows how to mount the
Handler. The standalone Server and a shared host use the same
[Runtime](../server/hosting/runtime.go).

1. Read product settings with `Load`. Use `ClientCAFile` to prepare
   the listener. Check `Keyspaces` for collisions before opening any product.
2. Call `Open` and arrange cleanup. Register `Handler` at its returned
   prefix, `/whistle.v1.WhistleService/`. Register `Metrics` separately
   only if enabled. Require TLS 1.3 or later and verify client certificates.
   Preserve the request TLS state. The hosting package rechecks the client
   leaf against the product roots before Direct binds the caller.
3. Call `RegisterWorkers(pool, limits.Workers)` once before the host starts the shared
   [Camp pool](https://github.com/anaregdesign/camp/tree/v0.4.0/workerpool).
   Discard an unstarted pool if registration fails. Supervise `pool.Run(ctx)`
   and check `Ready`. A standalone process uses `RunWorkers(ctx)` to run
   the same tasks on a dedicated pool. On RPC-only replicas, skip both
   calls and use `StorageReady`. Bind `NewClient(callerURI, namespace)`
   only after authenticating the caller.
4. For a shared pool call `Quiesce`. Call `Drain`, shut down HTTP with
   a deadline and join the pool. Call `ReleaseAssignments(ctx)` before
   `Close` on the shared worker. Always call `Close` on all replicas.
   The host owns blocked HTTP readers and writers. On timeout, close the
   connections. Keep the delivery policy and routing manifest for restart.

## Worker ownership

The host drains the shared pool and joins `Run` before closing its products.
Closing a borrowed registration stops Whistle callbacks and waits for active
work, leaving the pool under host control. Camp supplies one [receiver](receiver.md)
for all Namespaces. Each Assignment keeps a stable Hitch Consumer
while a Step binds a frame and separate Steps check settlement, dispatch
Push attempts and acknowledge confirmed prefixes. Waiting for Pull or retry
consumes no worker or stream. The receiver waits for a committed change.
For early takeover, call `Quiesce` before drain and `ReleaseAssignments(ctx)` after the pool returns and before
`Close`. See [Assignment release](handoff.md).
