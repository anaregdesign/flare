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
| WH10 | maintenance pass | Bounded scan of the durable indexes for deadlines and cleanup. | WH-EVT-01 |
| WH11 | change notification | Local hint about the earliest deadline written by a confirmed transaction. | WH-EVT-01 |
| WH12 | recovery delay | Maximum wait after a maintenance pass before checking for missed work. | WH-EVT-01 |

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

**WH-EVT-01** Start a maintenance pass when workers start. Scan at most
32 rows per index. Wait for the earliest observed future deadline or the
recovery delay. A change notification can shorten the wait. Keep only
the earliest pending hint per Runtime. A later hint cannot extend the wait.
Use five seconds for recovery and one second after due work or a scan
failure. This bounds the wait between passes, excluding storage time.
Check durable state again on every wake. An early or repeated hint cannot
release a scheduled publication before its deadline. Recover missing hints
and writes by another replica through the same scan. Preserve the existing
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

## Use the hosting package

Install `github.com/anaregdesign/whistle/server/hosting@v0.15.0`. The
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
3. Call `RegisterWorkers(pool)` once before the host starts the shared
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
