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
| WH04 | worker run | One accepted invocation of `RunWorkers`, including its cancellation context. | WH-HOST-05, WH-HOST-06 |
| WH05 | readiness | Decision at the end of a bounded storage check during one active worker run. | WH-HOST-05, WH-HOST-06 |
| WH06 | listener settings | Server address, serving certificate and private key. | WH-HOST-01 |
| WH07 | routing manifest | Durable record checked or initialized by Direct when opening the broker. | WH-HOST-02, WH-HOST-06 |

## Requirements

**WH-HOST-01** The host passes a stable lookup to the hosting package.
`Load` reads the [product settings](configuration.md#environment), including
the client CA and optional metrics grants. Only `LoadServer` reads listener settings. Preserve the [field rules](environment.md) in both modes.

**WH-HOST-02** Require three distinct Hitch Direct seeds and the coordinator
identity for the dedicated Keyspace. Preserve the complete cluster messaging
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
For readiness require the same live worker run before and after a successful
Hitch ping within the caller deadline and at most two seconds. A canceled
run, exit, timeout or drain fails readiness. Preserve [OPS-01](prometheus.md#health-probes)
and certificate-free HTTPS probes on the standalone Server.

**WH-HOST-06** On shutdown the host stops its callers and calls `Drain`.
Stop new RPCs, fail readiness, cancel pending Pull calls and the worker run.
Allow admitted unary calls other than Pull to finish during HTTP shutdown.
The host joins the worker run and calls `Close` even after partial startup.
Repeated close releases the owned Hitch client only once. Reopen against
the existing routing manifest, which may survive failed startup. Resolve a
lost Publish reply by producer ID with `LookupPublish` in its deduplication
window before considering an exact retry.

## Use the hosting package

Install `github.com/anaregdesign/whistle/server/hosting@v0.9.0`. The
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
3. Start and supervise `RunWorkers`. Expose `Ready` under the host's probe
   policy. An unexpected return requires shutdown, even with a nil error.
   Stop local callers before drain. `NewClient` binds a caller authenticated
   by the trusted host. Existing Direct clients stop at `Close`.
4. Call `Drain`, shut down HTTP with a deadline and call `Close`.
   The host owns blocked HTTP readers and writers. On timeout, close the
   connections. Keep the delivery policy and routing manifest for restart.

## Migration

The standalone Server keeps its settings, Protobuf paths, data formats and
Go SDK versions. From Server v0.8.0 to v0.9.0 only the host needs the new
package. Restore the standalone command with its listener settings to roll
back. Review [verification](verification.md#hosting-whistle) for the exact
proof and test coverage.
