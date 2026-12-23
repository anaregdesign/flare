# Whistle Direct SDK

Use Direct in a trusted Go process that can hold the Hitch coordinator identity
and authenticate its callers. Install the separate module with

```sh
go get github.com/anaregdesign/whistle/sdks/go/direct@v0.15.0
```

For a service that only needs a Whistle client certificate, use the
[Remote client](../README.md). Both routes return the same `*sdk.Client`
and support [all 16 operations](../../../pb/proto/whistle/v1/whistle.proto).
See the [shared contract](../contract.md).

## Open the Runtime

Use the [same dedicated Keyspace and scoped Topic policy](../../../docs/configuration.md#hitch-bootstrap)
as the Server. Pass the public Hitch SDK's `DirectConfig` with the coordinator
certificate, trusted roots and seed Stores. Supply the configured source and
redrive bindings as JSON bytes. `direct.ParseNamespaces` accepts the [Whistle routes JSON](../../../docs/configuration.md#topics-and-credentials).
Set `publish_client_uri`, `pull_client_uri`, `history_client_uri` and each
operator's `client_uri` to the caller URIs granted those roles. A URI may
hold multiple explicit grants. Each Subscription maps a given URI to at
most one operator so audit records identify a single actor.

Only an outbound Push destination's `token_file` is resolved by
`ReadCredential`. Use a distinct token for each such destination. For
Push with a configured audience, use Google credentials as in the Server.
Omit `ReadCredential` when no Push token is required.

```go
package embedded

import (
    "context"
    "errors"

    hitch "github.com/anaregdesign/hitch/sdk"
    "github.com/anaregdesign/whistle/sdks/go"
    "github.com/anaregdesign/whistle/sdks/go/direct"
)

func run(ctx context.Context, hc hitch.DirectConfig, policy []byte,
    topics string, secrets map[string]string,
    work func(context.Context, *sdk.Client) error) error {
    namespaces, err := direct.ParseNamespaces(topics)
    if err != nil {
        return err
    }
    rt, err := direct.Open(ctx, direct.Config{
        Hitch: hc, Policy: policy, Namespaces: namespaces,
        ReadCredential: func(ref string) ([]byte, error) {
            token, ok := secrets[ref]
            if !ok {
                return nil, errors.New("unknown Push credential")
            }
            return []byte(token), nil
        },
    })
    if err != nil {
        return err
    }
    defer rt.Close()
    publisher, err := rt.NewClient("spiffe://whistle.test/publisher", "flint")
    if err != nil {
        return err
    }
    workers, cancel := context.WithCancel(ctx)
    done := make(chan error, 1)
    go func() { done <- rt.RunWorkers(workers) }()
    err = work(ctx, publisher)
    cancel()
    return errors.Join(err, <-done)
}
```

Open checks live Groups and initializes or checks the routing manifest.
`Runtime.NewClient` requires an absolute client URI and a registered Namespace. The example
uses a fixed identity for the host's own work. For calls on another
application's behalf, the host must authenticate that application before
binding its URI. Never use a request header or untrusted input for this
argument. Each operation checks the role grant, including a replay.
If a reply is lost, reconcile by producer ID with `LookupPublish` during
the deduplication window. Keep the original request for an exact retry.

## Host the service

For a shared listener use the [hosting package](../../../docs/hosting.md).
It loads Whistle settings, verifies product trust, supervises workers and
keeps probes and metrics separate. Use the lower-level API below if your
application already supplies these controls.

A host can add `mux.Handle(rt.Handler())` to a private `http.ServeMux`.
Use a TLS 1.3 listener with trusted `ClientCAs`. Require
`tls.RequireAndVerifyClientCert` on the RPC listener. Serve anonymous HTTP
probes on a separate private listener. RPCs and
metrics always require a verified leaf with exactly one eligible URI SAN.
Pass `Config.MetricsClientURIs` for scrape access and register
`rt.Metrics()` separately if non-nil. The empty list disables metrics.
Call `rt.Ping(ctx)` with a readiness deadline. Direct and Remote share
[admission limits](../../../docs/configuration.md#operations).
The Handler alone exposes no readiness, liveness or metrics routes.
The [Prometheus contract](../../../docs/prometheus.md) counts Connect handlers
separately from the admission pools shared with Direct calls.

Opening a Runtime starts no listener or delivery worker. Keep at least one
`RunWorkers` instance running for delivery, scheduled work, retries, expiry
and ticks. Calling it twice concurrently on one Runtime returns an error.

A shared host calls `RegisterWorkers(pool, limits.Workers)` with the unchanged
configured Worker count before running the [Camp pool](../../../docs/hosting.md#worker-ownership)
and calls `pool.Quiesce()` at shutdown. Direct shares `max(1, W-1)` Push permits
across every Namespace. Obtain `Metrics()` before registration only when
mounting its handler; worker-only hosts omit it even with copied scrape grants.
After joining the pool, call `rt.ReleaseAssignments(ctx)` once with the
remaining shutdown budget, then `Close`. The dedicated `RunWorkers` handles
[Assignment handoff](../../../docs/handoff.md) on cancellation.

Direct keeps one pending maintenance deadline per broker. A local
commit can shorten the wait. A worker reads the durable indexes at startup
and waits up to five seconds after an idle pass or one second after due
work or a failed scan. A remote write or an uncertain reply may therefore
wait until recovery. These bounds exclude storage calls and processing.
Hitch WatchAssignments and SubscribeMany drive delivery. No CDC grant is required.
For [separate replicas](../../../docs/hosting.md#separate-replicas), keep
the Keyspace, coordinator, selected Topic bindings and URI grants consistent.
Set `Config.ConsumerID` to a unique live process identity for managed
Groups. The external operator controls the roster for both lanes. Zero
`NamespaceBudget`, `ScopeBudget` and `MetadataBytes` values select the
[registration defaults](../../../docs/scaling.md).
Cancel the worker context and wait for the call to return before restarting
workers. Stop admission and drain any HTTP server at the host.
`Close` cancels and joins workers and active calls and closes the owned Hitch
client. Further calls on existing clients return unavailable.

Run `WHISTLE_TEST_DIRECT=1 scripts/check-hitch.sh` from the repository root
to test Direct, cross-route lookups and restart against three fresh Stores.
