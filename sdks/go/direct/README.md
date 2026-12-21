# Whistle Direct SDK

Use Direct in a trusted Go process that can hold the Hitch coordinator identity
and the Whistle role credentials. Install the separate module with

```sh
go get github.com/anaregdesign/whistle/sdks/go/direct@v0.7.0
```

For a service that should hold just one Whistle role credential, use the
[Remote client](../README.md). Both routes return the same `*sdk.Client`
and support [all 16 operations](../../../pb/proto/whistle/v1/whistle.proto).
See the [shared contract](../contract.md).

## Open the Runtime

Use the [same dedicated Keyspace and bootstrap policy](../../../docs/configuration.md#hitch-bootstrap)
as the Server. Pass the public Hitch SDK's `DirectConfig` with the coordinator
certificate, trusted roots and seed Stores. Supply the full policy as JSON
bytes. `Config.Topics` uses the [Whistle routes JSON](../../../docs/configuration.md#topics-and-credentials).
Each token file field is an opaque reference passed to `ReadCredential`.
For example, set `publish_token_file` to `publisher` and resolve that name
from a secret map. Use distinct credentials for every role, Push destination
and optional metrics scrape. Use Google credentials for a configured Push
audience as in the Server.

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
    rt, err := direct.Open(ctx, direct.Config{
        Hitch: hc, Keyspace: "whistle", Policy: policy, Topics: topics,
        ReadCredential: func(ref string) ([]byte, error) {
            token, ok := secrets[ref]
            if !ok {
                return nil, errors.New("unknown role credential")
            }
            return []byte(token), nil
        },
    })
    if err != nil {
        return err
    }
    defer rt.Close()
    publisher, err := rt.NewClient(secrets["publisher"])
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
NewClient checks token syntax. Each operation checks the role grant,
including a replay. An unauthorized Publish is rejected before submission.
If a reply is lost, reconcile by producer ID with `LookupPublish` during
the deduplication window. Keep the original request for an exact retry.

## Host the service

A host can add `mux.Handle(rt.Handler())` to a private `http.ServeMux`.
Use TLS outside loopback. Register `rt.Metrics()` separately if enabled
and call `rt.Ping(ctx)` with a readiness deadline. Direct and Remote share
[admission limits](../../../docs/configuration.md#operations).
The Handler alone exposes no readiness, liveness or metrics routes.
The [Prometheus contract](../../../docs/prometheus.md) counts Connect handlers
separately from the admission pools shared with Direct calls. Update
[admission queries](../../../docs/metrics.md#upgrade-to-v070) for v0.7.0.

Opening a Runtime starts no listener or delivery worker. Keep at least one
`RunWorkers` instance running for delivery, scheduled work, retries, expiry
and ticks. Calling it twice concurrently on one Runtime returns an error.
Cancel the worker context and wait for the call to return before restarting
workers. Stop admission and drain any HTTP server at the host.
`Close` cancels and joins workers and active calls and closes the owned Hitch
client. Further calls on existing clients return unavailable.

Run `WHISTLE_TEST_DIRECT=1 scripts/check-hitch.sh` from the repository root
to test Direct, cross-route lookups and restart against three fresh Stores.
