# Whistle Go SDK

Use this client to publish, poll and acknowledge work, decode HTTP Push
deliveries and operate Whistle queues. This module depends on the
[Protobuf bindings](../../pb/go.mod). Installing it does not bring in the
Server, Hitch or the subscriber examples.

Use `sdk.NewClient` for Remote. The optional [Direct module](direct/README.md)
opens a broker in the host and returns the same `*sdk.Client` through
`Runtime.NewClient`. Both routes follow the [Go SDK contract](contract.md).

## Install

```sh
go get github.com/anaregdesign/whistle/sdks/go@v0.11.0
```

GitHub tags use the module directory as a prefix, for example
`sdks/go/v0.11.0`. Use the version alone after `@` in Go commands.

## Connect and publish

Bind each client to an explicit [Namespace](../../docs/namespace.md). Use
HTTPS everywhere, including loopback. Configure the HTTP transport with a
client certificate trusted by the Server. Its single absolute URI SAN must
match [the Topic's publish_client_uri](../../docs/configuration.md#topics-and-credentials)
exactly. Headers cannot select a different identity.

This example uses the system trust store to verify the Server. For a private
CA, supply the Server's roots through `tls.Config.RootCAs`. Reuse a client
for requests from the same identity.

```go
package publisher

import (
    "context"
    "crypto/tls"
    "net/http"

    "github.com/anaregdesign/whistle/sdks/go"
)

func publisherClient(endpoint, certFile, keyFile string) (*sdk.Client, error) {
    cert, err := tls.LoadX509KeyPair(certFile, keyFile)
    if err != nil {
        return nil, err
    }
    transport := &http.Transport{TLSClientConfig: &tls.Config{
        MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert},
    }}
    return sdk.NewClient(&http.Client{Transport: transport}, endpoint, "flint")
}

func publish(ctx context.Context, client *sdk.Client, jobID string) (*sdk.PublishResponse, error) {
    return client.Publish(ctx, &sdk.Message{
        Topic: "jobs", Id: jobID, Data: []byte(jobID),
    })
}
```

Keep the returned publication ID for [event lookup](example_test.go).
A lost reply can leave the publication committed. Reconcile with
`LookupPublish` or repeat the identical Message within seven days.
The SDK never retries automatically.

## Receive and acknowledge

- [Pull workers](../../README.md#pull-from-a-worker) poll both lanes on each
  partition. Keep the returned Receipt private and acknowledge only after
  durable processing.
- [Push receivers](../../README.md#receive-a-push-over-https) authenticate
  the request, decode with `sdk.DecodePush` and verify the expected route.
  Return HTTP 2xx before `PushDeadline` after processing succeeds.
  For [Continue](../../docs/push-continue.md), read the authenticated
  offer with `n, err := sdk.PushProgress(r.Header)`. Reject missing,
  malformed or unexpectedly high offers. To request another attempt
  after recording progress strictly above `n`, call
  `sdk.ContinuePush(w, checkpoint)` before writing any other response.

## Develop from a checkout

From `sdks/go/`, run `go test -race ./...` to test with the local bindings
in the [workspace](../../go.work). Run `GOWORK=off go test -race ./...`
to use the pinned version from [go.mod](go.mod). From the repository root,
run `scripts/check-hitch.sh` with local Docker Compose to exercise the SDK
against Whistle and three disposable Hitch Stores.
