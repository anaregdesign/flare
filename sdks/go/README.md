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
go get github.com/anaregdesign/whistle/sdks/go@v0.8.0
```

GitHub tags use the module directory as a prefix, for example
`sdks/go/v0.8.0`. Use the version alone after `@` in Go commands.

## Upgrade from the root Go module

Whistle v0.4.0 shipped `github.com/anaregdesign/whistle/sdks/go` as part
of the root module. The import path and package name `sdk` stay the same.
For earlier releases, first change the final `/sdk` in imports to `/sdks/go`.

Remove the old requirement before adding the independent SDK to prevent
ambiguous imports. Run these commands in your application module.

```sh
go mod edit -droprequire=github.com/anaregdesign/whistle
go get github.com/anaregdesign/whistle/sdks/go@v0.8.0
go mod tidy
go test ./...
```

If Go still reports an ambiguous import, use
`go mod graph | grep ' github.com/anaregdesign/whistle@'` to identify
dependencies that still select the old root module. Upgrade those
dependencies to versions using the new modules and repeat the steps.

## Connect and publish

Starting with v0.8.0, remove the token argument from `sdk.NewClient`. Use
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
    return sdk.NewClient(&http.Client{Transport: transport}, endpoint)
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

## Develop from a checkout

From `sdks/go/`, run `go test -race ./...` to test with the local bindings
in the [workspace](../../go.work). Run `GOWORK=off go test -race ./...`
to use the pinned version from [go.mod](go.mod). From the repository root,
run `scripts/check-hitch.sh` with local Docker Compose to exercise the SDK
against Whistle and three disposable Hitch Stores.
