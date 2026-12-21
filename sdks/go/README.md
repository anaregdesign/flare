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
go get github.com/anaregdesign/whistle/sdks/go@v0.6.0
```

GitHub tags use the module directory as a prefix, for example
`sdks/go/v0.6.0`. Use the version alone after `@` in Go commands.

## Upgrade from the root Go module

Whistle v0.4.0 shipped `github.com/anaregdesign/whistle/sdks/go` as part
of the root module. The import path and package name `sdk` stay the same.
For earlier releases, first change the final `/sdk` in imports to `/sdks/go`.

Remove the old requirement before adding the independent SDK to prevent
ambiguous imports. Run these commands in your application module.

```sh
go mod edit -droprequire=github.com/anaregdesign/whistle
go get github.com/anaregdesign/whistle/sdks/go@v0.6.0
go mod tidy
go test ./...
```

If Go still reports an ambiguous import, use
`go mod graph | grep ' github.com/anaregdesign/whistle@'` to identify
dependencies that still select the old root module. Upgrade those
dependencies to versions using the new modules and repeat the steps.

## Publish

[Configure a Topic and its role credentials](../../docs/configuration.md#topics-and-credentials).
Use a separate client for each role. Set `endpoint` to the HTTPS base URL
and `token` to the trimmed publisher token.

```go
package publisher

import (
    "context"

    "github.com/anaregdesign/whistle/sdks/go"
)

func publish(ctx context.Context, endpoint, token, jobID string) (*sdk.PublishResponse, error) {
    client, err := sdk.NewClient(nil, endpoint, token)
    if err != nil {
        return nil, err
    }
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
