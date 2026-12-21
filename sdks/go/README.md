# Whistle SDK for Go

Use this client to publish, poll and acknowledge work, decode HTTP Push
deliveries and operate Whistle queues. It ships with the Server and Go
Protobuf bindings in the root Go module.

```sh
go get github.com/anaregdesign/whistle/sdks/go@v0.4.0
```

When upgrading to v0.4.0, change the previous `/sdk` import suffix to
`/sdks/go`. The package name stays `sdk`. Run `go mod tidy` after updating
the imports.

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

## Development

From the repository root, run `go test -race ./sdks/go`. Use
`scripts/check-hitch.sh` with local Docker Compose to exercise the SDK
against Whistle and three disposable Hitch Stores.
