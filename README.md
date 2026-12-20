# Flare

Flare is a general-purpose Pub/Sub service for asynchronous work. A publisher
sends one message to a Topic. Each Subscription receives its own copy through
a Pull worker or an authenticated HTTP Push. Consumers of the same
Subscription share the work.

Flare and [Flashlight](https://github.com/anaregdesign/flashlight) are
independent services. Flare talks directly to
[Hitch](https://github.com/anaregdesign/hitch) over mTLS. Hitch Stores own
the log and durable state. Flare Servers need no local data volume.

## Try it with Docker

From a checkout with Go 1.26.11 or later, Docker Compose, Bash and OpenSSL 3,
run the end-to-end test.

```sh
scripts/check-hitch.sh
```

The script starts three disposable Hitch Stores and a Flare Server. It
publishes through the Go SDK, checks independent Pull and Push delivery,
restarts with a live lease, and exercises retries, dead letters, redrive
and discard. It removes the temporary cluster and credentials at exit.
See the [configuration guide](docs/configuration.md) for setup with your
own cluster, TLS, roles and Push endpoints.

## Install v0.0.0

```sh
go get github.com/anaregdesign/flare/sdk@v0.0.0
go install github.com/anaregdesign/flare/server/cmd/flare@v0.0.0
docker pull ghcr.io/anaregdesign/flare:v0.0.0
```

The SDK, Protobuf bindings and Server share a root Go module and release
tag. During v0, review the API, configuration and storage contract before
upgrading. No backward compatibility is promised.

## Publish and track a job

Use a stable producer ID for retries and keep the returned publication ID
for tracking. This Go function takes a caller-owned context, HTTPS endpoint
and Topic credential.

```go
package jobs

import (
    "context"

    "github.com/anaregdesign/flare/sdk"
)

func publish(ctx context.Context, endpoint, token, jobID string) (string, error) {
    client, err := sdk.NewClient(nil, endpoint, token)
    if err != nil {
        return "", err
    }
    result, err := client.Publish(ctx, &sdk.Message{
        Topic: "jobs", Id: jobID, Type: "report.requested", Data: []byte(jobID),
    })
    if err != nil {
        return "", err
    }
    return result.PublicationId, nil
}
```

A successful Publish records a durable obligation. The original Hitch
Event ID becomes available when Flare observes the event. A publisher can
[look up the event](sdk/example_test.go) and follow each Subscription
independently. A Subscription reader sees only its own delivery state.

| RPC | Purpose |
| --- | --- |
| `Publish` | Accept a message or return the original receipt for an identical retry within seven days. Conflicting reuse returns `ALREADY_EXISTS`. |
| `Pull`, `Ack`, `Nack` | Long poll one lane and partition. Return the Receipt unchanged after processing. Poll both normal and redrive lanes. |
| `GetEvent`, `ListDeliveryHistory` | Look up a publication or its original Event ID, then read reservations, outcomes and operator actions in revision order. |
| `GetProgress` | Compare backlog, settled offsets and native ACK progress per lane and partition. |
| `ListDeadLetters`, `GetDeadLetter` | Inspect a Subscription's unresolved entries. Reading the retained message requires a separate grant. |
| `Redrive`, `Discard` | Supply the current revision, an operation ID and a reason. Redrive starts a new cycle for that Subscription alone. Discard is irreversible. |

## Delivery and recovery

- Ordering holds within a Subscription, lane and partition. One active
  attempt owns a 30-second lease. Push uses HTTPS and accepts a 2xx response
  within the lease. A Pull worker calls Ack after durable processing.
- Failures retry after 1, 2, 4 and 8 seconds. The fifth failure records a
  dead letter and releases the partition head in one guarded transaction.
  Only then can Flare retire the native delivery. Unresolved entries retain
  their message until redrive or discard.
- Success or discard starts a 30-day history window. Publisher deduplication
  expires independently seven days after admission. A new publication with
  the same producer ID gets its own identity and history.
- A lost reply can repeat an external effect. Use an application outbox
  when publishing from a database transaction. Make subscribers idempotent
  across attempts and redrives, for example by recording a business key or
  the pair of publication ID and Subscription.

The [mail example](examples/mail/README.md) resolves a job reference and
uses a local SMTP sink with either Pull or Push. The
[Cloud Run example](examples/cloudrun/README.md) receives Push in a private
service and starts a Job. Its HTTP success acknowledges dispatch. Monitor
Job completion separately.

## Development

Start with a GitHub Issue. Review the [specification](docs/specification.md),
[wire schema](pb/proto/flare/v1/flare.proto) and
[verification scope](docs/verification.md) together.

```sh
go mod tidy -diff
go mod verify
go vet ./...
go test -race ./...
go build ./...
(cd pb && buf lint && buf format --diff --exit-code && buf generate)
git diff --exit-code -- pb/flare
(cd formal && lake build && for m in Publication Dispatch Recovery Transport Flare; do lake env leanchecker "$m" || exit 1; done)
```

[CI](.github/workflows/ci.yml) also runs the Server image against Hitch.
The [release workflow](.github/workflows/release.yml) checks the tag
on main, tests a fresh Go consumer and verifies the Linux amd64 and arm64
image index. It exercises the published image on the runner before creating
the GitHub Release.

## Monitoring and benchmarks

Enable [Prometheus metrics](docs/metrics.md) with a dedicated scrape token.
Use the [API benchmarks](docs/benchmarks.md) to compare broker costs and
SDK latency with three disposable Hitch Stores.
