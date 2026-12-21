# Whistle

Whistle is a general-purpose Pub/Sub service for asynchronous work. A publisher
sends one message to a Topic. Each Subscription receives its own copy through
a Pull worker or an authenticated HTTP Push. Consumers of the same
Subscription share the work.

Whistle and [Flashlight](https://github.com/anaregdesign/flashlight) are
independent services. Whistle talks directly to
[Hitch](https://github.com/anaregdesign/hitch) over mTLS. Hitch Stores own
the log and durable state. Whistle Servers need no local data volume.

## Choose Pull or Push

Choose one delivery mode per Subscription. In the
[example configuration](docs/configuration.md#topics-and-credentials), you
[publish a job](#publish-a-job) once to `jobs`. A worker pulls it from
`mail` while Whistle pushes a copy to `audit`. Each Subscription can finish
or retry independently.

| Mode | When to use it | Success | Failure |
| --- | --- | --- | --- |
| [Pull](#pull-from-a-worker) | A worker requests work when ready. It needs no inbound endpoint. | `Ack` with the Receipt | `Nack` or lease expiry |
| [Push](#receive-a-push-over-https) | A service exposes an HTTPS endpoint for Whistle to call. | HTTP 2xx | Non-2xx or timeout |

To wake a receiver even when application traffic stops, enable
[periodic ticks](docs/configuration.md#periodic-ticks) on a dedicated Topic.
The receiver can then scan its own durable outbox for due work. To
schedule an individual Message, set `NotBefore` and optionally `ExpiresAt`
in UTC Unix milliseconds. Whistle stages future work outside the partition
until it is due. A later immediate publication can proceed first. See
[scheduled publication](docs/scheduling.md) for ordering and cancellation.

To run a subscriber locally, follow the [mail example](examples/mail/README.md)
with a Whistle Server and a local SMTP test sink. To test both modes without
setting up a cluster yourself, run the Docker test below.

## Try it with Docker

From a checkout with Go 1.26.11 or later, Docker Compose, Bash and OpenSSL 3,
run the end-to-end test.

```sh
scripts/check-hitch.sh
```

The script starts three disposable Hitch Stores and a Whistle Server. It
publishes through the Go SDK, checks independent Pull and Push delivery,
restarts with a live lease, and exercises retries, dead letters, redrive
discard, scheduling, TTL, pause, resume and lease extension. It removes the temporary cluster and credentials at exit.
See the [configuration guide](docs/configuration.md) for setup with your
own cluster, TLS, roles and Push endpoints.

## Install

Choose the [Go SDK](sdks/go/README.md) or the [Node.js SDK](sdks/node/README.md).
Both support all 16 RPCs and HTTP Push decoding.

| Client | Install |
| --- | --- |
| Go Remote | `go get github.com/anaregdesign/whistle/sdks/go@v0.6.0` |
| [Go Direct](sdks/go/direct/README.md) | `go get github.com/anaregdesign/whistle/sdks/go/direct@v0.7.0` |
| Node.js 22+ or Bun 1.3.14 with TypeScript declarations | `npm install anaregdesign-whistle-sdk@0.1.0` |

Remote calls a Whistle endpoint. Direct runs the same broker in a trusted Go process and uses Hitch directly. A host can mount the ConnectRPC Handler and explicitly run workers for delivery. Both routes share the [Client API and contract](sdks/go/contract.md).

To test a checkout before publication, [install a local npm tarball](sdks/node/README.md#install-from-a-checkout).

### Upgrade from the root Go module

Starting with v0.5.0, the Go SDK is an independent module. Its import path
and package name are unchanged from v0.4.0. If you still import `/sdk`,
change the suffix to `/sdks/go` first. In your application module, remove the
old root requirement before adding the new module. Otherwise both can
provide the same packages and Go can report an ambiguous import.

```sh
go mod edit -droprequire=github.com/anaregdesign/whistle
go get github.com/anaregdesign/whistle/sdks/go@v0.6.0
go mod tidy
go test ./...
```

If another dependency still requires the root module, follow the
[Go SDK migration guide](sdks/go/README.md#upgrade-from-the-root-go-module).

### Server

```sh
go install github.com/anaregdesign/whistle/server/cmd/whistle@v0.7.0
docker pull ghcr.io/anaregdesign/whistle:v0.7.0
```

Follow the [Hitch bootstrap guide](docs/configuration.md#hitch-bootstrap)
to set up the Stores. Before upgrading, [check the environment](docs/configuration.md#environment).
Server v0.7.0 requires explicit Store ports and rejects empty settings and
Gateway configuration. It retains the v0.3.0 wire schema and route manifest.
For a first installation, use a fresh dedicated Keyspace.
Drain and fence any pre-v0.3 installation first. Review the
[cutover instructions](docs/delivery-plan.md#storage-and-rollout) before
moving traffic. Upgrade subscribers with the Server. Push requires
`pushDeadline` and the SDK rejects deliveries missing it.

## Publish a job

Configure the Topic and its Subscriptions in `WHISTLE_TOPICS` before starting
Whistle. The Go examples use the Whistle base URL as `endpoint` and credentials
read from separate mounted files with surrounding whitespace trimmed.
Use the Topic's `publish_token_file` for this call. Give each new job a
unique ID such as `mail-demo`. Sending just that reference keeps the address
and message body in the application.

```go
package jobs

import (
    "context"

    "github.com/anaregdesign/whistle/sdks/go"
)

func publish(ctx context.Context, endpoint, token, jobID string) (string, error) {
    client, err := sdk.NewClient(nil, endpoint, token)
    if err != nil {
        return "", err
    }
    result, err := client.Publish(ctx, &sdk.Message{
        Topic: "jobs", Id: jobID, Data: []byte(jobID),
        Type: "mail.send", Source: "mail-example",
    })
    if err != nil {
        return "", err
    }
    return result.PublicationId, nil
}
```

Keep `PublicationId` to [track delivery](#track-delivery-and-recover-failures).
Publish succeeds once Whistle has durably accepted the message. Either
subscriber may still be working. If the reply is lost, retry the identical
Message within seven days of acceptance to get the original publication
ID. Changing any field while reusing the same Topic and ID in that window
returns `ALREADY_EXISTS`.

## Pull from a worker

Read `pullToken` from the `mail` Subscription's `pull_token_file` and call
`sdk.NewClient(nil, endpoint, pullToken)`. Run one loop per lane and
partition, each with a distinct, stable consumer ID. For this example,
start two `pullMail` loops on partition `0`. Use `sdk.LaneNormal` for
new jobs and `sdk.LaneRedrive` for jobs an operator requeues from the
dead-letter queue.

Each Pull waits up to 15 seconds. An empty poll simply starts another
poll. Your `process` function reads the job ID from `string(d.Message.Data)`
and returns `nil` only after it has durably processed the job.

```go
package jobs

import (
    "context"
    "time"

    "github.com/anaregdesign/whistle/sdks/go"
)

func pullMail(ctx context.Context, client *sdk.Client, lane sdk.Lane,
    partition uint32, consumer string,
    process func(context.Context, *sdk.Delivery) error) error {
    for {
        poll, cancel := context.WithTimeout(ctx, 20*time.Second)
        p, err := client.Pull(poll, "mail", lane, partition, consumer)
        cancel()
        if err != nil {
            return err
        }
        if p.Delivery == nil {
            continue
        }

        // Leave time for Ack or Nack before the lease expires.
        deadline := time.UnixMilli(p.Delivery.Deadline)
        work, stop := context.WithDeadline(ctx, deadline.Add(-time.Second))
        err = process(work, p.Delivery)
        stop()

        settle, finish := context.WithDeadline(ctx, deadline)
        if err == nil {
            _, err = client.Ack(settle, p.Receipt)
        } else {
            _, err = client.Nack(settle, p.Receipt, sdk.ReasonRetryRequested)
        }
        finish()
        if err != nil {
            return err
        }
    }
}
```

Keep the Receipt private and pass it back unchanged. This loop exits on
an RPC error. To recover from a lost reply, retain the Receipt and retry
the same authenticated `Ack` or `Nack`, including the original `Nack` reason.
If Whistle recorded the decision, it returns the saved result while the
[delivery history](docs/specification.md#pull) is available, even after
the lease expires. Never switch to `Nack` after an uncertain `Ack`.

## Receive a Push over HTTPS

Set `push.endpoint` on the `audit` Subscription to your receiver URL, such as
`https://audit.example.com/delivery`. Whistle sends a Protobuf JSON
`Delivery` by POST. The receiver checks the bearer from `push.token_file`
before decoding the body. This token grants no Whistle RPC access.

```go
package jobs

import (
    "context"
    "crypto/subtle"
    "net/http"
    "time"

    "github.com/anaregdesign/whistle/sdks/go"
)

func registerAudit(mux *http.ServeMux, token string,
    record func(context.Context, *sdk.Delivery) error) {
    mux.HandleFunc("POST /delivery", func(w http.ResponseWriter, r *http.Request) {
        auth := r.Header.Values("Authorization")
        if token == "" || len(auth) != 1 ||
            subtle.ConstantTimeCompare([]byte(auth[0]), []byte("Bearer "+token)) != 1 {
            w.WriteHeader(http.StatusUnauthorized)
            return
        }
        d, err := sdk.DecodePush(r.Body)
        if err != nil || d.Subscription != "audit" || d.Message.Topic != "jobs" {
            w.WriteHeader(http.StatusBadRequest)
            return
        }
        ctx, cancel := context.WithDeadline(r.Context(), time.UnixMilli(d.PushDeadline))
        defer cancel()
        if ctx.Err() != nil || record(ctx, d) != nil {
            w.WriteHeader(http.StatusServiceUnavailable)
            return
        }
        w.WriteHeader(http.StatusNoContent)
    })
}
```

Have `record` commit the audit entry before returning `nil`. The HTTP
response is the acknowledgement. Push has no Receipt or separate Ack RPC.
Whistle waits up to 10 seconds by default, bounded by the remaining lease,
and never follows redirects. For Google ID tokens, see
[Push authentication](docs/configuration.md#push-authentication).

The [Cloud Run example](examples/cloudrun/README.md) receives Push in a
private service and starts a Job. Its HTTP success acknowledges dispatch.
Monitor Job completion separately.

## Track delivery and recover failures

Use the publisher client to call
`event, err := client.GetEvent(ctx, sdk.ByPublicationID(publicationID))`.
On success, inspect `event.Subscriptions` for each Subscription's state,
cycle and attempt. For example, `mail` can be acknowledged while `audit`
waits to retry a 503. A Subscription reader sees only its own state.
See the [Go lookup example](sdks/go/example_test.go).

| RPC | Purpose |
| --- | --- |
| `LookupPublish` | Reconcile an uncertain Publish by Topic and producer ID within the seven-day window. |
| `CancelScheduled` | Cancel a pending publication by publication ID before release. |
| `GetSubscription`, `SetPaused` | Inspect activity and limits. An operator uses the current control revision and a fresh operation ID to pause or resume new reservations. |
| `ExtendLease` | A Pull worker supplies its Receipt and an absolute deadline. Repeat the same target after a lost reply. |
| `GetEvent`, `ListDeliveryHistory` | Look up a publication by its ID or, after relay, the original Hitch Event ID. Read attempts, outcomes and operator actions in revision order. |
| `GetProgress` | Compare backlog, settled offsets and native ACK progress per lane and partition. |
| `ListDeadLetters`, `GetDeadLetter` | Inspect a Subscription's unresolved entries. Reading the retained message requires a separate grant. |
| `Redrive`, `Discard` | Supply the current revision, an operation ID and a reason. Redrive starts a new cycle for that Subscription alone. Discard is irreversible. |

- Ordering holds within a Subscription, lane and partition. One active
  attempt starts with a 30-second lease capped by message expiry. A Pull
  worker can extend it up to five minutes from the original reservation.
  Use [flow control](docs/flow-control.md) to limit concurrent reservations
  and minimum spacing across partitions and replicas.
- By default, automatic retries stay on the same lane after delays of 1, 2, 4 and 8
  seconds. On the fifth failure, Whistle records a dead letter and releases
  the partition head in one transaction. Only then can Whistle retire the
  native delivery. Unresolved entries retain their message until redrive
  or discard. Set the [retry policy](docs/delivery-policy.md) per Subscription
  to change the budget, backoff and jitter. TTL takes priority over retry
  and dead lettering. An open dead letter past TTL can only be discarded.
- Success, cancellation, TTL expiry or discard starts a 30-day history window. Publisher deduplication
  expires independently seven days after admission. A new publication with
  the same producer ID gets its own identity and history.
- A lost reply can repeat an external effect. Use an application outbox
  when publishing from a database transaction. Make subscribers idempotent
  across attempts and redrives, for example by recording a business key or
  the pair of publication ID and Subscription.

## Development

Start with a GitHub Issue. Review the [specification](docs/specification.md),
[wire schema](pb/proto/whistle/v1/whistle.proto) and
[verification scope](docs/verification.md) together.

The root [Go workspace](go.work) links five modules. The examples use
the public SDK and have a separate, local-only module. Run the checks
from the repository root.

```sh
scripts/check-modules.sh
(cd pb && buf lint && buf format --diff --exit-code && buf generate)
git diff --exit-code -- pb/whistle
(cd formal && lake build && for m in Publication Dispatch Recovery Transport Whistle Schedule DeliveryPolicy Flow Settlement History Sdk ClientParity; do lake env leanchecker "$m" || exit 1; done)
```

[Node.js checks](sdks/node/README.md#development) include a clean npm
consumer and an integration run against Whistle. The [TypeScript SDK
workflow](.github/workflows/sdk-js.yml) uses a separate npm package version.
Run it on main with the version in `sdks/node/package.json`. Enable
`publish` to publish the tested tarball and verify a fresh install.
[CI](.github/workflows/ci.yml) also runs the Server image against Hitch.

### Go releases

Each published Go module has its own GitHub Release. Publish changed
modules in this order so each dependency is available before its
consumers.

| Module | GitHub tag | Contents |
| --- | --- | --- |
| [`github.com/anaregdesign/whistle/pb`](pb/go.mod) | `pb/v0.5.0` | Protobuf messages and Connect bindings |
| [`github.com/anaregdesign/whistle/sdks/go`](sdks/go/go.mod) | `sdks/go/v0.6.0` | Go client and Push decoder |
| [`github.com/anaregdesign/whistle/sdks/go/direct`](sdks/go/direct/go.mod) | `sdks/go/direct/v0.7.0` | Trusted in-process broker, workers and RPC Handler |
| [`github.com/anaregdesign/whistle/server`](server/go.mod) | `server/v0.7.0` | Server and its container image |

The [release workflow](.github/workflows/release.yml) checks each tag
against main and tests the tagged module in a fresh Go consumer. Only a
Server tag publishes to GHCR. The workflow verifies the Linux amd64 and
arm64 image index and exercises the published image before creating the
Server release.

## Monitoring and benchmarks

Enable [Prometheus metrics](docs/metrics.md) with a dedicated scrape token.
For Server or Direct v0.7.0, [migrate admission alerts and dashboard queries](docs/metrics.md#upgrade-to-v070)
to the [shared RPC metric names](docs/prometheus.md).
Use the [API benchmarks](docs/benchmarks.md) to compare broker costs and
SDK latency with three disposable Hitch Stores.
