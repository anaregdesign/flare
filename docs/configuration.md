# Configure Whistle

Run one `whistle` process per replica. It serves the Connect API, receives
from Hitch, dispatches Push requests and recovers expired work. It accepts
no command-line arguments. Configuration and credentials load at startup.
Whistle needs a reachable Hitch cluster and no local data volume.

## Test with three Hitch Stores

From the repository root, use Go 1.26.11 or later, Bash, OpenSSL 3 and a
local Linux Docker engine with the Compose plugin.

```sh
scripts/check-hitch.sh
```

The [script](../scripts/check-hitch.sh) creates a private network, temporary
mTLS credentials and three [digest-pinned Hitch voters](../deploy/compose/compose.yaml). It runs
[TestHitch](../server/integration/hitch_test.go) with the public SDK and
the real Server binary. The [test policy](../deploy/compose/messaging.json)
has two independent Groups, `pull` and `push`, on `jobs`. The test exercises
fan-out, authenticated loopback Push, retries, restart, expiry, DLQ and
redrive. It uses neither a real mail account nor Google credentials. The
script removes its containers, volumes, network and temporary files on exit.

To test the packaged Server instead, use an image containing `/whistle`.

```sh
docker build -t whistle:integration .
WHISTLE_TEST_IMAGE=whistle:integration scripts/check-hitch.sh
```

If Docker has exhausted its default address pools, set
`HITCH_FIXTURE_SUBNET` to an unused private subnet such as
`10.245.65.0/28` for that invocation. Neither test setting configures the
deployed Server.

## Hitch bootstrap

Whistle uses the Hitch SDK in Direct mode. Follow the
[Hitch Store v0.23.0 beta setup](https://github.com/anaregdesign/hitch/blob/v0.23.0/README.md)
to provision a fresh cluster.
Give the coordinator an exact grant on every dedicated Keyspace.
For a fresh [Namespace](namespace.md), start with an empty `whistle.<namespace>`
and empty protected Groups. Keep the grants, topology, cluster incarnation
and routing manifest intact on restart. All advertised Store origins must
be reachable from Whistle. Keep the coordinator key private to Whistle.

For coordinator URI SAN `hitch://coordinator/whistle-prod` and Keyspace
`whistle.flint`, include the following grant on **every Store**.

```sh
HITCH_STORE_KEYSPACE_GRANTS=coordinator/whistle-prod=whistle.flint
```

On a shared cluster, include this entry in the comma-separated grants.
Keep other writers out of Whistle's Keyspace. The Keyspace grant and the
Topic and Group grants below are all required.

This configuration delivers **every** publication on `jobs` to two
Subscriptions. The `mail` Pull worker sends email. The `audit` Push receiver
records the same job reference independently. Publish only data both may
see. To route disjoint workloads, give them separate source Topics.

Save the following as `messaging.json` for a new cluster. Set
`HITCH_STORE_MESSAGING` to its JSON contents on **every Store before
bootstrap**. Mount the expected source and redrive definitions in
`WHISTLE_HITCH_POLICY_FILE`. Only the configured Keyspaces are required.
Whistle uses each live Topic's own revision and digest. An unrelated
Keyspace can change independently. On a running cluster use the Hitch
operator and [quiescent cutover](scaling.md) for routing changes.

```json
[
  {
    "keyspace": "whistle.flint", "id": "jobs", "partitions": 1,
    "publishers": ["whistle-prod"],
    "groups": {"mail": ["whistle-prod"], "audit": ["whistle-prod"]},
    "retention_bytes": 1048576, "retain_until_ack": true
  },
  {
    "keyspace": "whistle.flint", "id": "mail-retry", "partitions": 1,
    "publishers": ["whistle-prod"],
    "groups": {"mail": ["whistle-prod"]},
    "retention_bytes": 1048576, "retain_until_ack": true
  },
  {
    "keyspace": "whistle.flint", "id": "audit-retry", "partitions": 1,
    "publishers": ["whistle-prod"],
    "groups": {"audit": ["whistle-prod"]},
    "retention_bytes": 1048576, "retain_until_ack": true
  }
]
```

- Grant publishing and each Group exclusively to the coordinator ID from
  the certificate. Include every source Group, including those for Push.
  Each Subscription needs a distinct private redrive Topic with the same
  partition count and exactly its own Group. Automatic retries stay on the
  current lane. Only an operator redrive enqueues a new cycle.
- Set `retain_until_ack` to true, omit `cdc`, `protected_groups` and
  `retention_millis`, and allocate at least 328,192 bytes per partition.
  The minimum covers a full 320 KiB transport envelope plus 512 bytes of
  framing and headroom. The example's 1 MiB is illustrative. A slow Group
  can fill the partition and eventually backpressure publishing.
- Charge the complete selection against [registration budgets](scaling.md).
  This example uses three Topics and four delivery scopes.
- Whistle checks live publisher grants, every protected Group and the
  routing revision. Leave these Groups unfiltered. For managed assignments
  set a unique `WHISTLE_CONSUMER_ID` on each worker run and provide the same
  identities in the operator's Rebalance roster for both lanes. Do not
  seek cursors or run independent native consumers.

## Environment

The [Server schema](../server/internal/config/schema.go) defines the settings
for the `whistle` command and the [hosting package](hosting.md).
An external host uses the rows marked `hosting` and supplies its own verified
TLS listener. Always provide `WHISTLE_TLS_CLIENT_CA_FILE` for Whistle, even if
the listener trusts multiple products. See the [environment contract](environment.md) for
the shared terminology and acceptance rules. Resolve paths inside the Server's
filesystem. Supply only file paths for credentials, and put the contents of
`namespaces.json` in `WHISTLE_NAMESPACES`. The Direct SDK checks the complete routing
policy, grants and credential references before starting work.

<!-- schema:start -->

<!-- Generated from server/internal/config/schema.go. Run go generate ./server/internal/config. -->

| Variable | Meaning | Scope | Requirement | Format | Default | Example | Sensitive |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `WHISTLE_LISTEN_ADDR` | TLS 1.3 listen address, port 1 to 65535 | whistle | optional | host:port | `127.0.0.1:8080` | `127.0.0.1:8080` | false |
| `WHISTLE_HEALTH_ADDR` | Private HTTP probe listener, disabled when unset | whistle | optional | host:port | — | `127.0.0.1:8081` | false |
| `WHISTLE_TLS_CERT_FILE` | Server certificate chain for the public API hostname | whistle | required | PEM file path | — | `/run/whistle/tls.pem` | false |
| `WHISTLE_TLS_KEY_FILE` | Server private key matching the certificate chain | whistle | required | PEM file path | — | `/run/whistle/tls-key.pem` | true |
| `WHISTLE_TLS_CLIENT_CA_FILE` | CA bundle for incoming client certificates, up to 1 MiB | whistle, hosting | required | PEM file path | — | `/run/whistle/client-ca.pem` | false |
| `WHISTLE_TLS_METRICS_CLIENT_URIS` | Exact verified client URI grants for GET /metrics, disabled without grants | whistle, hosting | optional | JSON array of distinct absolute URIs | — | `["spiffe://whistle.test/metrics"]` | false |
| `WHISTLE_HITCH_MODE` | Hitch connection mode | whistle, hosting | optional | direct | `direct` | `direct` | false |
| `WHISTLE_HITCH_SEEDS` | Three Hitch Catalog voters with distinct positive decimal Store IDs and distinct HTTPS origins | whistle, hosting | required in Direct, forbidden in Gateway | comma-separated id=https://host:port | — | `1=https://a:8443,2=https://b:8443,3=https://c:8443` | false |
| `WHISTLE_HITCH_ENDPOINT` | Hitch Gateway is unsupported, omit this variable | whistle, hosting | forbidden | HTTPS origin | — | — | false |
| `WHISTLE_HITCH_CA_FILE` | Store CA bundle, up to 1 MiB | whistle, hosting | required | PEM file path | — | `/run/whistle/hitch-ca.pem` | false |
| `WHISTLE_HITCH_CERT_FILE` | Hitch client certificate chain with one `hitch://coordinator/<id>` URI SAN | whistle, hosting | required | PEM file path | — | `/run/whistle/coordinator.pem` | false |
| `WHISTLE_HITCH_KEY_FILE` | Hitch client private key matching the coordinator certificate | whistle, hosting | required | PEM file path | — | `/run/whistle/coordinator-key.pem` | true |
| `WHISTLE_HITCH_POLICY_FILE` | Expected source and private redrive Topic bindings within the metadata budget | whistle, hosting | required | JSON file path | — | `/run/whistle/messaging.json` | false |
| `WHISTLE_NAMESPACES` | Explicit Namespace names and their Topics, Subscriptions, URI grants and Push destinations | whistle, hosting | optional | nonempty JSON array | — | — | true |
| `WHISTLE_NAMESPACES_FILE` | Mounted Namespace declarations, supply exactly one of this path and WHISTLE_NAMESPACES | whistle, hosting | optional | JSON file path | — | `/run/whistle/namespaces.json` | false |
| `WHISTLE_CONSUMER_ID` | Unique active Consumer, match the external roster or omit for a fresh unmanaged identity | whistle, hosting | optional | Hitch name | — | `worker-1` | false |
| `WHISTLE_NAMESPACE_BUDGET` | Registered Namespace limit | whistle, hosting | optional | positive decimal integer | `1024` | `1024` | false |
| `WHISTLE_SCOPE_BUDGET` | Combined source and redrive membership limit | whistle, hosting | optional | positive decimal integer | `65536` | `65536` | false |
| `WHISTLE_METADATA_BYTES` | Configuration and registration metadata budget in bytes | whistle, hosting | optional | positive decimal integer | `268435456` | `268435456` | false |

<!-- schema:end -->

### Connect clients

Use `sdk.NewClient(httpClient, endpoint, "flint")` with an HTTPS origin and a
[client certificate](../examples/mail/main.go), or `runtime.NewClient(uri, "flint")`
inside a trusted Direct host. The [Node.js SDK](../sdks/node/README.md)
takes `{namespace, baseUrl, ca, cert, key}`. Keep each Receipt and continuation
with the client for its origin. Raw RPCs require `namespace` at the top level.
Both Pull and Push deliveries identify the Namespace.

## Topics and credentials

Save the following as `namespaces.json`. Replace the example Push endpoint with
your receiver. Specify a nonempty array of distinct names matching
`^[a-z][a-z0-9-]*$`, at most 56 ASCII bytes per name. Set exactly one of
`WHISTLE_NAMESPACES` (inline) or `WHISTLE_NAMESPACES_FILE` (mounted).
Each `topics` array contains
only source Topics. The redrive
Topic names refer to the private routes in `messaging.json`.

```json
[{"name":"flint","topics":[
  {
    "name": "jobs",
    "publish_client_uri": "spiffe://example.org/publisher",
    "subscriptions": [
      {
        "name": "mail",
        "redrive_topic": "mail-retry",
        "pull_client_uri": "spiffe://example.org/mail-worker",
        "history_client_uri": "spiffe://example.org/mail-history",
        "operators": [
          {"name": "mail-ops", "client_uri": "spiffe://example.org/mail-ops"}
        ]
      },
      {
        "name": "audit",
        "redrive_topic": "audit-retry",
        "push": {
          "endpoint": "https://audit.example.com/delivery",
          "token_file": "/run/whistle/audit-receiver",
          "timeout": "10s"
        },
        "operators": [
          {"name": "audit-ops", "client_uri": "spiffe://example.org/audit-ops"}
        ]
      }
    ]
  }
]}]
```

Use distinct Subscription names across all Topics within each Namespace. Topics,
Subscriptions and operator names use `[0-9A-Za-z][0-9A-Za-z._/-]{0,63}`.
Choose exactly one of `pull_client_uri` and `push` per Subscription.
Supply at least one named operator per Subscription, with names unique
within that Subscription. The history grant is optional. Omit
unused options. Whistle rejects JSON nulls in `WHISTLE_NAMESPACES`.

RPC clients authenticate with [mTLS](authentication.md). Use exactly one URI SAN per certificate.
Read access covers `GetProgress`, `GetEvent`, `GetSubscription` and
`ListDeliveryHistory` within the caller's scope.

| Grant or credential | Access |
| --- | --- |
| `publish_client_uri` | Publish, LookupPublish, CancelScheduled and read across this Topic's Subscriptions. |
| `pull_client_uri` | Pull, Ack, Nack, ExtendLease and read for this Subscription. Poll both normal and redrive lanes on every partition. |
| `history_client_uri` | Read only for this Subscription. |
| `operators[].client_uri` | Read for this Subscription, pause or resume with SetPaused, list and inspect dead letters, and redrive. Set `read_payload` or `discard` on that operator to grant body access or irreversible discard. Both flags default to false. |
| `push.token_file` | Outbound bearer presented to the receiver. It grants no Whistle RPC access. |

A client URI can have several explicit grants. Use separate identities
for publishers, workers, operators and monitoring. One URI may identify
only one operator in a Subscription. For each Push destination using a
bearer, generate a separate random credential. For example, use
`openssl rand -hex 32` in a secure secret provisioning process. Store one
token per file, 32–4096 bytes after trimming whitespace, using
`[A-Za-z0-9._~+/-]+=*`. Keep token values out of environment variables,
images and source control. Whistle rejects repeated values.

## Subscription delivery settings

To bound concurrent attempts and space out reservations, include the
following optional fields inside one Subscription in `WHISTLE_NAMESPACES`.

```json
{
  "max_in_flight": 1,
  "min_interval": "250ms",
  "retry": {
    "max_attempts": 6,
    "initial_backoff": "1s",
    "max_backoff": "16s",
    "multiplier": 2,
    "jitter": true
  }
}
```

The [flow limits](flow-control.md#limits) apply across both lanes, all
partitions and all replicas. `max_in_flight` accepts 0–512 and defaults to
0, which disables the additional limit. `min_interval` accepts whole
milliseconds from `1ms` to `24h`. Omit it to disable spacing. Every
[retry field](delivery-policy.md#retry-by-subscription) is optional.
The example gives six attempts per cycle and applies jitter to delays
with upper bounds of 1, 2, 4, 8 and 16 seconds.

For [Push Continue](push-continue.md), set `"max_continuations": 33` on
the Subscription alongside `retry` and `push`. Use 1–65535 on a new
Keyspace after upgrading receivers. Omit it or set it to zero to disable
it. Enabling it for Pull fails startup. Each valid Continue makes the
head due without consuming or resetting the failure budget. Leave both
Tick options unset for receivers that only process published messages.

All replicas must agree on the normalized limits and retry policy. Whistle
pins them in the routing manifest. Use [SetPaused](flow-control.md#inspection-and-pause)
for a temporary stop. A pause preserves active attempts.

## Periodic ticks

For an immediate reconciliation hint when a source Assignment changes,
set `"tick_on_assignment": true` alongside `tick_interval` on a Topic
with one partition and one Push Group. See [Assignment handoff](handoff.md)
for delivery, coalescing and the distinct Message ID and data format.

For a receiver that periodically checks for outstanding work, add
`"tick_interval": "1m"` beside `"name"` in a source Topic in `WHISTLE_NAMESPACES`.
Use a Go duration representing whole seconds from `1s` through `24h`. Omit
the field to disable ticks. Empty strings, null and zero are invalid.
Apply the same interval to all replicas. A change in interval changes
the producer ID, so overlapping configurations can both produce messages.
Enabling the option on an existing Topic preserves its topology. Reserve
the `whistle.tick.v1/` ID prefix before enabling it.

Each replica tries to publish for the current UTC interval at startup and
at boundaries aligned to the Unix epoch. A one-minute tick for 2026-01-01
00:00 UTC has these fields after decoding the Delivery's Message data.

| Field | Value |
| --- | --- |
| `id` | `whistle.tick.v1/60/1767225600` |
| `type`, `source` | `whistle.tick.v1`, `whistle` |
| `content_type` | `application/json` |
| `data` | `{"interval_seconds":60,"slot_start_ms":1767225600000}` |

Use a dedicated source Topic with a single Push Subscription to isolate
reconciliation from slow deliveries. Every Subscription on the Topic gets
all admitted ticks. Authenticate Push and check the Topic and Subscription
before decoding application work. The receiver should read its current
durable state, process a bounded batch and save progress before returning
2xx. Use the receiver's trusted clock for eligibility. A tick can arrive
late, repeat or be skipped. After downtime Whistle skips missed timer slots.
Already admitted publications still follow the usual retry and DLQ rules.

Choose the slowest interval that meets the recovery target. At one minute
the Topic can add 1,440 publications a day even when idle. At one second
it can add 86,400 a day, with seven days of deduplication state and 30 days
of resolved history per Subscription. Unresolved DLQ entries persist.
Monitor [publication failures and backlog](broker-metrics.md). See the
[periodic publication contract](specification.md#periodic-publication)
for guarantees and limits.

## Push authentication

For HTTPS, choose either the receiver's `token_file` above or a Google ID
token `audience`. For a private Cloud Run service, give the Whistle process
a Google identity that can invoke the receiver and supports ID token
generation. Replace the `push` object with the following, substituting
your service URL in both fields.

```json
{
  "endpoint": "https://SERVICE.run.app/dispatch",
  "audience": "https://SERVICE.run.app",
  "timeout": "10s"
}
```

The [Cloud Run example](../examples/cloudrun/README.md) dispatches a Job from
a private service. Match its expected Topic and Subscription to the route
you deploy. A 2xx from that receiver confirms dispatch. Track Job completion
separately. Keep Whistle running with CPU and network access for its background
workers, even when no inbound request is active.

Push sends a JSON Delivery by POST and never follows redirects. The Go duration
`timeout` defaults to `10s` and accepts whole milliseconds from `1s` through
`20s`. The [HTTP response deadline](delivery-policy.md#push-deadline) in
`pushDeadline` includes authentication and network time. The remaining
Whistle lease and message expiry cap it. Return 2xx before this deadline
only after the work is durable. HTTP is for literal loopback development only, with
an optional static bearer and no Google audience. A loopback receiver must
share Whistle's network namespace.

## Run Whistle

Prepare `/srv/whistle` on the host with `messaging.json`, `namespaces.json`, the
outbound Push file `audit-receiver` and the PEM files below. Omit `audit-receiver`
if using the Google audience. Mount only files meant for Whistle.
Give container UID/GID `65532:65532` read access and directory
traversal. Replace the Store origins and use a server certificate valid
for the hostname clients use.

```sh
WHISTLE_NAMESPACES="$(cat /srv/whistle/namespaces.json)"
export WHISTLE_NAMESPACES
docker build -t whistle:local .
docker run --rm --name whistle --read-only \
  --mount type=bind,source=/srv/whistle,target=/run/whistle,readonly \
  --publish 127.0.0.1:8443:8080 --publish 127.0.0.1:8081:8081 \
  --env WHISTLE_HEALTH_ADDR=:8081 \
  --env WHISTLE_LISTEN_ADDR=0.0.0.0:8080 \
  --env WHISTLE_TLS_CERT_FILE=/run/whistle/tls.pem \
  --env WHISTLE_TLS_KEY_FILE=/run/whistle/tls-key.pem \
  --env WHISTLE_TLS_CLIENT_CA_FILE=/run/whistle/client-ca.pem \
  --env WHISTLE_HITCH_MODE=direct \
  --env WHISTLE_HITCH_SEEDS=1=https://store-1.example.com:8443,2=https://store-2.example.com:8443,3=https://store-3.example.com:8443 \
  --env WHISTLE_HITCH_CA_FILE=/run/whistle/hitch-ca.pem \
  --env WHISTLE_HITCH_CERT_FILE=/run/whistle/coordinator.pem \
  --env WHISTLE_HITCH_KEY_FILE=/run/whistle/coordinator-key.pem \
  --env WHISTLE_HITCH_POLICY_FILE=/run/whistle/messaging.json \
  --env WHISTLE_NAMESPACES \
  whistle:local
```

Run the build from the repository root. The container publishes both ports
on host loopback only. Pin the image digest in a deployment. Check readiness
from another terminal on the host. Expect HTTP 204.

```sh
curl --fail --noproxy '*' --output /dev/null --write-out '%{http_code}\n' http://127.0.0.1:8081/readyz
```

For a native installation, set the same variables with local paths and
run `whistle`. First startup creates
the Whistle manifest in the dedicated Keyspace. Later startups require a
matching cluster incarnation and routing layout, including delivery modes.
Coordinate any restore or topology migration offline. Never erase the
manifest to bypass a mismatch.

## Operations

- Keep message data within 1–262,144 bytes and other encoded Message
  fields within 16 KiB, including framing. The [RPC handler](../sdks/go/direct/internal/connectapi/api.go)
  caps requests and responses at 512 KiB. Each replica admits 32 concurrent
  Pull requests, 16 Ack/Nack/ExtendLease requests, 8 Redrive/Discard/SetPaused/CancelScheduled
  requests and 32 other RPCs in separate pools. A full pool returns HTTP 503.
  In a shared Runtime, Direct calls use the same pools and report unavailable
  when a pool is full.
- Move probe requests off the TLS port. It now requires a client certificate
  for every connection. Set `WHISTLE_HEALTH_ADDR` to enable the dedicated
  HTTP listener, or omit it to disable probes. Keep it off public Ingress.
  For Kubernetes, use `:8081` and native HTTP GET probes on port 8081.
  Use `/livez` for startup and liveness, and `/readyz` with a three-second
  client timeout for readiness. Both support HEAD without credentials.
  Readiness requires an active worker run and a successful Hitch Catalog
  ping within two seconds. The listener reuses results for one second and
  rejects readiness on worker exit or drain. It checks no downstream
  handlers. See [probe responses](prometheus.md#health-probes).
- Allow more than 15 seconds for a Pull RPC. Ack only after durable processing.
  Keep Receipts private. Use [ExtendLease](delivery-policy.md#pull-extension)
  before the current deadline for work requiring up to five minutes from
  reservation. If an ACK reply is lost, repeat the same authenticated
  request to read the saved result.
- Check `GetProgress` per lane and partition. Backlog counts appended work
  awaiting settlement. Cleanup lag counts settled work awaiting native ACK.
  Monitor both, oldest age, open DLQ entries and Hitch disk capacity. A
  [scheduled publication](scheduling.md), pre-relay publication or open
  dead letter can exist with zero backlog.
- By default the retry delays are 1, 2, 4 and 8 seconds. Failure five
  enters the DLQ. [Message expiry](delivery-policy.md#message-lifetime)
  stops outstanding delivery, including retries. An open dead letter
  remains until operator action. After expiry only discard is available.
  Resolved history lasts 30 days. Publisher deduplication lasts seven
  days from admission. Keep clocks synchronized.
- Allow ten seconds for shutdown after SIGTERM. Restart replicas to adopt
  rotated certificates or bearer files. Coordinate rotation with clients,
  Push receivers and all replicas. Unfinished attempts can expire and repeat.
  Use application idempotency across retries and redrives, as in the
  [mail example](../examples/mail/README.md). See the
  [specification](specification.md) for failure handling and retention.
