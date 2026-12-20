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
[Hitch Store v0.18.0 beta setup](https://github.com/anaregdesign/hitch/blob/v0.18.0/README.md)
to provision a fresh cluster.
Give Whistle a dedicated Keyspace and coordinator identity. Make all advertised
Store origins reachable from Whistle. Keep the coordinator key private to Whistle.

For an existing cluster, set `WHISTLE_HITCH_KEYSPACE` to the Keyspace
already provisioned for the broker. Keep its coordinator URI SAN, grants
and bootstrap policy unchanged so the Server can resume existing work.
The examples below use a new cluster.

For coordinator URI SAN `hitch://coordinator/whistle-prod` and Keyspace
`whistle`, include the following grant on **every Store**.

```sh
HITCH_STORE_KEYSPACE_GRANTS=coordinator/whistle-prod=whistle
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
bootstrap** and mount the same file for Whistle. On a shared cluster,
`WHISTLE_HITCH_POLICY_FILE` must include the complete bootstrap array for
**all Keyspaces**, including unrelated workloads. Preserve the order of
Topics, publishers and each Group's principal list. Whitespace, JSON
object key order and the order of `protected_groups` do not affect the
policy digest.

```json
[
  {
    "keyspace": "whistle", "id": "jobs", "partitions": 1,
    "publishers": ["whistle-prod"],
    "groups": {"mail": ["whistle-prod"], "audit": ["whistle-prod"]},
    "retention_bytes": 1048576, "retain_until_ack": true
  },
  {
    "keyspace": "whistle", "id": "mail-retry", "partitions": 1,
    "publishers": ["whistle-prod"],
    "groups": {"mail": ["whistle-prod"]},
    "retention_bytes": 1048576, "retain_until_ack": true
  },
  {
    "keyspace": "whistle", "id": "audit-retry", "partitions": 1,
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
  `retention_millis`, and allocate 328,192–1,572,864 bytes per partition.
  The minimum covers a full 320 KiB transport envelope plus 512 bytes of
  framing and headroom. The example's 1 MiB is illustrative. A slow Group
  can fill the partition and eventually backpressure publishing.
- Hitch permits up to 64 Topics across the cluster, 128 bootstrap Groups
  per Topic and 256 partitions per Topic. Whistle permits 256 total
  (Subscription, lane, partition) combinations across both lanes.
  This example uses three Topics and four combinations.
- Whistle computes the [bootstrap policy digest](../server/internal/config/policy.go)
  and [checks each managed Group and partition](../server/internal/hitchstore/messaging.go).
  Startup fails if Hitch reports a different `Inspect.PolicyDigest`.
  Whistle also checks the live Group grants and protection settings. Leave the
  bootstrap Groups unfiltered and unmanaged. Do not seek their cursors or
  run independent native consumers.

## Environment

The [configuration loader](../server/internal/config/config.go) reads these
variables. Resolve paths inside the Server's filesystem.

| Variable | Default | Meaning |
| --- | --- | --- |
| `WHISTLE_LISTEN_ADDR` | `127.0.0.1:8080` | TCP address with numeric port. Plain HTTP is restricted to literal loopback addresses. |
| `WHISTLE_METRICS_TOKEN_FILE` | Unset | Dedicated bearer file enabling [Prometheus metrics](metrics.md) on `GET /metrics`. |
| `WHISTLE_TLS_CERT_FILE` | Unset | PEM server certificate chain for the public API hostname. Supply with the server key. |
| `WHISTLE_TLS_KEY_FILE` | Unset | Matching PEM private key. Both TLS files are required outside loopback. |
| `WHISTLE_HITCH_KEYSPACE` | `whistle` | Dedicated Keyspace in the bootstrap policy. |
| `WHISTLE_HITCH_SEEDS` | Required | Three comma-separated `id=https://host:port` origins with distinct positive decimal IDs and endpoints. Omit paths, credentials, queries, fragments and whitespace. |
| `WHISTLE_HITCH_CA_FILE` | Required | PEM CA bundle for the Stores, up to 1 MiB. |
| `WHISTLE_HITCH_CERT_FILE` | Required | PEM chain for the outbound coordinator client certificate with one `hitch://coordinator/<id>` URI SAN. |
| `WHISTLE_HITCH_KEY_FILE` | Required | Matching PEM coordinator private key. |
| `WHISTLE_HITCH_POLICY_FILE` | Required | Path to the complete `HITCH_STORE_MESSAGING` bootstrap JSON array across all Keyspaces, up to 1 MiB. |
| `WHISTLE_TOPICS` | Required | Nonempty JSON array of source routes. Pass the file contents as the environment value. |

## Topics and credentials

Save the following as `topics.json`. Replace the example Push endpoint with
your receiver. Include only source Topics at the top level. The redrive
Topic names refer to the private routes in `messaging.json`.

```json
[
  {
    "name": "jobs",
    "publish_token_file": "/run/whistle/publisher",
    "subscriptions": [
      {
        "name": "mail",
        "redrive_topic": "mail-retry",
        "pull_token_file": "/run/whistle/mail-worker",
        "history_token_file": "/run/whistle/mail-history",
        "operators": [
          {"name": "mail-ops", "token_file": "/run/whistle/mail-ops"}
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
          {"name": "audit-ops", "token_file": "/run/whistle/audit-ops"}
        ]
      }
    ]
  }
]
```

Use distinct Subscription names across all Topics. Keyspaces, Topics,
Subscriptions and operator names use `[0-9A-Za-z][0-9A-Za-z._/-]{0,63}`.
Choose exactly one of `pull_token_file` and `push` per Subscription.
Supply at least one named operator per Subscription, with names unique
within that Subscription. The history credential is optional.

Clients send one `Authorization: Bearer <token>` header on each RPC.
Read access covers `GetProgress`, `GetEvent` and `ListDeliveryHistory`
within the caller's scope.

| File field | Access |
| --- | --- |
| `publish_token_file` | Publish and read across this Topic's Subscriptions. |
| `pull_token_file` | Pull, Ack, Nack and read for this Subscription. Poll both normal and redrive lanes on every partition. |
| `history_token_file` | Read only for this Subscription. |
| `operators[].token_file` | Read for this Subscription, list and inspect dead letters, and redrive. Set `read_payload` or `discard` on that operator to grant body access or irreversible discard. Both flags default to false. |
| `push.token_file` | Outbound bearer presented to the receiver. It grants no Whistle RPC access. |

Generate a separate random credential for each role and destination, even
when the same person operates two Subscriptions. For example, use
`openssl rand -hex 32` in a secure secret provisioning process. Store one
token per file, 32–4096 bytes after trimming whitespace, using
`[A-Za-z0-9._~+/-]+=*`. Keep token values out of environment variables,
images and source control. Whistle rejects repeated values.

## Periodic ticks

For a receiver that periodically checks for outstanding work, add
`"tick_interval": "1m"` beside `"name"` in a source Topic in `WHISTLE_TOPICS`.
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
`timeout` defaults to `10s`, accepts `1s`–`20s`, and is capped by the remaining
30-second Whistle lease. HTTP is for literal loopback development only, with
an optional static bearer and no Google audience. A loopback receiver must
share Whistle's network namespace.

## Run Whistle

Prepare `/srv/whistle` on the host with `messaging.json`, `topics.json`, the
six named bearer files, and the PEM files below. Omit `audit-receiver`
if using the Google audience. Mount only files meant for Whistle.
Give container UID/GID `65532:65532` read access and directory
traversal. Replace the Store origins and use a server certificate valid
for the hostname clients use.

```sh
WHISTLE_TOPICS="$(cat /srv/whistle/topics.json)"
export WHISTLE_TOPICS
docker build -t whistle:local .
docker run --rm --name whistle --read-only \
  --mount type=bind,source=/srv/whistle,target=/run/whistle,readonly \
  --publish 127.0.0.1:8443:8080 \
  --env WHISTLE_LISTEN_ADDR=0.0.0.0:8080 \
  --env WHISTLE_TLS_CERT_FILE=/run/whistle/tls.pem \
  --env WHISTLE_TLS_KEY_FILE=/run/whistle/tls-key.pem \
  --env WHISTLE_HITCH_KEYSPACE=whistle \
  --env WHISTLE_HITCH_SEEDS=1=https://store-1.example.com:8443,2=https://store-2.example.com:8443,3=https://store-3.example.com:8443 \
  --env WHISTLE_HITCH_CA_FILE=/run/whistle/hitch-ca.pem \
  --env WHISTLE_HITCH_CERT_FILE=/run/whistle/coordinator.pem \
  --env WHISTLE_HITCH_KEY_FILE=/run/whistle/coordinator-key.pem \
  --env WHISTLE_HITCH_POLICY_FILE=/run/whistle/messaging.json \
  --env WHISTLE_TOPICS \
  whistle:local
```

Run the build from the repository root. The container maps TLS to the host
loopback interface only. Pin the image digest in a deployment. With a certificate for
`whistle.example.com`, check readiness from a second terminal on the host.
Provide the CA for the Whistle listener separately from the Hitch CA.

```sh
curl --fail --noproxy '*' --cacert /path/to/whistle-ca.pem \
  --resolve whistle.example.com:8443:127.0.0.1 \
  --output /dev/null --write-out '%{http_code}\n' \
  https://whistle.example.com:8443/readyz
```

For a native installation, set the same variables with local paths and
run `whistle`. First startup creates
the Whistle manifest in the dedicated Keyspace. Later startups require a
matching cluster incarnation and routing layout, including delivery modes.
Coordinate any restore or topology migration offline. Never erase the
manifest to bypass a mismatch.

## Operations

- Keep message data within 1–262,144 bytes and other encoded Message
  fields within 16 KiB, including framing. The [RPC handler](../server/internal/connectapi/api.go)
  caps requests and responses at 512 KiB. Each replica admits 32 concurrent
  Pull requests, 16 Ack/Nack requests, 8 Redrive/Discard requests and 32
  other RPCs in separate pools. A full pool returns HTTP 503.
- Probe `GET /livez` for HTTP 204. `GET /readyz` returns 204 after a successful
  Hitch Catalog ping or 503 on failure, with a two-second ping budget.
  Restrict network access to these unauthenticated probes. Neither checks
  the downstream handlers.
- Allow more than 15 seconds for a Pull RPC. Ack only after durable processing.
  Keep Receipts private. If an ACK reply is lost, repeat the same authenticated
  request to read the saved result. A Push 2xx permits settlement only while
  the reservation is valid.
- Check `GetProgress` per lane and partition. Backlog counts appended work
  awaiting settlement. Cleanup lag counts settled work awaiting native ACK.
  Monitor both, oldest age, open DLQ entries and Hitch disk capacity. A
  pre-relay publication or open dead letter can exist with zero backlog.
- Delays after failures one through four are 1, 2, 4 and 8 seconds. Failure
  five enters the DLQ. Pending and unresolved entries have no time-based
  expiry. Success or discard starts a 30-day history window. Publisher
  deduplication lasts seven days from admission. Keep clocks synchronized.
- Allow ten seconds for shutdown after SIGTERM. Restart replicas to adopt
  rotated certificates or bearer files. Coordinate rotation with clients,
  Push receivers and all replicas. Unfinished attempts can expire and repeat.
  Use application idempotency across retries and redrives, as in the
  [mail example](../examples/mail/README.md). See the
  [specification](specification.md) for failure handling and retention.
