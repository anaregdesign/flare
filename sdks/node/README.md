# Whistle SDK for Node.js and Bun

Use `anaregdesign-whistle-sdk` to publish work, run a Pull worker or decode HTTP Push
deliveries. The package ships ES modules and TypeScript declarations for
Node.js 22+ and Bun 1.3.14. It targets [Whistle Server v0.11.0](https://github.com/anaregdesign/whistle/tree/server/v0.11.0)
and uses binary Protobuf over Connect.

## Install

```sh
npm install anaregdesign-whistle-sdk@0.4.0
```

### Install from a checkout

Build the development package from the repository root. The generated
TypeScript bindings are included in the checkout.

```sh
cd sdks/node
npm ci --ignore-scripts
npm pack
```

Install the resulting tarball in your application.

```sh
npm install /path/to/whistle/sdks/node/anaregdesign-whistle-sdk-0.4.0.tgz
```

## Publish

Provision the [Topic, Subscriptions and role credentials](https://github.com/anaregdesign/whistle/blob/main/docs/configuration.md#topics-and-credentials)
first. Set `baseUrl` to the HTTPS service URL, including for loopback tests.
Bind one registered `namespace` per client. TLS 1.3 mutual authentication verifies the caller.
Provide the server trust bundle (`ca`), client certificate chain (`cert`)
and private key (`key`) as PEM strings or `Uint8Array` values such as Buffers.
Create a separate client per role. The verified leaf certificate needs exactly
one URI SAN matching its grant. For example, a publisher with
`spiffe://whistle.test/publisher` needs that exact `publish_client_uri`
on the Topic. Recreate clients when rotating credentials.

```js
import { readFileSync } from "node:fs";
import { WhistleClient } from "anaregdesign-whistle-sdk";

const baseUrl = "https://whistle.example.com";
const publisher = new WhistleClient({
  namespace: "flint",
  baseUrl,
  ca: readFileSync("/run/whistle/ca.pem"),
  cert: readFileSync("/run/whistle/publisher/cert.pem"),
  key: readFileSync("/run/whistle/publisher/key.pem"),
});

const message = {
  topic: "jobs",
  id: "job-42",
  data: Buffer.from("job-42"),
  contentType: "text/plain",
  attributes: { priority: "normal" },
};
const { publicationId } = await publisher.publish({ message });
const event = await publisher.getEvent({ lookup: { case: "publicationId", value: publicationId } });
```

Use a fresh ID for each intended publication. Acceptance creates a durable
obligation. Delivery can still be pending. For an uncertain outcome within
seven days, use `lookupPublish({ topic, id })` or replay the exact same
Message. Save `publicationId` for later event lookups.

Request properties use lowerCamelCase. Use `Uint8Array` or `Buffer` for bytes
and `bigint` for every 64-bit value. To schedule work, add
`notBefore: BigInt(Date.now()) + 60_000n` to the Message **before** its
first publication. Times are UTC Unix milliseconds. An optional
`expiresAt` is exclusive. Cancel pending work with
`publisher.cancelScheduled({ publicationId })` before release.

## Process a Pull delivery

The example handles one poll. In a running worker, poll both `Lane.NORMAL`
and `Lane.REDRIVE` on each partition with distinct live Consumer IDs.
An empty poll has neither a Delivery nor a Receipt.

```js
import { readFileSync } from "node:fs";
import { Lane, Reason, WhistleClient } from "anaregdesign-whistle-sdk";

const worker = new WhistleClient({
  namespace: "flint",
  baseUrl: "https://whistle.example.com",
  ca: readFileSync("/run/whistle/ca.pem"),
  cert: readFileSync("/run/whistle/mail-worker/cert.pem"),
  key: readFileSync("/run/whistle/mail-worker/key.pem"),
});

export async function pollOnce(lane, partition, consumer, persist, signal) {
  const { delivery, receipt } = await worker.pull({
    subscription: "mail", lane, partition, consumer,
  }, { signal, timeoutMs: 25_000 });
  if (!delivery) return;

  try {
    await persist(delivery.publicationId, delivery.message.data);
  } catch (error) {
    await worker.nack({ receipt, reasonCode: Reason.DEPENDENCY_FAILURE });
    throw error;
  }
  await worker.ack({ receipt });
}

// For a single partition, call pollOnce(Lane.NORMAL, 0, "worker-1", persist, signal).
```

Make `persist` idempotent across attempts and redrives. Keep the Receipt
private and pass it back unchanged. Finish before `delivery.deadline`.
To extend a live lease, call `worker.extendLease({ receipt, deadline })`
with an absolute deadline and use the returned deadline. If an Ack reply
is lost, replay that Ack. A conflicting Nack can be rejected.

## Receive HTTP Push

Outbound Push uses its own configured bearer token or audience. Authenticate
the HTTP request, enforce a 512 KiB body limit while reading
it and pass the original UTF-8 bytes to `decodePush`. Check the route
before processing. The decoder validates the envelope and timing fields.
It does not authenticate the sender or check the current time.

```js
import { decodePush } from "anaregdesign-whistle-sdk";

export async function receiveAuthenticated(body, persist) {
  const delivery = decodePush(body);
  if (delivery.subscription !== "audit" || delivery.message.topic !== "jobs") {
    throw new Error("unexpected Push route");
  }
  await persist(delivery.publicationId, delivery.message.data, delivery.pushDeadline);
}
```

The [Continue](../../docs/push-continue.md) helpers and extended Push
attempt range require the updated checkout. Version 0.4.0 rejects attempt
33. For an enabled receiver, authenticate the request and call
`pushProgress(req.headers["whistle-progress"])` for its `bigint` offer.
After durably advancing beyond the offer, return the status and headers
from `continuePush(checkpoint)`. Both helpers throw on malformed values.

Return HTTP 2xx only after durable success and allow time for Whistle to
observe the response before `pushDeadline`. A Push carries no ACK token.

## Inspection, operations and errors

| Task | Methods |
| --- | --- |
| Inspect delivery and backlog | `getEvent`, `getProgress`, `listDeliveryHistory` |
| Read limits or control reservations | `getSubscription`, `setPaused` |
| Operate the dead letter queue | `listDeadLetters`, `getDeadLetter`, `redrive`, `discard` |

Use `getEvent({ lookup: { case: "originalEventId", value: delivery.origin.eventId } })`
for the original event. On list calls pass each `nextPageToken` back
as `pageToken` until empty. Operator commands require `expectedRevision`
and a fresh `operationId`. Reuse the complete request after a lost reply.
See the [integration test](https://github.com/anaregdesign/whistle/blob/main/sdks/node/test/hitch.mjs)
for all 16 methods.

RPCs take an optional second argument `{ signal, timeoutMs }`. The default
timeout is 30 seconds. The SDK never follows redirects or retries a call.
Catch `ConnectError` and inspect `error.code` using the exported `Code`
enum. A timeout can leave a write committed. Keep credentials, receipts
and payloads out of logs.

## Development

From the repository root, use Node.js 22+, Bun 1.3.14, OpenSSL 3,
Buf 1.72.0 and the pinned Lean toolchain.

```sh
(cd formal && lake build)
cd sdks/node
npm ci --ignore-scripts
npm run generate
npm run build
npm test
npm run test:bun
npm run test:lean
npm run test:package
cd ../..
WHISTLE_TEST_NODE=1 scripts/check-hitch.sh
```

The local tests issue short-lived certificates using OpenSSL. The package
test uses Bash to install a tarball in a fresh directory and test mTLS on
both runtimes. The last command also needs Go and Docker Compose. It runs
the SDK on Node.js 22 with a disposable Whistle Server and three Hitch Stores.
