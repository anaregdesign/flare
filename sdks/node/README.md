# Whistle SDK for Node.js and Bun

Use `anaregdesign-whistle-sdk` to publish work, run a Pull worker or decode HTTP Push
deliveries. The package ships ES modules and TypeScript declarations for
Node.js 22+ and Bun 1.3.14. It targets [Whistle v0.4.0](https://github.com/anaregdesign/whistle/tree/v0.4.0)
and uses binary Protobuf over Connect.

## Install

```sh
npm install anaregdesign-whistle-sdk@0.1.0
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
npm install /path/to/whistle/sdks/node/anaregdesign-whistle-sdk-0.1.0.tgz
```

## Publish

Provision the [Topic, Subscriptions and role credentials](https://github.com/anaregdesign/whistle/blob/main/docs/configuration.md#topics-and-credentials)
first. Give each role its own client. Set `baseUrl` to the HTTPS service URL.
For a private CA, supply `ca` as a PEM string or Buffer. Plain HTTP is
limited to literal loopback IP addresses such as `http://127.0.0.1:8080`.

```js
import { readFileSync } from "node:fs";
import { WhistleClient } from "anaregdesign-whistle-sdk";

const baseUrl = "https://whistle.example.com";
const publisher = new WhistleClient({
  baseUrl,
  token: readFileSync("/run/whistle/publisher", "utf8").trim(),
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
  baseUrl: "https://whistle.example.com",
  token: readFileSync("/run/whistle/mail-worker", "utf8").trim(),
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

Authenticate the HTTP request, enforce a 512 KiB body limit while reading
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

From the repository root, use Node.js 22+, Bun 1.3.14, Buf 1.72.0 and the pinned Lean toolchain.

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

The package test uses Bash and OpenSSL 3 to install a tarball in a fresh
directory and test HTTPS on both runtimes. The last command also needs Go and local Docker
Compose. It runs the SDK on Node.js 22 with a disposable Whistle Server and
three Hitch Stores.
