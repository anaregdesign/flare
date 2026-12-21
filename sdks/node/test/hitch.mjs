// Run inside the private three-Store fixture with WHISTLE_TEST_NODE=1.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Code, Lane, Reason, State, WhistleClient } from "anaregdesign-whistle-sdk";

const [{ name: namespace, topics: [topic] }] = JSON.parse(process.env.WHISTLE_NAMESPACES);
const pull = topic.subscriptions.find((s) => s.pull_client_uri);
function client(role) {
  return new WhistleClient({
    namespace,
    baseUrl: process.env.WHISTLE_TEST_URL,
    ca: readFileSync("/test-tls/server/ca.pem"),
    cert: readFileSync(`/test-tls/${role}/cert.pem`),
    key: readFileSync(`/test-tls/${role}/key.pem`),
  });
}
const publisher = client("publisher");
const worker = client("pull");

const key = { topic: topic.name, id: "node" };
const message = { ...key, data: Uint8Array.of(0, 128, 255), attributes: { lang: "日本語" } };
const published = await publisher.publish({ message });
assert.equal(published.duplicate, false);
assert.equal(published.dedupExpiresAt - published.admittedAt, 604800000n);
assert.deepEqual(await publisher.lookupPublish(key), { ...published, duplicate: true });
await assert.rejects(worker.publish({ message }), { code: Code.PermissionDenied });

const { delivery, receipt } = await worker.pull({
  subscription: pull.name, lane: Lane.NORMAL, partition: 0, consumer: "node-worker",
}, { timeoutMs: 25000 });
assert.equal(delivery?.publicationId, published.publicationId);
assert.deepEqual([...delivery.message.data], [...message.data]);
assert.equal(delivery.message.attributes.lang, message.attributes.lang);
const deadline = delivery.deadline + 10000n;
assert.equal((await worker.extendLease({ receipt, deadline })).deadline, deadline);
const ack = await worker.ack({ receipt });
assert.equal(ack.disposition, State.ACKNOWLEDGED);
assert.equal(ack.settledNext, delivery.offset + 1n);
assert.deepEqual(await worker.ack({ receipt }), ack);
await assert.rejects(worker.nack({ receipt, reasonCode: Reason.RETRY_REQUESTED }),
  { code: Code.FailedPrecondition });

const event = await worker.getEvent({
  lookup: { case: "originalEventId", value: delivery.origin.eventId },
});
assert.equal(event.publicationId, published.publicationId);
assert.deepEqual(event.subscriptions.map((s) => s.state), [State.ACKNOWLEDGED]);

const subscription = pull.name;
const scope = { subscription, lane: Lane.NORMAL, partition: 0 };
assert.equal((await worker.getProgress(scope)).settledNext, ack.settledNext);
const history = { publicationId: published.publicationId, subscription, pageSize: 2 };
const page = await worker.listDeliveryHistory(history);
assert.equal(page.records[1].leaseExtended, true);
assert.ok(page.nextPageToken);
const last = await worker.listDeliveryHistory({ ...history, pageToken: page.nextPageToken });
assert.equal(last.records[0].outcome, State.ACKNOWLEDGED);
assert.equal(last.nextPageToken, "");

const later = await publisher.publish({
  message: { ...message, id: "later", notBefore: BigInt(Date.now()) + 3600000n },
});
const canceled = await publisher.cancelScheduled({ publicationId: later.publicationId });
assert.equal(canceled.state, State.CANCELED);

const operator = client("operator");
const control = await operator.getSubscription({ subscription });
const pause = { subscription, expectedRevision: control.revision, operationId: "stop", paused: true };
const stopped = await operator.setPaused(pause);
assert.deepEqual(await operator.setPaused(pause), stopped);
await operator.setPaused({ subscription, expectedRevision: stopped.revision, operationId: "start", paused: false });

// One attempt per cycle in this fixture. Check both operator decisions.
const failed = await publisher.publish({ message: { ...message, id: "fail" } });
for (const lane of [Lane.NORMAL, Lane.REDRIVE]) {
  const work = await worker.pull({ ...scope, lane, consumer: "node-worker" });
  assert.equal(work.delivery.publicationId, failed.publicationId);
  const failure = await worker.nack({ receipt: work.receipt, reasonCode: Reason.INVALID_DATA });
  assert.equal(failure.disposition, State.DEAD_LETTERED);
  const { deadLetters } = await operator.listDeadLetters({ subscription });
  assert.deepEqual(deadLetters.map(d => d.deadLetterId), [failure.deadLetterId]);
  const entry = await operator.getDeadLetter({ deadLetterId: failure.deadLetterId, includePayload: true });
  assert.equal(entry.message.id, "fail");
  const command = { deadLetterId: failure.deadLetterId, expectedRevision: entry.deadLetter.revision };
  if (lane === Lane.NORMAL) {
    const queued = await operator.redrive({ ...command, operationId: "retry", reasonCode: Reason.RETRY_APPROVED });
    assert.equal(queued.cycle, 1n);
  } else {
    const discarded = await operator.discard({ ...command, operationId: "discard", reasonCode: Reason.UNPROCESSABLE });
    assert.equal(discarded.action.outcome, State.DISCARDED);
  }
}
assert.equal((await operator.listDeadLetters({ subscription })).deadLetters.length, 0);
