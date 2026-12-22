import assert from "node:assert/strict";
import test from "node:test";
import { create, equals } from "@bufbuild/protobuf";
import { Code, ConnectError, Lane, Reason, ReceiptSchema, State, WhistleClient, WhistleService } from "anaregdesign-whistle-sdk";
import { fixture } from "./server.mjs";

const key = { topic: "jobs", id: "job-1" };
const message = { ...key, data: Uint8Array.of(0, 1, 255), attributes: { lang: "日本語", ["__proto__"]: "ok" },
  notBefore: 300n, expiresAt: 90000n };
const publication = { ...key, publicationId: "pub", admittedAt: 200n, dedupExpiresAt: 604800200n };
const route = { subscription: "mail", partition: 1, lane: Lane.NORMAL };
const poll = { ...route, consumer: "worker" };
const identity = { namespace: "flint", publicationId: "pub", deliveryId: "d", cycle: 0n };
const receipt = { ...poll, ...identity, ackToken: new Uint8Array(32).fill(42) };
const eventId = new Uint8Array(32).fill(7);
const offset = 9007199254740993n;
const delivery = { ...route, ...identity, message, attempt: 1, deadline: 31000n, offset,
  transportEventId: eventId, origin: { partition: 1, offset, eventId } };
const progress = { ...route, partitions: 2, hitchNext: offset, settledNext: offset + 1n,
  endOffset: offset + 4n, cleanupLag: 1n, backlog: 3n };
const pause = { subscription: "mail", operationId: "stop", expectedRevision: offset, paused: true };
const paused = { subscription: "mail", operationId: "stop", revision: offset + 1n, paused: true };
const action = { deadLetterId: "entry", expectedRevision: 18446744073709551615n, operationId: "op" };

test("all RPCs use authenticated binary Connect and preserve typed requests and replies", async t => {
  const cases = {
    publish: [{ message }, publication],
    lookupPublish: [key, { ...publication, duplicate: true }],
    cancelScheduled: [{ publicationId: "pub" }, { publicationId: "pub", state: State.CANCELED, actor: "publisher" }],
    pull: [poll, { delivery, receipt }],
    ack: [{ receipt }, { disposition: State.ACKNOWLEDGED, settledNext: offset + 1n }],
    nack: [{ receipt, reasonCode: Reason.RETRY_REQUESTED }, { disposition: State.RETRY_WAITING, retryAt: 500n }],
    extendLease: [{ receipt, deadline: 60000n }, { deadline: 61000n }],
    getSubscription: [{ subscription: "mail" }, { subscription: "mail", revision: offset }],
    setPaused: [pause, paused],
    getProgress: [route, progress],
    getEvent: [{ lookup: { case: "originalEventId", value: eventId } }, { publicationId: "pub", origin: delivery.origin }],
    listDeliveryHistory: [{ publicationId: "pub", subscription: "mail", pageToken: "a", pageSize: 2 },
      { records: [{ revision: offset }, { revision: offset + 1n }], nextPageToken: "b" }],
    listDeadLetters: [{ subscription: "mail" }, { deadLetters: [{ deadLetterId: "entry" }] }],
    getDeadLetter: [{ deadLetterId: "entry", includePayload: true }, { message }],
    redrive: [{ ...action, reasonCode: Reason.REMEDIATED }, { cycle: 1n }],
    discard: [{ ...action, reasonCode: Reason.OBSOLETE }, { action: { outcome: State.DISCARDED } }],
  };
  const { client, calls } = await fixture(t, method => cases[method][1]);
  assert.deepEqual(Object.keys(cases).sort(), WhistleService.methods.map(m => m.localName).sort());
  for (const [method, [request, response]] of Object.entries(cases)) {
    const result = await client[method](request, { timeoutMs: 4500, headers: { Authorization: "ignored" } });
    const call = calls.shift();
    assert.equal(call.method, method);
    assert.equal(call.headers.authorization, undefined);
    assert.equal(call.headers["content-type"], "application/proto");
    assert.equal(call.headers["connect-timeout-ms"], "4500");
    const { input, output } = WhistleService.method[method];
    assert.ok(equals(input, call.message, create(input, { ...request, namespace: "flint" })), method);
    assert.ok(equals(output, create(output, result), create(output, response)), method);
  }
  assert.equal(calls.length, 0);
});

test("Pull accepts an empty poll, then returns an unchanged capability for Ack", async t => {
  let result = {};
  const { client, calls } = await fixture(t, () => result);
  assert.deepEqual(await client.pull(poll), {});
  result = { delivery, receipt };
  const work = await client.pull(poll);
  assert.equal(work.delivery.offset, offset);
  result = { disposition: State.ACKNOWLEDGED };
  await client.ack({ receipt: work.receipt });
  assert.ok(equals(ReceiptSchema, calls[2].message.receipt, work.receipt));
});

test("reject inconsistent replies, including a mismatched Pull identity", async t => {
  let response;
  const { client } = await fixture(t, () => response);
  for (const [method, request, bad] of [
    ["publish", { message }, { ...publication, id: "other" }],
    ["publish", { message }, { ...publication, publicationId: " " }],
    ["lookupPublish", key, publication],
    ["cancelScheduled", { publicationId: "pub" }, { publicationId: "pub", actor: "publisher" }],
    ["getSubscription", { subscription: "mail" }, { subscription: "other" }],
    ["setPaused", pause, { ...paused, revision: offset }],
    ["extendLease", { receipt, deadline: 60000n }, { deadline: 59999n }],
    ["pull", poll, { delivery, receipt: { ...receipt, consumer: "other" } }],
    ["pull", poll, { delivery: { ...delivery, attempt: 33 }, receipt }],
    ["pull", poll, { delivery: { ...delivery, offset: 0n }, receipt }],
    ["pull", poll, { delivery: { ...delivery, pushDeadline: 500n }, receipt }],
    ...[{ lane: Lane.REDRIVE }, { partitions: 1 }, { hitchNext: offset + 2n }, { backlog: 0n },
      { endOffset: offset }, { cleanupLag: 0n }, { hitchNext: offset - 1n, cleanupLag: 2n }]
      .map(change => ["getProgress", route, { ...progress, ...change }]),
  ]) {
    response = bad;
    await assert.rejects(client[method](request), { code: Code.DataLoss }, method);
  }
});

test("reject invalid JS inputs before sending, including silent scheduling and payload coercions", async t => {
  const { client, calls } = await fixture(t, () => ({}));
  for (const patch of [
    { data: "abc" }, { data: new Uint8Array() }, { data: new Uint8Array((256 << 10) + 1) },
    { id: 123 }, { not_before: 1000n }, { expires_at: 10000n }, { notBefore: 1000 },
    { expiresAt: 1n << 63n }, { attributes: new Map() }, { attributes: { lang: 1 } },
    { attributes: { ["\ud800"]: "a", ["\ufffd"]: "b" } }, { source: "\ud800" },
  ]) {
    await assert.rejects(client.publish({ message: { ...message, ...patch } }), { code: Code.InvalidArgument });
  }
  for (const [method, request] of [
    ["ack", {}], ["nack", null], ["extendLease", { receipt, deadline: 0n }],
    ["pull", { ...poll, partition: undefined }], ["pull", { ...poll, partition: -1 }],
    ["setPaused", { ...pause, paused: "false" }], ["discard", { ...action, expectedRevision: 42 }],
    ["getDeadLetter", { deadLetterId: "entry", includePayload: "false" }],
    ["getEvent", { lookup: { case: "id", value: "pub" } }],
  ]) {
    await assert.rejects(client[method](request), { code: Code.InvalidArgument }, method);
  }
  await assert.rejects(client.pull(poll, { timeoutMs: 0 }), { code: Code.InvalidArgument });
  assert.equal(calls.length, 0);
});

test("client requires HTTPS and nonempty mTLS credentials for every endpoint", () => {
  const init = (baseUrl, opts) => new WhistleClient({ namespace: "flint", baseUrl, ca: "ca", cert: "cert", key: "key", ...opts });
  for (const url of ["https://example.org/path", "https://127.0.1.2", "https://[::1]:8080"]) init(url);
  for (const url of ["https://:443", "https://x:0", "https://x:", "https://x:65536", "https://secret@x",
    "https://x?", "https://x#secret", "https://x\\y", "https://x\ny", "https:///x", "file:///x",
    "http://127.0.0.1", "http://[::1]:8080", "http://localhost", "http://10.0.0.1",
    "http://127.0.0.1.example", "http://127.1", "http://2130706433"]) {
    assert.throws(() => init(url), e => e instanceof TypeError && !e.message.includes("secret"), url);
  }
  assert.throws(() => new WhistleClient({ baseUrl: "https://example.org", token: "legacy" }), TypeError);
  for (const field of ["ca", "cert", "key"]) {
    for (const value of ["", null, undefined, new Uint8Array(), {}]) {
      assert.throws(() => init("https://example.org", { [field]: value }), TypeError);
    }
  }
});

test("preserve Connect errors and never retry or follow redirects", async t => {
  const { client, calls } = await fixture(t, (method, res) => {
    if (method === "publish") {
      res.writeHead(307, { Location: "/other" }).end();
    } else {
      res.writeHead(503, { "Content-Type": "application/json" }).end('{"code":"unavailable","message":"busy"}');
    }
  });
  await assert.rejects(client.publish({ message }), ConnectError);
  await assert.rejects(client.pull(poll), { code: Code.Unavailable, rawMessage: "busy" });
  assert.deepEqual(calls.map(c => c.method), ["publish", "pull"]);
});

test("enforce per-call timeout, AbortSignal and the 512 KiB response limit", async t => {
  const controller = new AbortController();
  let cancel = false;
  const { client } = await fixture(t, (method, res) => {
    if (method !== "pull") return { id: "a".repeat(512 << 10) };
    // Leave the long poll open. A canceled request can reset the socket on Bun.
    res.on("error", error => assert.equal(error.code, "ECONNRESET"));
    if (cancel) controller.abort();
  });
  await assert.rejects(client.pull(poll, { timeoutMs: 100 }), { code: Code.DeadlineExceeded });
  // Cancel only once the server has read the second request body.
  cancel = true;
  await assert.rejects(client.pull(poll, { signal: controller.signal }), { code: Code.Canceled });
  await assert.rejects(client.getEvent({ lookup: { case: "publicationId", value: "pub" } }),
    { code: Code.ResourceExhausted });
});
