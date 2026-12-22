import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { Lane, decodePush, pushProgress, continuePush } from "anaregdesign-whistle-sdk";

const event = Buffer.alloc(32, 1).toString("base64");
const other = Buffer.alloc(32, 2).toString("base64");
const offset = "18446744073709551615";
const message = { topic: "jobs", id: "a/1", data: "AP8=", notBefore: "100", expiresAt: "200" };
const origin = { eventId: event, partition: 255, offset };
const push = { namespace: "flint",
  message, origin, subscription: "audit", publicationId: "pub", deliveryId: "del",
  lane: "LANE_NORMAL", transportEventId: event, partition: 255, offset,
  cycle: "0", attempt: 32, deadline: "200", pushDeadline: "200",
};

test("zero-based partition numbers fit a uint32 count", () => {
  const rows = readFileSync(new URL("./partition.tsv", import.meta.url), "utf8");
  for (const row of rows.trim().split("\n")) {
    const [p, accepted] = row.split(" ");
    const partition = Number(p);
    const raw = JSON.stringify({ ...push, partition, origin: { ...origin, partition } });
    if (accepted === "true") assert.equal(decodePush(raw).partition, partition);
    else assert.throws(() => decodePush(raw), /invalid Whistle Push/);
  }
});

test("Push accepts bounded attempts beyond the Pull limit", () => {
  for (const attempt of [33, 65567]) {
    assert.equal(decodePush(JSON.stringify({ ...push, attempt })).attempt, attempt);
  }
});

test("Push preserves opaque data, attributes and 64-bit positions in both lanes", () => {
  const raw = JSON.stringify({
    ...push, message: { ...message, attributes: { ["__proto__"]: "value", offset: "text" } },
  });
  const normal = decodePush(Buffer.from(raw));
  assert.equal(normal.lane, Lane.NORMAL);
  assert.equal(normal.offset, 18446744073709551615n);
  assert.equal(normal.pushDeadline, 200n);
  assert.deepEqual(normal.message.data, Uint8Array.of(0, 255));
  assert.deepEqual(normal.message.attributes, { ["__proto__"]: "value", offset: "text" });
  const redrive = decodePush(JSON.stringify({
    ...push, partition: 0, offset: "1", lane: "LANE_REDRIVE", transportEventId: other,
    cycle: "9007199254740993", pushDeadline: "101",
  }));
  assert.equal(redrive.lane, Lane.REDRIVE);
  assert.equal(redrive.cycle, 9007199254740993n);
  assert.equal(redrive.origin.offset, normal.offset);
  assert.equal(redrive.offset, 1n);
});

test("Push bounds raw bytes, decoded data and encoded Message metadata separately", () => {
  const data = Buffer.alloc(256 << 10).toString("base64");
  const raw = JSON.stringify({ ...push, message: { ...message, data, source: "é".repeat(8_000) } });
  const padded = raw + " ".repeat((512 << 10) - Buffer.byteLength(raw));
  assert.equal(decodePush(padded).message.data.length, 256 << 10);
  assert.throws(() => decodePush(padded + " "), /invalid Whistle Push/);
  assert.throws(() => decodePush(Buffer.from(padded + " ")), /invalid Whistle Push/);

  // The fields of this fixture, including data and source framing, use 21 bytes.
  const source = "x".repeat((16 << 10) - 21);
  const withSource = source => JSON.stringify({ ...push, message: { ...message, source } });
  assert.equal(decodePush(withSource(source)).message.source, source);
  assert.throws(() => decodePush(withSource(source + "x")), /invalid Whistle Push/);
});

test("Push rejects invalid identity, bounds, lanes and deadline order", () => {
  const invalidMessages = [
    { id: "a b" }, { topic: "x".repeat(65) }, { data: "" },
    { data: Buffer.alloc((256 << 10) + 1).toString("base64") },
    { source: "x".repeat(16 << 10) }, { notBefore: "-1" }, { expiresAt: "199" },
  ];
  for (const patch of [
    ...invalidMessages.map(fields => ({ message: { ...message, ...fields } })),
    { message: null }, { origin: null }, { subscription: "/" }, { deliveryId: "bad id" },
    { publicationId: "x".repeat(257) }, { partition: 256 }, { partition: 0 },
    { origin: { ...origin, eventId: "AA==" } }, { offset: "1" }, { transportEventId: other },
    { cycle: "1" }, { lane: 0 }, { lane: 3 }, { lane: "LANE_REDRIVE", cycle: "1" },
    { lane: "LANE_REDRIVE", transportEventId: other }, { attempt: 0 }, { attempt: 65568 },
    { pushDeadline: undefined }, { pushDeadline: "100" }, { pushDeadline: "201" },
  ]) {
    assert.throws(() => decodePush(JSON.stringify({ ...push, ...patch })), /invalid Whistle Push/);
  }
});

test("Push rejects ambiguous or malformed JSON and never echoes private data", () => {
  const raw = JSON.stringify(push);
  const badUtf8 = Buffer.from(raw.replace('"message":{', '"message":{"source":"!",'));
  badUtf8[badUtf8.indexOf("!")] = 0xff;
  for (const body of [
    "", raw + "{}", badUtf8,
    raw.replace('"message":{', '"message":{"source":"\\ud800",'),
    raw.replace('"message":{', '"message":{"topic":"secret",'),
    raw.replace('"origin":{', '"origin":{"event_id":null,'),
    raw.replace('"AP8="', '"YQ==Yg=="'),
    raw.replaceAll('"' + offset + '"', "9007199254740993"),
    raw.replace('"200"', '"0xc8"'),
    raw.replace('"cycle":"0"', '"cycle":1e-2000'),
    raw.replace('"pushDeadline":"200"', '"pushDeadline":199.99999999999999999'),
    JSON.stringify({ ...push, receipt: { ackToken: "secret" } }),
    JSON.stringify({ ...push, message: { ...message, ackToken: "secret" } }),
  ]) {
    assert.throws(() => decodePush(body), { message: "invalid Whistle Push delivery" });
  }
});

test("Push checkpoints use canonical uint64 fields", () => {
  for (const value of [undefined, ["1", "1"], "1, 2", "01", "-1", "1\n", "+1", "18446744073709551616"]) {
    assert.throws(() => pushProgress(value));
  }
  for (const value of [0, 0n, -1n, 18446744073709551616n]) assert.throws(() => continuePush(value));
  assert.equal(pushProgress("0"), 0n);
  const max = "18446744073709551615";
  assert.deepEqual(continuePush(pushProgress(max)), { status: 409, headers: { "Whistle-Continue": max } });
});
