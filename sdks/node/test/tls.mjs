import assert from "node:assert/strict";
import test from "node:test";
import { ConnectError, Lane, WhistleClient } from "anaregdesign-whistle-sdk";
import { pki } from "./pki.mjs";
import { fixture } from "./server.mjs";

test("the packed client verifies the server CA and presents a trusted client certificate", async t => {
  const { client, calls, options } = await fixture(t, () => ({}));
  const poll = { subscription: "mail", consumer: "worker", lane: Lane.NORMAL, partition: 0 };
  await assert.rejects(new WhistleClient({ ...options, ca: options.cert }).pull(poll), ConnectError);
  // A trusted leaf with only the serverAuth EKU is invalid as a client.
  await assert.rejects(new WhistleClient({ ...options, ...pki.server }).pull(poll), ConnectError);
  assert.deepEqual(await client.pull(poll), {});
  assert.equal(calls.length, 1);
  assert.equal(calls[0].headers.authorization, undefined);
});
