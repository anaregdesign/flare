import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import test from "node:test";
import { create, toJsonString } from "@bufbuild/protobuf";
import { WhistleClient, Code, DeliverySchema, Lane, decodePush } from "anaregdesign-whistle-sdk";
import { fixture } from "./server.mjs";

// The model projects only scope, identity and times. Supply legal wire fields
// outside that projection and decode via the two public entry points.
function envelope(d) {
  if (!d) return undefined;
  const { notBefore, expiresAt, ...fields } = d;
  const eventId = new Uint8Array(32);
  return {
    ...fields, namespace: "flint", cycle: BigInt(d.cycle), deadline: BigInt(d.deadline), pushDeadline: BigInt(d.pushDeadline),
    message: { topic: "jobs", id: "id", data: Uint8Array.of(1),
      notBefore: BigInt(notBefore), expiresAt: BigInt(expiresAt) },
    attempt: 1, origin: { eventId, partition: d.partition },
    transportEventId: d.lane === Lane.NORMAL ? eventId : new Uint8Array(32).fill(1),
  };
}

test("Pull binding and Push windows agree with Whistle.Sdk", async t => {
  const output = execFileSync("lake", ["env", "lean", "-DwarningAsError=true", "--run", "SdkVectors.lean"], {
    cwd: new URL("../../../formal/", import.meta.url), encoding: "utf8",
  });
  let response;
  const { client, calls } = await fixture(t, () => response);
  const counts = { pull: [0, 0], push: [0, 0] };
  for (const line of output.trim().split("\n")) {
    const { request, mode, delivery: d, receipt: r, accepted } = JSON.parse(line);
    const delivery = envelope(d);
    counts[mode][Number(accepted)]++;
    if (mode === "pull") {
      const receipt = r ? { ...r, namespace:"flint", cycle: BigInt(r.cycle), ackToken: new Uint8Array(r.tokenBytes) } : undefined;
      response = { delivery, receipt };
      const poll = client.pull(request);
      if (accepted) {
        const result = await poll;
        assert.equal(result.delivery?.deliveryId, delivery?.deliveryId, line);
        assert.equal(result.receipt?.consumer, receipt?.consumer, line);
      } else {
        await assert.rejects(poll, { code: Code.DataLoss, rawMessage: "invalid Whistle Pull response" }, line);
      }
    } else {
      const json = toJsonString(DeliverySchema, create(DeliverySchema, delivery));
      if (accepted) assert.equal(decodePush(json).deliveryId, d.deliveryId, line);
      else assert.throws(() => decodePush(json), /invalid Whistle Push delivery/, line);
    }
  }
  assert.deepEqual(counts, { pull: [84, 9], push: [63, 10] });
  assert.equal(calls.length, 93);
});

test("Client Namespace acceptance agrees with Whistle.Namespace", () => {
  const output = execFileSync("lake", ["env", "lean", "-DwarningAsError=true", "--run", "../scripts/verify-namespace.lean"], {
    cwd: new URL("../../../formal/", import.meta.url), encoding: "utf8",
  });
  const lines = output.trimEnd().split("\n");
  assert.equal(lines.length, 17);
  for (const line of lines) {
    const [, namespace, valid] = line.split("\t");
    const build = () => new WhistleClient({ namespace, baseUrl:"https://whistle.test", ca:"ca", cert:"cert", key:"key" });
    if (valid === "true") assert.doesNotThrow(build);
    else assert.throws(build, TypeError);
  }
});
