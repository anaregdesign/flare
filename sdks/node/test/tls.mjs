import assert from "node:assert/strict";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createServer } from "node:https";
import test from "node:test";
import { ConnectError, Lane, WhistleClient } from "anaregdesign-whistle-sdk";

test("the packed client verifies the server certificate and accepts a private CA", async t => {
  const cert = readFileSync("cert.pem");
  const key = readFileSync("key.pem");
  const headers = [];
  const server = createServer({ key, cert }, (req, res) => {
    headers.push(req.headers.authorization);
    req.resume();
    res.writeHead(200, { "Content-Type": "application/proto" }).end();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });

  const options = { baseUrl: `https://127.0.0.1:${server.address().port}`, token: "fixture" };
  const poll = { subscription: "mail", consumer: "worker", lane: Lane.NORMAL, partition: 0 };
  await assert.rejects(new WhistleClient(options).pull(poll), ConnectError);
  assert.deepEqual(await new WhistleClient({ ...options, ca: cert }).pull(poll), {});
  assert.deepEqual(headers, ["Bearer fixture"]);
});
