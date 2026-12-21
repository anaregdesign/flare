import { once } from "node:events";
import { createServer } from "node:http";
import { buffer } from "node:stream/consumers";
import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { WhistleClient, WhistleService } from "anaregdesign-whistle-sdk";

// Serve one binary Connect endpoint locally. Callers inspect what actually crossed the wire.
export async function fixture(t, reply) {
  const calls = [];
  const server = createServer(async (req, res) => {
    const method = WhistleService.methods.find(m => req.url === "/api/whistle.v1.WhistleService/" + m.name);
    const body = await buffer(req);
    const message = method && fromBinary(method.input, body);
    calls.push({ method: method?.localName, headers: req.headers, message });
    if (!method) return res.writeHead(404).end();
    const value = reply(method.localName, res);
    if (value === undefined) return; // handler owns the response
    const bytes = toBinary(method.output, create(method.output, value));
    res.writeHead(200, { "Content-Type": "application/proto" }).end(bytes);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}/api/`;
  return { calls, client: new WhistleClient({ baseUrl, token: "fixture-token" }) };
}
