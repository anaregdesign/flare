import { Code, ConnectError, Lane, Reason, State, WhistleClient, decodePush, type ClientOptions, type PublishMessage } from "anaregdesign-whistle-sdk";

async function worker(options: ClientOptions, signal: AbortSignal) {
  // @ts-expect-error Legacy bearer options cannot establish an RPC identity.
  new WhistleClient({ baseUrl: options.baseUrl, token: "legacy" });
  const client = new WhistleClient(options);
  const scope = { subscription: "mail", lane: Lane.NORMAL, partition: 0 };
  const { delivery, receipt } = await client.pull({ ...scope, consumer: "worker-1" }, { signal });
  if (!delivery) return;

  const payload: Uint8Array = delivery.message.data;
  const offset: bigint = delivery.origin.offset;
  if (!payload.length) return client.nack({ receipt, reasonCode: Reason.INVALID_DATA });
  await client.extendLease({ receipt, deadline: delivery.deadline + 1000n });
  const result = await client.ack({ receipt });
  return result.disposition === State.ACKNOWLEDGED && result.settledNext > offset;
}

async function publisher(client: WhistleClient) {
  const message: PublishMessage = { topic: "jobs", id: "id", data: new Uint8Array([1]), notBefore: 123n };
  const { publicationId } = await client.publish({ message });
  await client.getEvent({ lookup: { case: "publicationId", value: publicationId } });
  try {
    await client.cancelScheduled({ publicationId });
  } catch (e) {
    if (!(e instanceof ConnectError) || e.code !== Code.FailedPrecondition) throw e;
  }
  // @ts-expect-error int64 timestamps must preserve integer precision
  await client.publish({ message: { ...message, notBefore: 123 } });
  // @ts-expect-error Push deliveries have no ACK authority
  await client.ack({ receipt: decodePush("{}") });
}
