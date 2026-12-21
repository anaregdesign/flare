import { isIPv4 } from "node:net";
import { type DescMessage, type DescMethodUnary, type Message, type MessageInitShape, protoInt64 } from "@bufbuild/protobuf";
import { Code, ConnectError, type Transport } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-node";
import { validDelivery, validOpaqueId, type VerifiedDelivery } from "./delivery.js";
import { checkedRequest } from "./request.js";
import * as pb from "./gen/whistle/v1/whistle_pb.js";

export interface ClientOptions {
  baseUrl: string;
  /** One role's bearer token, without the Bearer prefix. */
  token: string;
  /** Optional PEM bundle for a private server CA. */
  ca?: string | Uint8Array;
}

export interface CallOptions {
  signal?: AbortSignal;
  /** Positive milliseconds, defaults to 30 seconds. */
  timeoutMs?: number;
}

// Accept plain objects while keeping operationally significant fields required.
type Fields<T extends Message, Optional extends keyof T = never> =
  Omit<T, keyof Message | Optional> & Partial<Pick<T, Optional>>;

export type PublishMessage = Pick<pb.Message, "topic" | "id" | "data"> & Partial<Fields<pb.Message>>;
export type PullResult =
  | { delivery?: undefined; receipt?: undefined }
  | { delivery: VerifiedDelivery; receipt: pb.Receipt };

function endpoint(input: string): string {
  const authority = typeof input === "string" && /^https?:\/\/([^/]+)/i.exec(input)?.[1];
  if (!authority || /[?#\\\s\x00-\x1f\x7f]/.test(input) || authority.includes("@") ||
      authority.endsWith(":") || !URL.canParse(input)) {
    throw new TypeError("invalid Whistle base URL");
  }
  const url = new URL(input);
  if (url.port === "0") throw new TypeError("invalid Whistle port");
  if (url.protocol === "http:") {
    // URL canonicalizes e.g. 127.1, hexadecimal and integer hosts. Require a literal IP.
    const host = authority.replace(/:\d+$/, "");
    const loopback = (isIPv4(host) && host.startsWith("127.")) ||
      url.hostname === "[::1]" || /^\[::ffff:7f[\da-f]{2}:[\da-f]{1,4}\]$/.test(url.hostname);
    if (!loopback) throw new TypeError("Whistle requires HTTPS outside loopback");
  }
  return url.href;
}

function requireInput(ok: unknown, detail: string): asserts ok {
  if (!ok) throw new ConnectError(detail, Code.InvalidArgument);
}

function checkResponse(ok: unknown, method: string): asserts ok {
  if (!ok) throw new ConnectError(`invalid Whistle ${method} response`, Code.DataLoss);
}

function checkPublication(reply: pb.PublishResponse, topic: string, id: string) {
  checkResponse(reply.topic === topic && reply.id === id && validOpaqueId(reply.publicationId), "Publish");
}

function checkReceipt(receipt?: pb.Receipt) {
  requireInput(receipt && typeof receipt.cycle === "bigint" && receipt.ackToken?.length === 32,
    "Pull receipt required");
}

/** A single role on a Whistle server. No automatic retries or redirects. */
export class WhistleClient {
  readonly #transport: Transport;
  readonly #authorization: string;

  constructor({ baseUrl, token, ca }: ClientOptions) {
    if (!protoInt64.supported) throw new Error("Whistle requires Protobuf bigint support");
    if (typeof token !== "string" || token.length > 4096 || !/^[A-Za-z0-9._~+/-]+=*$/.test(token)) {
      throw new TypeError("invalid Whistle bearer token");
    }
    this.#authorization = "Bearer " + token;
    this.#transport = createConnectTransport({
      baseUrl: endpoint(baseUrl),
      httpVersion: "1.1",
      nodeOptions: ca === undefined ? {} : { ca: Buffer.from(ca) },
      useBinaryFormat: true,
      readMaxBytes: 512 << 10,
      writeMaxBytes: 512 << 10,
      defaultTimeoutMs: 30_000,
    });
  }

  async #call<I extends DescMessage, O extends DescMessage>(
    method: DescMethodUnary<I, O>, input: MessageInitShape<I>, { signal, timeoutMs }: CallOptions = {},
  ) {
    requireInput(timeoutMs === undefined || (Number.isInteger(timeoutMs) && timeoutMs > 0 && timeoutMs <= 0x7fffffff),
      "invalid timeoutMs");
    const request = checkedRequest(method.input, input).message as MessageInitShape<I>;
    const response = await this.#transport.unary(method, signal, timeoutMs,
      { Authorization: this.#authorization }, request);
    return response.message;
  }

  /** Keep the same producer fields to reconcile a lost reply within the deduplication window. */
  async publish(request: { message: PublishMessage }, options?: CallOptions) {
    const m = request?.message;
    requireInput(m?.data instanceof Uint8Array && m.data.length > 0 && m.data.length <= (256 << 10),
      "message with 1 to 262144 data bytes required");
    const { topic, id } = m;
    const reply = await this.#call(pb.WhistleService.method.publish, request, options);
    checkPublication(reply, topic, id);
    return reply;
  }

  async lookupPublish(request: Fields<pb.LookupPublishRequest>, options?: CallOptions) {
    requireInput(request, "producer key required");
    const { topic, id } = request;
    const reply = await this.#call(pb.WhistleService.method.lookupPublish, request, options);
    checkPublication(reply, topic, id);
    checkResponse(reply.duplicate, "LookupPublish");
    return reply;
  }

  async cancelScheduled(request: Fields<pb.CancelScheduledRequest>, options?: CallOptions) {
    requireInput(request, "publication required");
    const { publicationId } = request;
    const reply = await this.#call(pb.WhistleService.method.cancelScheduled, request, options);
    checkResponse(reply.publicationId === publicationId && reply.state === pb.State.CANCELED &&
      reply.actor === "publisher", "CancelScheduled");
    return reply;
  }

  /** Preserve the private receipt unchanged for this attempt. Empty polls carry neither field. */
  async pull(request: Fields<pb.PullRequest>, options?: CallOptions): Promise<PullResult> {
    requireInput(Number.isInteger(request?.partition), "partition required");
    const { subscription, lane, partition, consumer } = request;
    const { delivery: d, receipt: r } = await this.#call(pb.WhistleService.method.pull, request, options);
    if (!d && !r) return {};
    checkResponse(validDelivery(d) && d.pushDeadline === 0n && d.subscription === subscription &&
      d.lane === lane && d.partition === partition && r && r.subscription === subscription &&
      r.lane === lane && r.partition === partition && r.consumer === consumer &&
      r.publicationId === d.publicationId && r.cycle === d.cycle && r.deliveryId === d.deliveryId &&
      r.ackToken.length === 32, "Pull");
    return { delivery: d, receipt: r };
  }

  /** Confirm only after durable processing. */
  async ack(request: { receipt: pb.Receipt }, options?: CallOptions) {
    checkReceipt(request?.receipt);
    return this.#call(pb.WhistleService.method.ack, request, options);
  }

  async nack(request: { receipt: pb.Receipt; reasonCode: pb.Reason }, options?: CallOptions) {
    checkReceipt(request?.receipt);
    return this.#call(pb.WhistleService.method.nack, request, options);
  }

  /** Request an absolute UTC Unix millisecond deadline, retaining the original receipt. */
  async extendLease(request: { receipt: pb.Receipt; deadline: bigint }, options?: CallOptions) {
    checkReceipt(request?.receipt);
    const { deadline } = request;
    requireInput(typeof deadline === "bigint" && deadline > 0n, "positive bigint deadline required");
    const reply = await this.#call(pb.WhistleService.method.extendLease, request, options);
    checkResponse(reply.deadline >= deadline, "ExtendLease");
    return reply;
  }

  async getSubscription(request: Fields<pb.GetSubscriptionRequest>, options?: CallOptions) {
    requireInput(request, "subscription required");
    const { subscription } = request;
    const reply = await this.#call(pb.WhistleService.method.getSubscription, request, options);
    checkResponse(reply.subscription === subscription, "GetSubscription");
    return reply;
  }

  async setPaused(request: Fields<pb.SetPausedRequest>, options?: CallOptions) {
    requireInput(request, "pause command required");
    const { subscription, operationId, paused, expectedRevision } = request;
    requireInput(typeof paused === "boolean" && typeof expectedRevision === "bigint",
      "paused and bigint expectedRevision required");
    const reply = await this.#call(pb.WhistleService.method.setPaused, request, options);
    checkResponse(reply.subscription === subscription && reply.operationId === operationId &&
      reply.paused === paused && reply.revision === expectedRevision + 1n, "SetPaused");
    return reply;
  }

  async getProgress(request: Fields<pb.GetProgressRequest>, options?: CallOptions) {
    requireInput(Number.isInteger(request?.partition), "partition required");
    const { subscription, lane, partition } = request;
    const p = await this.#call(pb.WhistleService.method.getProgress, request, options);
    checkResponse(p.subscription === subscription && p.lane === lane && p.partition === partition &&
      partition < p.partitions && p.hitchNext <= p.settledNext && p.settledNext <= p.endOffset &&
      p.cleanupLag === p.settledNext - p.hitchNext && p.cleanupLag <= 1n &&
      p.backlog === p.endOffset - p.settledNext, "GetProgress");
    return p;
  }

  async getEvent(request: { lookup: Exclude<pb.GetEventRequest["lookup"], { case: undefined }> }, options?: CallOptions) {
    requireInput(request?.lookup, "event lookup required");
    return this.#call(pb.WhistleService.method.getEvent, request, options);
  }

  async listDeliveryHistory(request: Fields<pb.ListDeliveryHistoryRequest, "pageToken" | "pageSize">, options?: CallOptions) {
    return this.#call(pb.WhistleService.method.listDeliveryHistory, request, options);
  }

  async listDeadLetters(request: Fields<pb.ListDeadLettersRequest, "pageToken" | "pageSize">, options?: CallOptions) {
    return this.#call(pb.WhistleService.method.listDeadLetters, request, options);
  }

  async getDeadLetter(request: Fields<pb.GetDeadLetterRequest, "includePayload">, options?: CallOptions) {
    return this.#call(pb.WhistleService.method.getDeadLetter, request, options);
  }

  async redrive(request: Fields<pb.RedriveRequest>, options?: CallOptions) {
    requireInput(typeof request?.expectedRevision === "bigint", "bigint expectedRevision required");
    return this.#call(pb.WhistleService.method.redrive, request, options);
  }

  async discard(request: Fields<pb.DiscardRequest>, options?: CallOptions) {
    requireInput(typeof request?.expectedRevision === "bigint", "bigint expectedRevision required");
    return this.#call(pb.WhistleService.method.discard, request, options);
  }
}
