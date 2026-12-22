import { Buffer } from "node:buffer";
import { type DescMessage, type JsonObject, ScalarType, fromJsonString, protoInt64, toBinary } from "@bufbuild/protobuf";
import { type Delivery, DeliverySchema, Lane, type Message, MessageSchema, type Origin } from "./gen/whistle/v1/whistle_pb.js";

const name = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,63}$/;
const maxPushBytes = 512 << 10;
const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export function validNamespace(value: string): boolean {
  return typeof value === "string" && /^[a-z][a-z0-9-]{0,55}$/.test(value);
}

export function validOpaqueId(id: string): boolean {
  return typeof id === "string" && /^[!-~]{1,256}$/.test(id);
}

/** Structural checks only. Push authentication is the receiver's responsibility. */
export type VerifiedDelivery = Delivery & { message: Message; origin: Origin };

// Shared by Pull and Push. Only the caller knows which deadline and
// credential fields are appropriate for its delivery mode.
export function validDelivery(d: Delivery | undefined, maxAttempt: number): d is VerifiedDelivery {
  const m = d?.message;
  const o = d?.origin;
  if (!d || !validNamespace(d.namespace) || !m || !o || !name.test(m.topic) || !name.test(m.id) || !name.test(d.subscription) ||
      m.data.length === 0 || m.data.length > (256 << 10) ||
      toBinary(MessageSchema, m).length - m.data.length > (16 << 10) ||
      d.partition >= 0xffff_ffff || o.partition >= 0xffff_ffff || d.transportEventId.length !== 32 || o.eventId.length !== 32 ||
      d.attempt < 1 || d.attempt > maxAttempt || m.notBefore < 0n || d.deadline <= m.notBefore ||
      (m.expiresAt !== 0n && d.deadline > m.expiresAt) ||
      !validOpaqueId(d.publicationId) || !validOpaqueId(d.deliveryId)) {
    return false;
  }
  const sameEvent = Buffer.compare(d.transportEventId, o.eventId) === 0;
  if (d.lane === Lane.NORMAL) {
    return d.cycle === 0n && sameEvent && d.partition === o.partition && d.offset === o.offset;
  }
  return d.lane === Lane.REDRIVE && d.cycle > 0n && !sameEvent;
}

// A bare number can round to a different integer before Protobuf sees it.
function exactNumbers(_key: string, value: unknown, context?: { source?: string }) {
  if (typeof value === "number" && (!Number.isSafeInteger(value) || !/^-?\d+$/.test(context?.source ?? ""))) {
    throw new Error("invalid integer");
  }
  return value;
}

// Reject non-decimal integer strings and concatenated base64 without
// imposing any numeric or base64 restrictions on attribute strings.
function validEncoding(schema: DescMessage, json: JsonObject): boolean {
  for (const field of schema.fields) {
    const value = json[field.jsonName] ?? json[field.name];
    if (value == null) continue;
    if (field.fieldKind === "message") {
      if (!validEncoding(field.message, value as JsonObject)) return false;
    } else if (field.scalar === ScalarType.BYTES) {
      if (typeof value !== "string" || !/^(?:[A-Za-z0-9+/]+|[A-Za-z0-9_-]+)={0,2}$/.test(value) ||
          (value.endsWith("=") && value.length % 4 !== 0)) return false;
    } else if (field.scalar === ScalarType.INT64 || field.scalar === ScalarType.UINT64 ||
               field.scalar === ScalarType.UINT32) {
      if (typeof value === "string" ? !/^-?(0|[1-9][0-9]*)$/.test(value) : !Number.isSafeInteger(value)) return false;
    }
  }
  return true;
}

/**
 * Decode one authenticated Push body (up to 512 KiB). Verify the Topic and
 * Subscription before processing. Respond with 2xx only after success and
 * allow time for the response to reach Whistle before pushDeadline.
 */
export function decodePush(body: Uint8Array | string): VerifiedDelivery {
  if (!protoInt64.supported) throw new Error("Whistle requires Protobuf bigint support");
  try {
    if (Buffer.byteLength(body) <= maxPushBytes) {
      const text = typeof body === "string" ? body : utf8.decode(body);
      // fromJsonString rejects duplicate keys before JSON.parse can hide them.
      const d = fromJsonString(DeliverySchema, text);
      if (validDelivery(d, 65567) && d.pushDeadline > d.message.notBefore && d.pushDeadline <= d.deadline &&
          validEncoding(DeliverySchema, JSON.parse(text, exactNumbers))) return d;
    }
  } catch {
    // Parser diagnostics may contain private payloads or credentials.
  }
  throw new Error("invalid Whistle Push delivery");
}

/** Read Whistle-Progress from an authenticated Push request. */
export function pushProgress(value: string | string[] | undefined): bigint {
  if (typeof value !== "string" || !/^(0|[1-9][0-9]{0,19})$/.test(value) ||
      BigInt(value) > 18446744073709551615n) {
    throw new Error("missing or invalid Whistle-Progress");
  }
  return BigInt(value);
}

/** HTTP response for a durable checkpoint strictly above pushProgress. */
export function continuePush(checkpoint: bigint) {
  if (typeof checkpoint !== "bigint" || checkpoint <= 0n || checkpoint > 18446744073709551615n) {
    throw new Error("invalid Whistle checkpoint");
  }
  return { status: 409, headers: { "Whistle-Continue": String(checkpoint) } } as const;
}
