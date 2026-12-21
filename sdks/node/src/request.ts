import { type DescMessage, ScalarType } from "@bufbuild/protobuf";
import { reflect, type ReflectMessage } from "@bufbuild/protobuf/reflect";
import { Code, ConnectError } from "@connectrpc/connect";

function record(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

// Buf initializers intentionally ignore unknown properties and coerce scalars.
// A misspelled notBefore could turn scheduled work into immediate delivery.
// Use the generated descriptors to check and materialize one snapshot instead.
export function checkedRequest(schema: DescMessage, input: unknown): ReflectMessage {
  const invalid = () => new ConnectError(`invalid ${schema.name} fields`, Code.InvalidArgument);
  if (!record(input)) throw invalid();
  const result = reflect(schema);
  try {
    for (const [key, value] of Object.entries(input)) {
      if (key === "$typeName" && value === schema.typeName) continue;
      const member = schema.members.find(m => m.localName === key);
      if (!member) throw invalid();
      if (value === undefined) continue;
      if (member.kind === "oneof") {
        if (!record(value)) throw invalid();
        const selected = member.fields.find(f => f.localName === value.case);
        if (!selected) throw invalid();
        result.set(selected, value.value);
      } else if (member.fieldKind === "message") {
        result.set(member, checkedRequest(member.message, value));
      } else if (member.fieldKind === "map") {
        if (!record(value)) throw invalid();
        const map = result.get(member);
        for (const [k, v] of Object.entries(value)) map.set(k, v);
      } else {
        if ((member.scalar === ScalarType.INT64 || member.scalar === ScalarType.UINT64) &&
            typeof value !== "bigint") throw invalid();
        result.set(member, value);
      }
    }
  } catch {
    // Reflection errors can include the value, including receipt bytes.
    throw invalid();
  }
  return result;
}
