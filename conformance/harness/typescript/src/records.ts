// Logical record -> SDK-native record conversion: the only place this harness understands record
// bodies. RECORD_FORMAT_PROTO builds a protobufjs Message the SDK encodes, RECORD_FORMAT_JSON
// hands the record string to the SDK unchanged, and RECORD_FORMAT_ARROW builds an Arrow IPC stream
// (one row per record) the SDK ingests as-is.
//
// Only what the conversion needs is checked here: keys the schema does not declare, types that
// cannot be materialized, and integers that cannot be carried exactly. Everything else is the SDK's
// to judge.

import * as protobuf from "protobufjs";
// The extension's own export: the descriptor message types (DescriptorProto, ...). Importing it also
// adds `Type.fromDescriptor` (DescriptorProto bytes -> Type). Read the types from this import, not
// from `protobuf.descriptor`: that property is set only once the extension has loaded, after the
// `protobuf` namespace copy was made.
import * as descriptor from "protobufjs/ext/descriptor";
import * as arrow from "apache-arrow";
import { parse as losslessParse, isSafeNumber } from "lossless-json";
import { ArrowDataType, ArrowField } from "@databricks/zerobus-ingest-sdk";

/** Raised for caller-side record/schema problems the harness cannot convert; mapped to INVALID_ARGUMENT. */
export class RecordError extends Error {}

const INT32_MIN = -(2 ** 31);
const INT32_MAX = 2 ** 31 - 1;
const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

// protobufjs types `util.Long` as a bare constructor; `fromString` is a static of the `long` class.
const Long = protobuf.util.Long as unknown as { fromString(value: string): unknown };

/**
 * Check one integer value against its width. A JSON number is a double, so an int64 given as a
 * number is accepted only when it is a safe integer; a larger value arrives as a `bigint` (a bare
 * number past 2^53) or a decimal string. Nothing is wrapped or rounded silently.
 */
export function checkIntField(name: string, bits: 32 | 64, value: unknown): void {
  if (bits === 32) {
    if (typeof value !== "number" || !Number.isInteger(value) || value < INT32_MIN || value > INT32_MAX) {
      throw new RecordError(`field '${name}': ${String(value)} is out of range for int32`);
    }
    return;
  }
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) {
      throw new RecordError(`field '${name}': ${value} is not a safe integer; send int64 values beyond 2^53 as decimal strings`);
    }
    return;
  }
  if (typeof value === "bigint") {
    if (value < INT64_MIN || value > INT64_MAX) {
      throw new RecordError(`field '${name}': ${value} is out of range for int64`);
    }
    return;
  }
  if (typeof value === "string" && /^-?\d+$/.test(value)) {
    const v = BigInt(value);
    if (v < INT64_MIN || v > INT64_MAX) {
      throw new RecordError(`field '${name}': ${value} is out of range for int64`);
    }
    return;
  }
  throw new RecordError(`field '${name}': ${String(value)} is not a valid int64`);
}

/** Decode a serialized file and resolve its first top-level message. */
export function messageTypeFromDescriptor(bytes: Buffer): protobuf.Type {
  try {
    const desc: any = descriptor;
    const file = desc.FileDescriptorProto.decode(bytes);
    const message = file.messageType?.[0];
    if (!message?.name) throw new Error("no top-level message");
    const root = protobuf.Root.fromDescriptor(desc.FileDescriptorSet.create({ file: [file] }));
    const type = root.lookupType(file.package ? `${file.package}.${message.name}` : message.name);
    type.resolveAll();
    return type;
  } catch (e: any) {
    throw new RecordError(`file_descriptor_proto_bytes is not a valid FileDescriptorProto: ${e?.message ?? e}`);
  }
}

/** Extract the bare message descriptor expected by the SDK. */
export function sdkDescriptorFromFile(bytes: Buffer): Buffer {
  const desc: any = descriptor;
  const file = desc.FileDescriptorProto.decode(bytes);
  if (!file.messageType?.[0]?.name) throw new RecordError("file descriptor has no top-level message");
  return Buffer.from(desc.DescriptorProto.encode(file.messageType[0]).finish());
}

/**
 * Parse `record_json` as a JSON object, preserving integers exactly. The orchestrator writes an
 * int64 as a bare JSON number, which `JSON.parse` would round past 2^53. An integer token outside
 * the safe range becomes a `bigint` — not a string, which a real string field could not be told
 * apart from — so only the integer paths accept it; a safe integer stays a JS number.
 * `Number.isSafeInteger`, not `isSafeNumber`, gates integers (`isSafeNumber` would keep e.g.
 * 9007199254740994 as a number that `checkIntField` then rejects). Non-integer numbers use the
 * double round-trip check.
 */
export function parseRecordObject(recordJson: string): Record<string, unknown> {
  let value: unknown;
  try {
    value = losslessParse(recordJson, undefined, (numberString) => {
      if (/^-?\d+$/.test(numberString)) {
        const n = Number(numberString);
        return Number.isSafeInteger(n) ? n : BigInt(numberString);
      }
      return isSafeNumber(numberString) ? Number(numberString) : numberString;
    });
  } catch (e: any) {
    throw new RecordError(`record_json is not valid JSON: ${e?.message ?? e}`);
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new RecordError("record_json must be a JSON object");
  }
  return value as Record<string, unknown>;
}

/** Protobuf scalar integer types and their widths. */
const PROTO_INT_BITS: Record<string, 32 | 64 | undefined> = {
  int32: 32,
  sint32: 32,
  sfixed32: 32,
  int64: 64,
  sint64: 64,
  sfixed64: 64,
};

/**
 * Convert `record_json` into a protobufjs Message of `type`. Keys the descriptor does not declare
 * are rejected, since `fromObject` would otherwise drop them and silently change the record. Field
 * values are checked against the declared type and integer width, so an out-of-range int64 is
 * rejected rather than wrapped. This matches the other harnesses and this harness's Arrow path.
 */
export function protoMessageFromJson(type: protobuf.Type, recordJson: string): protobuf.Message {
  const normalized = normalizeProtoObject(type, parseRecordObject(recordJson));
  const problem = type.verify(normalized);
  if (problem) {
    throw new RecordError(`record_json does not match the schema: ${problem}`);
  }
  return type.fromObject(normalized);
}

// record_json uses the proto field names (snake_case); protobufjs camelCases them from a descriptor
// (int_col -> intCol), so map each incoming key to the protobufjs name.
function snakeToCamel(name: string): string {
  return name.replace(/_([a-zA-Z0-9])/g, (_match, c: string) => c.toUpperCase());
}

// protobufjs silently drops unknown nested fields; validate recursively before fromObject, and key
// the result by the protobufjs field name so verify/fromObject accept it.
function normalizeProtoObject(type: protobuf.Type, obj: Record<string, unknown>): Record<string, unknown> {
  const byName = new Map(type.fieldsArray.map((field) => [field.name, field]));
  const normalized: Record<string, unknown> = {};
  for (const key of Object.keys(obj)) {
    const field = byName.get(key) ?? byName.get(snakeToCamel(key));
    if (!field) {
      throw new RecordError(`record_json does not match the schema: unknown field '${key}'`);
    }
    const value = obj[key];
    if (value == null) continue; // null reads as unset
    const convert = (v: unknown): unknown => {
      const bits = PROTO_INT_BITS[field.type];
      if (bits !== undefined) {
        checkIntField(field.name, bits, v);
        return bits === 64 && (typeof v === "string" || typeof v === "bigint")
          ? Long.fromString(String(v)) : v;
      }
      if (field.resolvedType instanceof protobuf.Type && v !== null && typeof v === "object" && !Array.isArray(v)) {
        return normalizeProtoObject(field.resolvedType, v as Record<string, unknown>);
      }
      if (field.resolvedType instanceof protobuf.Enum && typeof v === "string") {
        const number = field.resolvedType.values[v];
        if (number === undefined) throw new RecordError(`field '${field.name}': unknown enum value '${v}'`);
        return number;
      }
      return v;
    };
    if (field.map) {
      if (typeof value !== "object" || Array.isArray(value)) {
        throw new RecordError(`record_json does not match the schema: field '${field.name}' must be an object`);
      }
      normalized[field.name] = Object.fromEntries(Object.entries(value).map(([k, v]) => [k, convert(v)]));
    } else if (field.repeated) {
      if (!Array.isArray(value)) {
        throw new RecordError(`record_json does not match the schema: field '${field.name}' must be an array`);
      }
      normalized[field.name] = value.map(convert);
    } else {
      normalized[field.name] = convert(value);
    }
  }
  return normalized;
}

/** Decode `arrow_schema_ipc` (an Arrow IPC stream carrying just the schema). */
export function arrowSchemaFromIpc(bytes: Buffer): arrow.Schema {
  if (bytes.length === 0) {
    throw new RecordError("arrow_schema_ipc is empty");
  }
  try {
    return arrow.tableFromIPC(bytes).schema;
  } catch (e: any) {
    throw new RecordError(`arrow_schema_ipc is not a valid Arrow IPC stream: ${e?.message ?? e}`);
  }
}

/**
 * Map the decoded Arrow schema onto the SDK's `ArrowField` form. Only the types the
 * conformance schemas use are mapped; others fail loudly.
 */
export function arrowFieldsFromSchema(schema: arrow.Schema): ArrowField[] {
  return schema.fields.map((field) => ({
    name: field.name,
    dataType: arrowDataTypeOf(field),
    nullable: field.nullable,
  }));
}

function arrowDataTypeOf(field: arrow.Field): ArrowDataType {
  const t = field.type;
  if (arrow.DataType.isInt(t)) {
    if (t.bitWidth === 64 && t.isSigned) return ArrowDataType.Int64;
    if (t.bitWidth === 32 && t.isSigned) return ArrowDataType.Int32;
  } else if (arrow.DataType.isUtf8(t)) {
    return ArrowDataType.Utf8;
  } else if (arrow.DataType.isLargeUtf8(t)) {
    return ArrowDataType.LargeUtf8;
  }
  throw new RecordError(`field '${field.name}': arrow type ${t} is not supported by the harness yet`);
}

/**
 * Build one Arrow IPC stream (schema + a single batch) holding one row per `record_json`, shaped
 * by `schema`. Unknown JSON keys are rejected. Absent keys become nulls (a non-nullable absent
 * field is rejected).
 */
export function arrowBatchIpcFromJsonRows(schema: arrow.Schema, recordJsons: string[]): Buffer {
  const known = new Set(schema.fields.map((f) => f.name));
  const objs = recordJsons.map((json) => {
    const obj = parseRecordObject(json);
    for (const key of Object.keys(obj)) {
      if (!known.has(key)) {
        throw new RecordError(`record_json has unknown field '${key}'`);
      }
    }
    return obj;
  });

  const columns = schema.fields.map((field) => {
    const t = field.type;
    const typed = objs.map((obj) => {
      // An explicit JSON null is the same as a missing key. Nullability is left to the
      // SDK/Arrow to enforce, not pre-judged here.
      const cell = obj[field.name] ?? null;
      if (cell === null) return null;
      if (arrow.DataType.isInt(t)) {
        checkIntField(field.name, t.bitWidth as 32 | 64, cell);
        return t.bitWidth === 64 ? BigInt(cell as number | string | bigint) : cell;
      }
      if (arrow.DataType.isUtf8(t) || arrow.DataType.isLargeUtf8(t)) {
        if (typeof cell !== "string") {
          throw new RecordError(`field '${field.name}': expected string, got ${String(cell)}`);
        }
        return cell;
      }
      // arrowDataTypeOf already rejected unsupported types at CreateStream time.
      throw new RecordError(`field '${field.name}': arrow type ${t} is not supported by the harness yet`);
    });
    return arrow.vectorFromArray(typed, t).data[0];
  });

  const data = arrow.makeData({
    type: new arrow.Struct(schema.fields),
    length: objs.length,
    children: columns,
  });
  const batch = new arrow.RecordBatch(schema, data);
  return Buffer.from(arrow.tableToIPC(new arrow.Table(batch), "stream"));
}
