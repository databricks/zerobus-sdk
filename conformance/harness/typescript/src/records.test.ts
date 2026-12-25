// Runtime checks for the record conversion, with no server and no SDK stream. Run with `npm test`
// (builds first, then runs the compiled file under node:test).

import { test } from "node:test";
import assert from "node:assert/strict";
// Keep "./records" first: it must load before anything else loads protobufjs/ext/descriptor, or the
// `protobuf.descriptor` regression (records.ts) is not reproduced.
import {
  arrowBatchIpcFromJsonRows,
  arrowSchemaFromIpc,
  messageTypeFromDescriptor,
  protoMessageFromJson,
  sdkDescriptorFromFile,
} from "./records";
import * as descriptor from "protobufjs/ext/descriptor";
import * as arrow from "apache-arrow";

// google.protobuf.FieldDescriptorProto enum values.
const TYPE_INT64 = 3;
const TYPE_INT32 = 5;
const TYPE_STRING = 9;
const LABEL_OPTIONAL = 1;

/** Serialized DescriptorProto for zerobus.conformance.fixtures.SimpleRecord (id int64 = 1, message string = 2). */
function simpleRecordDescriptor(): Buffer {
  const desc: any = descriptor;
  const proto = desc.DescriptorProto.create({
    name: "SimpleRecord",
    field: [
      { name: "id", number: 1, type: TYPE_INT64, label: LABEL_OPTIONAL, jsonName: "id" },
      { name: "message", number: 2, type: TYPE_STRING, label: LABEL_OPTIONAL, jsonName: "message" },
    ],
  });
  const file = desc.FileDescriptorProto.create({name: "schema.proto", package: "zerobus.conformance.fixtures", syntax: "proto3", messageType: [proto]});
  return Buffer.from(desc.FileDescriptorProto.encode(file).finish());
}

test("PROTO: packaged nested message resolves and encodes", () => {
  const desc: any = descriptor;
  const file = desc.FileDescriptorProto.create({
    name: "schema.proto", package: "zerobus.conformance.fixtures", syntax: "proto3",
    messageType: [{
      name: "NestedRecord",
      field: [{name: "inner", number: 1, label: 1, type: 11, typeName: ".zerobus.conformance.fixtures.NestedRecord.Inner"}],
      nestedType: [{name: "Inner", field: [{name: "value", number: 1, label: 1, type: TYPE_STRING}]}],
    }],
  });
  const bytes = Buffer.from(desc.FileDescriptorProto.encode(file).finish());
  const type = messageTypeFromDescriptor(bytes);
  const message = protoMessageFromJson(type, '{"inner":{"value":"hi"}}');
  assert.deepEqual(Buffer.from(type.encode(message).finish()), Buffer.from([10, 4, 10, 2, 104, 105]));
  assert.equal(desc.DescriptorProto.decode(sdkDescriptorFromFile(bytes)).name, "NestedRecord");
  assert.throws(() => protoMessageFromJson(type, '{"inner":{"value":"hi","bad":1}}'), /unknown field 'bad'/);
});

test("PROTO: nested enums and int64 values convert", () => {
  const desc: any = descriptor;
  const file = desc.FileDescriptorProto.create({
    name: "schema.proto", package: "example", syntax: "proto3",
    messageType: [{
      name: "Row",
      enumType: [{name: "Status", value: [{name: "UNKNOWN", number: 0}, {name: "ACTIVE", number: 1}]}],
      nestedType: [{name: "Inner", field: [{name: "id", number: 1, label: 1, type: TYPE_INT64}]}],
      field: [
        {name: "inner", number: 1, label: 1, type: 11, typeName: ".example.Row.Inner"},
        {name: "status", number: 2, label: 1, type: 14, typeName: ".example.Row.Status"},
      ],
    }],
  });
  const type = messageTypeFromDescriptor(Buffer.from(desc.FileDescriptorProto.encode(file).finish()));
  const message = protoMessageFromJson(type, '{"inner":{"id":9007199254740993},"status":"ACTIVE"}');
  const decoded = type.toObject(type.decode(type.encode(message).finish()), {longs: String});
  assert.equal(decoded.inner.id, "9007199254740993");
  assert.equal(decoded.status, 1);
});

test("PROTO: SimpleRecord descriptor builds a type and encodes a record", () => {
  const type = messageTypeFromDescriptor(simpleRecordDescriptor());
  assert.equal(type.name, "SimpleRecord");

  // A decimal-string int64 beyond 2^53 must survive the round trip exactly.
  const msg = protoMessageFromJson(type, '{"id":"9007199254740993","message":"hello"}');
  const bytes = type.encode(msg).finish();
  const decoded = type.toObject(type.decode(bytes), { longs: String });
  assert.equal(decoded.id, "9007199254740993");
  assert.equal(decoded.message, "hello");
});

test("PROTO: a bare-number int64 beyond 2^53 survives (the orchestrator sends numbers)", () => {
  const type = messageTypeFromDescriptor(simpleRecordDescriptor());
  // The orchestrator writes int64 as a bare JSON number; lossless parsing must not round it.
  const msg = protoMessageFromJson(type, '{"id":9007199254740993,"message":"hi"}');
  const decoded = type.toObject(type.decode(type.encode(msg).finish()), { longs: String });
  assert.equal(decoded.id, "9007199254740993");
});

test("PROTO: a snake_case field name maps to the protobufjs field", () => {
  // protobufjs camelCases field names (int_col -> intCol); the record uses the proto name, so the
  // harness maps it. int_col=5 -> bytes 08 05.
  const desc: any = descriptor;
  const file = desc.FileDescriptorProto.create({
    name: "schema.proto",
    package: "example",
    syntax: "proto3",
    messageType: [{ name: "Row", field: [{ name: "int_col", number: 1, label: LABEL_OPTIONAL, type: TYPE_INT32, jsonName: "intCol" }] }],
  });
  const type = messageTypeFromDescriptor(Buffer.from(desc.FileDescriptorProto.encode(file).finish()));
  const message = protoMessageFromJson(type, '{"int_col":5}');
  assert.deepEqual(Buffer.from(type.encode(message).finish()), Buffer.from([8, 5]));
});

test("PROTO: an unknown field is rejected (a fixture typo must not be silently dropped)", () => {
  const type = messageTypeFromDescriptor(simpleRecordDescriptor());
  assert.throws(
    () => protoMessageFromJson(type, '{"id":1,"mesage":"x"}'),
    /unknown field 'mesage'/,
  );
});

test("PROTO: an out-of-range int64 is rejected, not wrapped", () => {
  const type = messageTypeFromDescriptor(simpleRecordDescriptor());
  assert.throws(
    () => protoMessageFromJson(type, '{"id":9223372036854775808,"message":"x"}'),
    /out of range for int64/,
  );
});

test("PROTO: a bare number in a string field is rejected, at any magnitude", () => {
  const type = messageTypeFromDescriptor(simpleRecordDescriptor());
  // A number — a safe one or a bigint past 2^53 — must not masquerade as a string value.
  assert.throws(() => protoMessageFromJson(type, '{"id":1,"message":5}'), /string/);
  assert.throws(() => protoMessageFromJson(type, '{"id":1,"message":9007199254740994}'), /string/);
});

test("ARROW: one JSON row converts to a one-row Arrow IPC batch", () => {
  const schema = new arrow.Schema([
    new arrow.Field("id", new arrow.Int64(), false),
    new arrow.Field("message", new arrow.Utf8(), true),
  ]);
  const schemaIpc = Buffer.from(arrow.tableToIPC(new arrow.Table(schema), "stream"));
  const decodedSchema = arrowSchemaFromIpc(schemaIpc);
  assert.deepEqual(
    decodedSchema.fields.map((f) => f.name),
    ["id", "message"],
  );

  const batchIpc = arrowBatchIpcFromJsonRows(decodedSchema, ['{"id":"42","message":"hi"}']);
  const table = arrow.tableFromIPC(batchIpc);
  assert.equal(table.numRows, 1);
  assert.equal(table.getChild("id")?.get(0), 42n);
  assert.equal(table.getChild("message")?.get(0), "hi");
});

test("ARROW: a bare-number int64 beyond 2^53 survives", () => {
  const schema = new arrow.Schema([new arrow.Field("id", new arrow.Int64(), false)]);
  const schemaIpc = Buffer.from(arrow.tableToIPC(new arrow.Table(schema), "stream"));
  const batchIpc = arrowBatchIpcFromJsonRows(arrowSchemaFromIpc(schemaIpc), ['{"id":9007199254740993}']);
  const table = arrow.tableFromIPC(batchIpc);
  assert.equal(table.getChild("id")?.get(0), 9007199254740993n);
});

test("ARROW: a bare-number int64 at 2^53+2 survives (double-exact but not a safe integer)", () => {
  const schema = new arrow.Schema([new arrow.Field("id", new arrow.Int64(), false)]);
  const schemaIpc = Buffer.from(arrow.tableToIPC(new arrow.Table(schema), "stream"));
  const batchIpc = arrowBatchIpcFromJsonRows(arrowSchemaFromIpc(schemaIpc), ['{"id":9007199254740994}']);
  const table = arrow.tableFromIPC(batchIpc);
  assert.equal(table.getChild("id")?.get(0), 9007199254740994n);
});

test("ARROW: a bare number in a Utf8 field is rejected, at any magnitude", () => {
  const schema = new arrow.Schema([
    new arrow.Field("id", new arrow.Int64(), false),
    new arrow.Field("message", new arrow.Utf8(), true),
  ]);
  const decodedSchema = arrowSchemaFromIpc(
    Buffer.from(arrow.tableToIPC(new arrow.Table(schema), "stream")),
  );
  assert.throws(() => arrowBatchIpcFromJsonRows(decodedSchema, ['{"id":1,"message":5}']), /expected string/);
  assert.throws(
    () => arrowBatchIpcFromJsonRows(decodedSchema, ['{"id":1,"message":9007199254740994}']),
    /expected string/,
  );
});
