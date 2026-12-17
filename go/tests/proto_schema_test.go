package tests

import (
	"encoding/json"
	"testing"

	zerobus "github.com/databricks/zerobus-sdk/go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// ucColumn is a column as GET /api/2.1/unity-catalog/tables/{name} returns it.
// type_json is a string that holds the column's Spark StructField JSON.
type ucColumn struct {
	Name     string `json:"name"`
	TypeName string `json:"type_name"`
	TypeText string `json:"type_text"`
	TypeJSON string `json:"type_json"`
	Nullable bool   `json:"nullable"`
	Position int    `json:"position"`
}

// ucOrdersTableJSON returns UC metadata for a table with scalar, STRUCT and
// ARRAY columns.
func ucOrdersTableJSON(t *testing.T) string {
	t.Helper()
	field := func(name string, typ string, nullable bool) string {
		raw, err := json.Marshal(map[string]any{
			"name": name, "type": json.RawMessage(typ), "nullable": nullable, "metadata": map[string]any{},
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	columns := []ucColumn{
		{"id", "LONG", "bigint", field("id", `"long"`, false), false, 0},
		{"name", "STRING", "string", field("name", `"string"`, true), true, 1},
		{"day", "DATE", "date", field("day", `"date"`, true), true, 2},
		{"created_at", "TIMESTAMP", "timestamp", field("created_at", `"timestamp"`, true), true, 3},
		{"amount", "DECIMAL", "decimal(10,2)", field("amount", `"decimal(10,2)"`, true), true, 4},
		{"raw", "BINARY", "binary", field("raw", `"binary"`, true), true, 5},
		{"address", "STRUCT", "struct<city:string,zip:int>", field("address", `{"type":"struct","fields":[
			{"name":"city","type":"string","nullable":true,"metadata":{}},
			{"name":"zip","type":"integer","nullable":false,"metadata":{}}]}`, true), true, 6},
		{"tags", "ARRAY", "array<string>", field("tags", `{"type":"array","elementType":"string","containsNull":true}`, true), true, 7},
	}
	raw, err := json.Marshal(map[string]any{
		"name": "orders", "catalog_name": "main", "schema_name": "shop", "columns": columns,
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

const ordersRecordJSON = `{
  "id": 7,
  "name": "Ana",
  "day": 19723,
  "created_at": 1700000000000000,
  "amount": "123.45",
  "raw": "aGk=",
  "address": {"city": "Belgrade", "zip": 11000},
  "tags": ["a", "b"],
  "not_a_column": true
}`

// messageDescriptor builds a protoreflect descriptor from the bytes that
// ProtoSchema.DescriptorProto returns, to decode encoded records.
func messageDescriptor(t *testing.T, descriptorBytes []byte) protoreflect.MessageDescriptor {
	t.Helper()
	var msg descriptorpb.DescriptorProto
	if err := proto.Unmarshal(descriptorBytes, &msg); err != nil {
		t.Fatalf("unmarshal DescriptorProto: %v", err)
	}
	// Nullable fields carry proto3_optional in a proto2 message, a mix that
	// protodesc rejects. The flag does not change the wire format.
	var clearProto3Optional func(*descriptorpb.DescriptorProto)
	clearProto3Optional = func(m *descriptorpb.DescriptorProto) {
		for _, f := range m.Field {
			f.Proto3Optional = nil
		}
		for _, nested := range m.NestedType {
			clearProto3Optional(nested)
		}
	}
	clearProto3Optional(&msg)
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:        proto.String("orders.proto"),
		MessageType: []*descriptorpb.DescriptorProto{&msg},
	}, nil)
	if err != nil {
		t.Fatalf("build file descriptor: %v", err)
	}
	return file.Messages().Get(0)
}

func TestProtoSchemaEncodesUCTableRecord(t *testing.T) {
	schema, err := zerobus.NewProtoSchemaFromUCJSON(ucOrdersTableJSON(t))
	if err != nil {
		t.Fatalf("NewProtoSchemaFromUCJSON: %v", err)
	}
	defer schema.Free()

	encoded, err := schema.EncodeJSON(ordersRecordJSON)
	if err != nil {
		t.Fatalf("EncodeJSON: %v", err)
	}

	desc := messageDescriptor(t, schema.DescriptorProto())
	msg := dynamicpb.NewMessage(desc)
	if err := proto.Unmarshal(encoded, msg); err != nil {
		t.Fatalf("decode encoded record: %v", err)
	}

	get := func(m protoreflect.Message, name string) protoreflect.Value {
		fd := m.Descriptor().Fields().ByName(protoreflect.Name(name))
		if fd == nil {
			t.Fatalf("message %s has no field %q", m.Descriptor().FullName(), name)
		}
		return m.Get(fd)
	}
	if got := get(msg, "id").Int(); got != 7 {
		t.Errorf("id = %d, want 7", got)
	}
	if got := get(msg, "name").String(); got != "Ana" {
		t.Errorf("name = %q, want Ana", got)
	}
	if got := get(msg, "day").Int(); got != 19723 {
		t.Errorf("day = %d, want 19723", got)
	}
	if got := get(msg, "created_at").Int(); got != 1700000000000000 {
		t.Errorf("created_at = %d, want 1700000000000000", got)
	}
	if got := get(msg, "amount").String(); got != "123.45" {
		t.Errorf("amount = %q, want 123.45", got)
	}
	if got := string(get(msg, "raw").Bytes()); got != "hi" {
		t.Errorf("raw = %q, want hi", got)
	}
	address := get(msg, "address").Message()
	if got := get(address, "city").String(); got != "Belgrade" {
		t.Errorf("address.city = %q, want Belgrade", got)
	}
	if got := get(address, "zip").Int(); got != 11000 {
		t.Errorf("address.zip = %d, want 11000", got)
	}
	tags := get(msg, "tags").List()
	if tags.Len() != 2 || tags.Get(0).String() != "a" || tags.Get(1).String() != "b" {
		t.Errorf("tags has %d elements, want [a b]", tags.Len())
	}
}

func TestProtoSchemaRecordsOnPersistentStream(t *testing.T) {
	env := newPersistentEnv(t)
	schema, err := zerobus.NewProtoSchemaFromUCJSON(ucOrdersTableJSON(t))
	if err != nil {
		t.Fatalf("NewProtoSchemaFromUCJSON: %v", err)
	}
	defer schema.Free()

	props := zerobus.TableProperties{TableName: testTableName, DescriptorProto: schema.DescriptorProto()}
	opts := zerobus.DefaultStreamConfigurationOptions()
	opts.RecordType = zerobus.RecordTypeProto
	opts.Recovery = false

	stream, err := env.sdk.CreatePersistentStreamWithHeadersProvider(props, &TestHeadersProvider{}, opts)
	if err != nil {
		t.Fatalf("create persistent stream: %v", err)
	}
	streamID := stream.StreamID()

	encode := func(record string) []byte {
		t.Helper()
		data, err := schema.EncodeJSON(record)
		if err != nil {
			t.Fatalf("EncodeJSON(%s): %v", record, err)
		}
		return data
	}
	if offset, err := stream.IngestRecordOffset(encode(ordersRecordJSON)); err != nil || offset != 0 {
		t.Fatalf("ingest record: offset=%d err=%v; want 0", offset, err)
	}
	batch := []interface{}{encode(`{"id": 8}`), encode(`{"id": 9, "tags": []}`)}
	if offset, err := stream.IngestRecordsOffset(batch); err != nil || offset != 1 {
		t.Fatalf("ingest batch: offset=%d err=%v; want 1", offset, err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if committed, ok := env.grpc.PersistentCommittedOffset(streamID); !ok || committed != 1 {
		t.Fatalf("committed offset = %d (set %v), want 1", committed, ok)
	}
}

// TestProtoSchemaAllNullRowOnPersistentStream checks that a row with every
// column null, which encodes to zero bytes, can be ingested as a single record.
func TestProtoSchemaAllNullRowOnPersistentStream(t *testing.T) {
	env := newPersistentEnv(t)
	schema, err := zerobus.NewProtoSchemaFromUCJSON(`{"name": "notes", "catalog_name": "main", "schema_name": "shop",
		"columns": [{"name": "note", "type_name": "STRING", "nullable": true, "position": 0}]}`)
	if err != nil {
		t.Fatalf("NewProtoSchemaFromUCJSON: %v", err)
	}
	defer schema.Free()

	opts := zerobus.DefaultStreamConfigurationOptions()
	opts.Recovery = false
	stream, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
		zerobus.TableProperties{TableName: testTableName, DescriptorProto: schema.DescriptorProto()},
		&TestHeadersProvider{},
		opts,
	)
	if err != nil {
		t.Fatalf("create persistent stream: %v", err)
	}
	defer stream.Close()

	record, err := schema.EncodeJSON(`{"note": null}`)
	if err != nil {
		t.Fatalf("EncodeJSON: %v", err)
	}
	if len(record) != 0 {
		t.Fatalf("an all-null row encoded to % x; want no bytes", record)
	}
	if offset, err := stream.IngestRecordOffset(record); err != nil || offset != 0 {
		t.Fatalf("ingest all-null row: offset=%d err=%v; want 0, nil", offset, err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if committed, ok := env.grpc.PersistentCommittedOffset(stream.StreamID()); !ok || committed != 0 {
		t.Fatalf("committed offset = %d (set %v), want 0", committed, ok)
	}
}
