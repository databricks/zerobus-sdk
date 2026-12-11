package zerobus

import (
	"runtime"
	"unsafe"
)

// ProtoSchema is a table's protobuf schema, built at runtime from its Unity
// Catalog metadata. It gives the descriptor for a Protocol Buffer stream and
// encodes JSON records into that schema, so no .proto file or protoc step is
// needed.
//
// Build one with NewProtoSchemaFromUCJSON. Set DescriptorProto() as
// TableProperties.DescriptorProto, then ingest the bytes from EncodeJSON on a
// stream with RecordTypeProto.
//
// A ProtoSchema can be used from multiple goroutines. Free must not overlap
// other calls on it.
type ProtoSchema struct {
	ptr        unsafe.Pointer
	descriptor []byte
}

// NewProtoSchemaFromUCJSON builds a ProtoSchema from a table's Unity Catalog
// metadata: the JSON body of GET /api/2.1/unity-catalog/tables/{full_name}.
// The SDK does not fetch it.
//
// Column position p becomes proto field number p+1. A non-nullable column
// becomes a proto2 required field.
//
// Returns a non-retryable error if the JSON is malformed or has a column type
// the conversion does not support.
//
// Example:
//
//	schema, err := zerobus.NewProtoSchemaFromUCJSON(tableJSON)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer schema.Free()
//
//	stream, err := sdk.CreateStream(
//	    zerobus.TableProperties{
//	        TableName:       "catalog.schema.table",
//	        DescriptorProto: schema.DescriptorProto(),
//	    },
//	    clientID,
//	    clientSecret,
//	    zerobus.DefaultStreamConfigurationOptions(),
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	record, err := schema.EncodeJSON(`{"id": 1, "ts": 1700000000000000}`)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	offset, err := stream.IngestRecordOffset(record)
func NewProtoSchemaFromUCJSON(ucTableJSON string) (*ProtoSchema, error) {
	ptr, err := protoSchemaFromUCJSON(ucTableJSON)
	if err != nil {
		return nil, err
	}
	schema := &ProtoSchema{ptr: ptr, descriptor: protoSchemaDescriptorBytes(ptr)}
	runtime.SetFinalizer(schema, (*ProtoSchema).Free)
	return schema, nil
}

// DescriptorProto returns the serialized protobuf DescriptorProto of the table.
// Set it as TableProperties.DescriptorProto. Each call returns a new copy.
// Returns nil after Free.
func (p *ProtoSchema) DescriptorProto() []byte {
	if p.descriptor == nil {
		return nil
	}
	return append([]byte(nil), p.descriptor...)
}

// EncodeJSON encodes one JSON record into protobuf bytes for this schema. JSON
// keys that are not columns are ignored.
//
// Values follow the protobuf JSON mapping, except for these column types:
//   - DATE: integer days since the Unix epoch
//   - TIMESTAMP and TIMESTAMP_NTZ: integer microseconds since the Unix epoch
//   - DECIMAL: a string such as "123.45"
//   - BINARY: a base64 string
//   - VARIANT: a string that holds the variant's JSON
//   - BIGINT above 2^53: a string, since a JSON number loses precision there
//
// ARRAY is a JSON array, and MAP and STRUCT are JSON objects.
//
// Returns a non-retryable error if the record is not valid JSON, has a value
// of the wrong type, or omits a non-nullable scalar or STRUCT column, at any
// depth. An omitted non-nullable ARRAY or MAP encodes as empty.
func (p *ProtoSchema) EncodeJSON(recordJSON string) ([]byte, error) {
	if p.ptr == nil {
		return nil, &ZerobusError{Message: "proto schema has been freed", IsRetryable: false}
	}
	data, err := protoSchemaEncodeJSON(p.ptr, recordJSON)
	// The FFI reads the schema for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(p)
	return data, err
}

// Free releases the native schema. The schema cannot be used after Free, and
// calling Free again does nothing. The garbage collector also calls it, but an
// explicit call releases the memory sooner.
func (p *ProtoSchema) Free() {
	if p.ptr != nil {
		protoSchemaFree(p.ptr)
		p.ptr = nil
		p.descriptor = nil
	}
}
