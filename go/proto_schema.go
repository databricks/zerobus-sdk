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
// other calls on it. Copies of a ProtoSchema share one schema, so Free on any
// of them frees it for all.
type ProtoSchema struct {
	// A pointer, so that a copy of the struct cannot keep the native handle
	// after Free or free it a second time.
	state *protoSchemaState
}

// protoSchemaState owns the native schema. The finalizer is set on it.
type protoSchemaState struct {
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
// the conversion does not support. An incompatible native library ABI also
// returns a non-retryable *ZerobusError.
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
//	defer stream.Close()
//
//	for _, row := range rows { // each row is one JSON record
//	    record, err := schema.EncodeJSON(row)
//	    if err != nil {
//	        log.Fatal(err)
//	    }
//	    if _, err := stream.IngestRecordOffset(record); err != nil {
//	        log.Fatal(err)
//	    }
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Fatal(err)
//	}
func NewProtoSchemaFromUCJSON(ucTableJSON string) (*ProtoSchema, error) {
	ptr, err := protoSchemaFromUCJSON(ucTableJSON)
	if err != nil {
		return nil, err
	}
	state := &protoSchemaState{ptr: ptr, descriptor: protoSchemaDescriptorBytes(ptr)}
	runtime.SetFinalizer(state, (*protoSchemaState).free)
	return &ProtoSchema{state: state}, nil
}

// DescriptorProto returns the serialized protobuf DescriptorProto of the table.
// Set it as TableProperties.DescriptorProto. Each call returns a new copy.
// Returns nil after Free.
//
// The descriptor is a proto2 message whose nullable fields also set
// proto3_optional. protodesc.NewFile rejects that combination. To build a
// protoreflect descriptor from these bytes, for example for dynamicpb, first
// clear Proto3Optional on every field, nested messages included. The flag does
// not change the wire format.
//
// A MAP inside a STRUCT needs one more step. Its map entry message is named
// after the struct path, such as AddressTagsEntry for the field tags of the
// column address, and protodesc.NewFile accepts only the field name plus Entry,
// here TagsEntry. Rename the entry message, and set the field's type name to
// the new name. A top-level MAP column needs no rename.
func (p *ProtoSchema) DescriptorProto() []byte {
	if p.state == nil || p.state.descriptor == nil {
		return nil
	}
	return append([]byte(nil), p.state.descriptor...)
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
// A row with every column null encodes to zero bytes, which the ingest calls
// accept as a record.
//
// Returns a non-retryable error if the record is not valid JSON, has a value
// of the wrong type, or omits a non-nullable scalar or STRUCT column, at any
// depth. An omitted non-nullable ARRAY or MAP encodes as empty.
func (p *ProtoSchema) EncodeJSON(recordJSON string) ([]byte, error) {
	state := p.state
	if state == nil || state.ptr == nil {
		return nil, &ZerobusError{Message: "proto schema has been freed", IsRetryable: false}
	}
	data, err := protoSchemaEncodeJSON(state.ptr, recordJSON)
	// The FFI reads the schema for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(state)
	return data, err
}

// Free releases the native schema. The schema cannot be used after Free, and
// calling Free again does nothing. The garbage collector also frees the schema,
// but an explicit call releases the memory sooner.
func (p *ProtoSchema) Free() {
	if p.state != nil {
		p.state.free()
	}
}

func (s *protoSchemaState) free() {
	if s.ptr != nil {
		protoSchemaFree(s.ptr)
		s.ptr = nil
		s.descriptor = nil
	}
}
