package zerobus

import (
	"errors"
	"fmt"

	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
)

// recordKind is the encoding of a Record or Batch. The zero value means the
// caller did not build the value with a constructor.
type recordKind uint8

const (
	recordKindUnset recordKind = iota
	recordKindProto
	recordKindJSON
)

func (k recordKind) String() string {
	switch k {
	case recordKindProto:
		return "protobuf"
	case recordKindJSON:
		return "JSON"
	}
	return "unset"
}

// Record is one encoded record. Build it with ProtoRecord or JSONRecord, and
// use the constructor that matches the stream: WithProto streams take
// ProtoRecord, WithJSON streams take JSONRecord. A Record of the other encoding,
// or the zero Record, is rejected with a non-retryable error before it is
// queued.
//
// A Record is a small value; passing it does not copy or allocate the payload.
type Record struct {
	kind recordKind
	data []byte
}

// ProtoRecord returns a Record that holds serialized protobuf bytes, for a
// stream created with WithProto.
func ProtoRecord(data []byte) Record {
	return Record{kind: recordKindProto, data: data}
}

// JSONRecord returns a Record that holds one UTF-8 JSON object, for a stream
// created with WithJSON. To convert JSON for a WithProto stream, use
// IngestJSONOffset.
func JSONRecord(data []byte) Record {
	return Record{kind: recordKindJSON, data: data}
}

// Batch is a set of encoded records that are queued as one unit. Build it with
// ProtoBatch or JSONBatch. The encoding rules of Record apply to the whole
// batch: a Batch of the other encoding, or the zero Batch, is rejected with a
// non-retryable error, also when it holds no records.
//
// A Batch keeps the caller's slice; building it does not copy or allocate.
type Batch struct {
	kind    recordKind
	records [][]byte
}

// ProtoBatch returns a Batch of serialized protobuf records, for a stream
// created with WithProto.
func ProtoBatch(records [][]byte) Batch {
	return Batch{kind: recordKindProto, records: records}
}

// JSONBatch returns a Batch of UTF-8 JSON objects, for a stream created with
// WithJSON. To convert JSON for a WithProto stream, use IngestJSONRecordsOffset.
func JSONBatch(records [][]byte) Batch {
	return Batch{kind: recordKindJSON, records: records}
}

var errRecordUnset = errors.New("record has no encoding; build it with ProtoRecord, JSONRecord, ProtoBatch or JSONBatch")

// checkRecordKind rejects a record whose encoding does not match the stream.
func (s *Stream) checkRecordKind(op string, kind recordKind) error {
	want := recordKindProto
	if s.recordType == zerobuspb.RecordType_JSON {
		want = recordKindJSON
	}
	switch kind {
	case want:
		return nil
	case recordKindUnset:
		return &Error{Op: op, cause: errRecordUnset, retryable: false}
	}
	return &Error{
		Op:        op,
		cause:     fmt.Errorf("record type does not match stream configuration: %s record on a %s stream", kind, want),
		retryable: false,
	}
}
