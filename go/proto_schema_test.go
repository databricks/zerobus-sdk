package zerobus

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
)

// testUCTableJSON is Unity Catalog table metadata with a non-nullable id and
// two nullable columns.
const testUCTableJSON = `{
  "name": "events",
  "catalog_name": "main",
  "schema_name": "analytics",
  "columns": [
    {"name": "id", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
    {"name": "payload", "type_name": "STRING", "type_text": "string", "nullable": true, "position": 1},
    {"name": "ts", "type_name": "TIMESTAMP", "type_text": "timestamp", "nullable": true, "position": 2}
  ]
}`

func newTestProtoSchema(t *testing.T) *ProtoSchema {
	t.Helper()
	schema, err := NewProtoSchemaFromUCJSON(testUCTableJSON)
	if err != nil {
		t.Fatalf("NewProtoSchemaFromUCJSON: %v", err)
	}
	t.Cleanup(schema.Free)
	return schema
}

// requireNonRetryable fails unless err is a non-retryable ZerobusError whose
// message contains want.
func requireNonRetryable(t *testing.T, err error, want string) {
	t.Helper()
	var zerr *ZerobusError
	if !errors.As(err, &zerr) {
		t.Fatalf("error = %v (%T), want *ZerobusError", err, err)
	}
	if zerr.IsRetryable {
		t.Errorf("error %q is retryable, want non-retryable", zerr.Message)
	}
	if !strings.Contains(zerr.Message, want) {
		t.Errorf("error message %q does not contain %q", zerr.Message, want)
	}
}

func TestProtoSchemaEncodeJSONWireBytes(t *testing.T) {
	schema := newTestProtoSchema(t)

	got, err := schema.EncodeJSON(`{"id": 7, "payload": "hi", "ts": 1700000000000000, "extra": "ignored"}`)
	if err != nil {
		t.Fatalf("EncodeJSON: %v", err)
	}

	// Field number = UC position + 1: id = 1 and ts = 3 (varint), payload = 2 (length-delimited).
	want := []byte{0x08, 7, 0x12, 2, 'h', 'i', 0x18}
	want = binary.AppendUvarint(want, 1700000000000000)
	if !bytes.Equal(got, want) {
		t.Fatalf("EncodeJSON = % x, want % x", got, want)
	}
}

func TestProtoSchemaDescriptorProtoReturnsCopy(t *testing.T) {
	schema := newTestProtoSchema(t)

	first := schema.DescriptorProto()
	if len(first) == 0 {
		t.Fatal("DescriptorProto is empty")
	}
	original := append([]byte(nil), first...)
	first[0] ^= 0xff
	if !bytes.Equal(schema.DescriptorProto(), original) {
		t.Fatal("changing a returned descriptor changed the schema's descriptor")
	}
}

func TestProtoSchemaAllNullRecordEncodesEmpty(t *testing.T) {
	schema, err := NewProtoSchemaFromUCJSON(`{"name": "t", "catalog_name": "c", "schema_name": "s",
		"columns": [{"name": "note", "type_name": "STRING", "nullable": true, "position": 0}]}`)
	if err != nil {
		t.Fatalf("NewProtoSchemaFromUCJSON: %v", err)
	}
	defer schema.Free()

	got, err := schema.EncodeJSON(`{}`)
	if err != nil {
		t.Fatalf("EncodeJSON: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("EncodeJSON = % x, want no bytes", got)
	}
}

func TestNewProtoSchemaFromUCJSONErrors(t *testing.T) {
	tests := []struct {
		name string
		json string
		want string
	}{
		{"malformed JSON", `not json`, "Unity Catalog table JSON"},
		{"unsupported type", `{"name": "t", "catalog_name": "c", "schema_name": "s",
			"columns": [{"name": "x", "type_name": "INTERVAL", "nullable": true, "position": 0}]}`, "INTERVAL"},
		{"NUL byte", testUCTableJSON + "\x00", "contains a NUL byte"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema, err := NewProtoSchemaFromUCJSON(tt.json)
			if schema != nil {
				schema.Free()
				t.Fatal("NewProtoSchemaFromUCJSON returned a schema, want nil")
			}
			requireNonRetryable(t, err, tt.want)
		})
	}
}

func TestProtoSchemaEncodeJSONErrors(t *testing.T) {
	schema := newTestProtoSchema(t)

	tests := []struct {
		name   string
		record string
		want   string
	}{
		{"missing required column", `{"payload": "x"}`, "missing required field(s): id"},
		{"wrong value type", `{"id": "not a number"}`, "failed to encode record"},
		{"malformed JSON", `{"id": 1`, "failed to encode record"},
		{"trailing content", `{"id": 1} {"id": 2}`, "trailing content"},
		// Without the check, C.CString would pass on only `{"id": 1}`.
		{"NUL byte", "{\"id\": 1}\x00{\"id\": 2}", "contains a NUL byte"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := schema.EncodeJSON(tt.record)
			if got != nil {
				t.Errorf("EncodeJSON = % x, want nil", got)
			}
			requireNonRetryable(t, err, tt.want)
		})
	}
}

func TestProtoSchemaAfterFree(t *testing.T) {
	schema, err := NewProtoSchemaFromUCJSON(testUCTableJSON)
	if err != nil {
		t.Fatalf("NewProtoSchemaFromUCJSON: %v", err)
	}
	schema.Free()
	schema.Free() // a second Free does nothing

	if d := schema.DescriptorProto(); d != nil {
		t.Errorf("DescriptorProto after Free = % x, want nil", d)
	}
	got, err := schema.EncodeJSON(`{"id": 1}`)
	if got != nil {
		t.Errorf("EncodeJSON after Free = % x, want nil", got)
	}
	requireNonRetryable(t, err, "freed")
}

// A copy of the struct must not keep the native handle after Free, or free it
// a second time.
func TestProtoSchemaCopySharesOwner(t *testing.T) {
	schema, err := NewProtoSchemaFromUCJSON(testUCTableJSON)
	if err != nil {
		t.Fatalf("NewProtoSchemaFromUCJSON: %v", err)
	}
	copied := *schema

	if got, err := copied.EncodeJSON(`{"id": 1}`); err != nil || !bytes.Equal(got, []byte{0x08, 1}) {
		t.Fatalf("EncodeJSON on a copy = % x, %v; want 08 01, nil", got, err)
	}

	schema.Free()
	if d := copied.DescriptorProto(); d != nil {
		t.Errorf("DescriptorProto on a copy after Free = % x, want nil", d)
	}
	got, err := copied.EncodeJSON(`{"id": 1}`)
	if got != nil {
		t.Errorf("EncodeJSON on a copy after Free = % x, want nil", got)
	}
	requireNonRetryable(t, err, "freed")
	copied.Free() // already freed through the original
}

func TestProtoSchemaZeroValue(t *testing.T) {
	var schema ProtoSchema
	if d := schema.DescriptorProto(); d != nil {
		t.Errorf("DescriptorProto = % x, want nil", d)
	}
	_, err := schema.EncodeJSON(`{"id": 1}`)
	requireNonRetryable(t, err, "freed")
	schema.Free()
}

func TestProtoSchemaConcurrentEncode(t *testing.T) {
	schema := newTestProtoSchema(t)

	const goroutines = 8
	const records = 200
	var wg sync.WaitGroup
	errs := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < records; i++ {
				id := g*records + i
				got, err := schema.EncodeJSON(fmt.Sprintf(`{"id": %d}`, id))
				if err != nil {
					errs <- err
					return
				}
				want := binary.AppendUvarint([]byte{0x08}, uint64(id))
				if !bytes.Equal(got, want) {
					errs <- fmt.Errorf("id %d: EncodeJSON = % x, want % x", id, got, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func ExampleProtoSchema_EncodeJSON() {
	schema, err := NewProtoSchemaFromUCJSON(`{
	  "name": "events", "catalog_name": "main", "schema_name": "analytics",
	  "columns": [
	    {"name": "id", "type_name": "BIGINT", "nullable": false, "position": 0},
	    {"name": "payload", "type_name": "STRING", "nullable": true, "position": 1}
	  ]
	}`)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer schema.Free()

	// Pass schema.DescriptorProto() as TableProperties.DescriptorProto when you
	// create the stream, then ingest the encoded bytes.
	record, err := schema.EncodeJSON(`{"id": 1, "payload": "hi"}`)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("% x\n", record)
	// Output: 08 01 12 02 68 69
}
