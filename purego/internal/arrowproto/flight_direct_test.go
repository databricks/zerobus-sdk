package arrowproto

import (
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestSingleChunkFlightMessageDirectPath(t *testing.T) {
	for _, tc := range []struct {
		name        string
		compression Compression
	}{
		{name: "none", compression: CompressionNone},
		{name: "lz4", compression: CompressionLZ4},
		{name: "zstd", compression: CompressionZstd},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := idSchema(nil)
			p, err := New(schema, Options{Compression: tc.compression})
			if err != nil {
				t.Fatal(err)
			}
			batch := idBatch(t, memory.DefaultAllocator, schema, []int32{3, 5, 8, 13})
			defer batch.Release()
			payload, err := p.EncodeRecordBatch(batch)
			if err != nil || len(payload.chunkRows) != 1 {
				t.Fatalf("EncodeRecordBatch chunks=%v, error=%v", payload.chunkRows, err)
			}

			header, body, direct, err := p.singleChunkFlightMessage(payload)
			if err != nil || !direct || len(header) == 0 || len(body) == 0 {
				t.Fatalf("direct=%v header=%d body=%d error=%v", direct, len(header), len(body), err)
			}
		})
	}
}

func TestSingleChunkFlightMessageFallsBack(t *testing.T) {
	t.Run("multi chunk", func(t *testing.T) {
		schema := idSchema(nil)
		p, err := New(schema, Options{})
		if err != nil {
			t.Fatal(err)
		}
		batch := idBatch(t, memory.DefaultAllocator, schema, []int32{1, 2, 3, 4})
		defer batch.Release()
		payload, err := p.EncodeRecordBatch(batch)
		if err != nil {
			t.Fatal(err)
		}
		payload.chunkRows = []int64{2, 2}
		_, _, direct, err := p.singleChunkFlightMessage(payload)
		if err != nil || direct {
			t.Fatalf("direct=%v error=%v, want fallback", direct, err)
		}
	})

	for _, typ := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView} {
		t.Run(typ.Name(), func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: typ}}, nil)
			batch := viewBatchForDirectTest(t, schema, typ)
			defer batch.Release()
			p, err := New(schema, Options{})
			if err != nil {
				t.Fatal(err)
			}
			payload, err := p.EncodeRecordBatch(batch)
			if err != nil || len(payload.chunkRows) != 1 {
				t.Fatalf("EncodeRecordBatch chunks=%v, error=%v", payload.chunkRows, err)
			}
			_, _, direct, err := p.singleChunkFlightMessage(payload)
			if err != nil || direct {
				t.Fatalf("direct=%v error=%v, want fallback for view schema", direct, err)
			}
		})
	}
}

func TestSingleChunkFlightMessageRejectsBrokenFraming(t *testing.T) {
	schema := idSchema(nil)
	p, err := New(schema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	batch := idBatch(t, memory.DefaultAllocator, schema, []int32{1, 2})
	defer batch.Release()
	payload, err := p.EncodeRecordBatch(batch)
	if err != nil || len(payload.chunkRows) != 1 {
		t.Fatalf("EncodeRecordBatch chunks=%v, error=%v", payload.chunkRows, err)
	}
	valid := payload.ipcBytes
	// The end marker is the last eight bytes. Dropping one byte truncates a
	// marker; dropping all eight leaves a stream with no end marker.
	for _, tc := range []struct {
		name    string
		data    []byte
		wantMsg string
	}{
		{name: "truncated", data: valid[:len(valid)-1]},
		{name: "no end marker", data: valid[:len(valid)-8], wantMsg: "no end marker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broken := *payload
			broken.ipcBytes = tc.data
			_, _, direct, err := p.singleChunkFlightMessage(&broken)
			if err == nil || direct {
				t.Fatalf("direct=%v error=%v, want framing error", direct, err)
			}
			if tc.wantMsg != "" && !strings.Contains(err.Error(), tc.wantMsg) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantMsg)
			}
		})
	}
}

// viewBatchForDirectTest builds two rows of a view column for schema.
func viewBatchForDirectTest(t *testing.T, schema *arrow.Schema, typ arrow.DataType) arrow.RecordBatch {
	t.Helper()
	var column arrow.Array
	if typ.ID() == arrow.STRING_VIEW {
		builder := array.NewStringViewBuilder(memory.DefaultAllocator)
		builder.Append("a")
		builder.Append("bb")
		column = builder.NewArray()
		builder.Release()
	} else {
		builder := array.NewBinaryViewBuilder(memory.DefaultAllocator)
		builder.Append([]byte("a"))
		builder.Append([]byte("bb"))
		column = builder.NewArray()
		builder.Release()
	}
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, 2)
	column.Release()
	return batch
}
