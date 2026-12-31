//go:build zerobus_arrow

package arrowproto

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/pierrec/lz4/v4"
)

func dictionaryIPCParts(t *testing.T, input []byte) (flatbuffers.Table, []byte) {
	t.Helper()
	position := 8 + int(binary.LittleEndian.Uint32(input[4:8]))
	metadataLength := int(binary.LittleEndian.Uint32(input[position+4 : position+8]))
	message, err := ipcRootTable(input[position+8 : position+8+metadataLength])
	if err != nil {
		t.Fatal(err)
	}
	header, err := ipcMessageHeader(message)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := ipcDictionaryRecordBatch(header)
	if err != nil {
		t.Fatal(err)
	}
	length, ok := ipcInt64Field(message, messageBodyLengthSlot)
	if !ok {
		t.Fatal("missing dictionary body length")
	}
	start := position + 8 + metadataLength
	return batch, input[start : start+int(length)]
}

func TestDictionaryOffsetsScratchLimit(t *testing.T) {
	schema, batch := dictionaryBatch(t, memory.DefaultAllocator, 2, 2, 500)
	defer batch.Release()
	input := serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithZstd()}, batch)
	meta, body := dictionaryIPCParts(t, input)
	nodes, _, ok := ipcVector(meta, recordBatchNodesSlot, 16)
	if !ok {
		t.Fatal("missing nodes")
	}
	binary.LittleEndian.PutUint64(meta.Bytes[nodes:nodes+8], maxDictionaryOffsetsBytes/4)
	typ := ipcDictionaryType{value: schema.Field(0).Type.(*arrow.DictionaryType).ValueType, uses: 1}
	if allocs := testing.AllocsPerRun(10, func() {
		_, _, _, valid := ipcCompressedBinaryDictionary(meta, body, typ, 1, 64<<20, false)
		if valid {
			panic("oversized offsets accepted")
		}
	}); allocs != 0 {
		t.Fatalf("oversized offsets used %v allocations", allocs)
	}
	expansion, err := preflightIPCExpansion(input, schema, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := ipcBatchBufferBytes(meta, body)
	if err != nil {
		t.Fatal(err)
	}
	if want := decoded.decodedBodyBytes + 4; expansion.dictionaryPerRow != want {
		t.Fatalf("per-row bound = %d, coarse bound = %d", expansion.dictionaryPerRow, want)
	}
}

func replaceDictionaryBuffer(t *testing.T, meta flatbuffers.Table, body []byte, index uint64, value []byte) {
	t.Helper()
	start, count, ok := ipcVector(meta, recordBatchBuffersSlot, 16)
	if !ok || index >= count {
		t.Fatal("missing buffer")
	}
	entry := start + index*16
	offset := binary.LittleEndian.Uint64(meta.Bytes[entry : entry+8])
	end := uint64(len(body))
	if index+1 < count {
		end = binary.LittleEndian.Uint64(meta.Bytes[entry+16 : entry+24])
	}
	if offset > end || end > uint64(len(body)) || uint64(len(value)) > end-offset {
		t.Fatalf("replacement buffer length %d does not fit", len(value))
	}
	copy(body[offset:end], value)
	binary.LittleEndian.PutUint64(meta.Bytes[entry+8:entry+16], uint64(len(value)))
}

func TestDictionaryCompressedFallback(t *testing.T) {
	schema, batch := dictionaryBatch(t, memory.DefaultAllocator, 2, 2, 500)
	defer batch.Release()
	for _, codec := range []struct {
		name string
		opts ipc.Option
	}{{"lz4", ipc.WithLZ4()}, {"zstd", ipc.WithZstd()}} {
		original := serializeRecordsWithOptions(t, schema, []ipc.Option{codec.opts}, batch)
		for _, name := range []string{"bad prefix", "decoded size", "decoded excess", "stored valid", "stored size", "decreasing", "past data", "body limit"} {
			t.Run(codec.name+"/"+name, func(t *testing.T) {
				input := bytes.Clone(original)
				meta, body := dictionaryIPCParts(t, input)
				offsets, _ := ipcBufferBytes(meta, body, 1)
				limit := int64(64 << 20)
				switch name {
				case "bad prefix":
					binary.LittleEndian.PutUint64(offsets[:8], 16)
				case "decoded size", "decoded excess":
					nodes, _, _ := ipcVector(meta, recordBatchNodesSlot, 16)
					count := uint64(3)
					if name == "decoded excess" {
						count = 1
					}
					binary.LittleEndian.PutUint64(meta.Bytes[nodes:nodes+8], count)
					binary.LittleEndian.PutUint64(offsets[:8], (count+1)*4)
				case "stored valid", "stored size", "decreasing", "past data":
					raw := make([]byte, 20)
					binary.LittleEndian.PutUint64(raw[:8], ^uint64(0))
					binary.NativeEndian.PutUint32(raw[12:16], 500)
					binary.NativeEndian.PutUint32(raw[16:20], 1000)
					switch name {
					case "stored size":
						raw = raw[:16]
					case "decreasing":
						binary.NativeEndian.PutUint32(raw[16:20], 499)
					case "past data":
						binary.NativeEndian.PutUint32(raw[16:20], 1001)
					}
					replaceDictionaryBuffer(t, meta, body, 1, raw)
				case "body limit":
					limit = 8
				}
				expansion, err := preflightIPCExpansion(input, schema, limit)
				if err != nil {
					t.Fatal(err)
				}
				decoded, err := ipcBatchBufferBytes(meta, body)
				if err != nil {
					t.Fatal(err)
				}
				want := decoded.decodedBodyBytes + 4
				if name == "stored valid" {
					want = 504
				}
				if expansion.dictionaryPerRow != want {
					t.Fatalf("per-row bound = %d, want %d", expansion.dictionaryPerRow, want)
				}
			})
		}
	}
}

func TestDictionaryLZ4BlockSizeBound(t *testing.T) {
	schema, batch := dictionaryBatch(t, memory.DefaultAllocator, 2, 2, 500)
	defer batch.Release()
	original := serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithLZ4()}, batch)
	for _, tc := range []struct {
		name   string
		size   lz4.BlockSize
		coarse bool
	}{
		{"64K", lz4.Block64Kb, false},
		{"256K", lz4.Block256Kb, false},
		{"1M", lz4.Block1Mb, true},
		{"4M", lz4.Block4Mb, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := bytes.Clone(original)
			meta, body := dictionaryIPCParts(t, input)
			raw := make([]byte, 12)
			binary.NativeEndian.PutUint32(raw[4:8], 500)
			binary.NativeEndian.PutUint32(raw[8:12], 1000)
			var compressed bytes.Buffer
			writer := lz4.NewWriter(&compressed)
			if err := writer.Apply(lz4.BlockSizeOption(tc.size)); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Write(raw); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			value := make([]byte, 8, 8+compressed.Len())
			binary.LittleEndian.PutUint64(value, uint64(len(raw)))
			value = append(value, compressed.Bytes()...)
			replaceDictionaryBuffer(t, meta, body, 1, value)
			expansion, err := preflightIPCExpansion(input, schema, 64<<20)
			if err != nil {
				t.Fatal(err)
			}
			want := int64(504)
			if tc.coarse {
				decoded, err := ipcBatchBufferBytes(meta, body)
				if err != nil {
					t.Fatal(err)
				}
				want = decoded.decodedBodyBytes + 4
			}
			if expansion.dictionaryPerRow != want {
				t.Fatalf("per-row bound = %d, want %d", expansion.dictionaryPerRow, want)
			}
			// Reader follows concatenated frames, so none may bypass the cap.
			joined := append(bytes.Clone(compressed.Bytes()), compressed.Bytes()...)
			if _, ok := decompressDictionaryOffsets(0, joined, len(raw), 64<<20); ok {
				t.Fatal("concatenated frames accepted")
			}
		})
	}
}

func TestDictionaryCompressedNonNativeEndian(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	schema, batch := dictionaryBatch(t, mem, 2, 2, 500)
	defer batch.Release()
	foreign := schema.WithEndianness(endian.NonNativeEndian)
	foreignBatch := array.NewRecordBatch(foreign, batch.Columns(), batch.NumRows())
	defer foreignBatch.Release()
	input := serializeRecordsWithOptions(t, foreign, []ipc.Option{ipc.WithLZ4()}, foreignBatch)
	meta, body := dictionaryIPCParts(t, input)
	_, record, recordBody := ipcBatchParts(t, input)
	for _, item := range []struct {
		meta flatbuffers.Table
		body []byte
		size int
	}{{meta, body, 12}, {record, recordBody, 8}} {
		buffer, ok := ipcBufferBytes(item.meta, item.body, 1)
		if !ok {
			t.Fatal("missing buffer")
		}
		raw, ok := decompressDictionaryOffsets(0, buffer[8:], item.size, 64<<20)
		if !ok {
			t.Fatal("cannot decode buffer")
		}
		for i := 0; i < len(raw); i += 4 {
			raw[i], raw[i+1], raw[i+2], raw[i+3] = raw[i+3], raw[i+2], raw[i+1], raw[i]
		}
		if item.size == 8 {
			value := make([]byte, 8, 8+len(raw))
			binary.LittleEndian.PutUint64(value, ^uint64(0))
			value = append(value, raw...)
			replaceDictionaryBuffer(t, item.meta, item.body, 1, value)
			continue
		}
		var compressed bytes.Buffer
		writer := lz4.NewWriter(&compressed)
		if err := writer.Apply(lz4.BlockSizeOption(lz4.Block64Kb)); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		value := make([]byte, 8, 8+compressed.Len())
		binary.LittleEndian.PutUint64(value, uint64(len(raw)))
		value = append(value, compressed.Bytes()...)
		replaceDictionaryBuffer(t, item.meta, item.body, 1, value)
	}
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	expansion, err := preflightIPCExpansion(input, p.inputSchema, p.maxBodyBytes)
	if err != nil {
		t.Fatal(err)
	}
	if expansion.dictionaryPerRow != 504 {
		t.Fatalf("per-row bound = %d, want 504", expansion.dictionaryPerRow)
	}
	estimateAndEncodeDictionary(t, p, foreignBatch, input)

	// Exercise foreign-endian 64-bit offsets in the same compressed batch.
	raw := make([]byte, 32)
	binary.LittleEndian.PutUint64(raw[:8], ^uint64(0))
	binary.NativeEndian.PutUint64(raw[16:24], 500)
	binary.NativeEndian.PutUint64(raw[24:32], 1000)
	for i := 8; i < len(raw); i += 8 {
		for j := 0; j < 4; j++ {
			raw[i+j], raw[i+7-j] = raw[i+7-j], raw[i+j]
		}
	}
	replaceDictionaryBuffer(t, meta, body, 1, raw)
	typ := ipcDictionaryType{value: arrow.BinaryTypes.LargeString, uses: 1, swap: true}
	perRow, _, _, ok := ipcCompressedBinaryDictionary(meta, body, typ, 0, 64<<20, true)
	if !ok || perRow != 508 {
		t.Fatalf("large per-row bound = %d, ok = %t; want 508", perRow, ok)
	}
}

func TestDictionaryEmptyCompressedData(t *testing.T) {
	schema, batch := dictionaryBatch(t, memory.DefaultAllocator, 2, 1, 0)
	defer batch.Release()
	for _, option := range []ipc.Option{ipc.WithLZ4(), ipc.WithZstd()} {
		input := serializeRecordsWithOptions(t, schema, []ipc.Option{option}, batch)
		expansion, err := preflightIPCExpansion(input, schema, 64<<20)
		if err != nil {
			t.Fatal(err)
		}
		if expansion.dictionaryPerRow != 4 {
			t.Fatalf("per-row bound = %d, want 4", expansion.dictionaryPerRow)
		}
	}
}
