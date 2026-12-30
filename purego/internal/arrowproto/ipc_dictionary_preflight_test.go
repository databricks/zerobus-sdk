//go:build zerobus_arrow

package arrowproto

import (
	"encoding/binary"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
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
