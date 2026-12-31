package arrowproto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/protobuf/proto"

	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

type flightFrameReader struct {
	frames []*flight.FlightData
	index  int
}

func (r *flightFrameReader) Recv() (*flight.FlightData, error) {
	if r.index == len(r.frames) {
		return nil, io.EOF
	}
	frame := proto.Clone(r.frames[r.index]).(*flight.FlightData)
	r.index++
	return frame, nil
}

// readFlightFrames prepends the schema frame and opens a Flight reader over
// the encoded frames.
func readFlightFrames(t *testing.T, protocol *Protocol, frames []*flight.FlightData) *flight.Reader {
	t.Helper()
	reader, err := flight.NewRecordReader(&flightFrameReader{
		frames: append([]*flight.FlightData{protocol.SchemaFlightData()}, frames...),
	})
	if err != nil {
		t.Fatalf("NewRecordReader: %v", err)
	}
	t.Cleanup(reader.Release)
	return reader
}

func TestFlightChunkSearchScalesWithBoundedProbes(t *testing.T) {
	calls := 0
	rows, err := searchChunkRows(100, 25, func(candidate int64) (int, error) {
		calls++
		return int(candidate * 100_000), nil
	}, &chunkSearch{})
	if err != nil {
		t.Fatalf("searchChunkRows: %v", err)
	}
	if rows != 19 {
		t.Fatalf("rows = %d, want a measured prefix near the target", rows)
	}
	if calls != 2 {
		t.Fatalf("measure calls = %d, want 2 scaled probes", calls)
	}

	calls = 0
	rows, err = searchChunkRows(1_000_000, 1_000, func(int64) (int, error) {
		calls++
		return 1_024, nil
	}, &chunkSearch{})
	if err != nil || rows != 1_000_000 || calls > 3 {
		t.Fatalf("compressed batch: rows=%d probes=%d error=%v, want <=3 probes", rows, calls, err)
	}

	rows, err = searchChunkRows(1, 1, func(int64) (int, error) {
		return TargetFlightDataBytes + 1, nil
	}, &chunkSearch{})
	if err != nil || rows != 1 {
		t.Fatalf("oversized single row: rows=%d error=%v, want one row without error", rows, err)
	}

	calls = 0
	_, err = searchChunkRows(1_000, 1, func(int64) (int, error) {
		calls++
		return 200, nil
	}, &chunkSearch{target: 1, hard: 129})
	if !errors.Is(err, stream.ErrPayloadTooLarge) || calls != 1 {
		t.Fatalf("oversized row: calls=%d err=%v, want ErrPayloadTooLarge after one probe", calls, err)
	}

	_, err = searchChunkRows(0, 1, func(int64) (int, error) {
		t.Fatal("empty input called the size measurement")
		return 0, nil
	}, &chunkSearch{})
	if err == nil || err.Error() != "arrow protocol: no rows remain for Flight chunk" {
		t.Fatalf("empty chunk error = %v", err)
	}
}

func TestFlightPlanningUsesInputBatch(t *testing.T) {
	values := make([]int32, 3002)
	for i := range values {
		values[i] = int32(i*97 + 3)
	}
	parent := idBatch(t, memory.DefaultAllocator, idSchema(nil), values)
	defer parent.Release()
	batch := parent.NewSlice(1, 3001)
	defer batch.Release()

	for _, compression := range []Compression{CompressionNone, CompressionLZ4, CompressionZstd} {
		t.Run(fmt.Sprint(compression), func(t *testing.T) {
			p, err := New(batch.Schema(), Options{Compression: compression})
			if err != nil {
				t.Fatal(err)
			}
			p.flightTarget = 1024
			p.maxPayloadBytes = 4096
			serialized, err := p.serialize(batch)
			if err != nil {
				t.Fatal(err)
			}
			want, wantMax, err := p.planChunks(batch, len(serialized))
			if err != nil {
				t.Fatal(err)
			}
			// Planning needs the IPC length, not a second decode of its contents.
			chunks, maxBytes, err := p.planCanonicalChunks(make([]byte, len(serialized)), batch)
			if err != nil || !reflect.DeepEqual(chunks, want) || maxBytes != wantMax {
				t.Fatalf("plan = %v, %d, %v; want %v, %d", chunks, maxBytes, err, want, wantMax)
			}
			payload, err := p.EncodeRecordBatch(batch)
			if err != nil {
				t.Fatal(err)
			}
			frames, _, err := p.EncodeFlightData(payload, 0)
			if err != nil || len(frames) != len(want) || len(frames) < 2 {
				t.Fatalf("frames = %d, want %d; err = %v", len(frames), len(want), err)
			}
			for _, frame := range frames {
				if size := proto.Size(frame); size > payload.maxWireBytes || size > p.maxPayloadBytes {
					t.Fatalf("frame size %d exceeds bound %d or limit %d", size, payload.maxWireBytes, p.maxPayloadBytes)
				}
			}
			reader := readFlightFrames(t, p, frames)
			row := 1
			for reader.Next() {
				column := reader.RecordBatch().Column(0).(*array.Int32)
				for i := 0; i < column.Len(); i++ {
					if column.Value(i) != values[row] {
						t.Fatalf("row %d = %d, want %d", row, column.Value(i), values[row])
					}
					row++
				}
			}
			if err := reader.Err(); err != nil || row != 3001 {
				t.Fatalf("decoded %d rows, err = %v", row-1, err)
			}
		})
	}
}

// TestFlightPlanMatchesSentFrames plans on a batch with a non-zero offset,
// while the send path slices a fresh decode at offset 0. The offsets are not
// multiples of 8, so the bitmaps are shifted. Each sent record frame must hold
// its planned rows and fit the planned wire size.
func TestFlightPlanMatchesSentFrames(t *testing.T) {
	const rows = 2000
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "text", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	ids := array.NewInt32Builder(memory.DefaultAllocator)
	defer ids.Release()
	texts := array.NewStringBuilder(memory.DefaultAllocator)
	defer texts.Release()
	random := rand.New(rand.NewPCG(1, 2))
	for row := range rows {
		if random.IntN(3) == 0 {
			ids.AppendNull()
		} else {
			ids.Append(int32(row))
		}
		if random.IntN(4) == 0 {
			texts.AppendNull()
		} else {
			texts.Append(strings.Repeat("x", random.IntN(40)))
		}
	}
	idColumn := ids.NewArray()
	defer idColumn.Release()
	textColumn := texts.NewArray()
	defer textColumn.Release()
	whole := array.NewRecordBatch(schema, []arrow.Array{idColumn, textColumn}, rows)
	defer whole.Release()
	sliced := whole.NewSlice(3, rows)
	defer sliced.Release()

	for _, compression := range []Compression{CompressionNone, CompressionLZ4, CompressionZstd} {
		t.Run(fmt.Sprintf("compression %d", compression), func(t *testing.T) {
			protocol := newProtocol(t, schema, Options{Compression: compression})
			protocol.flightTarget = 2048
			payload, err := protocol.EncodeRecordBatch(sliced)
			if err != nil {
				t.Fatalf("EncodeRecordBatch: %v", err)
			}
			suffix, err := protocol.Slice(payload, 5)
			if err != nil {
				t.Fatalf("Slice: %v", err)
			}
			for name, sent := range map[string]*Payload{"sliced batch": payload, "Slice suffix": suffix} {
				if len(sent.chunkRows) < 2 {
					t.Fatalf("%s: chunks = %d, want at least 2", name, len(sent.chunkRows))
				}
				frames, _, err := protocol.EncodeFlightData(sent, 0)
				if err != nil {
					t.Fatalf("%s: EncodeFlightData: %v", name, err)
				}
				if len(frames) != len(sent.chunkRows) {
					t.Fatalf("%s: frames = %d, want %d", name, len(frames), len(sent.chunkRows))
				}
				readerFrames := append([]*flight.FlightData{protocol.SchemaFlightData()}, frames...)
				reader, err := flight.NewRecordReader(&flightFrameReader{frames: readerFrames})
				if err != nil {
					t.Fatalf("%s: NewRecordReader: %v", name, err)
				}
				for index, frame := range frames {
					if size := proto.Size(frame); size > sent.maxWireBytes {
						t.Fatalf("%s: frame %d size = %d, above planned %d", name, index, size, sent.maxWireBytes)
					}
					if !reader.Next() {
						t.Fatalf("%s: frame %d did not decode: %v", name, index, reader.Err())
					}
					if got := reader.RecordBatch().NumRows(); got != sent.chunkRows[index] {
						t.Fatalf("%s: frame %d rows = %d, want %d", name, index, got, sent.chunkRows[index])
					}
				}
				reader.Release()
			}
		})
	}
}

// TestFlightListViewPlansOnDecodedBatch passes a batch that differs from the
// IPC bytes: a list view plan must come from the decoded bytes, the batch that
// is sent. At offset 0 the IPC writer sends a list view's whole child, so a
// plan from a sliced input could understate the sent frames. arrow-go v18.7.0
// cannot write a list view at a non-zero offset, so the sent frames cannot
// be compared here.
func TestFlightListViewPlansOnDecodedBatch(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "bytes", Type: arrow.ListViewOf(arrow.PrimitiveTypes.Uint8), Nullable: true},
	}, nil)
	listView := func(rows int) arrow.RecordBatch {
		builder := array.NewListViewBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Uint8)
		defer builder.Release()
		values := builder.ValueBuilder().(*array.Uint8Builder)
		for row := range rows {
			builder.AppendWithSize(true, 1)
			values.Append(uint8(row))
		}
		column := builder.NewArray()
		defer column.Release()
		batch := array.NewRecordBatch(schema, []arrow.Array{column}, int64(rows))
		t.Cleanup(batch.Release)
		return batch
	}
	protocol := newProtocol(t, schema, Options{})
	sent := listView(3)
	data, err := protocol.serialize(sent)
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	// Skip the one-chunk shortcut; the whole batch still fits one chunk.
	protocol.flightTarget = len(data) + 1023
	chunkRows, _, err := protocol.planCanonicalChunks(data, listView(5))
	if err != nil {
		t.Fatalf("planCanonicalChunks: %v", err)
	}
	if !reflect.DeepEqual(chunkRows, []int64{3}) {
		t.Fatalf("chunk rows = %v, want [3] from the decoded batch", chunkRows)
	}
}

// TestFlightPlanningChecksReaderWhenMetadataMayExceedLimit proves that the
// decode branch runs: the zeroed input is not valid IPC, so only a decode can
// return the error. The plan alone measures the batch and would succeed.
func TestFlightPlanningChecksReaderWhenMetadataMayExceedLimit(t *testing.T) {
	batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), []int32{1})
	defer batch.Release()
	p, err := New(batch.Schema(), Options{MaxBufferedPayloadBytes: 2 * canonicalMetadataLimitBytes})
	if err != nil {
		t.Fatal(err)
	}
	p.flightTarget = 1024
	// The metadata limit can apply even when the configured body limit does not.
	_, _, err = p.planCanonicalChunks(make([]byte, canonicalMetadataLimitBytes+1), batch)
	if err == nil {
		t.Fatal("planning skipped the IPC reader limit check")
	}
}

func TestFlightInitialChunkUsesCanonicalBatchSize(t *testing.T) {
	for _, tc := range []struct{ batch, schema, want int }{
		{64 << 20, 1 << 20, 1_562}, {1 << 20, 3 << 20, 50_000},
	} {
		got := initialChunkRows(50_000, tc.batch+tc.schema, tc.schema, TargetFlightDataBytes)
		if got != int64(tc.want) {
			t.Fatalf("batch=%d schema=%d rows=%d want=%d", tc.batch, tc.schema, got, tc.want)
		}
	}
}

func TestFlightChunkSearchWithLargeValue(t *testing.T) {
	for _, k := range []int64{0, 10_000, 60_000} {
		calls := 0
		search := &chunkSearch{}
		measure := func(rows int64) (int, error) {
			calls++
			size := 24 * rows
			if rows > k {
				size += 1 << 20
			}
			return int(size), nil
		}
		rows, err := searchChunkRows(200_000, 80_000, measure, search)
		largest := max(k, (int64(TargetFlightDataBytes)-(1<<20))/24)
		size, _ := measure(rows)
		if err != nil || size > TargetFlightDataBytes || rows < largest/2 || calls > 8 || search.priorRows != rows {
			t.Fatalf("k=%d rows=%d largest=%d probes=%d size=%d prior=%d err=%v", k, rows, largest, calls-1, size, search.priorRows, err)
		}
	}
	search := &chunkSearch{}
	var start int64
	probes, chunks := 0, 0
	for start < 200_000 {
		remaining := 200_000 - start
		estimate := search.priorRows
		if estimate == 0 {
			estimate = 200_000 * TargetFlightDataBytes / (200_000*24 + 1<<20)
		}
		rows, err := searchChunkRows(remaining, estimate, func(rows int64) (int, error) {
			probes++
			size := 24 * rows
			if start <= 100_000 && start+rows > 100_000 {
				size += 1 << 20
			}
			return int(size), nil
		}, search)
		if err != nil {
			t.Fatal(err)
		}
		start += rows
		chunks++
	}
	t.Logf("200k example: probes=%d chunks=%d", probes, chunks)
	if chunks > 8 || probes > 20 {
		t.Fatalf("200k example: probes=%d chunks=%d", probes, chunks)
	}
}

func TestFlightFramesUseMeasuredProtoSizeAndSequentialOffsets(t *testing.T) {
	const rows = 10_500
	schema, original := binaryBatch(t, memory.DefaultAllocator, rows, 256)
	builder := array.NewStringBuilder(memory.DefaultAllocator)
	rng, value := rand.New(rand.NewPCG(42, 1)), make([]byte, 256)
	for range rows {
		for i := range value {
			value[i] = byte(32 + rng.IntN(95))
		}
		builder.Append(string(value))
	}
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{original.Column(0), column}, rows)
	original.Release()
	column.Release()
	defer record.Release()
	for _, test := range []struct {
		name        string
		compression Compression
	}{
		{name: "none", compression: CompressionNone},
		{name: "lz4", compression: CompressionLZ4},
		{name: "zstd", compression: CompressionZstd},
	} {
		t.Run(test.name, func(t *testing.T) {
			protocol, err := New(schema, Options{Compression: test.compression})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			payload, err := protocol.EncodeRecordBatch(record)
			if err != nil {
				t.Fatalf("EncodeRecordBatch: %v", err)
			}
			if len(payload.chunkRows) < 2 {
				t.Fatalf("planned chunks = %d, want multiple frames", len(payload.chunkRows))
			}

			frames, nextOffset, err := protocol.EncodeFlightData(payload, 7)
			if err != nil {
				t.Fatalf("EncodeFlightData: %v", err)
			}
			if len(frames) != len(payload.chunkRows) {
				t.Fatalf("frame count = %d, plan has %d chunks", len(frames), len(payload.chunkRows))
			}
			if nextOffset != 7+int64(len(frames)) {
				t.Fatalf("next offset = %d, want %d", nextOffset, 7+len(frames))
			}
			for index, frame := range frames {
				if size := proto.Size(frame); size > payload.maxWireBytes {
					t.Fatalf("frame %d size = %d, bound = %d", index, size, payload.maxWireBytes)
				}
				if size := proto.Size(frame); size > TargetFlightDataBytes {
					t.Fatalf("frame %d size = %d, exceeds %d", index, size, TargetFlightDataBytes)
				}
				if kind, err := flightMessageType(frame); err != nil || kind != ipc.MessageRecordBatch {
					t.Fatalf("frame %d type = %v, error = %v, want RecordBatch", index, kind, err)
				}
				metadata, err := ParseFlightBatchMetadata(frame.GetAppMetadata())
				if err != nil {
					t.Fatalf("frame %d metadata: %v", index, err)
				}
				if want := int64(7 + index); metadata.OffsetID != want {
					t.Fatalf("frame %d offset = %d, want %d", index, metadata.OffsetID, want)
				}
			}

			reader := readFlightFrames(t, protocol, frames)
			row := 0
			for reader.Next() {
				batch := reader.RecordBatch()
				ids, ok := batch.Column(0).(*array.Int32)
				if !ok {
					t.Fatalf("first Flight column = %T, want *array.Int32", batch.Column(0))
				}
				values, ok := batch.Column(1).(*array.String)
				if !ok {
					t.Fatalf("second Flight column = %T, want *array.String", batch.Column(1))
				}
				for index := 0; int64(index) < batch.NumRows(); index++ {
					wantValue := record.Column(1).(*array.String).Value(row)
					if ids.Value(index) != int32(row) || values.Value(index) != wantValue {
						t.Fatalf("decoded row %d = (%d, len %d), want (%d, len %d)", row,
							ids.Value(index), len(values.Value(index)), int32(row), len(wantValue))
					}
					row++
				}
			}
			if err := reader.Err(); err != nil {
				t.Fatalf("read Flight frames: %v", err)
			}
			if row != rows {
				t.Fatalf("decoded Flight rows = %d, want %d", row, rows)
			}
		})
	}
}

func TestFlightSharedViewBufferSentOnce(t *testing.T) {
	const rows, valueBytes = 64, 512 * 1024
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.BinaryTypes.BinaryView}}, nil)
	column := sharedViewColumn(rows, valueBytes)
	record := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	column.Release()
	defer record.Release()
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)
	protocol, err := New(schema, Options{Allocator: allocator})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatal(err)
	}
	// Every row references the same out-of-line buffer, so copying a chunk would
	// duplicate it. Keeping the shared slice sends the buffer once, so the rows
	// fit in a single frame.
	frames, _, err := protocol.EncodeFlightData(payload, 0)
	if err != nil || len(frames) != 1 {
		t.Fatalf("frames=%d error=%v, want one frame sharing the buffer", len(frames), err)
	}
	if size := proto.Size(frames[0]); size > TargetFlightDataBytes {
		t.Fatalf("frame size=%d exceeds target", size)
	}
}

// sharedViewColumn returns rows that all reference one out-of-line value.
func sharedViewColumn(rows, valueBytes int) *array.BinaryView {
	views, value := make([]byte, rows*16), make([]byte, valueBytes)
	for row := range rows {
		binary.LittleEndian.PutUint32(views[row*16:], uint32(valueBytes))
	}
	headers, data := memory.NewBufferBytes(views), memory.NewBufferBytes(value)
	input := array.NewData(arrow.BinaryTypes.BinaryView, rows, []*memory.Buffer{nil, headers, data}, nil, 0, 0)
	headers.Release()
	data.Release()
	column := array.NewBinaryViewData(input)
	input.Release()
	return column
}

type countingAllocator struct {
	memory.Allocator
	calls int
}

func (a *countingAllocator) Allocate(n int) []byte { a.calls++; return a.Allocator.Allocate(n) }
func (a *countingAllocator) Reallocate(n int, b []byte) []byte {
	a.calls++
	return a.Allocator.Reallocate(n, b)
}

func TestFlightSliceKeepsSharedViewBuffer(t *testing.T) {
	parent := sharedViewColumn(64, 512*1024)
	defer parent.Release()
	slice := array.NewSlice(parent, 0, 32).(*array.BinaryView)
	defer slice.Release()
	allocator := &countingAllocator{Allocator: memory.DefaultAllocator}
	protocol := &Protocol{allocator: allocator}
	if rebuilt := protocol.compactView(slice); rebuilt != nil {
		rebuilt.Release()
		t.Fatal("slice of a shared view buffer was rebuilt, want the shared slice kept")
	}
	if allocator.calls != 0 {
		t.Fatalf("shared slice made %d allocator calls, want none", allocator.calls)
	}
}

func TestFlightViewCompactionChargesBufferFraming(t *testing.T) {
	_, record := variadicBinaryViewBatch(20_000, 13)
	defer record.Release()
	protocol := &Protocol{allocator: memory.DefaultAllocator}
	rebuilt := protocol.compactView(record.Column(0))
	if rebuilt == nil {
		t.Fatal("many small buffers were kept instead of compacted")
	}
	rebuilt.Release()
}

func TestFlightViewChunksCompactOutOfLineData(t *testing.T) {
	const rows, valueBytes = 8, 512 * 1024
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value", Type: arrow.BinaryTypes.StringView, Nullable: false,
	}}, nil)
	value := strings.Repeat("v", valueBytes)
	builder := array.NewStringViewBuilder(memory.DefaultAllocator)
	for range rows {
		builder.Append(value)
	}
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	column.Release()
	defer record.Release()

	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	if len(payload.chunkRows) < 2 {
		t.Fatalf("planned chunks = %d, want a split view payload", len(payload.chunkRows))
	}
	frames, _, err := protocol.EncodeFlightData(payload, 0)
	if err != nil {
		t.Fatalf("EncodeFlightData: %v", err)
	}
	for index, frame := range frames {
		if size := proto.Size(frame); size > TargetFlightDataBytes {
			t.Fatalf("frame %d size = %d, exceeds split target", index, size)
		}
	}
	reader := readFlightFrames(t, protocol, frames)
	decodedRows := 0
	for reader.Next() {
		values, ok := reader.RecordBatch().Column(0).(*array.StringView)
		if !ok {
			t.Fatalf("Flight view column = %T, want *array.StringView", reader.RecordBatch().Column(0))
		}
		for row := 0; row < values.Len(); row++ {
			if values.Value(row) != value {
				t.Fatalf("decoded view row %d has length %d, want %d", decodedRows, len(values.Value(row)), valueBytes)
			}
			decodedRows++
		}
	}
	if err := reader.Err(); err != nil {
		t.Fatalf("read Flight view frames: %v", err)
	}
	if decodedRows != rows {
		t.Fatalf("decoded rows = %d, want %d", decodedRows, rows)
	}
}

func TestFlightMixedNullableColumnsAcrossChunks(t *testing.T) {
	const rows = 53
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "text", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "numbers", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true},
		{Name: "view", Type: arrow.BinaryTypes.BinaryView, Nullable: true},
	}, nil)
	text := array.NewStringBuilder(allocator)
	list := array.NewListBuilder(allocator, arrow.PrimitiveTypes.Int32)
	view := array.NewBinaryViewBuilder(allocator)
	value := strings.Repeat("abc", 25000)
	for row := range rows {
		if row%7 == 0 {
			text.AppendNull()
		} else {
			text.Append(value)
		}
		if row%5 == 0 {
			list.AppendNull()
		} else {
			list.Append(true)
			values := list.ValueBuilder().(*array.Int32Builder)
			values.Append(int32(row))
			values.AppendNull()
		}
		if row%6 == 0 {
			view.AppendNull()
		} else {
			view.Append([]byte(value))
		}
	}
	columns := []arrow.Array{text.NewArray(), list.NewArray(), view.NewArray()}
	text.Release()
	list.Release()
	view.Release()
	record := array.NewRecordBatch(schema, columns, rows)
	for _, column := range columns {
		column.Release()
	}
	defer record.Release()
	protocol, err := New(schema, Options{Allocator: allocator})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	frames, _, err := protocol.EncodeFlightData(payload, 0)
	if err != nil {
		t.Fatalf("EncodeFlightData: %v", err)
	}
	if len(frames) < 3 {
		t.Fatalf("frames = %d, want at least 3", len(frames))
	}
	readerFrames := append([]*flight.FlightData{protocol.SchemaFlightData()}, frames...)
	reader, err := flight.NewRecordReader(&flightFrameReader{frames: readerFrames}, ipc.WithAllocator(allocator))
	if err != nil {
		t.Fatalf("NewRecordReader: %v", err)
	}
	defer reader.Release()
	var offset int64
	unaligned := false
	for reader.Next() {
		batch := reader.RecordBatch()
		end := offset + batch.NumRows()
		for col := 0; col < int(record.NumCols()); col++ {
			want := array.NewSlice(record.Column(col), offset, end)
			equal := array.Equal(want, batch.Column(col))
			want.Release()
			if !equal {
				t.Fatalf("column %d differs at rows %d:%d", col, offset, end)
			}
		}
		if end < rows && end%8 != 0 {
			unaligned = true
		}
		offset = end
	}
	if err := reader.Err(); err != nil {
		t.Fatalf("read Flight frames: %v", err)
	}
	if offset != rows || !unaligned {
		t.Fatalf("decoded %d rows, non-byte-aligned boundary = %t", offset, unaligned)
	}
	if stream.IsRetryable(err) {
		t.Fatalf("New error %v is retryable", err)
	}
}

func TestFlightOversizedSingleRowIsSentAlone(t *testing.T) {
	const valueBytes = 3 * 1024 * 1024
	schema, record := binaryBatch(t, memory.DefaultAllocator, 1, valueBytes)
	defer record.Release()
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	frames, nextOffset, err := protocol.EncodeFlightData(payload, 12)
	if err != nil {
		t.Fatalf("EncodeFlightData: %v", err)
	}
	if len(frames) != 1 || nextOffset != 13 {
		t.Fatalf("frames=%d nextOffset=%d, want one record and offset 13", len(frames), nextOffset)
	}
	if size := proto.Size(frames[0]); size > payload.maxWireBytes {
		t.Fatalf("oversized row frame = %d, bound = %d", size, payload.maxWireBytes)
	}
	if size := proto.Size(frames[0]); size <= TargetFlightDataBytes {
		t.Fatalf("frame size = %d, want one oversized row above target %d", size, TargetFlightDataBytes)
	}
	reader := readFlightFrames(t, protocol, frames)
	if !reader.Next() {
		t.Fatalf("read oversized Flight row: %v", reader.Err())
	}
	values, ok := reader.RecordBatch().Column(1).(*array.String)
	if !ok {
		t.Fatalf("oversized value column = %T, want *array.String", reader.RecordBatch().Column(1))
	}
	if len(values.Value(0)) != valueBytes {
		t.Fatalf("oversized value length = %d, want %d bytes", len(values.Value(0)), valueBytes)
	}
}

func TestFlightOversizedSchemaIsAllowedAboveSplitTarget(t *testing.T) {
	metadata := arrow.NewMetadata([]string{"padding"}, []string{strings.Repeat("m", 3*1024*1024)})
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false,
	}}, &metadata)
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New with oversized schema: %v", err)
	}
	frame := protocol.SchemaFlightData()
	if size := proto.Size(frame); size <= TargetFlightDataBytes {
		t.Fatalf("schema frame size = %d, want above split target %d", size, TargetFlightDataBytes)
	}
}

func TestFlightSliceAndEncodeIPCPayloadRoundTrip(t *testing.T) {
	const rows = 10_500
	schema, record := binaryBatch(t, memory.DefaultAllocator, rows, 128)
	defer record.Release()
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	input := serializeRecords(t, schema, record)
	payload, err := protocol.EncodeIPC(input)
	if err != nil {
		t.Fatalf("EncodeIPC: %v", err)
	}
	frames, _, err := protocol.EncodeFlightData(payload, 0)
	if err != nil {
		t.Fatalf("EncodeFlightData for EncodeIPC payload: %v", err)
	}
	reader := readFlightFrames(t, protocol, frames)
	decodedRows := 0
	for reader.Next() {
		batch := reader.RecordBatch()
		ids, idOK := batch.Column(0).(*array.Int32)
		values, valueOK := batch.Column(1).(*array.String)
		if !idOK || !valueOK {
			t.Fatalf("decoded columns = %T, %T", batch.Column(0), batch.Column(1))
		}
		for row := 0; int64(row) < batch.NumRows(); row++ {
			if ids.Value(row) != int32(decodedRows) || len(values.Value(row)) != 128 {
				t.Fatalf("decoded IPC row %d is incorrect", decodedRows)
			}
			decodedRows++
		}
	}
	if err := reader.Err(); err != nil {
		t.Fatalf("read EncodeIPC Flight frames: %v", err)
	}
	if decodedRows != rows {
		t.Fatalf("decoded rows = %d, want %d", decodedRows, rows)
	}

	sliced, err := protocol.Slice(payload, uint64(payload.chunkRows[0]/2))
	if err != nil {
		t.Fatalf("Slice inside first chunk: %v", err)
	}
	if sliced.UnitCount() != rows-uint64(payload.chunkRows[0]/2) {
		t.Fatalf("sliced rows = %d, want %d", sliced.UnitCount(), rows-uint64(payload.chunkRows[0]/2))
	}
	suffixFrames, _, err := protocol.EncodeFlightData(sliced, 0)
	if err != nil {
		t.Fatalf("EncodeFlightData for sliced suffix: %v", err)
	}
	suffixReader := readFlightFrames(t, protocol, suffixFrames)
	if !suffixReader.Next() {
		t.Fatalf("read sliced suffix: %v", suffixReader.Err())
	}
	firstID, ok := suffixReader.RecordBatch().Column(0).(*array.Int32)
	if !ok || firstID.Value(0) != int32(payload.chunkRows[0]/2) {
		t.Fatalf("first sliced ID = %v, want %d", firstID, payload.chunkRows[0]/2)
	}
}

func TestFlightFrameErrorsArePinned(t *testing.T) {
	protocol := testProtocol(t)
	_, _, err := protocol.EncodeFlightData(nil, 0)
	if err == nil || err.Error() != "arrow protocol: payload is nil" {
		t.Fatalf("nil payload error = %v", err)
	}
	_, _, err = protocol.EncodeFlightData(nil, -1)
	if err == nil || err.Error() != "arrow protocol: Flight frame offset must be non-negative, got -1" {
		t.Fatalf("negative offset error = %v", err)
	}

	// A malformed data frame exercises the terminal emitter path without a server.
	emitter := &flightFrameEmitter{wantSchema: true}
	if err := emitter.Send(&flight.FlightData{}); err == nil ||
		err.Error() != "arrow protocol: Flight frame has no IPC header" {
		t.Fatalf("malformed frame error = %v", err)
	}
}

func TestFlightChunkPlannerRejectsEmptyPayload(t *testing.T) {
	protocol := testProtocol(t)
	empty := idBatch(t, memory.DefaultAllocator, protocol.schema, nil)
	defer empty.Release()
	if _, _, err := protocol.planChunks(empty, 0); err == nil ||
		err.Error() != "arrow protocol: Flight chunk input must contain at least one row" {
		t.Fatalf("empty batch chunk error = %v", err)
	}
}
