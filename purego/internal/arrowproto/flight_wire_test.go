//go:build zerobus_arrow

package arrowproto

import (
	"context"
	"errors"
	"io"
	"math"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"google.golang.org/protobuf/proto"
)

type testFlightRPC struct {
	frames    []*flight.FlightData
	failAfter int
	err       error
}

func (r *testFlightRPC) ServerID() string { return "flight" }
func (r *testFlightRPC) Send(frame *flight.FlightData) error {
	if r.err != nil && len(r.frames) == r.failAfter {
		return r.err
	}
	r.frames = append(r.frames, proto.Clone(frame).(*flight.FlightData))
	return nil
}
func (*testFlightRPC) Recv() (*flight.PutResult, error) { return nil, io.EOF }
func (*testFlightRPC) CloseSend() error                 { return nil }
func (*testFlightRPC) Close()                           {}

func wirePayload(t *testing.T, ids []int32, chunks ...int64) (*Protocol, *Payload) {
	t.Helper()
	schema := idSchema(nil)
	p, err := New(schema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	batch := idBatch(t, memory.DefaultAllocator, schema, ids)
	defer batch.Release()
	payload, err := p.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	payload.chunkRows = chunks
	return p, payload
}

func TestFlightWireSendsSequentialOffsetsAcrossPayloads(t *testing.T) {
	p, first := wirePayload(t, []int32{1, 2, 3, 4, 5, 6}, 2, 1, 3)
	_, second := wirePayload(t, []int32{7, 8}, 2)
	rpc := &testFlightRPC{}
	w := &flightWire{rpc: rpc, protocol: p}
	for _, payload := range []*Payload{first, second} {
		receipt, err := w.SendWithReceipt(payload)
		if err != nil || receipt.SubmittedUnits != payload.UnitCount() {
			t.Fatalf("receipt = %+v, error = %v", receipt, err)
		}
	}
	if w.nextOffset != 4 || len(rpc.frames) != 4 {
		t.Fatalf("offset = %d, frames = %d", w.nextOffset, len(rpc.frames))
	}
	for i, frame := range rpc.frames {
		md, err := ParseFlightBatchMetadata(frame.AppMetadata)
		if err != nil || md.OffsetID != int64(i) {
			t.Fatalf("frame %d metadata = %+v, error = %v", i, md, err)
		}
	}
	reader, err := flight.NewRecordReader(&flightFrameReader{frames: append([]*flight.FlightData{p.SchemaFlightData()}, rpc.frames...)})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	var ids []int32
	for reader.Next() {
		col := reader.RecordBatch().Column(0).(*array.Int32)
		for i := 0; i < col.Len(); i++ {
			ids = append(ids, col.Value(i))
		}
	}
	if err := reader.Err(); err != nil {
		t.Fatal(err)
	}
	if want := []int32{1, 2, 3, 4, 5, 6, 7, 8}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("decoded = %v, want %v", ids, want)
	}
}

func TestFlightWirePartialSubmissionReceipt(t *testing.T) {
	p, payload := wirePayload(t, []int32{1, 2, 3, 4, 5, 6}, 2, 1, 3)
	failure := errors.New("frame failed")
	rpc := &testFlightRPC{failAfter: 2, err: failure}
	w := &flightWire{rpc: rpc, protocol: p}
	receipt, err := w.SendWithReceipt(payload)
	if !errors.Is(err, failure) || receipt.SubmittedUnits != 3 {
		t.Fatalf("receipt = %+v, error = %v", receipt, err)
	}
	if w.nextOffset != 2 || len(rpc.frames) != 2 {
		t.Fatalf("offset = %d, frames = %d", w.nextOffset, len(rpc.frames))
	}
	if !stream.IsRetryable(err) {
		t.Fatalf("send failure must be retryable: %v", err)
	}
}

func TestFlightWireRejectsExhaustedOffsets(t *testing.T) {
	p, payload := wirePayload(t, []int32{1}, 1)
	rpc := &testFlightRPC{}
	w := &flightWire{rpc: rpc, protocol: p, nextOffset: math.MaxInt64}
	if receipt, err := w.SendWithReceipt(payload); err != nil || receipt.SubmittedUnits != 1 {
		t.Fatalf("last offset receipt = %+v, error = %v", receipt, err)
	}
	md, err := ParseFlightBatchMetadata(rpc.frames[0].AppMetadata)
	if err != nil || md.OffsetID != math.MaxInt64 {
		t.Fatalf("last offset = %+v, error = %v", md, err)
	}
	receipt, err := w.SendWithReceipt(payload)
	if err == nil || err.Error() != "arrow protocol: Flight frame offset space exhausted" || stream.IsRetryable(err) || receipt.SubmittedUnits != 0 {
		t.Fatalf("exhausted receipt = %+v, error = %v", receipt, err)
	}
}

func TestFlightWireOpenRejectsMissingInputs(t *testing.T) {
	_, err := OpenFlightWire(context.Background(), nil, stream.StreamParams{}, nil)
	if !errors.Is(err, transport.ErrInvalidParams) || err.Error() != "arrow protocol: Flight connection and protocol are required: transport: invalid stream parameters" {
		t.Fatalf("error = %v", err)
	}
}

func TestFlightWireSendsBeforeEncodingLaterChunks(t *testing.T) {
	p, payload := wirePayload(t, []int32{1, 2, 3, 4}, 2, 10)
	rpc := &testFlightRPC{}
	w := &flightWire{rpc: rpc, protocol: p}
	receipt, err := w.SendWithReceipt(payload)
	if err == nil || receipt.SubmittedUnits != 2 || len(rpc.frames) != 1 {
		t.Fatalf("receipt = %+v, frames = %d, error = %v", receipt, len(rpc.frames), err)
	}
}

type discardFlightRPC struct{}

func (*discardFlightRPC) ServerID() string                 { return "benchmark" }
func (*discardFlightRPC) Send(*flight.FlightData) error    { return nil }
func (*discardFlightRPC) Recv() (*flight.PutResult, error) { return nil, io.EOF }
func (*discardFlightRPC) CloseSend() error                 { return nil }
func (*discardFlightRPC) Close()                           {}

// aliasFlightRPC keeps each frame as sent, without cloning it.
type aliasFlightRPC struct {
	discardFlightRPC
	frames []*flight.FlightData
}

func (r *aliasFlightRPC) Send(frame *flight.FlightData) error {
	r.frames = append(r.frames, frame)
	return nil
}

func TestFlightWireOneChunkBodyAliasesPayload(t *testing.T) {
	p, payload := wirePayload(t, []int32{1, 2, 3, 4}, 4)
	rpc := &aliasFlightRPC{}
	w := &flightWire{rpc: rpc, protocol: p}
	if _, err := w.SendWithReceipt(payload); err != nil {
		t.Fatal(err)
	}
	if len(rpc.frames) != 1 || len(rpc.frames[0].DataBody) == 0 {
		t.Fatalf("frames = %d, want one frame with a body", len(rpc.frames))
	}
	body := rpc.frames[0].DataBody
	// A sub-slice of ipcBytes has the same backing array, so its offset is
	// the difference of the capacities.
	full := payload.ipcBytes[:cap(payload.ipcBytes)]
	offset := cap(payload.ipcBytes) - cap(body)
	if offset < 0 || offset+len(body) > len(full) || &full[offset] != &body[0] {
		t.Fatal("sent DataBody does not alias payload.ipcBytes")
	}
}

func BenchmarkFlightWireOneChunkSend(b *testing.B) {
	for _, tc := range []struct {
		name        string
		compression Compression
	}{
		{name: "none", compression: CompressionNone},
		{name: "lz4", compression: CompressionLZ4},
	} {
		b.Run(tc.name, func(b *testing.B) {
			schema := idSchema(nil)
			p, err := New(schema, Options{Compression: tc.compression})
			if err != nil {
				b.Fatal(err)
			}
			values := make([]int32, 1024)
			builder := array.NewInt32Builder(memory.DefaultAllocator)
			builder.AppendValues(values, nil)
			column := builder.NewArray()
			builder.Release()
			batch := array.NewRecordBatch(schema, []arrow.Array{column}, int64(len(values)))
			column.Release()
			defer batch.Release()
			payload, err := p.EncodeRecordBatch(batch)
			if err != nil || len(payload.chunkRows) != 1 {
				b.Fatalf("EncodeRecordBatch: chunks=%v, error=%v", payload.chunkRows, err)
			}
			w := &flightWire{rpc: &discardFlightRPC{}, protocol: p}
			b.SetBytes(int64(len(payload.ipcBytes)))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := w.SendWithReceipt(payload); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
