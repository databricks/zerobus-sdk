//go:build zerobus_arrow

package arrowproto

import (
	"bytes"
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

type flightRPC interface {
	ServerID() string
	Send(*flight.FlightData) error
	Recv() (*flight.PutResult, error)
	CloseSend() error
	Close()
}

// OpenFlightWire opens a Flight connection for use by the shared stream core.
func OpenFlightWire(ctx context.Context, conn *transport.Conn, params stream.StreamParams, protocol *Protocol) (stream.WireStream[*Payload, *flight.PutResult], error) {
	if conn == nil || protocol == nil {
		return nil, fmt.Errorf("arrow protocol: Flight connection and protocol are required: %w", transport.ErrInvalidParams)
	}
	rpc, err := conn.OpenFlight(ctx, params, protocol.SchemaFlightData(), ValidateFlightReady)
	if err != nil {
		return nil, err
	}
	return &flightWire{rpc: rpc, protocol: protocol}, nil
}

// flightWire is used by one sender and one receiver. Each connection starts its
// physical record-batch offsets at zero.
type flightWire struct {
	rpc        flightRPC
	protocol   *Protocol
	nextOffset int64
	exhausted  bool
}

func (w *flightWire) ServerID() string                 { return w.rpc.ServerID() }
func (w *flightWire) Recv() (*flight.PutResult, error) { return w.rpc.Recv() }
func (w *flightWire) CloseSend() error                 { return w.rpc.CloseSend() }
func (w *flightWire) Close()                           { w.rpc.Close() }

func (w *flightWire) Send(payload *Payload) error {
	_, err := w.SendWithReceipt(payload)
	return err
}

func (w *flightWire) SendWithReceipt(payload *Payload) (stream.SubmissionReceipt, error) {
	var receipt stream.SubmissionReceipt
	if w.exhausted {
		return receipt, invalidIPC(fmt.Errorf("arrow protocol: Flight frame offset space exhausted"))
	}
	if payload == nil {
		return receipt, invalidIPC(fmt.Errorf("arrow protocol: payload is nil"))
	}
	var sendErr error
	index := 0
	emitter := &flightFrameEmitter{nextOffset: w.nextOffset, wantSchema: true}
	emitter.sink = func(frame *flight.FlightData) error {
		if index >= len(payload.chunkRows) {
			return fmt.Errorf("arrow protocol: Flight frame count exceeds chunk count")
		}
		// gRPC needs each sent message unchanged. The one direct frame aliases payload bytes that stay
		// unchanged until ack; the Flight writer and the emitter reuse their buffers for every other frame.
		owned := frame
		if frame != &emitter.directFrame {
			owned = &flight.FlightData{DataHeader: bytes.Clone(frame.DataHeader), DataBody: bytes.Clone(frame.DataBody), AppMetadata: bytes.Clone(frame.AppMetadata)}
		}
		if sendErr = w.rpc.Send(owned); sendErr != nil {
			return sendErr
		}
		receipt.SubmittedUnits += uint64(payload.chunkRows[index])
		index++
		return nil
	}
	err := w.protocol.writeFlightPayload(payload, emitter)
	w.nextOffset, w.exhausted = emitter.nextOffset, emitter.exhausted
	if sendErr != nil {
		return receipt, sendErr
	}
	if err != nil {
		return receipt, invalidIPC(err)
	}
	if index != len(payload.chunkRows) {
		return receipt, invalidIPC(fmt.Errorf("arrow protocol: Flight frame count %d differs from chunk count %d", index, len(payload.chunkRows)))
	}
	return receipt, nil
}
