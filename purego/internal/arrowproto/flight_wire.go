//go:build zerobus_arrow

package arrowproto

import (
	"context"
	"fmt"
	"math"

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
	frames, _, err := w.protocol.EncodeFlightData(payload, w.nextOffset)
	if err != nil {
		return receipt, invalidIPC(err)
	}
	if len(frames) != len(payload.chunkRows) {
		return receipt, invalidIPC(fmt.Errorf("arrow protocol: Flight frame count %d differs from chunk count %d", len(frames), len(payload.chunkRows)))
	}
	for i, frame := range frames {
		if err := w.rpc.Send(frame); err != nil {
			return receipt, err
		}
		receipt.SubmittedUnits += uint64(payload.chunkRows[i])
		if w.nextOffset == math.MaxInt64 {
			w.exhausted = true
		} else {
			w.nextOffset++
		}
	}
	return receipt, nil
}
