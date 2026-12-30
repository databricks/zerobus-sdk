//go:build zerobus_arrow

package arrowproto

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// FlightCore wraps the shared stream with typed Arrow admission.
type FlightCore struct {
	core     *stream.CoreStream[*Payload, *flight.PutResult]
	protocol *Protocol
}

// NewFlightCore starts an internal Flight stream. The core's buffer limit also
// bounds IPC message bodies decoded by the encoder and overrides
// options.MaxBufferedPayloadBytes.
func NewFlightCore(ctx context.Context, conn *transport.Conn, params stream.StreamParams, cfg stream.Config, schema *arrow.Schema, options Options, callback stream.AckCallback) (*FlightCore, error) {
	return newFlightCore(ctx, conn, nil, params, cfg, schema, options, callback)
}

func newFlightCore(ctx context.Context, conn *transport.Conn, open *flightOpener, params stream.StreamParams, cfg stream.Config, schema *arrow.Schema, options Options, callback stream.AckCallback) (*FlightCore, error) {
	if conn == nil {
		return nil, fmt.Errorf("arrow protocol: Flight connection is required: %w", transport.ErrInvalidParams)
	}
	if cfg.MaxPayloadBytes > 0 && cfg.MaxPayloadBytes <= 128 {
		return nil, fmt.Errorf("arrow protocol: MaxPayloadBytes must be at least 129: %w", transport.ErrInvalidParams)
	}
	options.MaxBufferedPayloadBytes = cfg.MaxBufferedPayloadBytes
	protocol, err := New(schema, options)
	if err != nil {
		return nil, err
	}
	if cfg.MaxPayloadBytes > 0 {
		protocol.flightTarget = min(protocol.flightTarget, cfg.MaxPayloadBytes-128)
	}
	unsupported := func() error { return fmt.Errorf("arrow protocol: use typed Arrow ingestion") }
	hooks := stream.EncoderHooks[*Payload]{
		EncodeRecord: func([]byte) (*Payload, error) { return nil, unsupported() },
		EncodeBatch:  func([][]byte) (*Payload, error) { return nil, unsupported() },
		StampOffset:  func(*Payload, int64) {},
		UnitCount:    (*Payload).UnitCount,
		Slice:        protocol.Slice,
		Decode:       func(p *Payload) [][]byte { return [][]byte{p.IPCBytes()} },
		MaxWireSize:  func(p *Payload) int { return p.maxWireBytes },
		RetainedSize: func(int, int) int64 { return 0 },
	}
	openWire := func(ctx context.Context, params stream.StreamParams) (stream.WireStream[*Payload, *flight.PutResult], error) {
		if open != nil {
			return open.open(ctx, params, protocol)
		}
		return OpenFlightWire(ctx, conn, params, protocol)
	}
	core, err := stream.NewCoreStreamWithHooks(ctx, params, cfg,
		openWire, hooks, protocol.AckModelHooks(), callback)
	if err != nil {
		return nil, err
	}
	return &FlightCore{core: core, protocol: protocol}, nil
}

// IngestRecordBatch reserves capacity before serializing the batch. It returns
// the logical offset, or -1 on error.
func (s *FlightCore) IngestRecordBatch(ctx context.Context, batch arrow.RecordBatch) (int64, error) {
	if err := s.core.ClosedError(); err != nil {
		return -1, err
	}
	estimate, err := s.protocol.EstimateRecordBatchRetainedSize(batch)
	if err != nil {
		return -1, invalidIPC(err)
	}
	return s.enqueue(ctx, estimate, func() (*Payload, error) {
		return s.protocol.EncodeRecordBatch(batch)
	})
}

// IngestIPC reserves capacity before decoding and canonicalizing the IPC data.
// It returns the logical offset, or -1 on error.
func (s *FlightCore) IngestIPC(ctx context.Context, data []byte) (int64, error) {
	if err := s.core.ClosedError(); err != nil {
		return -1, err
	}
	estimate, err := s.protocol.EstimateIPCRetainedSize(data)
	if err != nil {
		return -1, err
	}
	return s.enqueue(ctx, estimate, func() (*Payload, error) {
		return s.protocol.EncodeIPC(data)
	})
}

func (s *FlightCore) enqueue(
	ctx context.Context,
	estimate int64,
	build func() (*Payload, error),
) (int64, error) {
	return s.core.EnqueuePayloadBuilder(ctx, estimate, func() (*Payload, uint64, int64, error) {
		payload, err := build()
		if err != nil {
			return nil, 0, 0, err
		}
		return payload, payload.UnitCount(), payload.retainedSizeWithReplayBound(), nil
	})
}

// WaitReady waits for the first connection.
func (s *FlightCore) WaitReady(ctx context.Context) error { return s.core.WaitReady(ctx) }

// IsClosed reports whether the stream has terminated.
func (s *FlightCore) IsClosed() bool { return s.core.IsClosed() }

// ID returns the logical stream identifier.
func (s *FlightCore) ID() string { return s.core.ID() }

// ServerID returns the current transport identifier.
func (s *FlightCore) ServerID() string { return s.core.ServerID() }

// WaitForOffset waits until the logical offset is durable.
func (s *FlightCore) WaitForOffset(ctx context.Context, offset int64) error {
	return s.core.WaitForOffset(ctx, offset)
}

// Flush waits until all previously ingested batches are durable.
func (s *FlightCore) Flush(ctx context.Context) error { return s.core.Flush(ctx) }

// Close flushes and closes the stream.
func (s *FlightCore) Close() error { return s.core.Close() }

// Terminate stops the stream without flushing.
func (s *FlightCore) Terminate() error { return s.core.Terminate() }

// GetUnackedIPC snapshots each remaining batch as a standalone IPC stream.
func (s *FlightCore) GetUnackedIPC() ([][]byte, error) { return s.core.GetUnacked() }
