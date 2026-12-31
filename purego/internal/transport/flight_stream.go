//go:build zerobus_arrow

package transport

import (
	"context"
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow/flight"
)

// FlightStream is an open DoPut RPC. Its first response has passed the
// protocol's readiness check. A single goroutine must own Send.
type FlightStream struct {
	rawStream[flight.FlightData, flight.PutResult]
}

// OpenFlight opens DoPut on the shared connection. schema is sent before any
// data, and confirmReady validates the first response. The open context bounds
// setup only; Close owns the live stream after setup succeeds.
func (c *Conn) OpenFlight(
	ctx context.Context,
	p StreamParams,
	schema *flight.FlightData,
	confirmReady func(*flight.PutResult) error,
) (*FlightStream, error) {
	p.TableName = strings.TrimSpace(p.TableName)
	if p.TableName == "" {
		return nil, fmt.Errorf("transport: open: table name is required: %w", ErrInvalidParams)
	}
	if schema == nil || confirmReady == nil {
		return nil, fmt.Errorf("transport: open %q: Flight schema and readiness check are required: %w", p.TableName, ErrInvalidParams)
	}

	var result *FlightStream
	err := c.openLifecycle(ctx, p, func(hctx, streamCtx context.Context, cancel context.CancelFunc) error {
		rpc, err := flight.NewFlightServiceClient(c.cc).DoPut(streamCtx)
		if err != nil {
			return err
		}
		s := &FlightStream{}
		s.rpc = rpc
		s.setID("flight-stream")
		if err := s.handshake(hctx, cancel,
			func(rpc bidiRPC[flight.FlightData, flight.PutResult]) error {
				if err := rpc.Send(schema); err != nil {
					return fmt.Errorf("send Flight schema: %w", err)
				}
				return nil
			},
			func(resp *flight.PutResult) (string, error) { return "", confirmReady(resp) },
		); err != nil {
			return err
		}
		s.cancel = cancel
		result = s
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// ServerID returns a placeholder because Flight does not assign a stream ID.
func (s *FlightStream) ServerID() string                        { return s.name() }
func (s *FlightStream) Send(frame *flight.FlightData) error     { return s.send(frame) }
func (s *FlightStream) Recv() (*flight.PutResult, error)        { return s.recv() }
func (s *FlightStream) CloseSend() error                        { return s.closeSend() }
func (s *FlightStream) Close()                                  { s.close() }
func (s *FlightStream) GracefulClose(ctx context.Context) error { return s.gracefulClose(ctx) }
