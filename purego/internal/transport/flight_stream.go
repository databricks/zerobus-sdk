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

	headersCtx := ctx
	defaultBudgets := false
	if _, ok := ctx.Deadline(); !ok {
		defaultBudgets = true
		var cancel context.CancelFunc
		headersCtx, cancel = context.WithTimeoutCause(ctx, defaultHeadersTimeout, errHeadersBudgetExceeded)
		defer cancel()
	}
	headers, err := p.resolveHeaders(headersCtx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("transport: open %q: %w", p.TableName, err)
	}

	hctx := ctx
	if defaultBudgets {
		var cancel context.CancelFunc
		hctx, cancel = context.WithTimeout(ctx, defaultHandshakeTimeout)
		defer cancel()
	}
	streamCtx := withStreamMetadataHeaders(context.WithoutCancel(ctx), p.TableName, headers)
	streamCtx, cancelStream := context.WithCancel(streamCtx)
	stopBridge := context.AfterFunc(hctx, cancelStream)
	if p.OnRPCStart != nil {
		p.OnRPCStart()
	}
	rpc, err := flight.NewFlightServiceClient(c.cc).DoPut(streamCtx)
	if err == nil {
		s := &FlightStream{}
		s.rpc = rpc
		s.setID("flight-stream")
		err = s.handshake(hctx, cancelStream,
			func(rpc bidiRPC[flight.FlightData, flight.PutResult]) error {
				if err := rpc.Send(schema); err != nil {
					return fmt.Errorf("send Flight schema: %w", err)
				}
				return nil
			},
			func(resp *flight.PutResult) (string, error) {
				return "", confirmReady(resp)
			},
		)
		if err == nil {
			if !stopBridge() {
				cancelStream()
				return nil, fmt.Errorf("transport: open %q: %w", p.TableName, hctx.Err())
			}
			s.cancel = cancelStream
			return s, nil
		}
		if p.HeadersProvider != nil && IsAuthRejection(err) && hctx.Err() != nil {
			p.HeadersProvider.Invalidate(hctx, p.TableName)
		}
	}
	stopBridge()
	cancelStream()
	return nil, fmt.Errorf("transport: open %q: %w", p.TableName, err)
}

func (s *FlightStream) ServerID() string                        { return s.name() }
func (s *FlightStream) Send(frame *flight.FlightData) error     { return s.send(frame) }
func (s *FlightStream) Recv() (*flight.PutResult, error)        { return s.recv() }
func (s *FlightStream) CloseSend() error                        { return s.closeSend() }
func (s *FlightStream) Close()                                  { s.close() }
func (s *FlightStream) GracefulClose(ctx context.Context) error { return s.gracefulClose(ctx) }
