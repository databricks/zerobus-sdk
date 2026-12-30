//go:build zerobus_arrow

package arrowproto

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// NewFlightCoreWithDial owns a dedicated connection and can replace it after
// an open attempt times out on a connection that was ready at RPC start.
func NewFlightCoreWithDial(ctx context.Context, conn *transport.Conn, dial func() (*transport.Conn, error), params stream.StreamParams, cfg stream.Config, schema *arrow.Schema, options Options, callback stream.AckCallback) (*FlightCore, io.Closer, error) {
	if dial == nil {
		return nil, nil, fmt.Errorf("arrow protocol: Flight dialer is required: %w", transport.ErrInvalidParams)
	}
	opener := &flightOpener{conn: conn, dial: dial}
	core, err := newFlightCore(ctx, conn, opener, params, cfg, schema, options, callback)
	if err != nil {
		return nil, nil, err
	}
	return core, opener, nil
}

type flightOpener struct {
	mu           sync.Mutex
	conn         *transport.Conn
	dial         func() (*transport.Conn, error)
	upAtRPCStart *transport.Conn
	closing      sync.WaitGroup
}

func (o *flightOpener) open(ctx context.Context, params stream.StreamParams, protocol *Protocol) (stream.WireStream[*Payload, *flight.PutResult], error) {
	o.mu.Lock()
	o.upAtRPCStart = nil
	if o.conn == nil {
		conn, err := o.dial()
		if err != nil {
			o.mu.Unlock()
			return nil, err
		}
		o.conn = conn
	}
	conn := o.conn
	o.mu.Unlock()
	params.OnRPCStart = func() {
		o.mu.Lock()
		if conn.Ready() {
			o.upAtRPCStart = conn
		}
		o.mu.Unlock()
	}
	return OpenFlightWire(ctx, conn, params, protocol)
}

// OpenTimedOut discards the connection when the core reports that an open
// budget expired after the RPC started on this ready connection.
func (o *flightOpener) OpenTimedOut() {
	if o.dial == nil {
		return
	}
	o.mu.Lock()
	conn := o.conn
	if conn == nil || conn != o.upAtRPCStart || !conn.Ready() {
		o.mu.Unlock()
		return
	}
	o.conn = nil
	o.closing.Add(1)
	o.mu.Unlock()
	go func() {
		defer o.closing.Done()
		_ = conn.Close()
	}()
}

func (o *flightOpener) Close() error {
	o.mu.Lock()
	conn := o.conn
	o.conn = nil
	o.mu.Unlock()
	defer o.closing.Wait()
	if conn != nil {
		return conn.Close()
	}
	return nil
}
