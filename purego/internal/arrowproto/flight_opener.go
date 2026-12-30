//go:build zerobus_arrow

package arrowproto

import (
	"context"
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// NewFlightCoreWithDial owns a dedicated connection and can replace it after
// an open attempt times out on a connection that was ready at RPC start.
func NewFlightCoreWithDial(ctx context.Context, conn *transport.Conn, dial func() (*transport.Conn, error), params stream.StreamParams, cfg stream.Config, schema *arrow.Schema, options Options, callback stream.AckCallback) (*FlightCore, io.Closer, error) {
	if conn == nil {
		return nil, nil, fmt.Errorf("arrow protocol: Flight connection is required: %w", transport.ErrInvalidParams)
	}
	if dial == nil {
		return nil, nil, fmt.Errorf("arrow protocol: Flight dialer is required: %w", transport.ErrInvalidParams)
	}
	opener := &flightOpener{ConnectionSlot: stream.NewConnectionSlot(conn, dial)}
	core, err := newFlightCore(ctx, opener, params, cfg, schema, options, callback)
	if err != nil {
		return nil, nil, err
	}
	return core, opener, nil
}

type flightOpener struct {
	*stream.ConnectionSlot
	protocol *Protocol
}

func (o *flightOpener) Open(ctx context.Context, params stream.StreamParams) (stream.WireStream[*Payload, *flight.PutResult], error) {
	conn, err := o.Acquire(&params)
	if err != nil {
		return nil, err
	}
	return OpenFlightWire(ctx, conn, params, o.protocol)
}
