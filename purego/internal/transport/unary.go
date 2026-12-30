package transport

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/proto"

	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
)

// UnaryKeepaliveInterval is how long a unary connection waits without
// receiving any frame before it sends an HTTP/2 PING. Pings are sent only while
// a call is in flight, so a call that starts after a longer idle gap pings at
// once. A silently dropped connection is then closed UnaryKeepaliveTimeout
// after such a call starts, instead of when the kernel stops retransmitting,
// which takes about 15 minutes with Linux defaults.
const UnaryKeepaliveInterval = 30 * time.Second

// UnaryKeepaliveTimeout is how long a unary connection waits for the PING reply
// before it closes the connection.
const UnaryKeepaliveTimeout = 10 * time.Second

// WithUnaryKeepalive configures PINGs on unary connections while a call is in
// flight.
func WithUnaryKeepalive() DialOption {
	return withDefaultKeepalive()
}

// WithStreamKeepalive configures PINGs while a stream is open. The interval and
// timeout match the Rust SDK's 30-second and 10-second keepalive defaults.
func WithStreamKeepalive() DialOption {
	return withDefaultKeepalive()
}

func withDefaultKeepalive() DialOption {
	return WithGRPCDialOptions(grpc.WithKeepaliveParams(defaultKeepaliveParams()))
}

func defaultKeepaliveParams() keepalive.ClientParameters {
	return keepalive.ClientParameters{
		Time:                UnaryKeepaliveInterval,
		Timeout:             UnaryKeepaliveTimeout,
		PermitWithoutStream: false,
	}
}

// InsertRecords sends one unary InsertRecords call for tableName with
// recordsJSON (a JSON array) as the body. It returns once the server confirms
// the records are durable, or the call's gRPC error.
//
// Headers are resolved from provider and attached exactly as for a stream open,
// so the table-name and authorization keys follow the same rules. ctx bounds
// both header resolution and the call; headersTimeout also bounds header
// resolution, tagged as the SDK's own budget so an OAuth provider can serve a
// still-valid cached token when a refresh stalls. A deadline error from that
// budget wraps authctx.ErrHeadersBudgetExceeded.
func (c *Conn) InsertRecords(ctx context.Context, tableName string, provider HeadersProvider, recordsJSON []byte, headersTimeout time.Duration) error {
	params := StreamParams{TableName: tableName, HeadersProvider: provider}
	headersCtx, cancelHeaders := context.WithTimeoutCause(ctx, headersTimeout, errHeadersBudgetExceeded)
	headers, err := params.resolveHeaders(headersCtx)
	budgetExceeded := ctx.Err() == nil && context.Cause(headersCtx) == errHeadersBudgetExceeded
	cancelHeaders()
	if err != nil {
		if budgetExceeded && errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, errHeadersBudgetExceeded) {
			return fmt.Errorf("%w: %w", errHeadersBudgetExceeded, err)
		}
		return err
	}
	callCtx := withStreamMetadataHeaders(ctx, tableName, headers)
	_, err = c.client.InsertRecords(callCtx, &zerobuspb.InsertRecordsRequest{
		TableName:   proto.String(tableName),
		RecordsJson: recordsJSON,
	})
	return err
}
