package stream

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// WireStream abstracts an open bidirectional transport stream. Send accepts one
// logical item; an implementation may emit multiple transport frames before it
// returns. The core uses one sender goroutine.
type WireStream[Req, Resp any] interface {
	// ServerID returns the identifier assigned when this connection opened.
	ServerID() string
	// Send writes one logical request to the server. It returns only after every
	// transport frame for that request has been submitted.
	Send(req Req) error
	// Recv returns io.EOF when the server ends the stream.
	Recv() (Resp, error)
	// CloseSend half-closes sending while Recv drains.
	CloseSend() error
	// Close aborts the stream and releases resources. Idempotent. It must also
	// unblock an in-progress Send, which teardown relies on to reap the sender.
	Close()
}

// SubmissionReceipt reports how much of one logical request was successfully
// submitted before SendWithReceipt returned. It lets a multi-frame protocol
// preserve authoritative acknowledgments for earlier frames when a later frame
// fails to send.
type SubmissionReceipt struct {
	SubmittedUnits uint64
}

// submissionReceiptStream is an optional extension implemented by transports
// that expand one logical request into multiple independently submitted frames.
// Plain WireStream implementations retain the atomic Send behavior.
type submissionReceiptStream[Req any] interface {
	SendWithReceipt(req Req) (SubmissionReceipt, error)
}

// wireStream is the package-local spelling of WireStream, kept so the core and
// its tests are not churned by the exported name.
type wireStream[Req, Resp any] interface {
	WireStream[Req, Resp]
}

// opener creates transport streams.
type opener[Req, Resp any] interface {
	Open(ctx context.Context, p StreamParams) (wireStream[Req, Resp], error)
}

// OpenFunc opens one protocol transport connection.
type OpenFunc[Req, Resp any] func(
	ctx context.Context,
	p StreamParams,
) (WireStream[Req, Resp], error)

type hookOpener[Req, Resp any] struct {
	open OpenFunc[Req, Resp]
}

func (o hookOpener[Req, Resp]) Open(
	ctx context.Context,
	p StreamParams,
) (wireStream[Req, Resp], error) {
	return o.open(ctx, p)
}

// StreamParams aliases the transport parameters.
type StreamParams = transport.StreamParams

// ephemeralOpener takes a lease on a connection for each open attempt. It
// keeps the lease until the next attempt or Close, so a replaced connection
// stays up while the stream is on it.
type ephemeralOpener struct {
	conns *transport.Shared
	// owned marks a dedicated connection: a timed-out attempt can discard it, and
	// Close closes it. Otherwise Close only releases the lease.
	owned bool

	mu     sync.Mutex
	lease  *transport.Lease
	closed bool
	// upAtRPCStart is the conn the latest attempt's stream RPC started on while that
	// conn was up. Only that conn is discarded on timeout, so an attempt that timed
	// out waiting for headers or on a conn still dialing leaves it for the retry.
	upAtRPCStart *transport.Conn
}

func (o *ephemeralOpener) Open(ctx context.Context, p StreamParams) (wireStream[encodedMsg, ephemeralResp], error) {
	lease, err := o.conns.Acquire()
	if err != nil {
		return nil, err
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		lease.Release()
		return nil, fmt.Errorf("stream: transport connection is unavailable")
	}
	previous := o.lease
	o.lease = lease
	o.upAtRPCStart = nil
	o.mu.Unlock()
	if previous != nil {
		previous.Release()
	}

	conn := lease.Conn
	p.OnRPCStart = func() {
		o.mu.Lock()
		if conn.Ready() {
			o.upAtRPCStart = conn
		}
		o.mu.Unlock()
	}
	s, err := conn.Open(ctx, p)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// OpenTimedOut discards a dedicated connection when the timed-out attempt's
// stream RPC started on it while it was up and it is still up. Other
// connections are kept, so the next attempt reuses or completes them.
func (o *ephemeralOpener) OpenTimedOut() {
	if !o.owned {
		return
	}
	o.mu.Lock()
	lease := o.lease
	if lease == nil || lease.Conn != o.upAtRPCStart || !lease.Conn.Ready() {
		o.mu.Unlock()
		return
	}
	o.lease = nil
	o.mu.Unlock()
	o.conns.Discard(lease.Conn)
	lease.Release()
}

// Close releases the lease. For a dedicated connection it also closes the
// connection and waits for discarded ones to finish closing.
func (o *ephemeralOpener) Close() error {
	o.mu.Lock()
	lease := o.lease
	o.lease = nil
	o.closed = true
	o.mu.Unlock()
	if lease != nil {
		lease.Release()
	}
	if !o.owned {
		return nil
	}
	return o.conns.Close()
}

var _ wireStream[encodedMsg, ephemeralResp] = (*transport.Stream)(nil)

// NewProtoJSONStream builds a proto or JSON ingestion stream on conns. With
// owned, conns is the stream's dedicated connection: an open timeout after the
// attempt's RPC started on a connection that was up discards it, so the retry
// dials a new one. The returned closer releases the stream's connection, and
// closes conns if owned.
func NewProtoJSONStream(
	openingCtx context.Context,
	conns *transport.Shared,
	owned bool,
	params StreamParams,
	cfg Config,
	callback AckCallback,
) (*CoreStream[encodedMsg, ephemeralResp], io.Closer, error) {
	opener := &ephemeralOpener{conns: conns, owned: owned}
	core, err := newProtoJSONStream(openingCtx, opener, params, cfg, callback)
	if err != nil {
		return nil, nil, err
	}
	return core, opener, nil
}

func newProtoJSONStream(
	openingCtx context.Context,
	open opener[encodedMsg, ephemeralResp],
	params StreamParams,
	cfg Config,
	callback AckCallback,
) (*CoreStream[encodedMsg, ephemeralResp], error) {
	enc, err := newEncoder(params.RecordType)
	if err != nil {
		return nil, err
	}
	ackMdl, err := newAckModel(params.RecordType)
	if err != nil {
		return nil, err
	}
	return NewCoreStream[encodedMsg, ephemeralResp](
		openingCtx, params, cfg, open, enc, ackMdl, callback,
	), nil
}

// NewCoreStreamWithHooks constructs a generic stream from exported/internal
// protocol hooks. It is intended for protocol adapters in sibling internal
// packages; user-facing SDK constructors should wrap it.
func NewCoreStreamWithHooks[Req, Resp any](
	openingCtx context.Context,
	params StreamParams,
	cfg Config,
	open OpenFunc[Req, Resp],
	enc EncoderHooks[Req],
	acks AckModelHooks[Resp],
	callback AckCallback,
) (*CoreStream[Req, Resp], error) {
	if open == nil {
		return nil, fmt.Errorf("stream: protocol Open hook is required")
	}
	if enc.EncodeRecord == nil || enc.EncodeBatch == nil ||
		enc.StampOffset == nil || enc.UnitCount == nil || enc.Slice == nil ||
		enc.Decode == nil || enc.MaxWireSize == nil || enc.RetainedSize == nil {
		return nil, fmt.Errorf("stream: all encoder hooks are required")
	}
	if acks.Classify == nil {
		return nil, fmt.Errorf("stream: acknowledgment Classify hook is required")
	}

	var ackMdl ackModel[Resp] = hookAckModel[Resp]{hooks: acks}
	if acks.Resolve != nil {
		ackMdl = resolvingHookAckModel[Resp]{hookAckModel: hookAckModel[Resp]{hooks: acks}}
	}
	return NewCoreStream[Req, Resp](
		openingCtx,
		params,
		cfg,
		hookOpener[Req, Resp]{open: open},
		hookEncoder[Req]{hooks: enc},
		ackMdl,
		callback,
	), nil
}
