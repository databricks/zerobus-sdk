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

// ProtocolOpener opens a stream and handles an expired open attempt.
type ProtocolOpener[Req, Resp any] interface {
	Open(context.Context, StreamParams) (WireStream[Req, Resp], error)
	OpenTimedOut()
}

func (f OpenFunc[Req, Resp]) Open(ctx context.Context, p StreamParams) (WireStream[Req, Resp], error) {
	return f(ctx, p)
}

func (f OpenFunc[Req, Resp]) OpenTimedOut() {}

type hookOpener[Req, Resp any] struct {
	open ProtocolOpener[Req, Resp]
}

func (o hookOpener[Req, Resp]) Open(
	ctx context.Context,
	p StreamParams,
) (wireStream[Req, Resp], error) {
	return o.open.Open(ctx, p)
}

func (o hookOpener[Req, Resp]) OpenTimedOut() {
	o.open.OpenTimedOut()
}

// StreamParams aliases the transport parameters.
type StreamParams = transport.StreamParams

// ConnectionSlot owns a connection and can replace it after an open timeout.
type ConnectionSlot struct {
	mu   sync.Mutex
	conn *transport.Conn
	dial func() (*transport.Conn, error)
	// upAtRPCStart is the conn the latest attempt's stream RPC started on while that
	// conn was up. Only that conn is discarded on timeout, so an attempt that timed
	// out waiting for headers or on a conn still dialing leaves it for the retry.
	upAtRPCStart *transport.Conn
	// closing tracks connections dropped by OpenTimedOut that are still closing.
	closing sync.WaitGroup
}

// NewConnectionSlot returns a slot backed by conn and an optional redialer.
func NewConnectionSlot(conn *transport.Conn, dial func() (*transport.Conn, error)) *ConnectionSlot {
	return &ConnectionSlot{conn: conn, dial: dial}
}

type ephemeralOpener struct {
	*ConnectionSlot
}

// NewEphemeralOpener returns an opener backed by conn.
func NewEphemeralOpener(conn *transport.Conn) *ephemeralOpener {
	return &ephemeralOpener{ConnectionSlot: NewConnectionSlot(conn, nil)}
}

// Acquire returns the current connection and installs its RPC start observer.
func (o *ConnectionSlot) Acquire(p *StreamParams) (*transport.Conn, error) {
	o.mu.Lock()
	o.upAtRPCStart = nil
	if o.conn == nil {
		if o.dial == nil {
			o.mu.Unlock()
			return nil, fmt.Errorf("stream: transport connection is unavailable")
		}
		conn, err := o.dial()
		if err != nil {
			o.mu.Unlock()
			return nil, err
		}
		o.conn = conn
	}
	conn := o.conn
	o.mu.Unlock()

	p.OnRPCStart = func() {
		o.mu.Lock()
		if conn.Ready() {
			o.upAtRPCStart = conn
		}
		o.mu.Unlock()
	}
	return conn, nil
}

func (o *ephemeralOpener) Open(ctx context.Context, p StreamParams) (wireStream[encodedMsg, ephemeralResp], error) {
	conn, err := o.Acquire(&p)
	if err != nil {
		return nil, err
	}
	return conn.Open(ctx, p)
}

// OpenTimedOut discards the connection when the timed-out attempt's stream RPC
// started on it while it was up and it is still up. Other connections are kept,
// so the next attempt reuses or completes them.
func (o *ConnectionSlot) OpenTimedOut() {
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
	// ClientConn.Close can wait on a stalled writer, so close off the retry path.
	go func() {
		defer o.closing.Done()
		_ = conn.Close()
	}()
}

// Close closes the current connection and waits for connections dropped by
// OpenTimedOut to finish closing.
func (o *ConnectionSlot) Close() error {
	o.mu.Lock()
	conn := o.conn
	o.conn = nil
	o.mu.Unlock()
	defer o.closing.Wait()
	if conn == nil {
		return nil
	}
	return conn.Close()
}

var _ wireStream[encodedMsg, ephemeralResp] = (*transport.Stream)(nil)

// NewProtoJSONStream builds a proto or JSON ingestion stream.
func NewProtoJSONStream(
	openingCtx context.Context,
	conn *transport.Conn,
	params StreamParams,
	cfg Config,
	callback AckCallback,
) (*CoreStream[encodedMsg, ephemeralResp], error) {
	return newProtoJSONStream(
		openingCtx, NewEphemeralOpener(conn), params, cfg, callback,
	)
}

// NewProtoJSONStreamWithDial redials a dedicated connection after an open timeout
// when the attempt's RPC started on a connection that was up. The returned closer
// owns whichever connection the stream currently uses.
func NewProtoJSONStreamWithDial(
	openingCtx context.Context,
	conn *transport.Conn,
	dial func() (*transport.Conn, error),
	params StreamParams,
	cfg Config,
	callback AckCallback,
) (*CoreStream[encodedMsg, ephemeralResp], io.Closer, error) {
	opener := &ephemeralOpener{ConnectionSlot: NewConnectionSlot(conn, dial)}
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
	return NewCoreStreamWithOpener(openingCtx, params, cfg, open, enc, acks, callback)
}

// NewCoreStreamWithOpener constructs a stream with a connection-owning opener.
func NewCoreStreamWithOpener[Req, Resp any](
	openingCtx context.Context,
	params StreamParams,
	cfg Config,
	open ProtocolOpener[Req, Resp],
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
