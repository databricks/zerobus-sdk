package stream

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
)

// openerTestServer answers the first create-stream request and holds the second
// until its client cancels.
type openerTestServer struct {
	zerobuspb.UnimplementedZerobusServer
	creates atomic.Int64
	held    chan struct{}
}

func (s *openerTestServer) EphemeralStream(stream zerobuspb.Zerobus_EphemeralStreamServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	switch s.creates.Add(1) {
	case 1:
		if err := stream.Send(&zerobuspb.EphemeralStreamResponse{
			Payload: &zerobuspb.EphemeralStreamResponse_CreateStreamResponse{
				CreateStreamResponse: &zerobuspb.CreateIngestStreamResponse{
					StreamId: proto.String("opener-close"),
				},
			},
		}); err != nil {
			return err
		}
		for {
			if _, err := stream.Recv(); err != nil {
				return nil
			}
		}
	case 2:
		close(s.held)
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

// gatedFirstConn holds its Close until gate is closed. closing is closed when
// Close starts.
type gatedFirstConn struct {
	net.Conn
	closing   chan struct{}
	closeOnce sync.Once
	gate      <-chan struct{}
}

func (c *gatedFirstConn) Close() error {
	c.closeOnce.Do(func() { close(c.closing) })
	<-c.gate
	return c.Conn.Close()
}

type openerTestHeaders struct{}

func (openerTestHeaders) GetHeaders(context.Context, string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer test"}, nil
}

func (openerTestHeaders) Invalidate(context.Context, string) {}

// TestEphemeralOpenerCloseWaitsForDroppedConn checks that Close does not return
// while a connection dropped by OpenTimedOut is still closing.
func TestEphemeralOpenerCloseWaitsForDroppedConn(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer()
	server := &openerTestServer{held: make(chan struct{})}
	zerobuspb.RegisterZerobusServer(gsrv, server)
	go func() { _ = gsrv.Serve(listener) }()
	t.Cleanup(gsrv.Stop)

	gate := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate) }) }
	t.Cleanup(release)

	closing := make(chan struct{})
	var dials atomic.Int64
	dialer := func(ctx context.Context, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
		if err != nil {
			return nil, err
		}
		if dials.Add(1) == 1 {
			return &gatedFirstConn{Conn: conn, closing: closing, gate: gate}, nil
		}
		return conn, nil
	}
	dial := func() (*transport.Conn, error) {
		return transport.Dial("passthrough:///opener-close",
			transport.WithGRPCDialOptions(
				grpc.WithContextDialer(dialer),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			))
	}
	conn, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	o := &ephemeralOpener{conn: conn, dial: dial}
	params := StreamParams{
		TableName:       "main.sales.orders",
		RecordType:      zerobuspb.RecordType_JSON,
		HeadersProvider: openerTestHeaders{},
	}

	// The first open brings the connection up, so the second open's RPC starts on
	// a connection that is ready.
	if _, err := o.Open(context.Background(), params); err != nil {
		t.Fatalf("first Open: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	openErr := make(chan error, 1)
	go func() {
		_, err := o.Open(ctx, params)
		openErr <- err
	}()
	select {
	case <-server.held:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the second create request")
	}
	cancel()
	select {
	case err := <-openErr:
		if err == nil {
			t.Fatal("second Open succeeded; want it cancelled while held")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the second Open to return")
	}

	o.OpenTimedOut()
	select {
	case <-closing:
	case <-time.After(5 * time.Second):
		t.Fatal("OpenTimedOut did not start closing the dropped connection")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- o.Close() }()
	// Nothing signals that Close is blocked, so a short bounded wait is the only
	// way to check that it has not returned yet.
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned (%v) while the dropped connection was still closing", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the dropped connection closed")
	}
}

// A redial after a dropped connection is temporary: the network can come back,
// so recovery keeps trying.
func TestEphemeralOpenerFailedRedialIsTemporary(t *testing.T) {
	dialErr := errors.New("dial refused")
	o := &ephemeralOpener{dial: func() (*transport.Conn, error) { return nil, dialErr }}
	_, err := o.Open(context.Background(), StreamParams{
		TableName:  "main.sales.orders",
		RecordType: zerobuspb.RecordType_JSON,
	})
	if !errors.Is(err, dialErr) || !isRetryable(err) {
		t.Fatalf("Open with a failing redial = %v, want a temporary dial error", err)
	}
}
