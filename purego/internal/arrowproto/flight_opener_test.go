//go:build zerobus_arrow

package arrowproto

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	flightpb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type flightDeadline struct {
	context.Context
	done chan struct{}
}

func (c *flightDeadline) Done() <-chan struct{} { return c.done }
func (c *flightDeadline) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

type stalledFlightHeaders struct{ entered chan struct{} }

func (h *stalledFlightHeaders) GetHeaders(ctx context.Context, _ string) (map[string]string, error) {
	close(h.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*stalledFlightHeaders) Invalidate(context.Context, string) {}

type stalledFlightOpenerServer struct {
	flightpb.UnimplementedFlightServiceServer
	calls atomic.Int64
	held  chan struct{}
}

func (s *stalledFlightOpenerServer) DoPut(rpc flight.FlightService_DoPutServer) error {
	if _, err := rpc.Recv(); err != nil {
		return err
	}
	if s.calls.Add(1) == 2 {
		close(s.held)
		<-rpc.Context().Done()
		return rpc.Context().Err()
	}
	if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":0}`)}); err != nil {
		return err
	}
	for {
		if _, err := rpc.Recv(); err != nil {
			return nil
		}
	}
}

func TestFlightOpenerRedialsAfterReadyConnectionTimeout(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	fake := &stalledFlightOpenerServer{held: make(chan struct{})}
	flight.RegisterFlightServiceServer(server, fake)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(lis) }()
	t.Cleanup(func() { server.Stop(); <-done })
	var dials atomic.Int64
	dial := func() (*transport.Conn, error) {
		dials.Add(1)
		return transport.Dial("passthrough:///bufnet", transport.WithGRPCDialOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })))
	}
	conn, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	opener := &flightOpener{conn: conn, dial: dial}
	defer opener.Close()
	protocol, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatal(err)
	}
	params := stream.StreamParams{TableName: "c.s.t"}
	wire, err := opener.open(context.Background(), params, protocol)
	if err != nil {
		t.Fatal(err)
	}
	wire.Close()
	// A timeout during header resolution must keep the ready connection.
	headers := &stalledFlightHeaders{entered: make(chan struct{})}
	params.HeadersProvider = headers
	headerCtx := &flightDeadline{Context: context.Background(), done: make(chan struct{})}
	result := make(chan error, 1)
	go func() { _, err := opener.open(headerCtx, params, protocol); result <- err }()
	select {
	case <-headers.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("headers did not start")
	}
	close(headerCtx.done)
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("timed out headers succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("headers did not return")
	}
	opener.mu.Lock()
	kept := opener.conn == conn
	opener.mu.Unlock()
	if !kept {
		t.Fatal("header timeout discarded connection")
	}
	params.HeadersProvider = nil
	ctx := &flightDeadline{Context: context.Background(), done: make(chan struct{})}
	go func() { _, err := opener.open(ctx, params, protocol); result <- err }()
	select {
	case <-fake.held:
	case <-time.After(10 * time.Second):
		t.Fatal("open did not reach server")
	}
	close(ctx.done)
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("timed out open succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("open did not return")
	}
	opener.mu.Lock()
	dropped := opener.conn == nil
	opener.mu.Unlock()
	if !dropped {
		t.Fatal("timed-out ready connection was retained")
	}
	wire, err = opener.open(context.Background(), params, protocol)
	if err != nil {
		t.Fatal(err)
	}
	wire.Close()
	if got := dials.Load(); got != 2 {
		t.Fatalf("connection dials = %d, want 2", got)
	}
}
