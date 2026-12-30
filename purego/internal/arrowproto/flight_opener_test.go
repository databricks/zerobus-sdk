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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type redialFlightServer struct {
	flightpb.UnimplementedFlightServiceServer
	calls       atomic.Int64
	secondOpen  chan struct{}
	thirdOpened chan struct{}
}

func (s *redialFlightServer) DoPut(rpc flight.FlightService_DoPutServer) error {
	if _, err := rpc.Recv(); err != nil {
		return err
	}
	switch s.calls.Add(1) {
	case 1:
		if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":0}`)}); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "restart stream")
	case 2:
		close(s.secondOpen)
		<-rpc.Context().Done()
		return rpc.Context().Err()
	default:
		if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":0}`)}); err != nil {
			return err
		}
		select {
		case <-s.thirdOpened:
		default:
			close(s.thirdOpened)
		}
		for {
			if _, err := rpc.Recv(); err != nil {
				return nil
			}
		}
	}
}

func TestFlightOpenerRedialsAfterReadyConnectionTimeout(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	fake := &redialFlightServer{secondOpen: make(chan struct{}), thirdOpened: make(chan struct{})}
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
	cfg := stream.DefaultConfig()
	cfg.RecoveryTimeout = 150 * time.Millisecond
	cfg.RecoveryBackoff = time.Millisecond
	cfg.RecoveryRetries = 4
	core, closer, err := NewFlightCoreWithDial(context.Background(), conn, dial,
		stream.StreamParams{TableName: "c.s.t"}, cfg, idSchema(nil), Options{}, nil)
	if err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	defer closer.Close()
	defer core.Terminate()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := core.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-fake.secondOpen:
	case <-ctx.Done():
		t.Fatal("the timed recovery open did not reach the server")
	}
	select {
	case <-fake.thirdOpened:
	case <-ctx.Done():
		t.Fatal("the shared timeout hook did not redial the dedicated connection")
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("connection dials = %d, want 2", got)
	}
}
