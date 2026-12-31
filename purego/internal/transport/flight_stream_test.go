//go:build zerobus_arrow

package transport_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	flightpb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/databricks/zerobus-sdk/purego/internal/arrowproto"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type flightObservation struct {
	frame *flight.FlightData
	md    metadata.MD
}

type fakeFlightServer struct {
	flightpb.UnimplementedFlightServiceServer
	seen         chan flightObservation
	response     string
	failure      error
	hang         bool
	drainStarted chan struct{}
	drainGate    chan struct{}
}

func (f *fakeFlightServer) DoPut(s flight.FlightService_DoPutServer) error {
	frame, err := s.Recv()
	if err != nil {
		return err
	}
	md, _ := metadata.FromIncomingContext(s.Context())
	f.seen <- flightObservation{frame: frame, md: md.Copy()}
	if f.hang {
		<-s.Context().Done()
		return s.Context().Err()
	}
	if f.failure != nil {
		return f.failure
	}
	if f.response == "" {
		return nil
	}
	if err := s.Send(&flight.PutResult{AppMetadata: []byte(f.response)}); err != nil {
		return err
	}
	for {
		_, err := s.Recv()
		if err == io.EOF {
			if f.drainStarted != nil {
				if err := s.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":0,"ack_up_to_records":1}`)}); err != nil {
					return err
				}
				close(f.drainStarted)
				select {
				case <-f.drainGate:
				case <-s.Context().Done():
					return s.Context().Err()
				}
			}
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func dialFlight(t *testing.T, server *fakeFlightServer) *transport.Conn {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer()
	flight.RegisterFlightServiceServer(gsrv, server)
	done := make(chan struct{})
	go func() { defer close(done); _ = gsrv.Serve(listener) }()
	t.Cleanup(func() { gsrv.Stop(); <-done })
	conn, err := transport.Dial("passthrough:///bufnet", transport.WithInsecure(),
		transport.WithGRPCDialOptions(grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) })))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func testFlightSchema(t *testing.T) *flight.FlightData {
	t.Helper()
	p, err := arrowproto.New(arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil), arrowproto.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return p.SchemaFlightData()
}

func TestFlightOpenHeadersSchemaAndDetachedContext(t *testing.T) {
	srv := &fakeFlightServer{seen: make(chan flightObservation, 1), response: `{"ack_up_to_offset":-1,"ack_up_to_records":0}`}
	conn := dialFlight(t, srv)
	ctx, cancel := context.WithCancel(metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "old", "x-databricks-zerobus-table-name", "wrong", "x-caller", "kept")))
	schema := testFlightSchema(t)
	s, err := conn.OpenFlight(ctx, transport.StreamParams{TableName: " c.s.t ", HeadersProvider: &stubHeadersProvider{headers: map[string]string{
		"authorization": "Bearer value", "x-databricks-zerobus-table-name": "wrong", "x-provider": "present",
	}}}, schema, arrowproto.ValidateFlightReady)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cancel()
	seen := <-srv.seen
	if !proto.Equal(seen.frame, schema) {
		t.Fatal("first frame differs from schema")
	}
	for key, want := range map[string]string{"authorization": "Bearer value", "x-databricks-zerobus-table-name": "c.s.t", "x-provider": "present", "x-caller": "kept"} {
		values := seen.md.Get(key)
		if len(values) != 1 || values[0] != want {
			t.Errorf("metadata %s = %v, want [%s]", key, values, want)
		}
	}
	if err := s.GracefulClose(context.Background()); err != nil {
		t.Fatalf("GracefulClose after open context cancel: %v", err)
	}
}

func TestFlightOpenHandshakeFailures(t *testing.T) {
	for _, tc := range []struct {
		name, response, want string
		failure              error
		hang                 bool
		retryable            bool
	}{
		{name: "malformed", response: `{`, want: `transport: open "c.s.t": arrow protocol: malformed Flight setup response: arrow protocol: Flight ack metadata is not valid JSON`, retryable: true},
		{name: "ack before ready", response: `{"ack_up_to_offset":4,"ack_up_to_records":1}`, want: `transport: open "c.s.t": arrow protocol: expected Flight ready signal, got ack for offset 4`, retryable: true},
		{name: "EOF", want: `transport: open "c.s.t": await ready response: EOF`, retryable: true},
		{name: "terminal status", failure: status.Error(codes.PermissionDenied, "denied"), want: `transport: open "c.s.t": await ready response: transport: recv on stream flight-stream: rpc error: code = PermissionDenied desc = denied`},
		{name: "temporary status", failure: status.Error(codes.Unavailable, "unavailable"), want: `transport: open "c.s.t": await ready response: transport: recv on stream flight-stream: rpc error: code = Unavailable desc = unavailable`, retryable: true},
		{name: "caller timeout", hang: true, want: `transport: open "c.s.t": await ready response: context deadline exceeded`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &fakeFlightServer{seen: make(chan flightObservation, 1), response: tc.response, failure: tc.failure, hang: tc.hang}
			conn := dialFlight(t, srv)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if tc.hang {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), 200*time.Millisecond)
			}
			defer cancel()
			s, err := conn.OpenFlight(ctx, transport.StreamParams{TableName: "c.s.t"}, testFlightSchema(t), arrowproto.ValidateFlightReady)
			if s != nil {
				s.Close()
				t.Fatal("open unexpectedly succeeded")
			}
			if err == nil || err.Error() != tc.want {
				t.Fatalf("error = %v, want %s", err, tc.want)
			}
			if got := stream.IsRetryable(err); got != tc.retryable {
				t.Fatalf("retryable = %v, want %v", got, tc.retryable)
			}
			if tc.hang && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("timeout cause lost: %v", err)
			}
		})
	}
}

func TestFlightGracefulCloseDrainsUntilEOF(t *testing.T) {
	srv := &fakeFlightServer{seen: make(chan flightObservation, 1), response: `{"ack_up_to_offset":-1,"ack_up_to_records":0}`, drainStarted: make(chan struct{}), drainGate: make(chan struct{})}
	conn := dialFlight(t, srv)
	s, err := conn.OpenFlight(context.Background(), transport.StreamParams{TableName: "c.s.t"}, testFlightSchema(t), arrowproto.ValidateFlightReady)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.GracefulClose(ctx) }()
	select {
	case <-srv.drainStarted:
	case <-ctx.Done():
		t.Fatal("half-close not observed")
	}
	select {
	case err := <-done:
		t.Fatalf("close returned before EOF: %v", err)
	default:
	}
	close(srv.drainGate)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("close did not drain")
	}
}

func TestFlightOpenRejectsMissingInputs(t *testing.T) {
	conn := dialFlight(t, &fakeFlightServer{seen: make(chan flightObservation, 1)})
	for _, tc := range []struct {
		table  string
		schema *flight.FlightData
		ready  func(*flight.PutResult) error
		want   string
	}{
		{want: "table name is required"},
		{table: "c.s.t", want: "Flight schema and readiness check are required"},
		{table: "c.s.t", schema: testFlightSchema(t), want: "Flight schema and readiness check are required"},
	} {
		_, err := conn.OpenFlight(context.Background(), transport.StreamParams{TableName: tc.table}, tc.schema, tc.ready)
		if !errors.Is(err, transport.ErrInvalidParams) || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("error = %v", err)
		}
	}
}
