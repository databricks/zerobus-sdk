//go:build zerobus_arrow

package arrowproto

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	flightpb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type wireFlightServer struct {
	flightpb.UnimplementedFlightServiceServer
	frames  chan *flight.FlightData
	control *coreFlightServer
}

func (s *wireFlightServer) DoPut(rpc flight.FlightService_DoPutServer) error {
	if s.control != nil {
		return s.control.doPut(rpc)
	}
	schema, err := rpc.Recv()
	if err != nil {
		return err
	}
	s.frames <- schema
	if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":0}`)}); err != nil {
		return err
	}
	for _, ack := range []string{
		`{"ack_up_to_offset":0,"ack_up_to_records":2}`,
		`{"ack_up_to_offset":1,"ack_up_to_records":5,"close_stream_duration_ms":3}`,
	} {
		frame, err := rpc.Recv()
		if err != nil {
			return err
		}
		s.frames <- frame
		if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(ack)}); err != nil {
			return err
		}
	}
	_, err = rpc.Recv()
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func TestFlightWireDoPutCarriesFramesAndCumulativeAcks(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	fake := &wireFlightServer{frames: make(chan *flight.FlightData, 3)}
	flight.RegisterFlightServiceServer(server, fake)
	serverDone := make(chan struct{})
	go func() { defer close(serverDone); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); <-serverDone })
	conn, err := transport.Dial("passthrough:///bufnet",
		transport.WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) })))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	p, payload := wirePayload(t, []int32{1, 2, 3, 4, 5}, 2, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wire, err := OpenFlightWire(ctx, conn, stream.StreamParams{TableName: "c.s.t"}, p)
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	stop := context.AfterFunc(ctx, wire.Close)
	defer stop()
	nextFrame := func() *flight.FlightData {
		t.Helper()
		select {
		case frame := <-fake.frames:
			return frame
		case <-ctx.Done():
			t.Fatal("timed out waiting for Flight frame")
			return nil
		}
	}
	if err := wire.Send(payload); err != nil {
		t.Fatal(err)
	}
	if got := nextFrame(); !proto.Equal(got, p.SchemaFlightData()) {
		t.Fatal("first DoPut message was not the schema")
	}
	for offset := int64(0); offset < 2; offset++ {
		frame := nextFrame()
		md, err := ParseFlightBatchMetadata(frame.AppMetadata)
		if err != nil || md.OffsetID != offset {
			t.Fatalf("offset = %+v, error = %v", md, err)
		}
	}
	hooks := p.AckModelHooks()
	state := stream.AckState{Ranges: []stream.SubmittedRange{{WireOffset: 0, LogicalOffset: 7, UnitEnd: 5}}, SubmittedUnits: 5}
	first, err := wire.Recv()
	if err != nil {
		t.Fatal(err)
	}
	classified := hooks.Classify(first)
	resolved, err := hooks.Resolve(first, state)
	if err != nil || !classified.HasAck || classified.HasPause || resolved.PartialOffset != 7 || resolved.PartialUnits != 2 || resolved.FullyAcknowledgedOffset != -1 {
		t.Fatalf("first ack = %+v, resolution = %+v, error = %v", classified, resolved, err)
	}
	state.AcknowledgedUnits = 2
	second, err := wire.Recv()
	if err != nil {
		t.Fatal(err)
	}
	classified = hooks.Classify(second)
	resolved, err = hooks.Resolve(second, state)
	if err != nil || !classified.HasAck || !classified.HasPause || classified.PauseDuration != 3*time.Millisecond || resolved.FullyAcknowledgedOffset != 7 {
		t.Fatalf("second ack = %+v, resolution = %+v, error = %v", classified, resolved, err)
	}
	if err := wire.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := wire.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("drain = %v, want EOF", err)
	}
}
