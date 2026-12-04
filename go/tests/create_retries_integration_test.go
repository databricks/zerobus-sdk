package tests

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/flight"
	zerobus "github.com/databricks/zerobus-sdk/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGRPCCreateRetriesThroughFFI(t *testing.T) {
	zero, three := uint32(0), uint32(3)
	defaults := zerobus.DefaultStreamConfigurationOptions()
	cases := []struct {
		name                string
		retries             *uint32
		recovery            bool
		zeroRecoveryRetries bool
		attempts            int32
	}{
		{"unset recovery on", nil, true, false, int32(defaults.RecoveryRetries + 1)},
		{"unset zero recovery retries", nil, true, true, int32(defaults.RecoveryRetries + 1)},
		{"unset recovery off", nil, false, false, 1},
		{"zero", &zero, true, false, 1},
		{"three recovery on", &three, true, false, 4},
		{"three recovery off", &three, false, false, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock, url, server, err := StartMockServer()
			if err != nil {
				t.Fatal(err)
			}
			defer server.Stop()

			// Queue more failures than either retry budget could consume; otherwise
			// the mock would fall back to a successful default create response.
			responses := make([]MockResponse, int(defaults.RecoveryRetries)+6)
			for i := range responses {
				responses[i] = ErrorResponse(codes.Unavailable, "refused open", 0)
			}
			mock.InjectResponses(testTableName, responses)
			sdk, err := zerobus.NewZerobusSdk(url, "https://mock-uc.com")
			if err != nil {
				t.Fatal(err)
			}
			defer sdk.Free()
			opts := zerobus.DefaultStreamConfigurationOptions()
			opts.RecordType = zerobus.RecordTypeJson
			opts.Recovery = tc.recovery
			opts.RecoveryBackoffMs = 1
			opts.CreateRetries = tc.retries
			if tc.zeroRecoveryRetries {
				opts.RecoveryRetries = 0
			}
			stream, err := sdk.CreateStreamWithHeadersProvider(
				zerobus.TableProperties{TableName: testTableName}, &TestHeadersProvider{}, opts,
			)
			if err == nil {
				_ = stream.Close()
				t.Fatal("expected refused open")
			}
			if zerr, ok := err.(*zerobus.ZerobusError); !ok || !zerr.IsRetryable {
				t.Fatalf("expected a retryable error, got %v", err)
			}
			if got := mock.GetCreateCount(); got != tc.attempts {
				t.Fatalf("create requests = %d, want %d", got, tc.attempts)
			}
		})
	}
}

type refusingFlightServer struct {
	flight.BaseFlightServer
	attempts atomic.Int32
}

func (s *refusingFlightServer) DoPut(stream flight.FlightService_DoPutServer) error {
	s.attempts.Add(1)
	return status.Error(codes.Unavailable, "refused open")
}

func TestArrowCreateRetriesThroughFFI(t *testing.T) {
	zero, three := uint32(0), uint32(3)
	cases := []struct {
		name     string
		retries  *uint32
		recovery zerobus.RecoverySetting
		attempts int32
	}{
		{"unset recovery on", nil, zerobus.RecoveryEnabled, 5},
		{"unset recovery off", nil, zerobus.RecoveryDisabled, 1},
		{"zero", &zero, zerobus.RecoveryEnabled, 1},
		{"three recovery off", &three, zerobus.RecoveryDisabled, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := &refusingFlightServer{}
			server := flight.NewServerWithMiddleware(nil)
			server.RegisterFlightService(mock)
			if err := server.Init("127.0.0.1:0"); err != nil {
				t.Fatal(err)
			}
			go func() { _ = server.Serve() }()
			defer server.Shutdown()

			sdk, err := zerobus.NewZerobusSdk(fmt.Sprintf("http://%s", server.Addr()), "https://mock-uc.com")
			if err != nil {
				t.Fatal(err)
			}
			defer sdk.Free()
			opts := zerobus.DefaultArrowStreamConfigurationOptions()
			opts.Recovery = tc.recovery
			opts.RecoveryBackoffMs = 1
			opts.CreateRetries = tc.retries
			stream, err := sdk.CreateArrowStreamWithHeadersProvider(
				arrowTestTable, makeSchemaIPC(testArrowSchema()), &TestHeadersProvider{}, opts,
			)
			if err == nil {
				stream.Close()
				t.Fatal("expected refused open")
			}
			if got := mock.attempts.Load(); got != tc.attempts {
				t.Fatalf("open attempts = %d, want %d", got, tc.attempts)
			}
		})
	}
}
