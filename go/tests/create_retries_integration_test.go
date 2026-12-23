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
	code     codes.Code
	attempts atomic.Int32
}

func (s *refusingFlightServer) DoPut(stream flight.FlightService_DoPutServer) error {
	s.attempts.Add(1)
	return status.Error(s.code, "refused open")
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
			mock := &refusingFlightServer{code: codes.Unavailable}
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

// The federated create paths route options through the same FFI converters as
// the OAuth and headers-provider paths, so CreateRetries must reach the core on
// zerobus_sdk_create_stream_with_federated_token and
// zerobus_sdk_create_arrow_stream_with_federated_token too. The exchanged
// Databricks token is refreshable, so an auth rejection on the first open may
// spend one retry on an attempt with a refreshed credential; a credential that
// cannot be refreshed is never retried after an auth rejection.
func TestFederatedCreateRetriesThroughFFI(t *testing.T) {
	zero, three := uint32(0), uint32(3)
	defaults := zerobus.DefaultStreamConfigurationOptions()
	cases := []struct {
		name          string
		code          codes.Code
		retries       *uint32
		recovery      bool
		attempts      int32
		supplierCalls int32
		exchanges     int
		wantRetryable bool
		checkAuths    bool
	}{
		{"unset recovery on", codes.Unavailable, nil, true, int32(defaults.RecoveryRetries + 1), 1, 1, true, false},
		{"unset recovery off", codes.Unavailable, nil, false, 1, 1, 1, true, false},
		{"zero", codes.Unavailable, &zero, true, 1, 1, 1, true, false},
		{"three recovery off", codes.Unavailable, &three, false, 4, 1, 1, true, false},
		{"auth rejection refreshes once", codes.Unauthenticated, &three, false, 2, 2, 2, false, true},
		{"auth rejection zero fails fast", codes.Unauthenticated, &zero, false, 1, 1, 1, false, false},
		{"auth rejection unset recovery on", codes.Unauthenticated, nil, true, 2, 2, 2, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newFedEnv(t)
			// Queue more failures than either retry budget could consume; otherwise
			// the mock would fall back to a successful default create response.
			responses := make([]MockResponse, int(defaults.RecoveryRetries)+6)
			for i := range responses {
				responses[i] = ErrorResponse(tc.code, "refused open", 0)
			}
			env.grpc.InjectResponses(fedTable, responses)

			opts := zerobus.DefaultStreamConfigurationOptions()
			opts.RecordType = zerobus.RecordTypeJson
			opts.Recovery = tc.recovery
			opts.RecoveryBackoffMs = 1
			opts.CreateRetries = tc.retries
			supplier := &countingSupplier{tokens: []string{fakeJWT(t, "create-retries")}}
			token := newToken(t, supplier.get)

			_, err := env.sdk.CreateStreamWithFederatedToken(
				zerobus.TableProperties{TableName: fedTable}, token, opts,
			)
			if err == nil {
				t.Fatal("expected refused open")
			}
			if zerr, ok := err.(*zerobus.ZerobusError); !ok || zerr.IsRetryable != tc.wantRetryable {
				t.Fatalf("expected retryable=%v, got %v", tc.wantRetryable, err)
			}
			if got := env.grpc.GetCreateCount(); got != tc.attempts {
				t.Fatalf("create requests = %d, want %d", got, tc.attempts)
			}
			if c := supplier.calls.Load(); c != tc.supplierCalls {
				t.Fatalf("supplier calls = %d, want %d", c, tc.supplierCalls)
			}
			if n := env.token.Count(); n != tc.exchanges {
				t.Fatalf("exchanges = %d, want %d", n, tc.exchanges)
			}
			if tc.checkAuths {
				// The refresh retry must re-mint, not replay the rejected token.
				auths := env.grpc.GetStreamAuths()
				if len(auths) != 2 ||
					auths[0].Authorization != "Bearer dbx-token-0" ||
					auths[1].Authorization != "Bearer dbx-token-1" {
					t.Errorf("stream auths = %+v, want Bearer dbx-token-0 then Bearer dbx-token-1", auths)
				}
			}
		})
	}
}

func TestFederatedArrowCreateRetriesThroughFFI(t *testing.T) {
	zero, three := uint32(0), uint32(3)
	cases := []struct {
		name          string
		code          codes.Code
		retries       *uint32
		recovery      zerobus.RecoverySetting
		attempts      int32
		supplierCalls int32
		exchanges     int
	}{
		{"unset recovery on", codes.Unavailable, nil, zerobus.RecoveryEnabled, 5, 1, 1},
		{"unset recovery off", codes.Unavailable, nil, zerobus.RecoveryDisabled, 1, 1, 1},
		{"zero", codes.Unavailable, &zero, zerobus.RecoveryEnabled, 1, 1, 1},
		{"three recovery off", codes.Unavailable, &three, zerobus.RecoveryDisabled, 4, 1, 1},
		{"auth rejection refreshes once", codes.Unauthenticated, &three, zerobus.RecoveryDisabled, 2, 2, 2},
		{"auth rejection zero fails fast", codes.Unauthenticated, &zero, zerobus.RecoveryDisabled, 1, 1, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := &refusingFlightServer{code: tc.code}
			server := flight.NewServerWithMiddleware(nil)
			server.RegisterFlightService(mock)
			if err := server.Init("127.0.0.1:0"); err != nil {
				t.Fatal(err)
			}
			go func() { _ = server.Serve() }()
			defer server.Shutdown()

			tokenMock := NewMockTokenServer()
			defer tokenMock.Close()
			sdk, err := zerobus.NewZerobusSdk(fmt.Sprintf("http://%s", server.Addr()), tokenMock.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer sdk.Free()

			opts := zerobus.DefaultArrowStreamConfigurationOptions()
			opts.Recovery = tc.recovery
			opts.RecoveryBackoffMs = 1
			opts.CreateRetries = tc.retries
			supplier := &countingSupplier{tokens: []string{fakeJWT(t, "arrow-create-retries")}}
			token := newToken(t, supplier.get)

			_, err = sdk.CreateArrowStreamWithFederatedToken(
				arrowTestTable, makeSchemaIPC(testArrowSchema()), token, opts,
			)
			if err == nil {
				t.Fatal("expected refused open")
			}
			if got := mock.attempts.Load(); got != tc.attempts {
				t.Fatalf("open attempts = %d, want %d", got, tc.attempts)
			}
			if c := supplier.calls.Load(); c != tc.supplierCalls {
				t.Fatalf("supplier calls = %d, want %d", c, tc.supplierCalls)
			}
			if n := tokenMock.Count(); n != tc.exchanges {
				t.Fatalf("exchanges = %d, want %d", n, tc.exchanges)
			}
		})
	}
}

// TestPersistentCreateRetriesThroughFFI checks that CreateRetries reaches the core
// for persistent build and resume. Each persistent open RPC counts as one attempt.
func TestPersistentCreateRetriesThroughFFI(t *testing.T) {
	zero, two := uint32(0), uint32(2)
	defaults := zerobus.DefaultStreamConfigurationOptions()
	cases := []struct {
		name     string
		retries  *uint32
		attempts int32
	}{
		{"unset", nil, int32(defaults.RecoveryRetries + 1)},
		{"zero", &zero, 1},
		{"two", &two, 3},
	}
	for _, tc := range cases {
		for _, resume := range []bool{false, true} {
			op := "build"
			if resume {
				op = "resume"
			}
			t.Run(fmt.Sprintf("%s %s", op, tc.name), func(t *testing.T) {
				env := newPersistentEnv(t)
				// Refuse more opens than any budget under test could use.
				env.grpc.RefusePersistentOpens(int(defaults.RecoveryRetries) + 6)

				opts := zerobus.DefaultStreamConfigurationOptions()
				opts.RecordType = zerobus.RecordTypeJson
				opts.RecoveryBackoffMs = 1
				opts.CreateRetries = tc.retries

				var err error
				if resume {
					_, err = env.sdk.ResumePersistentStreamWithHeadersProvider(
						persistentTableProps(), "persistent_stream_1", &TestHeadersProvider{}, opts,
					)
				} else {
					_, err = env.sdk.CreatePersistentStreamWithHeadersProvider(
						persistentTableProps(), &TestHeadersProvider{}, opts,
					)
				}
				if err == nil {
					t.Fatal("expected refused open")
				}
				if zerr, ok := err.(*zerobus.ZerobusError); !ok || !zerr.IsRetryable {
					t.Fatalf("expected a retryable error, got %v", err)
				}
				if got := env.grpc.GetPersistentOpenCount(); got != tc.attempts {
					t.Fatalf("persistent open requests = %d, want %d", got, tc.attempts)
				}
			})
		}
	}
}

// TestPersistentSeedAndCreateRetries checks both options together, across the
// headers-provider and OAuth create/resume paths.
func TestPersistentSeedAndCreateRetries(t *testing.T) {
	for _, auth := range []string{"headers", "oauth"} {
		t.Run(auth, func(t *testing.T) {
			env := newPersistentEnv(t)
			retries, seed := uint32(2), int64(5)
			opts := persistentJSONOpts()
			opts.CreateRetries = &retries
			opts.RecoveryBackoffMs = 1
			opts.OffsetIDSeed = &seed
			env.grpc.RefusePersistentOpens(2)
			var stream *zerobus.ZerobusPersistentStream
			var err error
			if auth == "headers" {
				stream, err = env.sdk.CreatePersistentStreamWithHeadersProvider(persistentTableProps(), &TestHeadersProvider{}, opts)
			} else {
				stream, err = env.sdk.CreatePersistentStream(persistentTableProps(), "client-id", "client-secret", opts)
			}
			if err != nil {
				t.Fatalf("seeded create: %v", err)
			}
			defer stream.Close()
			if got := env.grpc.GetPersistentOpenCount(); got != 3 {
				t.Fatalf("create opens = %d, want 3", got)
			}
			if watermark, ok := stream.ResumeWatermark(); !ok || watermark != seed-1 {
				t.Fatalf("create watermark = %d (ok=%v), want %d", watermark, ok, seed-1)
			}
			if offset, err := stream.IngestRecordOffset(`{"id":1}`); err != nil || offset != seed {
				t.Fatalf("first offset = %d, err = %v; want %d", offset, err, seed)
			}
			if err := stream.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}
			id := stream.StreamID()
			if err := stream.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			opts.OffsetIDSeed = nil
			env.grpc.RefusePersistentOpens(2)
			var resumed *zerobus.ZerobusPersistentStream
			if auth == "headers" {
				resumed, err = env.sdk.ResumePersistentStreamWithHeadersProvider(persistentTableProps(), id, &TestHeadersProvider{}, opts)
			} else {
				resumed, err = env.sdk.ResumePersistentStream(persistentTableProps(), id, "client-id", "client-secret", opts)
			}
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			defer resumed.Close()
			if got := env.grpc.GetPersistentOpenCount(); got != 6 {
				t.Fatalf("total opens = %d, want 6", got)
			}
			if watermark, ok := resumed.ResumeWatermark(); !ok || watermark != seed {
				t.Fatalf("resume watermark = %d (ok=%v), want %d", watermark, ok, seed)
			}
		})
	}
}
