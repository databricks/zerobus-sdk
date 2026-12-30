package zerobus_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

// --- request body ---

func recs(rs ...string) [][]byte {
	out := make([][]byte, len(rs))
	for i, r := range rs {
		out[i] = []byte(r)
	}
	return out
}

func TestUnaryBodyJoinsRecordsIntoOneJSONArray(t *testing.T) {
	body, err := zerobus.BuildUnaryBody(recs(`{"id":1}`, ` {"id":2} `, `{"id":3}`), math.MaxInt)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(body), `[{"id":1}, {"id":2} ,{"id":3}]`; got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
	var parsed []json.RawMessage
	if err := json.Unmarshal(body, &parsed); err != nil || len(parsed) != 3 {
		t.Fatalf("body is not a 3-element JSON array: %v", err)
	}
}

func TestUnaryBodyEmptyBatchBuildsNoBody(t *testing.T) {
	body, err := zerobus.BuildUnaryBody(nil, math.MaxInt)
	if err != nil || body != nil {
		t.Fatalf("got (%q, %v), want (nil, nil)", body, err)
	}
}

func TestUnaryBodyRejectsInvalidRecordsWithTheirIndex(t *testing.T) {
	for _, tc := range []struct{ record, problem string }{
		{"", "it is empty"},
		{"  \n", "it is empty"},
		{"[1]", "it does not start with '{'"},
		{`{"a":}`, "invalid character"},
		{`{"a":1},{"a":2}`, "after top-level value"},
	} {
		_, err := zerobus.BuildUnaryBody(recs("{}", tc.record), math.MaxInt)
		if err == nil {
			t.Fatalf("%q: expected an error", tc.record)
		}
		msg := err.Error()
		if !strings.HasPrefix(msg, "record 1 is not a single JSON object: ") || !strings.Contains(msg, tc.problem) {
			t.Errorf("%q: %s", tc.record, msg)
		}
		var ve *zerobus.ValidationError
		if !errors.As(err, &ve) || ve.Kind != zerobus.ValidationNotJSONObject || ve.RecordIndex != 1 {
			t.Errorf("%q: got %#v, want ValidationNotJSONObject at index 1", tc.record, ve)
		}
	}
}

func TestUnaryBodySizeLimitCountsTheWholeBody(t *testing.T) {
	// `[{},{}]` is 7 bytes: 4 record bytes, 1 comma, 2 brackets.
	if _, err := zerobus.BuildUnaryBody(recs("{}", "{}"), 7); err != nil {
		t.Fatalf("7-byte limit: %v", err)
	}
	_, err := zerobus.BuildUnaryBody(recs("{}", "{}"), 6)
	const want = "ingest payload too large: 7 bytes (the records joined into a JSON array) exceeds the configured limit of 6 bytes"
	if err == nil || err.Error() != want {
		t.Fatalf("6-byte limit: got %v, want %q", err, want)
	}
	var ve *zerobus.ValidationError
	if !errors.As(err, &ve) || ve.Kind != zerobus.ValidationPayloadTooLarge || ve.RecordIndex != 1 {
		t.Errorf("6-byte limit: got %#v, want ValidationPayloadTooLarge at index 1", ve)
	}
	// The limit is checked before the records are parsed.
	if _, err := zerobus.BuildUnaryBody(recs("{not json"), 5); err == nil || !strings.Contains(err.Error(), "payload too large") {
		t.Fatalf("unparsed record: got %v, want a payload-too-large error", err)
	}
}

func TestResolveUnaryConfigOptions(t *testing.T) {
	retries, backoff, timeout, maxPayload := zerobus.ResolveUnaryConfig()
	defaultPayload := stream.DefaultMaxPayloadBytes
	if retries != 4 || backoff != 2*time.Second || timeout != 60*time.Second || maxPayload != defaultPayload {
		t.Fatalf("defaults = (%d, %v, %v, %d), want (4, 2s, 60s, %d)", retries, backoff, timeout, maxPayload, defaultPayload)
	}

	retries, backoff, timeout, maxPayload = zerobus.ResolveUnaryConfig(
		zerobus.WithUnaryRecoveryRetries(-1),
		zerobus.WithUnaryRecoveryBackoff(0),
		zerobus.WithUnaryLackOfAckTimeout(-time.Second),
		zerobus.WithUnaryMaxPayloadBytes(0))
	if retries != 4 || backoff != 2*time.Second || timeout != 60*time.Second || maxPayload != defaultPayload {
		t.Errorf("non-positive values = (%d, %v, %v, %d), want the defaults", retries, backoff, timeout, maxPayload)
	}

	retries, backoff, timeout, maxPayload = zerobus.ResolveUnaryConfig(
		zerobus.WithUnaryRecoveryRetries(0),
		zerobus.WithUnaryRecoveryBackoff(12*time.Second),
		zerobus.WithUnaryLackOfAckTimeout(13*time.Second),
		zerobus.WithUnaryMaxPayloadBytes(14))
	if retries != 0 || backoff != 12*time.Second || timeout != 13*time.Second || maxPayload != 14 {
		t.Errorf("set values = (%d, %v, %v, %d), want (0, 12s, 13s, 14)", retries, backoff, timeout, maxPayload)
	}
}

// --- fake server ---

// unaryServer records calls and returns scripted responses. Each call takes the
// next step from script, and returns OK once the script runs out. scripts gives
// per-key steps; a key without an entry takes the steps from script. The key is
// the table name, or the request body with keyByBody. A step's delay holds the
// reply before it is returned. block makes every call wait for the RPC context
// to end, then fail with its error. gate holds only the first call until it is
// closed. barrier holds the first call of each key until two distinct keys have
// arrived. peers receives the caller address of each call, once it is recorded.
// entered receives one value per call, on arrival. replied receives one value
// per call, just before the reply is returned. hold, if set, runs for call n
// (1-based) before the reply and may block.
type unaryServer struct {
	echoServer
	mu        sync.Mutex
	script    []unaryStep
	scripts   map[string][]unaryStep
	keyByBody bool
	calls     []unaryCall
	block     bool
	peers     chan string
	entered   chan struct{}
	replied   chan struct{}
	gate      chan struct{}
	barrier   chan struct{}
	firstKeys map[string]bool
	listener  *countingListener
	hold      func(n int)
}

// unaryStep is one scripted reply: the code to return, after delay.
type unaryStep struct {
	code       codes.Code
	delay      time.Duration
	retryAfter time.Duration // Optional RetryInfo hint sent with the status.
}

func steps(codes ...codes.Code) []unaryStep {
	out := make([]unaryStep, len(codes))
	for i, c := range codes {
		out[i].code = c
	}
	return out
}

type unaryCall struct {
	reqTable, table, auth, peer string
	body                        []byte
	md                          metadata.MD
	at                          time.Time
}

func (s *unaryServer) InsertRecords(ctx context.Context, req *zerobuspb.InsertRecordsRequest) (*zerobuspb.InsertRecordsResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	call := unaryCall{reqTable: req.GetTableName(), body: req.GetRecordsJson(), md: md.Copy()}
	if v := md.Get("x-databricks-zerobus-table-name"); len(v) > 0 {
		call.table = v[0]
	}
	if v := md.Get("authorization"); len(v) > 0 {
		call.auth = v[0]
	}
	if p, ok := peer.FromContext(ctx); ok {
		call.peer = p.Addr.String()
	}
	s.mu.Lock()
	call.at = time.Now()
	s.calls = append(s.calls, call)
	first := len(s.calls) == 1
	step := unaryStep{}
	key := call.reqTable
	if s.keyByBody {
		key = string(call.body)
	}
	if script, ok := s.scripts[key]; ok {
		if len(script) > 0 {
			step, s.scripts[key] = script[0], script[1:]
		}
	} else if len(s.script) > 0 {
		step, s.script = s.script[0], s.script[1:]
	}
	var barrier chan struct{}
	if s.barrier != nil && !s.firstKeys[key] {
		if s.firstKeys == nil {
			s.firstKeys = make(map[string]bool)
		}
		s.firstKeys[key] = true
		barrier = s.barrier
		if len(s.firstKeys) == 2 {
			close(s.barrier)
		}
	}
	block, gate, entered, replied := s.block, s.gate, s.entered, s.replied
	n, hold := len(s.calls), s.hold
	s.mu.Unlock()
	// Sent after the call is recorded, so a test woken by it sees the call.
	if s.peers != nil {
		select {
		case s.peers <- call.peer:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if entered != nil {
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if first && gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if barrier != nil {
		select {
		case <-barrier:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if hold != nil {
		hold(n)
	}
	if block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if step.delay > 0 {
		timer := time.NewTimer(step.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if replied != nil {
		select {
		case replied <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if step.code != codes.OK {
		st := status.New(step.code, "scripted "+step.code.String())
		if step.retryAfter > 0 {
			// Like the server's ResourceExhausted rejections, carry the hint.
			var err error
			if st, err = st.WithDetails(
				&errdetails.RetryInfo{RetryDelay: durationpb.New(step.retryAfter)}); err != nil {
				return nil, err
			}
		}
		return nil, st.Err()
	}
	return &zerobuspb.InsertRecordsResponse{}, nil
}

func (s *unaryServer) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *unaryServer) recordedCalls() []unaryCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]unaryCall(nil), s.calls...)
}

type countingListener struct {
	net.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.mu.Lock()
		l.conns = append(l.conns, c)
		l.mu.Unlock()
	}
	return c, err
}

func (l *countingListener) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.conns)
}

func (l *countingListener) closeConnections() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		_ = c.Close()
	}
}

// startUnaryServer serves srv on a local TCP port and returns a dialer.
func startUnaryServer(
	t *testing.T, srv *unaryServer, opts ...grpc.ServerOption,
) (dial func() (*transport.Conn, error), dials *atomic.Int64) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv.listener = &countingListener{Listener: lis}
	gsrv := grpc.NewServer(opts...)
	zerobuspb.RegisterZerobusServer(gsrv, srv)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := gsrv.Serve(srv.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("gRPC server: %v", err)
		}
	}()
	t.Cleanup(func() {
		gsrv.Stop()
		<-done
	})
	dials = &atomic.Int64{}
	dial = func() (*transport.Conn, error) {
		dials.Add(1)
		return transport.Dial(lis.Addr().String(),
			transport.WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())))
	}
	return dial, dials
}

// countingProvider returns a bearer token and counts calls. If first is set,
// the first GetHeaders closes it; with failFirst that call fails. With block
// set, GetHeaders waits until ctx is done, then returns blockErr, or ctx.Err()
// if blockErr is nil; with blockServes it serves the token if the SDK's header
// budget ended ctx, like OAuth with a valid cached token during a slow refresh.
// With blockFor GetHeaders answers only after that long, even if ctx ended in
// the meantime, like a token mint that outlives the attempt; it then returns
// blockErr if set. With failAlways every call fails with failure. With
// generation the token is "Bearer token-N", where N is the invalidate count, so
// a test can see a rotated token. With invalidHeader the x-tenant value is not
// valid, so the SDK rejects it before any call is sent. failure, if set, is the
// error that failFirst and failAlways return; otherwise they fail with "token
// mint failed". Without any of those, the headers are an authorization and an
// x-tenant.
type countingProvider struct {
	gets, invalidates                     atomic.Int64
	first                                 chan struct{}
	failFirst, block, blockServes         bool
	blockErr                              error
	blockFor                              time.Duration
	failure                               error
	failAlways, generation, invalidHeader bool
}

// err is the error that failFirst and failAlways return.
func (p *countingProvider) err() error {
	if p.failure != nil {
		return p.failure
	}
	return errors.New("token mint failed")
}

func (p *countingProvider) GetHeaders(ctx context.Context, _ string) (map[string]string, error) {
	if p.gets.Add(1) == 1 && p.first != nil {
		close(p.first)
		if p.failFirst {
			return nil, p.err()
		}
	}
	if p.failAlways {
		return nil, p.err()
	}
	if p.blockFor > 0 {
		// A timer, not ctx: the point is to answer after ctx and the attempt
		// deadline have both ended.
		timer := time.NewTimer(p.blockFor)
		<-timer.C
		if p.blockErr != nil {
			return nil, p.blockErr
		}
	}
	if p.invalidHeader {
		return map[string]string{"x-tenant": "bad\x01value"}, nil
	}
	if p.block {
		<-ctx.Done()
		switch {
		case p.blockServes && context.Cause(ctx) == authctx.ErrHeadersBudgetExceeded:
		case p.blockErr != nil:
			return nil, p.blockErr
		default:
			return nil, ctx.Err()
		}
	}
	if p.generation {
		return map[string]string{"authorization": fmt.Sprintf("Bearer token-%d", p.invalidates.Load())}, nil
	}
	return map[string]string{"authorization": "Bearer t", "x-tenant": "tenant"}, nil
}

func (p *countingProvider) Invalidate(context.Context, string) { p.invalidates.Add(1) }

// nonRetryableErr classifies itself as not retryable.
type nonRetryableErr struct{ error }

func (e nonRetryableErr) Unwrap() error   { return e.error }
func (nonRetryableErr) IsRetryable() bool { return false }

func newUnarySDK(t *testing.T, srv *unaryServer, opts ...zerobus.Option) (*zerobus.SDK, *atomic.Int64) {
	t.Helper()
	dial, dials := startUnaryServer(t, srv)
	sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://uc", opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })
	return sdk, dials
}

func newUnaryClient(t *testing.T, sdk *zerobus.SDK, provider *countingProvider, opts ...zerobus.UnaryOption) *zerobus.UnaryClient {
	t.Helper()
	return newUnaryClientForTable(t, sdk, "main.sales.orders", provider, opts...)
}

func newUnaryClientForTable(
	t *testing.T, sdk *zerobus.SDK, table string, provider *countingProvider, opts ...zerobus.UnaryOption,
) *zerobus.UnaryClient {
	t.Helper()
	opts = append([]zerobus.UnaryOption{
		zerobus.WithUnaryJSON(),
		zerobus.WithUnaryRecoveryBackoff(10 * time.Millisecond),
	}, opts...)
	client, err := sdk.NewUnaryClientWithProvider(table, provider, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func newUnary(t *testing.T, srv *unaryServer, opts ...zerobus.UnaryOption) (*zerobus.UnaryClient, *zerobus.SDK, *countingProvider) {
	t.Helper()
	sdk, _ := newUnarySDK(t, srv)
	provider := &countingProvider{}
	return newUnaryClient(t, sdk, provider, opts...), sdk, provider
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// --- client behavior ---

func TestUnaryClientRequiresAFormatATableAndAProvider(t *testing.T) {
	sdk, dials := newUnarySDK(t, &unaryServer{})
	dialsBefore := dials.Load()
	provider := &countingProvider{}
	for _, tc := range []struct {
		name, table, want string
		provider          zerobus.HeadersProvider
		opts              []zerobus.UnaryOption
	}{
		{"no format", "main.sales.orders", "record format is required", provider, nil},
		{"no table", " ", "table name is required", provider, []zerobus.UnaryOption{zerobus.WithUnaryJSON()}},
		{"nil provider", "main.sales.orders", "headers provider is required", nil, []zerobus.UnaryOption{zerobus.WithUnaryJSON()}},
		{"one-part table", "orders", `table name must be catalog.schema.table, got "orders"`, provider, []zerobus.UnaryOption{zerobus.WithUnaryJSON()}},
		{"two-part table", "a.b", `table name must be catalog.schema.table, got "a.b"`, provider, []zerobus.UnaryOption{zerobus.WithUnaryJSON()}},
	} {
		_, err := sdk.NewUnaryClientWithProvider(tc.table, tc.provider, tc.opts...)
		if err == nil || zerobus.Retryable(err) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want non-retryable %q", tc.name, err, tc.want)
		}
	}
	if got := dials.Load(); got != dialsBefore {
		t.Errorf("failed constructors dialed %d times, want 0", got-dialsBefore)
	}
}

func TestNewUnaryClientSendsNothing(t *testing.T) {
	uc := &ucTokenServer{}
	ucSrv := httptest.NewServer(uc)
	defer ucSrv.Close()
	srv := &unaryServer{}
	dial, _ := startUnaryServer(t, srv)
	sdk, err := zerobus.NewWithDial(dial, "https://ws.zerobus.databricks.com", ucSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	if _, err := sdk.NewUnaryClient("main.sales.orders", "client-id", "client-secret", zerobus.WithUnaryJSON()); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"orders", "a.b"} {
		_, err := sdk.NewUnaryClient(table, "client-id", "client-secret", zerobus.WithUnaryJSON())
		if err == nil || zerobus.Retryable(err) || !strings.Contains(err.Error(), `table name must be catalog.schema.table, got "`+table+`"`) {
			t.Errorf("table %q: got %v, want non-retryable table name error", table, err)
		}
	}
	if _, err := sdk.NewUnaryClient("main.sales.orders", "", "client-secret", zerobus.WithUnaryJSON()); err == nil || zerobus.Retryable(err) ||
		!strings.Contains(err.Error(), "clientID is required") {
		t.Errorf("empty client ID: got %v, want non-retryable \"clientID is required\"", err)
	}
	if n := srv.listener.count(); n != 0 {
		t.Fatalf("accepted connections = %d, want 0", n)
	}
	if n, m := srv.callCount(), uc.mints.Load(); n != 0 || m != 0 {
		t.Fatalf("calls = %d, token mints = %d, want 0 and 0", n, m)
	}
	client, err := sdk.NewUnaryClient("main.sales.orders", "client-id", "client-secret", zerobus.WithUnaryJSON())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	if n := srv.listener.count(); n != 1 {
		t.Fatalf("accepted connections = %d, want 1", n)
	}
}

func TestUnaryClientSendsBodyAndMetadata(t *testing.T) {
	srv := &unaryServer{}
	sdk, _ := newUnarySDK(t, srv)
	client, err := sdk.NewUnaryClientWithProvider(" main.sales.orders ", &countingProvider{}, zerobus.WithUnaryJSON())
	if err != nil {
		t.Fatal(err)
	}
	if res, err := client.IngestRecords(ctxT(t), recs(`{"id":1}`, `{"id":2}`)); err != nil || res == nil {
		t.Fatalf("IngestRecords = (%v, %v), want a non-nil result", res, err)
	}
	if res, err := client.IngestRecord(ctxT(t), []byte(`{"id":3}`)); err != nil || res == nil {
		t.Fatalf("IngestRecord = (%v, %v), want a non-nil result", res, err)
	}
	calls := srv.recordedCalls()
	if len(calls) != 2 {
		t.Fatalf("calls = %d, want 2", len(calls))
	}
	for i, body := range []string{`[{"id":1},{"id":2}]`, `[{"id":3}]`} {
		c := calls[i]
		if c.reqTable != "main.sales.orders" || c.table != "main.sales.orders" || c.auth != "Bearer t" || string(c.body) != body {
			t.Errorf("call %d = %+v, want the trimmed table and body %s", i, c, body)
		}
	}
}

func TestUnaryClientEmptyBatchSendsNothing(t *testing.T) {
	srv := &unaryServer{}
	client, _, provider := newUnary(t, srv)
	if res, err := client.IngestRecords(ctxT(t), nil); err != nil || res == nil {
		t.Fatalf("got (%v, %v), want a non-nil result", res, err)
	}
	if n := srv.callCount(); n != 0 || provider.gets.Load() != 0 {
		t.Fatalf("calls = %d, fetches = %d, want 0", n, provider.gets.Load())
	}
}

// The typed cause of a rejected batch: errors.As finds the kind and the bad
// record's index, the message is unchanged, and nothing reached the server.
func TestUnaryClientValidationError(t *testing.T) {
	for _, tc := range []struct {
		name        string
		records     [][]byte
		single      bool // call IngestRecord with records[0]
		opts        []zerobus.UnaryOption
		kind        zerobus.ValidationKind
		recordIndex int
		want        string
	}{
		{
			name:    "not an object",
			records: recs(`{"id":1}`, `[2]`),
			kind:    zerobus.ValidationNotJSONObject, recordIndex: 1,
			want: `zerobus: IngestRecords: record 1 is not a single JSON object: it does not start with '{'`,
		},
		{
			name:    "two objects in one record",
			records: recs(`{"a":1},{"a":2}`),
			kind:    zerobus.ValidationNotJSONObject, recordIndex: 0,
			want: "zerobus: IngestRecords: record 0 is not a single JSON object: invalid character ',' after top-level value",
		},
		{
			name:    "invalid UTF-8",
			records: [][]byte{[]byte(`{}`), []byte("{\"a\":\"\xff\"}")},
			kind:    zerobus.ValidationInvalidUTF8, recordIndex: 1,
			want: "zerobus: IngestRecords: record 1 is not valid UTF-8",
		},
		{
			name:    "payload too large",
			records: recs(`{}`, `{}`),
			opts:    []zerobus.UnaryOption{zerobus.WithUnaryMaxPayloadBytes(6)},
			kind:    zerobus.ValidationPayloadTooLarge, recordIndex: 1,
			want: "zerobus: IngestRecords: ingest payload too large: 7 bytes (the records joined into a JSON array) exceeds the configured limit of 6 bytes",
		},
		{
			name:    "payload too large, crossing record 1 of 4",
			records: recs(`{}`, `{}`, `{}`, `{}`),
			opts:    []zerobus.UnaryOption{zerobus.WithUnaryMaxPayloadBytes(6)},
			kind:    zerobus.ValidationPayloadTooLarge, recordIndex: 1,
			want: "zerobus: IngestRecords: ingest payload too large: 13 bytes (the records joined into a JSON array) exceeds the configured limit of 6 bytes",
		},
		{
			name: "exact limit, third record crosses",
			// Two records fill the limit exactly; the third crosses it.
			records: recs(`{}`, `{}`, `{}`),
			opts:    []zerobus.UnaryOption{zerobus.WithUnaryMaxPayloadBytes(7)},
			kind:    zerobus.ValidationPayloadTooLarge, recordIndex: 2,
			want: "zerobus: IngestRecords: ingest payload too large: 10 bytes (the records joined into a JSON array) exceeds the configured limit of 7 bytes",
		},
		{
			name:    "single record payload too large",
			records: recs(`{}`), single: true,
			opts: []zerobus.UnaryOption{zerobus.WithUnaryMaxPayloadBytes(3)},
			kind: zerobus.ValidationPayloadTooLarge, recordIndex: 0,
			want: "zerobus: IngestRecord: ingest payload too large: 4 bytes (the records joined into a JSON array) exceeds the configured limit of 3 bytes",
		},
		{
			name:    "size checked before UTF-8",
			records: [][]byte{[]byte("\xff"), []byte(`{}`)},
			opts:    []zerobus.UnaryOption{zerobus.WithUnaryMaxPayloadBytes(4)},
			kind:    zerobus.ValidationPayloadTooLarge, recordIndex: 1,
			want: "zerobus: IngestRecords: ingest payload too large: 6 bytes (the records joined into a JSON array) exceeds the configured limit of 4 bytes",
		},
		{
			name: "first bad record wins",
			// The first bad record wins.
			records: [][]byte{[]byte("{\"a\":\"\xff\"}"), []byte(`{}`), []byte(`[3]`)},
			kind:    zerobus.ValidationInvalidUTF8, recordIndex: 0,
			want: "zerobus: IngestRecords: record 0 is not valid UTF-8",
		},
		{
			name:    "single record not an object",
			records: recs(`[1]`), single: true,
			kind: zerobus.ValidationNotJSONObject, recordIndex: 0,
			want: `zerobus: IngestRecord: record 0 is not a single JSON object: it does not start with '{'`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &unaryServer{}
			client, _, provider := newUnary(t, srv, tc.opts...)
			var res *zerobus.UnaryIngestResult
			var err error
			if tc.single {
				res, err = client.IngestRecord(ctxT(t), tc.records[0])
			} else {
				res, err = client.IngestRecords(ctxT(t), tc.records)
			}
			if err == nil || res != nil {
				t.Fatalf("got (%v, %v), want a nil result and an error", res, err)
			}
			if got := err.Error(); got != tc.want {
				t.Errorf("error = %q, want %q", got, tc.want)
			}
			var ve *zerobus.ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("errors.As(*ValidationError) failed for %v", err)
			}
			if ve.Kind != tc.kind {
				t.Errorf("Kind = %v, want %v", ve.Kind, tc.kind)
			}
			if ve.RecordIndex != tc.recordIndex {
				t.Errorf("RecordIndex = %d, want %d", ve.RecordIndex, tc.recordIndex)
			}
			if zerobus.Retryable(err) {
				t.Errorf("Retryable(err) = true, want false")
			}
			if zerobus.Retryable(ve) {
				t.Errorf("Retryable(ve) = true, want false")
			}
			if wrapped := fmt.Errorf("x: %w", ve); zerobus.Retryable(wrapped) {
				t.Errorf("Retryable(wrapped ve) = true, want false")
			}
			if n, f := srv.callCount(), provider.gets.Load(); n != 0 || f != 0 {
				t.Errorf("calls = %d, want 0; fetches = %d, want 0", n, f)
			}
		})
	}
}

func TestValidationKindString(t *testing.T) {
	for _, tc := range []struct {
		kind zerobus.ValidationKind
		want string
	}{
		{zerobus.ValidationPayloadTooLarge, "ValidationPayloadTooLarge"},
		{zerobus.ValidationInvalidUTF8, "ValidationInvalidUTF8"},
		{zerobus.ValidationNotJSONObject, "ValidationNotJSONObject"},
		{zerobus.ValidationKind(0), "ValidationKind(0)"},
		{zerobus.ValidationKind(99), "ValidationKind(99)"},
	} {
		if got := tc.kind.String(); got != tc.want {
			t.Errorf("ValidationKind(%d).String() = %q, want %q", int(tc.kind), got, tc.want)
		}
	}
}

func TestUnaryClientRetriesRetryableErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opts   []zerobus.UnaryOption
		script []unaryStep
	}{
		{"default retries", nil, steps(codes.Unavailable, codes.Internal)},
		{"math.MaxInt retries", []zerobus.UnaryOption{zerobus.WithUnaryRecoveryRetries(math.MaxInt)}, steps(codes.Unavailable, codes.Internal)},
		{"server deadline", nil, steps(codes.DeadlineExceeded)},
	} {
		srv := &unaryServer{script: tc.script}
		client, _, provider := newUnary(t, srv, tc.opts...)
		if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
		calls := srv.recordedCalls()
		if len(calls) != len(tc.script)+1 || provider.gets.Load() != int64(len(calls)) || provider.invalidates.Load() != 0 {
			t.Errorf("%s: calls = %d, want %d; fetches = %d, want %d; invalidates = %d, want 0", tc.name,
				len(calls), len(tc.script)+1, provider.gets.Load(), len(calls), provider.invalidates.Load())
		}
		for _, call := range calls {
			if string(call.body) != `[{}]` {
				t.Errorf("%s: body=%s", tc.name, call.body)
			}
		}
	}
}

// Every retried InsertRecords attempt is logged, like a stream reconnect:
// the drawn delay, the attempt counts, the retryability and the failure
// class, never the raw error text.
func TestUnaryClientLogsRetriedAttempts(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	srv := &unaryServer{script: steps(codes.Unavailable, codes.OK)}
	sdk, _ := newUnarySDK(t, srv, zerobus.WithLogger(logger))
	client := newUnaryClient(t, sdk, &countingProvider{}, zerobus.WithUnaryRecoveryRetries(2))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	if n := srv.callCount(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
	decoder := json.NewDecoder(&logs)
	var events int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event["msg"] != "retrying InsertRecords" {
			continue
		}
		events++
		if event["table"] != "main.sales.orders" {
			t.Fatalf("event = %v, want the table field", event)
		}
		if got := event["attempt"]; got != float64(1) {
			t.Fatalf("attempt = %v, want 1", got)
		}
		if got := event["max_attempts"]; got != float64(3) {
			t.Fatalf("max_attempts = %v, want 3 (2 retries plus the first attempt)", got)
		}
		if got := event["retryable"]; got != true {
			t.Fatalf("retryable = %v, want true", got)
		}
		if got := event["reason"]; got != "Unavailable" {
			t.Fatalf("reason = %v, want the gRPC code name", got)
		}
		// The drawn delay is at least the 10 ms base backoff the helper sets.
		if backoff, ok := event["backoff_ms"].(float64); !ok || backoff < 10 {
			t.Fatalf("backoff_ms = %v, want the drawn delay of at least 10 ms", event["backoff_ms"])
		}
	}
	if events != 1 {
		t.Fatalf("retry events = %d, want 1", events)
	}
	// The status text is the raw error text; it never reaches the log.
	if strings.Contains(logs.String(), "scripted Unavailable") {
		t.Fatal("log carries the raw status text")
	}
}

// A ResourceExhausted rejection with a RetryInfo hint is waited out for the
// hinted delay, not just the configured base backoff.
func TestUnaryClientWaitsTheRetryInfoDelayOnResourceExhausted(t *testing.T) {
	const hint = 300 * time.Millisecond
	srv := &unaryServer{script: []unaryStep{
		{code: codes.ResourceExhausted, retryAfter: hint},
		{code: codes.OK},
	}}
	client, _, _ := newUnary(t, srv, zerobus.WithUnaryRecoveryRetries(1))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	if n := srv.callCount(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
	calls := srv.recordedCalls()
	gap := calls[1].at.Sub(calls[0].at)
	if gap < hint {
		t.Fatalf("second call came %v after the first, want at least the %v RetryInfo delay", gap, hint)
	}
	if gap >= 5*time.Second {
		t.Fatalf("second call came %v after the first, want under 5 s", gap)
	}
}

// A RetryInfo hint on a code other than ResourceExhausted is ignored: the wait
// is the jittered base backoff (10 ms here), not the hinted delay.
func TestUnaryClientIgnoresRetryInfoOnOtherCodes(t *testing.T) {
	srv := &unaryServer{script: []unaryStep{
		{code: codes.Unavailable, retryAfter: time.Hour},
		{code: codes.OK},
	}}
	client, _, _ := newUnary(t, srv, zerobus.WithUnaryRecoveryRetries(1))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	if n := srv.callCount(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
	calls := srv.recordedCalls()
	gap := calls[1].at.Sub(calls[0].at)
	if gap >= time.Second {
		t.Fatalf("second call came %v after the first, want the 10 ms base backoff, under 1 s", gap)
	}
}

func TestUnaryClientStopsWhenNoRetryIsLeft(t *testing.T) {
	recoveryOff := zerobus.WithUnaryRecovery(zerobus.RecoveryDisabled)
	retries := zerobus.WithUnaryRecoveryRetries
	for _, tc := range []struct {
		name            string
		opt             zerobus.UnaryOption
		script          []unaryStep // One call per step; the last one is returned.
		wantRetryable   bool
		wantInvalidates int64
	}{
		{"2 retries", retries(2), steps(codes.Unavailable, codes.Unavailable, codes.Unavailable), true, 0},
		{"auth retry spends the budget", retries(1), steps(codes.Unauthenticated, codes.Unavailable), true, 1},
		{"terminal status", nil, steps(codes.InvalidArgument), false, 0},
		{"not found", nil, steps(codes.NotFound), false, 0},
		{"out of range", nil, steps(codes.OutOfRange), false, 0},
		{"unimplemented", nil, steps(codes.Unimplemented), false, 0},
		{"permission denied then unavailable", retries(1), steps(codes.PermissionDenied, codes.Unavailable), true, 1},
		{"recovery off", recoveryOff, steps(codes.Unavailable), true, 0},
		{"recovery off, auth rejected", recoveryOff, steps(codes.Unauthenticated), false, 1},
		{"0 retries, auth rejected", retries(0), steps(codes.Unauthenticated), false, 1},
		// Server statuses before the attempt deadline are not attempt timeouts.
		{"0 retries, server DeadlineExceeded", retries(0), steps(codes.DeadlineExceeded), true, 0},
		{"0 retries, server Canceled", retries(0), steps(codes.Canceled), true, 0},
		// With no retry left, the hint must not be waited out.
		{"0 retries, RetryInfo hint", retries(0),
			[]unaryStep{{code: codes.ResourceExhausted, retryAfter: time.Hour}}, true, 0},
	} {
		srv := &unaryServer{script: tc.script}
		opts := []zerobus.UnaryOption{tc.opt}
		if !tc.wantRetryable {
			opts = append(opts, zerobus.WithUnaryRecoveryBackoff(time.Hour))
		}
		client, _, provider := newUnary(t, srv, opts...)
		start := time.Now()
		res, err := client.IngestRecords(ctxT(t), recs(`{}`))
		// A wrongful retry waits out the 1 h backoff until ctxT ends (10 s), so this bound catches it.
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Errorf("%s: waited %v, want no backoff", tc.name, elapsed)
		}
		want := tc.script[len(tc.script)-1].code
		if res != nil || status.Code(err) != want || zerobus.Retryable(err) != tc.wantRetryable ||
			strings.Contains(err.Error(), "attempt timed out") {
			t.Errorf("%s: got (%v, %v), want a nil result, %v, and retryable = %v", tc.name, res, err, want, tc.wantRetryable)
		}
		if n, inv := srv.callCount(), provider.invalidates.Load(); n != len(tc.script) || inv != tc.wantInvalidates {
			t.Errorf("%s: calls = %d, want %d; invalidates = %d, want %d", tc.name, n, len(tc.script), inv, tc.wantInvalidates)
		}
	}
}

func TestUnaryClientAuthRejectionInvalidatesAndRetriesOnce(t *testing.T) {
	srv := &unaryServer{script: steps(codes.Unauthenticated)}
	sdk, _ := newUnarySDK(t, srv)
	provider := &countingProvider{generation: true}
	client := newUnaryClient(t, sdk, provider)
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	if n := srv.callCount(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
	if n := provider.invalidates.Load(); n != 1 {
		t.Fatalf("invalidates = %d, want 1", n)
	}

	calls := srv.recordedCalls()
	if provider.gets.Load() != 2 || calls[0].auth != "Bearer token-0" || calls[1].auth != "Bearer token-1" {
		t.Fatalf("fetches = %d, want 2; auth = %q and %q, want %q and %q",
			provider.gets.Load(), calls[0].auth, calls[1].auth, "Bearer token-0", "Bearer token-1")
	}

	// A second auth rejection in the same call is terminal.
	srv2 := &unaryServer{script: steps(codes.Unauthenticated, codes.PermissionDenied)}
	client2, _, provider2 := newUnary(t, srv2)
	_, err := client2.IngestRecords(ctxT(t), recs(`{}`))
	if status.Code(err) != codes.PermissionDenied || zerobus.Retryable(err) {
		t.Fatalf("got %v, want terminal PermissionDenied", err)
	}
	if n := srv2.callCount(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
	if n := provider2.invalidates.Load(); n != 2 {
		t.Fatalf("invalidates = %d, want 2", n)
	}
}

// An older attempt's auth rejection arrives after a newer call has re-minted
// the token. Only the token the older attempt sent may be dropped.
func TestUnaryClientLateAuthRejectionKeepsNewerToken(t *testing.T) {
	uc, mints := newTokenEndpoint(t, http.StatusOK, 3600)
	arrived := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCall := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseCall)
	// Call 1 (older attempt) is held, then rejected. Call 2 (newer call) is
	// rejected, its retry (call 3) succeeds, and the older call's retry (call 4)
	// succeeds.
	srv := &unaryServer{
		script: steps(codes.Unauthenticated, codes.Unauthenticated),
		hold: func(n int) {
			if n == 1 {
				close(arrived)
				<-release
			}
		},
	}
	dial, _ := startUnaryServer(t, srv)
	sdk, err := zerobus.NewWithDial(dial, "https://ws.zerobus.databricks.com", uc.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })
	client, err := sdk.NewUnaryClient("main.sales.orders", "client-id", "client-secret",
		zerobus.WithUnaryJSON(), zerobus.WithUnaryRecoveryBackoff(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	older := make(chan error, 1)
	go func() {
		_, err := client.IngestRecords(ctxT(t), recs(`{}`))
		older <- err
	}()
	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("older attempt never reached the server")
	}

	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatalf("newer call: %v", err)
	}
	releaseCall()
	if err := <-older; err != nil {
		t.Fatalf("older call: %v", err)
	}

	if n := mints.Load(); n != 2 {
		t.Fatalf("token mints = %d, want 2", n)
	}
	want := []string{"Bearer tok-1", "Bearer tok-1", "Bearer tok-2", "Bearer tok-2"}
	calls := srv.recordedCalls()
	if len(calls) != len(want) {
		t.Fatalf("calls = %d, want %d", len(calls), len(want))
	}
	for i, c := range calls {
		if c.auth != want[i] {
			t.Errorf("call %d authorization = %q, want %q", i+1, c.auth, want[i])
		}
	}
}

func TestUnaryClientAttemptTimeoutIsRetried(t *testing.T) {
	srv := &unaryServer{block: true}
	client, _, _ := newUnary(t, srv,
		zerobus.WithUnaryLackOfAckTimeout(100*time.Millisecond),
		zerobus.WithUnaryRecoveryRetries(1))
	_, err := client.IngestRecords(ctxT(t), recs(`{}`))
	if err == nil || !zerobus.Retryable(err) || !strings.Contains(err.Error(), "attempt timed out after 100 ms") {
		t.Fatalf("got %v, want a retryable attempt timeout", err)
	}
	if n := srv.callCount(); n != 2 {
		t.Fatalf("calls = %d, want 2", n)
	}
	if code := status.Code(err); code != codes.DeadlineExceeded {
		t.Errorf("status code = %v, want DeadlineExceeded", code)
	}
}

func TestUnaryClientAttemptTimeoutIncludesTheHeaderFetch(t *testing.T) {
	srv := &unaryServer{}
	sdk, _ := newUnarySDK(t, srv)
	provider := &countingProvider{block: true}
	client := newUnaryClient(t, sdk, provider,
		zerobus.WithUnaryLackOfAckTimeout(100*time.Millisecond),
		zerobus.WithUnaryRecoveryRetries(0))
	_, err := client.IngestRecords(ctxT(t), recs(`{}`))
	if err == nil || !zerobus.Retryable(err) || !strings.Contains(err.Error(), "attempt timed out after 100 ms") {
		t.Fatalf("got %v, want a retryable attempt timeout", err)
	}
	if n := srv.callCount(); n != 0 {
		t.Fatalf("calls = %d, want 0", n)
	}

	// The header fetch gets half the attempt, so a served cached token leaves time for the call.
	// 2 s, so setup under load cannot use up the header budget.
	client = newUnaryClient(t, sdk, &countingProvider{block: true, blockServes: true}, zerobus.WithUnaryLackOfAckTimeout(2*time.Second))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil || srv.callCount() != 1 {
		t.Fatalf("slow refresh with a cached token: got %v and %d calls, want success in 1 call", err, srv.callCount())
	}
}

func TestUnaryClientErrorAtTheAttemptDeadlineKeepsItsClass(t *testing.T) {
	for _, tc := range []struct {
		err                       error
		wantGets, wantInvalidates int64
	}{
		{status.Error(codes.InvalidArgument, "bad"), 1, 0},
		// One auth retry, then the second rejection is terminal.
		{status.Error(codes.Unauthenticated, "denied"), 2, 2},
		{nonRetryableErr{context.DeadlineExceeded}, 1, 0},
	} {
		srv := &unaryServer{}
		sdk, _ := newUnarySDK(t, srv)
		provider := &countingProvider{block: true, blockErr: tc.err}
		client := newUnaryClient(t, sdk, provider, zerobus.WithUnaryLackOfAckTimeout(100*time.Millisecond))
		_, err := client.IngestRecords(ctxT(t), recs(`{}`))
		if !errors.Is(err, tc.err) || zerobus.Retryable(err) || strings.Contains(err.Error(), "attempt timed out") {
			t.Errorf("%v: got %v, want it terminal, not an attempt timeout", tc.err, err)
		}
		if g, inv := provider.gets.Load(), provider.invalidates.Load(); g != tc.wantGets || inv != tc.wantInvalidates {
			t.Errorf("%v: fetches = %d, invalidates = %d, want %d and %d", tc.err, g, inv, tc.wantGets, tc.wantInvalidates)
		}
	}
}

func TestUnaryClientErrorAfterTheAttemptDeadlineKeepsItsClass(t *testing.T) {
	srv := &unaryServer{}
	sdk, _ := newUnarySDK(t, srv)
	// The provider answers after the full attempt deadline, so the error is
	// classified once the deadline has passed.
	provider := &countingProvider{blockFor: 150 * time.Millisecond, blockErr: status.Error(codes.InvalidArgument, "bad")}
	client := newUnaryClient(t, sdk, provider, zerobus.WithUnaryLackOfAckTimeout(100*time.Millisecond))
	_, err := client.IngestRecords(ctxT(t), recs(`{}`))
	if status.Code(err) != codes.InvalidArgument || zerobus.Retryable(err) || strings.Contains(err.Error(), "attempt timed out") {
		t.Fatalf("got %v, want terminal InvalidArgument, not an attempt timeout", err)
	}
	if n, f := srv.callCount(), provider.gets.Load(); n != 0 || f != 1 {
		t.Fatalf("calls = %d, want 0; fetches = %d, want 1", n, f)
	}
}

func TestUnaryClientSlowHeadersDoNotExtendTheAttemptDeadline(t *testing.T) {
	// The headers take the whole header budget, and the server answers later
	// than the attempt deadline but before a fresh RPC timeout would end. The
	// attempt must still time out on the original deadline.
	srv := &unaryServer{script: []unaryStep{{delay: 750 * time.Millisecond}}}
	sdk, _ := newUnarySDK(t, srv)
	provider := &countingProvider{block: true, blockServes: true}
	client := newUnaryClient(t, sdk, provider,
		zerobus.WithUnaryLackOfAckTimeout(time.Second), zerobus.WithUnaryRecoveryRetries(0))
	_, err := client.IngestRecords(ctxT(t), recs(`{}`))
	if err == nil || !zerobus.Retryable(err) || !strings.Contains(err.Error(), "attempt timed out after 1000 ms") {
		t.Fatalf("got %v, want a retryable attempt timeout on the original deadline", err)
	}
	if n, f := srv.callCount(), provider.gets.Load(); n != 1 || f != 1 {
		t.Fatalf("calls = %d, want 1; fetches = %d, want 1", n, f)
	}
}

func TestUnaryClientCallerDeadlineStopsTheCall(t *testing.T) {
	for _, tc := range []struct {
		name     string
		srv      *unaryServer
		lastCode codes.Code
	}{
		{"in backoff", &unaryServer{script: steps(codes.Unavailable)}, codes.Unavailable},
		{"in an attempt", &unaryServer{block: true}, codes.DeadlineExceeded},
	} {
		client, _, _ := newUnary(t, tc.srv,
			zerobus.WithUnaryRecoveryBackoff(time.Hour),
			zerobus.WithUnaryLackOfAckTimeout(time.Hour))
		// The first call dials and fetches headers, so the deadline leaves it time to reach the server.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := client.IngestRecords(ctx, recs(`{}`))
		cancel()
		// The error keeps both causes: the caller's deadline and the last attempt's status.
		if !errors.Is(err, context.DeadlineExceeded) || status.Code(err) != tc.lastCode || zerobus.Retryable(err) ||
			strings.Contains(err.Error(), "attempt timed out") {
			t.Errorf("%s: got %v, want non-retryable caller deadline with last status %v", tc.name, err, tc.lastCode)
		}
		if n := tc.srv.callCount(); n != 1 {
			t.Errorf("%s: calls = %d, want 1", tc.name, n)
		}
	}
}

func TestUnaryClientFailsAfterSDKClose(t *testing.T) {
	srv := &unaryServer{}
	client, sdk, _ := newUnary(t, srv)
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := client.IngestRecords(ctxT(t), recs(`{}`))
	if err == nil || zerobus.Retryable(err) || !strings.Contains(err.Error(), "SDK is closed") {
		t.Fatalf("got %v, want non-retryable SDK closed", err)
	}
	if _, err := sdk.NewUnaryClientWithProvider("main.sales.orders", &countingProvider{}, zerobus.WithUnaryJSON()); err == nil {
		t.Fatal("NewUnaryClientWithProvider after Close: expected an error")
	}
}

func TestUnaryClientSDKCloseStopsACallWithoutRetry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		srv       *unaryServer
		provider  *countingProvider
		retries   int
		wantCalls int
	}{
		// 0 retries: the in-flight Canceled status must not leak as retryable.
		{"in flight", &unaryServer{block: true, peers: make(chan string, 1)}, &countingProvider{}, 0, 1},
		{"in backoff", &unaryServer{}, &countingProvider{first: make(chan struct{}), failFirst: true}, 1, 0},
		{"in header fetch", &unaryServer{}, &countingProvider{first: make(chan struct{}), block: true}, 0, 0},
	} {
		sdk, _ := newUnarySDK(t, tc.srv)
		client := newUnaryClient(t, sdk, tc.provider,
			zerobus.WithUnaryRecoveryBackoff(time.Hour), zerobus.WithUnaryRecoveryRetries(tc.retries))
		errc := make(chan error, 1)
		go func() {
			_, err := client.IngestRecords(ctxT(t), recs(`{}`))
			errc <- err
		}()
		if tc.srv.peers != nil {
			<-tc.srv.peers
		} else {
			<-tc.provider.first
		}
		_ = sdk.Close()
		// A backoff or header fetch that Close does not end runs into the 10 s ctxT deadline.
		err := <-errc
		if err == nil || zerobus.Retryable(err) || !strings.Contains(err.Error(), "SDK is closed") {
			t.Errorf("%s: got %v, want non-retryable SDK closed", tc.name, err)
		}
		if n := tc.srv.callCount(); n != tc.wantCalls {
			t.Errorf("%s: calls = %d, want %d", tc.name, n, tc.wantCalls)
		}
	}
}

func TestUnaryConnectionIsDialedOnceAndNeverSharedWithStreams(t *testing.T) {
	for _, perStream := range []bool{true, false} {
		srv := &unaryServer{
			echoServer: echoServer{streamID: "unary-conn-test", peers: make(chan string, 4)},
			peers:      make(chan string, 4),
		}
		sdk, dials := newUnarySDK(t, srv, zerobus.WithConnectionPerStream(perStream))
		provider := &countingProvider{}
		st, err := sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders", provider,
			zerobus.WithJSON(), zerobus.WithWaitForReady())
		if err != nil {
			t.Fatal(err)
		}
		streamPeer := <-srv.echoServer.peers
		dialsBefore := dials.Load()

		var unaryPeers []string
		for i := 0; i < 2; i++ {
			client, err := sdk.NewUnaryClientWithProvider("main.sales.orders", provider, zerobus.WithUnaryJSON())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
				t.Fatal(err)
			}
			unaryPeers = append(unaryPeers, <-srv.peers)
		}
		if got := dials.Load() - dialsBefore; got != 1 {
			t.Errorf("perStream=%v: unary dials = %d, want 1", perStream, got)
		}
		if unaryPeers[0] != unaryPeers[1] {
			t.Errorf("perStream=%v: unary clients used %v, want one shared connection", perStream, unaryPeers)
		}
		if unaryPeers[0] == streamPeer {
			t.Errorf("perStream=%v: unary call shared the stream connection %s", perStream, streamPeer)
		}
		_ = st.Close()
		_ = sdk.Close()
	}
}

func TestUnaryClientProviderHeadersAndUserAgent(t *testing.T) {
	certServer := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer certServer.Close()
	cert := certServer.TLS.Certificates[0]
	roots := x509.NewCertPool()
	roots.AddCert(certServer.Certificate())
	srv := &unaryServer{}
	startUnaryServer(t, srv, grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	sdk, err := zerobus.New("https://"+srv.listener.Addr().String(), "https://workspace",
		zerobus.WithTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
		zerobus.WithApplicationName("app"),
		zerobus.WithProducerID("orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	client := newUnaryClient(t, sdk, &countingProvider{})
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	calls := srv.recordedCalls()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	ua := calls[0].md.Get("user-agent")
	if got := calls[0].md.Get("x-tenant"); !reflect.DeepEqual(got, []string{"tenant"}) {
		t.Errorf("x-tenant = %v, want [tenant]", got)
	}
	// Unary calls send the same user-agent as streams.
	want := zerobus.UserAgentPrefix + " producer/orders app"
	if len(ua) != 1 || !strings.HasPrefix(ua[0], want) {
		t.Errorf("user-agent = %v, want one value starting with %q", ua, want)
	}
	if len(ua) == 1 && !strings.HasPrefix(ua[0], "zerobus-sdk-go-purego/") {
		t.Errorf("user-agent = %q, want prefix zerobus-sdk-go-purego/", ua[0])
	}
}

type invalidBinaryProvider struct{ gets atomic.Int64 }

func (p *invalidBinaryProvider) GetHeaders(context.Context, string) (map[string]string, error) {
	p.gets.Add(1)
	return map[string]string{"x-test-bin": "secret!"}, nil
}

func (*invalidBinaryProvider) Invalidate(context.Context, string) {}

func TestInvalidBinaryProviderHeaderIsNotRetried(t *testing.T) {
	for _, method := range []string{"stream", "unary"} {
		t.Run(method, func(t *testing.T) {
			srv := &unaryServer{}
			sdk, _ := newUnarySDK(t, srv)
			provider := &invalidBinaryProvider{}
			var err error
			if method == "stream" {
				_, err = sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders", provider,
					zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(2),
					zerobus.WithRecoveryBackoff(10*time.Millisecond))
			} else {
				client, createErr := sdk.NewUnaryClientWithProvider("main.sales.orders", provider,
					zerobus.WithUnaryJSON(), zerobus.WithUnaryRecoveryRetries(2), zerobus.WithUnaryRecoveryBackoff(10*time.Millisecond))
				if createErr != nil {
					t.Fatal(createErr)
				}
				_, err = client.IngestRecords(ctxT(t), recs(`{}`))
			}
			const want = `transport: open "main.sales.orders": header "x-test-bin" is not valid base64`
			if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "secret!") {
				t.Fatalf("error = %v, want %q without the value", err, want)
			}
			if zerobus.Retryable(err) || provider.gets.Load() != 1 || srv.callCount() != 0 {
				t.Fatalf("retryable = %v, provider calls = %d, server unary calls = %d; want false, 1, 0", zerobus.Retryable(err), provider.gets.Load(), srv.callCount())
			}
		})
	}
}

func TestUnaryClientInvalidProviderHeaderSendsNothing(t *testing.T) {
	srv := &unaryServer{}
	sdk, _ := newUnarySDK(t, srv)
	provider := &countingProvider{invalidHeader: true}
	client := newUnaryClient(t, sdk, provider, zerobus.WithUnaryRecoveryRetries(2))
	// Invalid headers have the wrong retry classification; see databricks/zerobus-sdk#1150.
	// The SDK's own check must reject the header, not gRPC.
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err == nil ||
		!strings.Contains(err.Error(), "contains invalid value characters") {
		t.Fatalf("got %v, want the SDK's invalid-header rejection", err)
	}
	if srv.callCount() != 0 || provider.gets.Load() < 1 {
		t.Fatalf("calls = %d, want 0; fetches = %d, want at least 1", srv.callCount(), provider.gets.Load())
	}
}

func TestUnaryClientPayloadLimitAllowsExactSize(t *testing.T) {
	srv := &unaryServer{}
	client, _, _ := newUnary(t, srv, zerobus.WithUnaryMaxPayloadBytes(7))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`, `{}`)); err != nil {
		t.Fatal(err)
	}
	if srv.callCount() != 1 {
		t.Fatalf("calls = %d, want 1", srv.callCount())
	}
}

func TestUnaryClientRetryBudgetsResetForEachCall(t *testing.T) {
	for _, tc := range []struct {
		name        string
		script      []unaryStep
		retries     int
		calls       int // IngestRecords calls made in order on one client.
		invalidates int64
	}{
		{"transient", steps(codes.Unavailable, codes.OK, codes.Unavailable, codes.OK), 1, 2, 0},
		{"auth", steps(codes.Unauthenticated, codes.OK, codes.Unauthenticated, codes.OK), 1, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &unaryServer{script: tc.script}
			client, _, provider := newUnary(t, srv, zerobus.WithUnaryRecoveryRetries(tc.retries))
			for i := 0; i < tc.calls; i++ {
				if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
					t.Fatal(err)
				}
			}
			if srv.callCount() != len(tc.script) || provider.invalidates.Load() != tc.invalidates {
				t.Fatalf("calls = %d, want %d; invalidates = %d, want %d",
					srv.callCount(), len(tc.script), provider.invalidates.Load(), tc.invalidates)
			}
		})
	}
}

func TestUnaryClientRetriesProviderErrors(t *testing.T) {
	failure := errors.New("provider failed")
	for _, tc := range []struct {
		name        string
		always      bool
		gets, calls int
	}{{"exhausted", true, 3, 0}, {"recovers", false, 2, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &unaryServer{}
			sdk, _ := newUnarySDK(t, srv)
			provider := &countingProvider{first: make(chan struct{}), failFirst: true, failAlways: tc.always, failure: failure}
			client := newUnaryClient(t, sdk, provider, zerobus.WithUnaryRecoveryRetries(2))
			_, err := client.IngestRecords(ctxT(t), recs(`{}`))
			if tc.always && (!errors.Is(err, failure) || !zerobus.Retryable(err)) {
				t.Fatalf("got %v, want retryable provider error", err)
			}
			if !tc.always && err != nil {
				t.Fatal(err)
			}
			if provider.gets.Load() != int64(tc.gets) || srv.callCount() != tc.calls || provider.invalidates.Load() != 0 {
				t.Fatalf("fetches = %d, want %d; calls = %d, want %d; invalidates = %d, want 0",
					provider.gets.Load(), tc.gets, srv.callCount(), tc.calls, provider.invalidates.Load())
			}
		})
	}
}

type countingRoundTripper struct {
	count atomic.Int64
	base  http.RoundTripper
}

func (r *countingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	r.count.Add(1)
	return r.base.RoundTrip(req)
}

func TestUnaryClientOAuthCacheAndRejection(t *testing.T) {
	uc := &ucTokenServer{}
	ucSrv := httptest.NewServer(uc)
	defer ucSrv.Close()
	srv := &unaryServer{}
	roundTripper := &countingRoundTripper{base: http.DefaultTransport}
	dial, _ := startUnaryServer(t, srv)
	sdk, err := zerobus.NewWithDial(dial, "https://workspace.example", ucSrv.URL,
		zerobus.WithHTTPClient(&http.Client{Transport: roundTripper}))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	var clients []*zerobus.UnaryClient
	for i := 0; i < 2; i++ {
		client, err := sdk.NewUnaryClient("main.sales.orders", "id", "secret",
			zerobus.WithUnaryJSON(), zerobus.WithUnaryRecoveryBackoff(10*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		clients = append(clients, client)
		if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	if uc.mints.Load() != 1 || roundTripper.count.Load() != 1 {
		t.Fatalf("mints = %d, want 1; requests = %d, want 1", uc.mints.Load(), roundTripper.count.Load())
	}
	srv.mu.Lock()
	srv.script = steps(codes.Unauthenticated)
	srv.mu.Unlock()
	if _, err := clients[0].IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	if uc.mints.Load() != 2 || roundTripper.count.Load() != 2 {
		t.Fatalf("mints = %d, want 2; requests = %d, want 2", uc.mints.Load(), roundTripper.count.Load())
	}
}

func TestUnaryClientAttemptTimeoutAndDelayedResponses(t *testing.T) {
	t.Run("timeout", func(t *testing.T) {
		srv := &unaryServer{block: true}
		client, _, _ := newUnary(t, srv, zerobus.WithUnaryLackOfAckTimeout(100*time.Millisecond), zerobus.WithUnaryRecoveryRetries(0))
		start := time.Now()
		_, err := client.IngestRecords(ctxT(t), recs(`{}`))
		if err == nil || !zerobus.Retryable(err) || time.Since(start) < 100*time.Millisecond || srv.callCount() != 1 {
			t.Fatalf("got %v after %v in %d calls, want a retryable timeout after at least 100 ms in 1 call",
				err, time.Since(start), srv.callCount())
		}
	})
	t.Run("retry", func(t *testing.T) {
		srv := &unaryServer{script: []unaryStep{{delay: time.Second}, {}}}
		client, _, provider := newUnary(t, srv, zerobus.WithUnaryLackOfAckTimeout(100*time.Millisecond), zerobus.WithUnaryRecoveryRetries(1))
		if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
			t.Fatal(err)
		}
		if srv.callCount() != 2 || provider.gets.Load() != 2 || provider.invalidates.Load() != 0 {
			t.Fatalf("calls = %d, want 2; fetches = %d, want 2; invalidates = %d, want 0",
				srv.callCount(), provider.gets.Load(), provider.invalidates.Load())
		}
	})
	t.Run("within timeout", func(t *testing.T) {
		srv := &unaryServer{script: []unaryStep{{delay: 50 * time.Millisecond}}}
		client, _, _ := newUnary(t, srv, zerobus.WithUnaryLackOfAckTimeout(5*time.Second), zerobus.WithUnaryRecoveryRetries(0))
		start := time.Now()
		_, err := client.IngestRecords(ctxT(t), recs(`{}`))
		if elapsed := time.Since(start); err != nil || srv.callCount() != 1 || elapsed < 50*time.Millisecond {
			t.Fatalf("got %v in %d calls after %v, want success in 1 call after at least 50 ms",
				err, srv.callCount(), elapsed)
		}
	})
}

func TestUnaryClientUnreachableServer(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	dial := func() (*transport.Conn, error) {
		return transport.Dial(address, transport.WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())))
	}
	sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://workspace")
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	client := newUnaryClient(t, sdk, &countingProvider{}, zerobus.WithUnaryRecoveryRetries(0))
	_, err = client.IngestRecords(ctxT(t), recs(`{}`))
	if status.Code(err) != codes.Unavailable || !zerobus.Retryable(err) {
		t.Fatalf("got %v, want retryable Unavailable", err)
	}
}

func TestUnaryClientSeparateSDKConnections(t *testing.T) {
	srv := &unaryServer{}
	dial, _ := startUnaryServer(t, srv)
	for i := 0; i < 2; i++ {
		sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://workspace")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sdk.Close() })
		client := newUnaryClient(t, sdk, &countingProvider{})
		if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	calls := srv.recordedCalls()
	if srv.listener.count() != 2 || len(calls) != 2 || calls[0].peer == calls[1].peer || calls[0].peer == "" || calls[1].peer == "" {
		t.Fatalf("connections = %d, want 2; calls = %+v, want 2 with distinct peers", srv.listener.count(), calls)
	}
}

func TestUnaryClientReconnectsAfterConnectionClose(t *testing.T) {
	srv := &unaryServer{}
	client, _, _ := newUnary(t, srv, zerobus.WithUnaryRecoveryRetries(3))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	srv.listener.closeConnections()
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	if n := srv.listener.count(); n != 2 {
		t.Fatalf("connections = %d, want 2", n)
	}
}

func TestUnaryClientRetryBackoffBetweenAttempts(t *testing.T) {
	const backoff = 200 * time.Millisecond
	srv := &unaryServer{script: steps(codes.Unavailable, codes.Unavailable, codes.Unavailable)}
	client, _, _ := newUnary(t, srv, zerobus.WithUnaryRecoveryRetries(3), zerobus.WithUnaryRecoveryBackoff(backoff))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	calls := srv.recordedCalls()
	if len(calls) != 4 {
		t.Fatalf("calls = %d, want 4", len(calls))
	}
	for i := 1; i < len(calls); i++ {
		if gap := calls[i].at.Sub(calls[i-1].at); gap < backoff {
			t.Errorf("gap %d = %v, want at least %v", i, gap, backoff)
		}
	}
}

func TestUnaryClientConcurrentCallsArriveIntact(t *testing.T) {
	srv := &unaryServer{}
	sdk, _ := newUnarySDK(t, srv)
	tables := []string{"main.sales.a", "main.sales.b"}
	clients := []*zerobus.UnaryClient{
		newUnaryClientForTable(t, sdk, tables[0], &countingProvider{}),
		newUnaryClientForTable(t, sdk, tables[1], &countingProvider{}),
	}
	expected := make(map[string]string)
	errs := make(chan error, 64)
	ctx := ctxT(t)
	for i := 0; i < 64; i++ {
		record := fmt.Sprintf(`{"id":%d}`, i)
		expected["["+record+"]"] = tables[i%2]
		go func(client *zerobus.UnaryClient, record string) {
			_, err := client.IngestRecords(ctx, recs(record))
			errs <- err
		}(clients[i%2], record)
	}
	for i := 0; i < 64; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	calls := srv.recordedCalls()
	if len(calls) != 64 || srv.listener.count() != 1 {
		t.Fatalf("calls = %d, want 64; connections = %d, want 1", len(calls), srv.listener.count())
	}
	for _, call := range calls {
		body := string(call.body)
		table, ok := expected[body]
		if !ok || table != call.reqTable || table != call.table {
			t.Errorf("unexpected body/table pairing: %+v", call)
		}
		delete(expected, body)
	}
	if len(expected) != 0 {
		t.Errorf("missing bodies: %v", expected)
	}
}

func TestUnaryClientConcurrentCallsRunInParallel(t *testing.T) {
	srv := &unaryServer{gate: make(chan struct{}), entered: make(chan struct{}, 2)}
	client, _, _ := newUnary(t, srv)
	ctx := ctxT(t)
	first := make(chan error, 1)
	go func() { _, err := client.IngestRecords(ctx, recs(`{"id":1}`)); first <- err }()
	select {
	case <-srv.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second := make(chan error, 1)
	go func() { _, err := client.IngestRecords(ctx, recs(`{"id":2}`)); second <- err }()
	select {
	case err := <-second:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-first:
		t.Fatalf("first call ended before release: %v", err)
	default:
	}
	close(srv.gate)
	select {
	case err := <-first:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestUnaryClientBackoffDoesNotDelayAnotherClient(t *testing.T) {
	srv := &unaryServer{scripts: map[string][]unaryStep{"main.sales.a": steps(codes.Unavailable)}, replied: make(chan struct{}, 2)}
	sdk, _ := newUnarySDK(t, srv)
	a := newUnaryClientForTable(t, sdk, "main.sales.a", &countingProvider{}, zerobus.WithUnaryRecoveryBackoff(time.Hour))
	b := newUnaryClientForTable(t, sdk, "main.sales.b", &countingProvider{})
	ctx, cancel := context.WithCancel(ctxT(t))
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := a.IngestRecords(ctx, recs(`{}`)); result <- err }()
	// Wait until the server is returning A's Unavailable reply, not its
	// arrival, so A is about to back off when B is sent.
	select {
	case <-srv.replied:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := b.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		t.Fatalf("first call ended early: %v", err)
	default:
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || zerobus.Retryable(err) {
			t.Fatalf("got %v, want terminal context.Canceled", err)
		}
	case <-ctxT(t).Done():
		t.Fatal("call did not stop")
	}
}

func TestUnaryClientConcurrentCallsHaveIndependentRetryBudgets(t *testing.T) {
	bodies := []string{`[{"id":1}]`, `[{"id":2}]`}
	srv := &unaryServer{keyByBody: true, barrier: make(chan struct{}), scripts: map[string][]unaryStep{
		bodies[0]: steps(codes.Unavailable, codes.Unavailable), bodies[1]: steps(codes.Unavailable, codes.Unavailable),
	}}
	client, _, _ := newUnary(t, srv, zerobus.WithUnaryRecoveryRetries(2))
	ctx := ctxT(t)
	errs := make(chan error, 2)
	for _, record := range []string{`{"id":1}`, `{"id":2}`} {
		go func(record string) { _, err := client.IngestRecords(ctx, recs(record)); errs <- err }(record)
	}
	for range bodies {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	counts := make(map[string]int)
	for _, call := range srv.recordedCalls() {
		counts[string(call.body)]++
	}
	if len(counts) != 2 || counts[bodies[0]] != 3 || counts[bodies[1]] != 3 || srv.callCount() != 6 {
		t.Fatalf("counts = %v, want 3 calls per body; calls = %d, want 6", counts, srv.callCount())
	}
}
