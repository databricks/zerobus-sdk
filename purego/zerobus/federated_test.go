package zerobus_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

// exchangeServer is a token exchange endpoint stub. It records each request and
// issues "db-token-<n>".
type exchangeServer struct {
	mu        sync.Mutex
	forms     []url.Values
	basicAuth bool
}

func (s *exchangeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	err := r.ParseForm()
	if err != nil || r.Method != http.MethodPost || r.URL.Path != "/oidc/v1/token" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.forms = append(s.forms, r.PostForm)
	s.basicAuth = s.basicAuth || r.Header.Get("Authorization") != ""
	n := len(s.forms)
	s.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token": fmt.Sprintf("db-token-%d", n), "expires_in": 3600,
	})
}

func (s *exchangeServer) requests() []url.Values {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.forms)
}

// newFederatedSDK returns an SDK wired to an exchange endpoint and a unary server.
func newFederatedSDK(t *testing.T, srv *unaryServer, opts ...zerobus.Option) (*zerobus.SDK, *exchangeServer) {
	t.Helper()
	exchange := &exchangeServer{}
	uc := httptest.NewServer(exchange)
	t.Cleanup(uc.Close)
	dial, _ := startUnaryServer(t, srv)
	sdk, err := zerobus.NewWithDial(dial, "https://ws.zerobus.databricks.com", uc.URL, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })
	return sdk, exchange
}

func idpToken(token string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) { return token, nil }
}

func ingestUnary(t *testing.T, sdk *zerobus.SDK, table string, a zerobus.Auth) error {
	t.Helper()
	client, err := sdk.NewUnaryClientWithAuth(table, a, zerobus.WithUnaryJSON(),
		zerobus.WithUnaryRecoveryBackoff(time.Millisecond), zerobus.WithUnaryRecoveryRetries(2))
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.IngestRecords(ctxT(t), recs(`{"id":1}`))
	return err
}

// An Auth holds no func value directly, so comparing two of them or using one
// as a map key does not panic.
func TestFederatedAuthIsComparable(t *testing.T) {
	supplier := func(context.Context) (string, error) { return "idp-jwt", nil }
	a := zerobus.Federated(supplier)
	b := zerobus.Federated(supplier, zerobus.WithClientID("sp"))
	if a == b {
		t.Fatal("two Federated calls compare equal")
	}
	if a != a {
		t.Fatal("an Auth does not equal itself")
	}
	if seen := map[zerobus.Auth]bool{a: true}; !seen[a] || seen[b] {
		t.Fatalf("map lookup = (%t, %t), want (true, false)", seen[a], seen[b])
	}
}

func TestFederatedExchangeRequest(t *testing.T) {
	for _, tc := range []struct {
		name, clientID string
		opts           []zerobus.FederatedOption
	}{
		{name: "account-level"},
		{"workload identity", "sp-id", []zerobus.FederatedOption{zerobus.WithClientID(" sp-id\n")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &unaryServer{}
			sdk, exchange := newFederatedSDK(t, srv)
			if err := ingestUnary(t, sdk, "main.sales.orders", zerobus.Federated(idpToken("idp-jwt"), tc.opts...)); err != nil {
				t.Fatal(err)
			}

			forms := exchange.requests()
			if len(forms) != 1 {
				t.Fatalf("token requests = %d, want 1", len(forms))
			}
			want := map[string]string{
				"grant_type":         "urn:ietf:params:oauth:grant-type:token-exchange",
				"subject_token":      "idp-jwt",
				"subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
				"scope":              "all-apis",
				"resource":           "api://databricks/workspaces/ws/zerobusDirectWriteApi",
				"authorization_details": `[{"type":"unity_catalog_privileges","privileges":["USE CATALOG"],"object_type":"CATALOG","object_full_path":"main"},` +
					`{"type":"unity_catalog_privileges","privileges":["USE SCHEMA"],"object_type":"SCHEMA","object_full_path":"main.sales"},` +
					`{"type":"unity_catalog_privileges","privileges":["SELECT","MODIFY"],"object_type":"TABLE","object_full_path":"main.sales.orders","operations":["zerobuswrite"]}]`,
			}
			if tc.clientID != "" {
				want["client_id"] = tc.clientID
			}
			if len(forms[0]) != len(want) {
				t.Errorf("form = %v, want exactly the keys of %v", forms[0], want)
			}
			for k, v := range want {
				if got := forms[0][k]; len(got) != 1 || got[0] != v {
					t.Errorf("%s = %q, want %q", k, got, v)
				}
			}
			if exchange.basicAuth {
				t.Error("token exchange sent an Authorization header")
			}
			if calls := srv.recordedCalls(); len(calls) != 1 || calls[0].auth != "Bearer db-token-1" {
				t.Fatalf("calls = %+v, want the exchanged token", calls)
			}
		})
	}
}

func TestFederatedTokenCachePartition(t *testing.T) {
	const table = "main.sales.orders"
	supplier := idpToken("idp-jwt")
	account := zerobus.Federated(supplier)
	workload := func(id string) zerobus.Auth { return zerobus.Federated(supplier, zerobus.WithClientID(id)) }
	for _, tc := range []struct {
		name          string
		first, second zerobus.Auth
		secondTable   string
		wantExchanges int
	}{
		{"same account-level value shares", account, account, table, 1},
		{"two account-level calls do not share", account, zerobus.Federated(supplier), table, 2},
		{"same client ID shares", workload("a"), workload("a"), table, 1},
		{"client IDs do not share", workload("a"), workload("b"), table, 2},
		{"modes do not share", account, workload("a"), table, 2},
		{"tables do not share", account, account, "main.sales.other", 2},
		{"OAuth does not share", zerobus.OAuth("a", "secret"), workload("a"), table, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sdk, exchange := newFederatedSDK(t, &unaryServer{})
			if err := ingestUnary(t, sdk, table, tc.first); err != nil {
				t.Fatal(err)
			}
			if err := ingestUnary(t, sdk, tc.secondTable, tc.second); err != nil {
				t.Fatal(err)
			}
			if got := len(exchange.requests()); got != tc.wantExchanges {
				t.Fatalf("token requests = %d, want %d", got, tc.wantExchanges)
			}
		})
	}
}

func TestFederatedTokenCacheOptions(t *testing.T) {
	var offset atomic.Int64
	clock := func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	for _, tc := range []struct {
		name    string
		opts    []zerobus.Option
		advance time.Duration
		want    int
	}{
		{"cached", nil, 0, 1},
		{"disabled", []zerobus.Option{zerobus.WithTokenCacheEnabled(false)}, 0, 2},
		{"refresh inside the buffer", []zerobus.Option{zerobus.WithTokenRefreshBuffer(10 * time.Minute)}, 51 * time.Minute, 2},
		{"outside the default buffer", nil, 51 * time.Minute, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offset.Store(0)
			var supplied atomic.Int64
			a := zerobus.Federated(func(context.Context) (string, error) {
				supplied.Add(1)
				return "idp-jwt", nil
			})
			sdk, exchange := newFederatedSDK(t, &unaryServer{}, append(tc.opts, zerobus.WithTokenCacheClock(clock))...)
			if err := ingestUnary(t, sdk, "main.sales.orders", a); err != nil {
				t.Fatal(err)
			}
			offset.Store(int64(tc.advance))
			if err := ingestUnary(t, sdk, "main.sales.orders", a); err != nil {
				t.Fatal(err)
			}
			if got := len(exchange.requests()); got != tc.want || supplied.Load() != int64(tc.want) {
				t.Fatalf("token requests = %d, supplier calls = %d, want %d", got, supplied.Load(), tc.want)
			}
		})
	}
}

// jwtWithExp returns an unsigned JWT whose exp claim is exp.
func jwtWithExp(exp time.Time) string {
	payload, _ := json.Marshal(map[string]any{"exp": exp.Unix()})
	return "eyJhbGciOiJSUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(payload) + ".sig"
}

// The exchanged token is cached no longer than its subject JWT is valid. The
// server reports a one-hour expires_in, but the subject expires in 10 minutes,
// so the default 5-minute refresh buffer starts a new exchange at minute 5.
func TestFederatedTokenCappedToSubjectExpiry(t *testing.T) {
	var offset atomic.Int64
	clock := func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	// Each exchange gets a subject that expires 10 minutes after the cache clock.
	supplier := func(context.Context) (string, error) {
		return jwtWithExp(clock().Add(10 * time.Minute)), nil
	}
	sdk, exchange := newFederatedSDK(t, &unaryServer{}, zerobus.WithTokenCacheClock(clock))
	a := zerobus.Federated(supplier)
	for _, step := range []struct {
		at   time.Duration
		want int
	}{
		{0, 1},
		{4 * time.Minute, 1},
		{6 * time.Minute, 2},
	} {
		offset.Store(int64(step.at))
		if err := ingestUnary(t, sdk, "main.sales.orders", a); err != nil {
			t.Fatal(err)
		}
		if got := len(exchange.requests()); got != step.want {
			t.Fatalf("at %v: token requests = %d, want %d", step.at, got, step.want)
		}
	}
}

// A subject that has already expired is never sent. The SDK asks the supplier
// again and exchanges the next subject.
func TestFederatedExpiredSubjectExchangesAgain(t *testing.T) {
	var supplied atomic.Int64
	supplier := func(context.Context) (string, error) {
		if supplied.Add(1) == 1 {
			return jwtWithExp(time.Now().Add(-time.Minute)), nil
		}
		return jwtWithExp(time.Now().Add(time.Hour)), nil
	}
	srv := &unaryServer{}
	sdk, exchange := newFederatedSDK(t, srv)
	if err := ingestUnary(t, sdk, "main.sales.orders", zerobus.Federated(supplier)); err != nil {
		t.Fatal(err)
	}
	calls := srv.recordedCalls()
	if supplied.Load() != 2 || len(exchange.requests()) != 1 || len(calls) != 1 || calls[0].auth != "Bearer db-token-1" {
		t.Fatalf("supplier calls = %d, token requests = %d, calls = %+v, want one exchange of the second subject",
			supplied.Load(), len(exchange.requests()), calls)
	}
}

// A rejected token is dropped, so the retry asks the supplier again.
func TestFederatedAuthRejectionExchangesAgain(t *testing.T) {
	srv := &unaryServer{script: steps(codes.Unauthenticated)}
	sdk, exchange := newFederatedSDK(t, srv)
	var supplied atomic.Int64
	supplier := func(context.Context) (string, error) {
		return fmt.Sprintf("idp-%d", supplied.Add(1)), nil
	}
	if err := ingestUnary(t, sdk, "main.sales.orders", zerobus.Federated(supplier)); err != nil {
		t.Fatal(err)
	}
	calls := srv.recordedCalls()
	forms := exchange.requests()
	if supplied.Load() != 2 || len(forms) != 2 || len(calls) != 2 || calls[1].auth != "Bearer db-token-2" {
		t.Fatalf("supplier calls = %d, token requests = %d, calls = %+v, want a new token on retry",
			supplied.Load(), len(forms), calls)
	}
	for i, form := range forms {
		if got, want := form.Get("subject_token"), fmt.Sprintf("idp-%d", i+1); got != want {
			t.Errorf("exchange %d subject_token = %q, want %q", i+1, got, want)
		}
	}
}

// The token endpoint is HTTPS. Without WithHTTPClient the SDK does not trust
// the test certificate, so the exchange never reaches the server.
func TestFederatedExchangeOverTLS(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trusted bool
	}{
		{name: "trusted client", trusted: true},
		{name: "default client"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exchange := &exchangeServer{}
			uc := httptest.NewTLSServer(exchange)
			t.Cleanup(uc.Close)
			var opts []zerobus.Option
			if tc.trusted {
				opts = append(opts, zerobus.WithHTTPClient(uc.Client()))
			}
			dial, _ := startUnaryServer(t, &unaryServer{})
			sdk, err := zerobus.NewWithDial(dial, "https://ws.zerobus.databricks.com", uc.URL, opts...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sdk.Close() })

			err = ingestUnary(t, sdk, "main.sales.orders", zerobus.Federated(idpToken("idp-jwt")))
			if tc.trusted {
				if err != nil {
					t.Fatal(err)
				}
				if got := len(exchange.requests()); got != 1 {
					t.Fatalf("token requests = %d, want 1", got)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "certificate signed by unknown authority") {
				t.Fatalf("err = %v, want an unknown certificate authority error", err)
			}
			if got := len(exchange.requests()); got != 0 {
				t.Fatalf("token requests = %d, want 0", got)
			}
		})
	}
}

type permanentIDPError struct{}

func (permanentIDPError) Error() string     { return "consent revoked" }
func (permanentIDPError) IsRetryable() bool { return false }

func TestFederatedSupplierErrors(t *testing.T) {
	transient := errors.New("idp unavailable")
	for _, tc := range []struct {
		name      string
		supplier  func(context.Context) (string, error)
		want      string
		cause     error
		retryable bool
	}{
		{
			name:      "error",
			supplier:  func(context.Context) (string, error) { return "", transient },
			want:      "auth: oauth: IdP token supplier error: idp unavailable",
			cause:     transient,
			retryable: true,
		},
		{
			// The supplier's own timeout, not the SDK's context.
			name:      "supplier timeout",
			supplier:  func(context.Context) (string, error) { return "", context.DeadlineExceeded },
			want:      "auth: oauth: IdP token supplier error: context deadline exceeded",
			cause:     context.DeadlineExceeded,
			retryable: true,
		},
		{
			name: "permanent error",
			supplier: func(context.Context) (string, error) {
				return "", fmt.Errorf("idp: %w", permanentIDPError{})
			},
			want:  "auth: oauth: IdP token supplier error: idp: consent revoked",
			cause: permanentIDPError{},
		},
		{
			// A gRPC status inside a supplier error is not a Zerobus rejection.
			name: "permanent error wrapping PermissionDenied",
			supplier: func(context.Context) (string, error) {
				return "", fmt.Errorf("idp: %w: %w", permanentIDPError{},
					status.Error(codes.PermissionDenied, "denied"))
			},
			want:  "auth: oauth: IdP token supplier error: idp: consent revoked: rpc error: code = PermissionDenied desc = denied",
			cause: permanentIDPError{},
		},
		{
			name: "error wrapping Unauthenticated",
			supplier: func(context.Context) (string, error) {
				return "", fmt.Errorf("idp: %w", status.Error(codes.Unauthenticated, "expired"))
			},
			want:      "auth: oauth: IdP token supplier error: idp: rpc error: code = Unauthenticated desc = expired",
			retryable: true,
		},
		{
			name:      "expired token",
			supplier:  idpToken(jwtWithExp(time.Now().Add(-time.Minute))),
			want:      "auth: oauth: IdP token supplier returned an expired token",
			retryable: true,
		},
		{
			name:     "empty token",
			supplier: idpToken(" \n"),
			want:     "auth: oauth: IdP token supplier returned an empty token",
		},
		{
			name:     "panic",
			supplier: func(context.Context) (string, error) { panic("boom") },
			want:     "auth: oauth: IdP token supplier panicked: boom",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			a := zerobus.Federated(func(ctx context.Context) (string, error) {
				calls.Add(1)
				return tc.supplier(ctx)
			})
			sdk, exchange := newFederatedSDK(t, &unaryServer{})
			wantCalls := int64(1)
			if tc.retryable {
				wantCalls = 3
			}

			err := ingestUnary(t, sdk, "main.sales.orders", a)
			var tokenErr *auth.TokenError
			if !errors.As(err, &tokenErr) || tokenErr.Error() != tc.want {
				t.Fatalf("err = %v, want *TokenError %q", err, tc.want)
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Errorf("err = %v does not wrap %v", err, tc.cause)
			}
			if zerobus.Retryable(err) != tc.retryable || calls.Load() != wantCalls {
				t.Errorf("unary: retryable = %v, supplier calls = %d, want %v, %d",
					zerobus.Retryable(err), calls.Load(), tc.retryable, wantCalls)
			}

			calls.Store(0)
			_, err = sdk.CreateStreamWithAuth(ctxT(t), "main.sales.orders", a, zerobus.WithJSON(),
				zerobus.WithRecoveryRetries(2), zerobus.WithRecoveryBackoff(time.Millisecond))
			if !errors.As(err, &tokenErr) || zerobus.Retryable(err) != tc.retryable || calls.Load() != wantCalls {
				t.Errorf("stream: err = %v, supplier calls = %d, want retryable %v, %d",
					err, calls.Load(), tc.retryable, wantCalls)
			}
			if n := len(exchange.requests()); n != 0 {
				t.Errorf("token requests = %d, want 0", n)
			}
		})
	}
}

func TestCreateStreamWithFederatedAuth(t *testing.T) {
	uc := httptest.NewServer(&exchangeServer{})
	defer uc.Close()
	srv := &echoServer{streamID: "federated", authorizations: make(chan []string, 1)}
	sdk := zerobus.NewWithConn(dialEcho(t, srv), "https://ws.zerobus.databricks.com", uc.URL)
	defer sdk.Close()

	st, err := sdk.CreateStreamWithAuth(ctxT(t), "main.sales.orders", zerobus.Federated(idpToken("idp-jwt")),
		zerobus.WithJSON())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if got := <-srv.authorizations; len(got) != 1 || got[0] != "Bearer db-token-1" {
		t.Fatalf("authorization = %q, want the exchanged token", got)
	}
	if _, err := st.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
}
