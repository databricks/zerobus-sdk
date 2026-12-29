package zerobus_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func TestAuthFormatting(t *testing.T) {
	const secret = "test-secret"
	oauth := zerobus.OAuth("client", secret)
	headers := zerobus.Headers(zerobus.NewStaticHeadersProvider(map[string]string{"authorization": secret}))
	// A custom provider's own fields are its concern, so Headers is checked
	// only when formatted directly.
	for _, values := range [][]any{
		{oauth, struct{ auth zerobus.Auth }{oauth}, struct{ Auth zerobus.Auth }{oauth}},
		{headers},
	} {
		for _, value := range values {
			for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
				if got := fmt.Sprintf(verb, value); strings.Contains(got, secret) {
					t.Errorf("fmt.Sprintf(%q, %T) leaks the credential: %s", verb, value, got)
				}
			}
		}
	}
}

func TestAuthValidation(t *testing.T) {
	sdk, _ := newUnarySDK(t, &unaryServer{})
	for _, tc := range []struct {
		name string
		auth zerobus.Auth
		want string
	}{
		{"nil", nil, "auth is required"},
		{"nil headers", zerobus.Headers(nil), "headers provider is required"},
		{"empty client ID", zerobus.OAuth("", "secret"), "auth: oauth: clientID is required"},
		{"empty client secret", zerobus.OAuth("id", ""), "auth: oauth: clientSecret is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, streamErr := sdk.CreateStreamWithAuth(context.Background(), "main.sales.orders", tc.auth, zerobus.WithJSON())
			_, unaryErr := sdk.NewUnaryClientWithAuth("main.sales.orders", tc.auth, zerobus.WithUnaryJSON())
			for _, got := range []struct {
				op  string
				err error
			}{{"CreateStreamWithAuth", streamErr}, {"NewUnaryClientWithAuth", unaryErr}} {
				want := "zerobus: " + got.op + ": " + tc.want
				var zerr *zerobus.Error
				if got.err == nil || got.err.Error() != want || !errors.As(got.err, &zerr) || zerobus.Retryable(got.err) {
					t.Errorf("got %v, want non-retryable *Error %q", got.err, want)
				}
			}
		})
	}
}

func TestLegacyAuthErrorsKeepOperation(t *testing.T) {
	sdk, _ := newUnarySDK(t, &unaryServer{})
	_, streamOAuth := sdk.CreateStream(context.Background(), "main.sales.orders", "", "secret")
	_, streamHeaders := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders", nil)
	_, unaryOAuth := sdk.NewUnaryClient("main.sales.orders", "", "secret")
	_, unaryHeaders := sdk.NewUnaryClientWithProvider("main.sales.orders", nil)
	for _, tc := range []struct {
		err  error
		want string
	}{
		{streamOAuth, "zerobus: CreateStream: auth: oauth: clientID is required"},
		{streamHeaders, "zerobus: CreateStreamWithProvider: headers provider is required"},
		{unaryOAuth, "zerobus: NewUnaryClient: auth: oauth: clientID is required"},
		{unaryHeaders, "zerobus: NewUnaryClientWithProvider: headers provider is required"},
	} {
		var zerr *zerobus.Error
		if tc.err == nil || tc.err.Error() != tc.want || !errors.As(tc.err, &zerr) || zerobus.Retryable(tc.err) {
			t.Errorf("got %v, want non-retryable *Error %q", tc.err, tc.want)
		}
	}
}

func TestCreateStreamWithAuth(t *testing.T) {
	uc := httptest.NewServer(&ucTokenServer{})
	defer uc.Close()
	for _, tc := range []struct {
		name string
		auth zerobus.Auth
		want string
	}{
		{"oauth", zerobus.OAuth("id", "secret"), "Bearer minted-token"},
		{"headers", zerobus.Headers(zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer custom"})), "Bearer custom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &echoServer{streamID: "auth-test", authorizations: make(chan []string, 1)}
			sdk := zerobus.NewWithConn(dialEcho(t, srv), "https://ws.zerobus.databricks.com", uc.URL)
			defer sdk.Close()
			st, err := sdk.CreateStreamWithAuth(ctxT(t), "main.sales.orders", tc.auth, zerobus.WithJSON(), zerobus.WithWaitForReady())
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			if got := <-srv.authorizations; len(got) != 1 || got[0] != tc.want {
				t.Fatalf("authorization = %q, want %q", got, tc.want)
			}
			if _, err := st.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
				t.Fatal(err)
			}
			if err := st.Flush(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNewUnaryClientWithAuth(t *testing.T) {
	uc := httptest.NewServer(&ucTokenServer{})
	defer uc.Close()
	for _, tc := range []struct {
		name string
		auth zerobus.Auth
		want string
	}{
		{"oauth", zerobus.OAuth("id", "secret"), "Bearer minted-token"},
		{"headers", zerobus.Headers(zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer custom"})), "Bearer custom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &unaryServer{}
			dial, _ := startUnaryServer(t, srv)
			sdk, err := zerobus.NewWithDial(dial, "https://ws.zerobus.databricks.com", uc.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer sdk.Close()
			client, err := sdk.NewUnaryClientWithAuth("main.sales.orders", tc.auth, zerobus.WithUnaryJSON())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.IngestRecords(ctxT(t), recs(`{"id":1}`)); err != nil {
				t.Fatal(err)
			}
			calls := srv.recordedCalls()
			if len(calls) != 1 || calls[0].auth != tc.want {
				t.Fatalf("calls = %+v, want authorization %q", calls, tc.want)
			}
		})
	}
}
