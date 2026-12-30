package zerobus

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestFetchProtoDescriptorDroppedResponseIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name, path, response string
		cause                error
	}{
		{"token body", "/oidc/v1/token", "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + `{"access_token":"abc`, io.ErrUnexpectedEOF},
		{"schema body", "/api/2.1/unity-catalog/tables/main.sales.orders", "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + `{"name":"orders`, io.ErrUnexpectedEOF},
		{"token before status", "/oidc/v1/token", "", io.EOF},
		{"schema before status", "/api/2.1/unity-catalog/tables/main.sales.orders", "", io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tc.path {
					_, _ = io.WriteString(w, `{"access_token":"abc"}`)
					return
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Errorf("read request: %v", err)
					return
				}
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Errorf("hijack: %v", err)
					return
				}
				defer conn.Close()
				_, _ = io.WriteString(conn, tc.response)
			}))
			defer srv.Close()
			sdk := newSDK(nil, "https://ws.example.com", srv.URL, sdkConfig{httpClient: srv.Client()})
			defer sdk.Close()
			_, err := sdk.FetchProtoDescriptorFromUC(context.Background(), "main.sales.orders", "id", "secret")
			var zerr *Error
			if !errors.As(err, &zerr) || !zerr.Retryable() || !Retryable(err) || !errors.Is(err, tc.cause) {
				t.Fatalf("FetchProtoDescriptorFromUC error = %v (retryable=%v), want retryable %v", err, zerr != nil && zerr.Retryable(), tc.cause)
			}
		})
	}
}

// RetryAfter returns the Retry-After wait of a throttled response, for both
// Unity Catalog requests of FetchProtoDescriptorFromUC.
func TestFetchProtoDescriptorRetryAfter(t *testing.T) {
	for _, path := range []string{"/oidc/v1/token", "/api/2.1/unity-catalog/tables/main.sales.orders"} {
		t.Run(path, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != path {
					_, _ = io.WriteString(w, `{"access_token":"abc"}`)
					return
				}
				w.Header().Set("Retry-After", "7")
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			defer srv.Close()
			sdk := newSDK(nil, "https://ws.example.com", srv.URL, sdkConfig{httpClient: srv.Client()})
			defer sdk.Close()
			_, err := sdk.FetchProtoDescriptorFromUC(context.Background(), "main.sales.orders", "id", "secret")
			var zerr *Error
			if !errors.As(err, &zerr) || !zerr.Retryable() {
				t.Fatalf("error = %v, want a retryable *Error", err)
			}
			if got := zerr.RetryAfter(); got != 7*time.Second {
				t.Fatalf("RetryAfter() = %v, want 7s", got)
			}
		})
	}
}
