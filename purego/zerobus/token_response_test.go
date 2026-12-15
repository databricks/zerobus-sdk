package zerobus_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func TestGetTokenDroppedResponseIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name, response string
		cause          error
	}{
		{"partial body", "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + `{"access_token":"tok`, io.ErrUnexpectedEOF},
		{"complete JSON partial body", "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + `{"access_token":"tok"}`, io.ErrUnexpectedEOF},
		{"before status", "", io.EOF},
		{"partial status", "HTTP/1.1 200", io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			_, err := zerobus.GetToken(context.Background(), srv.URL, "c.s.t", "id", "secret", "ws")
			var zerr *zerobus.Error
			if !errors.As(err, &zerr) || !zerr.Retryable() || !zerobus.Retryable(err) || !errors.Is(err, tc.cause) {
				t.Fatalf("GetToken error = %v (retryable=%v), want retryable %v", err, zerr != nil && zerr.Retryable(), tc.cause)
			}
		})
	}
}
