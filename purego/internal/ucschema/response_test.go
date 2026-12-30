package ucschema

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
)

func TestFetchTableSchemaDroppedResponseIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name, path, response string
		cause                error
	}{
		{"token partial body", "/oidc/v1/token", "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + `{"access_token":"tok`, io.ErrUnexpectedEOF},
		{"token before status", "/oidc/v1/token", "", io.EOF},
		{"token partial status", "/oidc/v1/token", "HTTP/1.1 200", io.ErrUnexpectedEOF},
		{"schema partial body", "/api/2.1/unity-catalog/tables/main.sales.orders", "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + `{"name":"orders`, io.ErrUnexpectedEOF},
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
			fetcher, err := New(Config{WorkspaceEndpoint: srv.URL, ClientID: "id", ClientSecret: "secret", HTTPClient: srv.Client()})
			if err != nil {
				t.Fatal(err)
			}
			_, err = fetcher.FetchTableSchema(context.Background(), "main.sales.orders")
			var fe *FetchError
			if !errors.As(err, &fe) || !fe.IsRetryable() || !errors.Is(err, tc.cause) {
				t.Fatalf("FetchTableSchema error = %v (retryable=%v), want retryable %v", err, fe != nil && fe.IsRetryable(), tc.cause)
			}
		})
	}
}

func TestFetchTableSchemaMalformedBodyIsPermanent(t *testing.T) {
	for _, tc := range []struct{ name, path, body, wantError string }{
		{"token", "/oidc/v1/token", `{"access_token":`, "uc schema fetch FetchToken: parse token response: unexpected EOF"},
		{"schema", "/api/2.1/unity-catalog/tables/main.sales.orders", `{"name":`, "uc schema fetch FetchTableSchema: parse schema response: unexpected EOF"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tc.path {
					_, _ = io.WriteString(w, `{"access_token":"abc"}`)
					return
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			fetcher, err := New(Config{WorkspaceEndpoint: srv.URL, ClientID: "id", ClientSecret: "secret", HTTPClient: srv.Client()})
			if err != nil {
				t.Fatal(err)
			}
			_, err = fetcher.FetchTableSchema(context.Background(), "main.sales.orders")
			var fe *FetchError
			if !errors.As(err, &fe) || fe.IsRetryable() || err.Error() != tc.wantError {
				t.Fatalf("error = %v (retryable=%v), want permanent %q", err, fe != nil && fe.IsRetryable(), tc.wantError)
			}
		})
	}
}

func TestResponseReadErrorsRemainDistinctFromJSONErrors(t *testing.T) {
	var body map[string]any
	readErr := errors.New("response checksum failure")
	err := decodeBoundedJSON(iotest.ErrReader(readErr), 1024, &body)
	if !errors.Is(err, readErr) || !isRetryableResponseError(context.Background(), err) {
		t.Fatalf("read error = %v, want retryable wrapped read error", err)
	}

	callerCtx, cancelCaller := context.WithCancel(context.Background())
	cancelCaller()
	if isRetryableResponseError(callerCtx, err) || isRetryableTransportError(callerCtx, io.EOF) {
		t.Fatal("caller cancellation must not be retryable")
	}
	budgetCtx, cancelBudget := context.WithCancelCause(context.Background())
	cancelBudget(errRequestTimeout)
	if !isRetryableResponseError(budgetCtx, err) {
		t.Fatal("request budget expiry must be retryable")
	}
	// A response racing the timeout can arrive complete but empty.
	if empty := decodeBoundedJSON(strings.NewReader(""), 1024, &body); !isRetryableResponseError(budgetCtx, empty) {
		t.Fatalf("decode error %v after request budget expiry must be retryable", empty)
	}

	err = decodeBoundedJSON(strings.NewReader(`{"access_token":`), 1024, &body)
	if !errors.Is(err, io.ErrUnexpectedEOF) || isRetryableResponseError(context.Background(), err) {
		t.Fatalf("parse error = %v, want permanent JSON error", err)
	}
}

// A table-scoped token can be larger than 16 KiB; the fetch must still succeed.
func TestFetchTableSchemaLargeTokenResponse(t *testing.T) {
	token := strings.Repeat("a", 64*1024)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oidc/v1/token" {
			_, _ = io.WriteString(w, `{"access_token":"`+token+`"}`)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+token {
			http.Error(w, "wrong token", http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, `{"name":"orders","catalog_name":"main","schema_name":"sales","columns":[{"name":"id","type_name":"LONG","position":0}]}`)
	}))
	defer srv.Close()
	fetcher, err := New(Config{WorkspaceEndpoint: srv.URL, ClientID: "id", ClientSecret: "secret", HTTPClient: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fetcher.FetchTableSchema(context.Background(), "main.sales.orders"); err != nil {
		t.Fatalf("FetchTableSchema with a %d-byte token: %v", len(token), err)
	}
}
