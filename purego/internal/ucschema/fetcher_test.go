package ucschema

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newUCServer(t *testing.T, tokenStatus, schemaStatus int) *httptest.Server {
	t.Helper()
	return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oidc/v1/token":
			if r.Method != http.MethodPost {
				http.Error(w, "wrong token method", http.StatusMethodNotAllowed)
				return
			}
			user, password, ok := r.BasicAuth()
			if !ok || user != "id" || password != "secret" {
				http.Error(w, "missing client credentials", http.StatusUnauthorized)
				return
			}
			if tokenStatus != http.StatusOK {
				w.WriteHeader(tokenStatus)
				_, _ = w.Write([]byte(`{"error":"bad_client"}`))
				return
			}
			_ = r.ParseForm()
			if got := r.Form.Get("grant_type"); got != "client_credentials" {
				t.Fatalf("grant_type = %q, want client_credentials", got)
			}
			if got := r.Form.Get("scope"); got != "all-apis" {
				t.Fatalf("scope = %q, want all-apis", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "abc"})
			return
		default:
			if !strings.HasPrefix(r.URL.Path, "/api/2.1/unity-catalog/tables/") {
				http.NotFound(w, r)
				return
			}
			if r.Method != http.MethodGet {
				http.Error(w, "wrong schema method", http.StatusMethodNotAllowed)
				return
			}
			if got := r.Header.Get("Authorization"); got != "Bearer abc" {
				http.Error(w, "missing bearer token", http.StatusUnauthorized)
				return
			}
			if schemaStatus != http.StatusOK {
				w.WriteHeader(schemaStatus)
				_, _ = w.Write([]byte(`{"error":"boom"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":         "orders",
				"catalog_name": "main",
				"schema_name":  "sales",
				"columns": []map[string]any{
					{
						"name":      "id",
						"type_name": "LONG",
						"position":  0,
						"nullable":  false,
					},
				},
			})
		}
	}))
}

func TestFetchTableSchema_Success(t *testing.T) {
	srv := newUCServer(t, http.StatusOK, http.StatusOK)
	defer srv.Close()

	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
		HTTPClient:        srv.Client(),
		RequestTimeout:    2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	got, err := fetcher.FetchTableSchema(context.Background(), "main.sales.orders")
	if err != nil {
		t.Fatalf("FetchTableSchema() error = %v", err)
	}
	if got.Name != "orders" {
		t.Fatalf("name = %q, want orders", got.Name)
	}
	if len(got.Columns) != 1 {
		t.Fatalf("columns = %d, want 1", len(got.Columns))
	}
}

func TestFetchTableSchema_TokenFailure(t *testing.T) {
	srv := newUCServer(t, http.StatusUnauthorized, http.StatusOK)
	defer srv.Close()

	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
		HTTPClient:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = fetcher.FetchTableSchema(context.Background(), "main.sales.orders")
	if err == nil {
		t.Fatalf("expected error")
	}
	if !strings.Contains(err.Error(), "FetchToken") {
		t.Fatalf("error = %v, want FetchToken context", err)
	}
	var fe *FetchError
	if !errors.As(err, &fe) {
		t.Fatalf("expected FetchError")
	}
}

// The mint failure log names the trigger (a schema fetch) and a failure
// class — the token endpoint's HTTP status code — never the error text.
func TestFetchTableSchema_TokenFailureLogsTriggerAndReasonClass(t *testing.T) {
	var logs strings.Builder
	srv := newUCServer(t, http.StatusUnauthorized, http.StatusOK)
	defer srv.Close()

	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
		HTTPClient:        srv.Client(),
		Logger:            slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := fetcher.FetchTableSchema(context.Background(), "main.sales.orders"); err == nil {
		t.Fatalf("expected error")
	}
	out := logs.String()
	if !strings.Contains(out, "failed to mint UC OAuth token") ||
		!strings.Contains(out, "trigger=schema_fetch") ||
		!strings.Contains(out, "reason=http_401") {
		t.Fatalf("mint failure log = %q, want trigger and reason class", out)
	}
	if strings.Contains(out, "HTTP 401") {
		t.Fatalf("mint failure log carries error text: %q", out)
	}
}

func TestFetchTableSchema_ServerErrorRetryable(t *testing.T) {
	srv := newUCServer(t, http.StatusOK, http.StatusInternalServerError)
	defer srv.Close()

	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
		HTTPClient:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = fetcher.FetchTableSchema(context.Background(), "main.sales.orders")
	if err == nil {
		t.Fatalf("expected error")
	}
	fe, ok := err.(*FetchError)
	if !ok {
		t.Fatalf("error type = %T, want *FetchError", err)
	}
	if !fe.IsRetryable() {
		t.Fatalf("retryable = false, want true")
	}
}

func TestFetchTableSchema_RequestTimeoutRetryable(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oidc/v1/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "abc"})
			return
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
		HTTPClient:        srv.Client(),
		RequestTimeout:    20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = fetcher.FetchTableSchema(context.Background(), "main.sales.orders")
	if err == nil {
		t.Fatal("expected request timeout")
	}
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || !fetchErr.IsRetryable() {
		t.Fatalf("timeout error = %v, want retryable FetchError", err)
	}
}

func TestFetchTableSchema_HTTPClientTimeoutRetryable(t *testing.T) {
	releaseHandler := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oidc/v1/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "abc"})
			return
		}
		<-releaseHandler
	}))
	defer srv.Close()
	defer close(releaseHandler)

	client := srv.Client()
	client.Timeout = 20 * time.Millisecond
	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
		HTTPClient:        client,
		RequestTimeout:    time.Second,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = fetcher.FetchTableSchema(context.Background(), "main.sales.orders")
	if err == nil {
		t.Fatal("expected HTTP client timeout")
	}
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || !fetchErr.IsRetryable() {
		t.Fatalf("timeout error = %v, want retryable FetchError", err)
	}
}

func TestFetchTableSchema_TLSCertificateErrorNotRetryable(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()

	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = fetcher.FetchTableSchema(context.Background(), "main.sales.orders")
	if err == nil {
		t.Fatal("expected TLS certificate error")
	}
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || fetchErr.IsRetryable() {
		t.Fatalf("TLS certificate error = %v, want non-retryable FetchError", err)
	}
}

func TestFetchTableSchema_CallerCancellationNotRetryable(t *testing.T) {
	srv := newUCServer(t, http.StatusOK, http.StatusOK)
	defer srv.Close()
	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
		HTTPClient:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = fetcher.FetchTableSchema(ctx, "main.sales.orders")
	if err == nil {
		t.Fatal("expected cancellation")
	}
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || fetchErr.IsRetryable() {
		t.Fatalf("cancellation error = %v, want non-retryable FetchError", err)
	}
}

func TestFetchTableSchema_CallerDeadlineNotRetryable(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oidc/v1/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "abc"})
			return
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	fetcher, err := New(Config{
		WorkspaceEndpoint: srv.URL,
		ClientID:          "id",
		ClientSecret:      "secret",
		HTTPClient:        srv.Client(),
		RequestTimeout:    time.Second,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = fetcher.FetchTableSchema(ctx, "main.sales.orders")
	if err == nil {
		t.Fatal("expected caller deadline")
	}
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || fetchErr.IsRetryable() {
		t.Fatalf("caller deadline error = %v, want non-retryable FetchError", err)
	}
}

func TestNewRejectsUnsafeEndpoints(t *testing.T) {
	for _, endpoint := range []string{
		"https://user:password@example.com",
		"https://example.com?query=1",
		"https://example.com#fragment",
	} {
		t.Run(endpoint, func(t *testing.T) {
			if _, err := New(Config{
				WorkspaceEndpoint: endpoint,
				ClientID:          "id",
				ClientSecret:      "secret",
			}); err == nil {
				t.Fatal("expected endpoint validation error")
			}
		})
	}
}

func TestDecodeBoundedJSONRejectsTrailingAndOversizedResponses(t *testing.T) {
	var destination map[string]any
	if err := decodeBoundedJSON(
		strings.NewReader(`{"ok":true} garbage`),
		1024,
		&destination,
	); err == nil {
		t.Fatal("expected trailing-data error")
	}
	if err := decodeBoundedJSON(
		strings.NewReader(`{"ok":"`+strings.Repeat("x", 32)+`"}`),
		16,
		&destination,
	); err == nil {
		t.Fatal("expected oversized-response error")
	}
}
