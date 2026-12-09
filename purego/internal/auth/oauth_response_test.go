package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
)

func droppedTokenResponse(t *testing.T, response string) *httptest.Server {
	t.Helper()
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
		_, _ = io.WriteString(conn, response)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestOAuthDroppedResponseRefreshServesCachedToken(t *testing.T) {
	for _, tc := range []struct {
		name, response string
	}{
		{"partial body", "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + `{"access_token":"tok`},
		{"complete JSON partial body", "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n" + `{"access_token":"tok"}`},
		{"before status", ""},
		{"partial status", "HTTP/1.1 200"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := droppedTokenResponse(t, tc.response)
			p, err := NewOAuthTokenProvider("id", "secret", "https://ws.example.com", srv.URL, WithHTTPClient(srv.Client()))
			if err != nil {
				t.Fatal(err)
			}
			seedRefreshable(p.cache, "id", "secret", "c.s.t", p.cacheScope(), "cached-valid")
			tok, err := p.Token(context.Background(), "c.s.t")
			if err != nil || tok != "cached-valid" {
				t.Fatalf("Token = %q, %v; want cached-valid, nil", tok, err)
			}
		})
	}
}

func TestOAuthBoundedResponseDecoding(t *testing.T) {
	const prefix = `{"access_token":"`
	const suffix = `"}`
	exactCapToken := strings.Repeat("a", maxTokenResponseBytes-len(prefix)-len(suffix))
	for _, tc := range []struct {
		name, body, token, wantError string
	}{
		{"malformed complete body", `{"access_token":`, "", "auth: oauth: parse token response: unexpected EOF"},
		{"oversized JSON value", `{"access_token":"` + strings.Repeat("x", maxTokenResponseBytes) + `"}`, "", fmt.Sprintf("auth: oauth: token response exceeds %d bytes", maxTokenResponseBytes)},
		{"oversized trailing data", `{"access_token":"tok"}` + strings.Repeat("x", maxTokenResponseBytes), "tok", ""},
		{"oversized non-JSON body", "<html>" + strings.Repeat("x", maxTokenResponseBytes), "", "auth: oauth: parse token response: invalid character '<' looking for beginning of value"},
		{"exact-cap complete JSON", prefix + exactCapToken + suffix, exactCapToken, ""},
		{"exact-cap truncated JSON", prefix + strings.Repeat("a", maxTokenResponseBytes-len(prefix)), "", "auth: oauth: parse token response: unexpected EOF"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			p, err := NewOAuthTokenProvider("id", "secret", "https://ws.example.com", srv.URL, WithHTTPClient(srv.Client()))
			if err != nil {
				t.Fatal(err)
			}
			tok, err := p.FetchToken(context.Background(), "c.s.t")
			if tc.wantError == "" {
				if err != nil || tok != tc.token {
					t.Fatalf("FetchToken = %q, %v; want %q, nil", tok, err, tc.token)
				}
				return
			}
			var te *TokenError
			if !errors.As(err, &te) || te.IsRetryable() || err.Error() != tc.wantError {
				t.Fatalf("FetchToken error = %v (retryable=%v), want non-retryable %q", err, te != nil && te.IsRetryable(), tc.wantError)
			}
		})
	}
}

func TestOAuthDroppedBodyCause(t *testing.T) {
	srv := droppedTokenResponse(t, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n"+`{"access_token":"tok`)
	_, _, err := MintToken(context.Background(), srv.URL, "c.s.t", "id", "secret", "ws")
	var te *TokenError
	if !errors.As(err, &te) || !te.IsRetryable() || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("MintToken error = %v (retryable=%v), want retryable unexpected EOF", err, te != nil && te.IsRetryable())
	}
	want := fmt.Sprintf("auth: oauth: read token response: %v", io.ErrUnexpectedEOF)
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
}

type responseRoundTripper func(*http.Request) (*http.Response, error)

func (f responseRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type contextBody struct {
	ctx     context.Context
	started chan struct{}
	once    sync.Once
}

func (b *contextBody) Read([]byte) (int, error) {
	b.once.Do(func() { close(b.started) })
	<-b.ctx.Done()
	return 0, context.Cause(b.ctx)
}

func (*contextBody) Close() error { return nil }

func TestOAuthBodyReadFailureIsRetryable(t *testing.T) {
	readErr := errors.New("response checksum failure")
	client := &http.Client{Transport: responseRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(iotest.ErrReader(readErr))}, nil
	})}
	p, err := NewOAuthTokenProvider("id", "secret", "https://ws.example.com", "https://workspace.example.com", WithHTTPClient(client))
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.FetchToken(context.Background(), "c.s.t")
	var te *TokenError
	if !errors.As(err, &te) || !te.IsRetryable() || !errors.Is(err, readErr) || err.Error() != "auth: oauth: read token response: response checksum failure" {
		t.Fatalf("FetchToken error = %v (retryable=%v), want retryable wrapped read error", err, te != nil && te.IsRetryable())
	}
}

func TestOAuthBodyReadCancellation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cause     error
		retryable bool
	}{
		{"caller", context.Canceled, false},
		{"header budget", authctx.ErrHeadersBudgetExceeded, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			client := &http.Client{Transport: responseRoundTripper(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: &contextBody{ctx: r.Context(), started: started}}, nil
			})}
			p, err := NewOAuthTokenProvider("id", "secret", "https://ws.example.com", "https://workspace.example.com", WithHTTPClient(client))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			result := make(chan error, 1)
			go func() {
				_, err := p.FetchToken(ctx, "c.s.t")
				result <- err
			}()
			<-started
			cancel(tc.cause)
			err = <-result
			var te *TokenError
			if !errors.As(err, &te) || te.IsRetryable() != tc.retryable || !errors.Is(err, tc.cause) {
				t.Fatalf("FetchToken error = %v (retryable=%v), want wrapped %v (retryable=%v)", err, te != nil && te.IsRetryable(), tc.cause, tc.retryable)
			}
		})
	}
}
