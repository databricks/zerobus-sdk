package logutil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"testing"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
)

// FailureReason maps an error to a fixed class: the HTTP status of an error in
// the chain, else canceled, timeout, network, or a generic class.
// Never the error text, which can carry response bodies or credentials.
func TestFailureReason(t *testing.T) {
	timeoutErr := &net.OpError{Op: "dial", Err: &timeoutError{}}
	plainNetErr := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	// A net.Error whose Timeout() reports false and no OpError stays generic.
	urlErr := &url.Error{Op: "Get", URL: "https://example.com", Err: errors.New("refused")}

	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"http status", statusError(401), "http_401"},
		{"http status over canceled", fmt.Errorf("%w: %w", statusError(500), context.Canceled), "http_500"},
		{"canceled", context.Canceled, "canceled"},
		{"canceled wrapped", fmt.Errorf("mint: %w", context.Canceled), "canceled"},
		{"deadline", context.DeadlineExceeded, "timeout"},
		{"header budget", fmt.Errorf("mint: %w", authctx.ErrHeadersBudgetExceeded), "timeout"},
		{"net timeout", timeoutErr, "timeout"},
		{"network", plainNetErr, "network"},
		{"net.Error without timeout", urlErr, "error"},
		{"status in the chain", fmt.Errorf("open: %w", statusError(503)), "http_503"},
		{"plain error", errors.New("boom"), "error"},
		{"nil error", nil, "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := FailureReason(tc.err)
			if got != tc.want {
				t.Fatalf("FailureReason(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

type timeoutError struct{}

func (*timeoutError) Error() string { return "i/o timeout" }
func (*timeoutError) Timeout() bool { return true }

type statusError int

func (e statusError) Error() string   { return "http error" }
func (e statusError) HTTPStatus() int { return int(e) }
