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

// FailureReason maps an error to a fixed class: the HTTP status code when the
// caller extracted one, else canceled, timeout, network, or a generic class.
// Never the error text, which can carry response bodies or credentials.
func TestFailureReason(t *testing.T) {
	timeoutErr := &net.OpError{Op: "dial", Err: &timeoutError{}}
	plainNetErr := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	// A net.Error whose Timeout() reports false and no OpError stays generic.
	urlErr := &url.Error{Op: "Get", URL: "https://example.com", Err: errors.New("refused")}

	for _, tc := range []struct {
		name       string
		err        error
		httpStatus int
		want       string
	}{
		{"http status wins", errors.New("any"), 401, "http_401"},
		{"http status over canceled", context.Canceled, 500, "http_500"},
		{"canceled", context.Canceled, 0, "canceled"},
		{"canceled wrapped", fmt.Errorf("mint: %w", context.Canceled), 0, "canceled"},
		{"deadline", context.DeadlineExceeded, 0, "timeout"},
		{"header budget", fmt.Errorf("mint: %w", authctx.ErrHeadersBudgetExceeded), 0, "timeout"},
		{"net timeout", timeoutErr, 0, "timeout"},
		{"network", plainNetErr, 0, "network"},
		{"net.Error without timeout", urlErr, 0, "error"},
		{"status in the chain", fmt.Errorf("open: %w", statusError(503)), 0, "http_503"},
		{"plain error", errors.New("boom"), 0, "error"},
		{"nil error", nil, 0, "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := FailureReason(tc.err, tc.httpStatus)
			if got != tc.want {
				t.Fatalf("FailureReason(%v, %d) = %q, want %q", tc.err, tc.httpStatus, got, tc.want)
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
