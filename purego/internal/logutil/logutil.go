// Package logutil holds small logging helpers shared by SDK packages.
package logutil

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
)

// Discard returns a logger that drops every record. Configuration that logs
// without a configured logger uses it, so call sites never need a nil check.
func Discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

// FailureReason names an error for a log field, so one log query tells a
// rejected secret from a timeout. The reason is a fixed class: httpStatus for
// an HTTP error response, or the status of an error in the chain with an
// HTTPStatus method, else canceled, timeout, network, or a generic class.
// Stream and unary retry logs fall back to the same classes.
// Never the error text, which can carry response bodies or credentials.
func FailureReason(err error, httpStatus int) string {
	var hs interface{ HTTPStatus() int }
	if httpStatus == 0 && errors.As(err, &hs) {
		httpStatus = hs.HTTPStatus()
	}
	if httpStatus != 0 {
		return fmt.Sprintf("http_%d", httpStatus)
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded),
		// The SDK's own header budget can be the only cause in the chain.
		errors.Is(err, authctx.ErrHeadersBudgetExceeded):
		return "timeout"
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "timeout"
	}
	var oe *net.OpError
	if errors.As(err, &oe) {
		return "network"
	}
	return "error"
}
