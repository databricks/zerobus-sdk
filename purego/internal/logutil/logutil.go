// Package logutil holds small logging helpers shared by SDK packages.
package logutil

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
)

// Discard returns a logger that drops every record. Configuration that logs
// without a configured logger uses it, so call sites never need a nil check.
func Discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

// FailureReason names an error for a log field, so one log query tells a
// rejected secret from a timeout. The reason is a fixed class: httpStatus for
// an HTTP error response, else canceled, timeout, network, or a generic class.
// Never the error text, which can carry response bodies or credentials.
func FailureReason(err error, httpStatus int) string {
	if httpStatus != 0 {
		return fmt.Sprintf("http_%d", httpStatus)
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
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
