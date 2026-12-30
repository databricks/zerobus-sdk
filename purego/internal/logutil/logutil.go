// Package logutil holds small logging helpers shared by SDK packages.
package logutil

import "log/slog"

// Discard returns a logger that drops every record. Configuration that logs
// without a configured logger uses it, so call sites never need a nil check.
func Discard() *slog.Logger { return slog.New(slog.DiscardHandler) }
