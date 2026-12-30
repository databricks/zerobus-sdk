package zerobus

import (
	"context"
	"io"
	"log/slog"
	"testing"
)

func TestLoggerDefaultAndNilAreSilent(t *testing.T) {
	configured := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, opts := range [][]Option{nil, {WithLogger(nil)}, {WithLogger(configured), WithLogger(nil)}} {
		cfg := defaultSDKConfig()
		for _, opt := range opts {
			opt(&cfg)
		}
		sdk := newSDK(nil, "", "", cfg)
		if sdk.logger.Enabled(context.Background(), slog.LevelError) {
			t.Fatal("default logger is enabled")
		}
		if err := sdk.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
