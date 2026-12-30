package transport

import (
	"testing"
	"time"
)

func TestStreamKeepaliveDefaults(t *testing.T) {
	params := defaultKeepaliveParams()
	if params.Time != 30*time.Second {
		t.Errorf("keepalive interval = %s, want 30s", params.Time)
	}
	if params.Timeout != 10*time.Second {
		t.Errorf("keepalive timeout = %s, want 10s", params.Timeout)
	}
	if params.PermitWithoutStream {
		t.Error("keepalive without an active stream is enabled, want disabled")
	}
}
