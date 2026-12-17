//go:build zerobus_pat

package zerobus

import (
	"errors"
	"strings"
	"testing"
)

// testPersonalAccessToken is a placeholder, not a real credential; it is
// distinctive so a leak into an error message is easy to detect.
const testPersonalAccessToken = "dapi-go-unit-test-pat"

func patTestOptions() *StreamConfigurationOptions {
	options := DefaultStreamConfigurationOptions()
	options.RecordType = RecordTypeJson
	// Fail fast on an unreachable endpoint instead of retrying for the default
	// recovery window.
	options.Recovery = false
	options.RecoveryTimeoutMs = 2000
	return options
}

func TestCreateStreamWithPersonalAccessTokenErrors(t *testing.T) {
	tests := []struct {
		name     string
		endpoint string
		token    string
		// wantMessage is a substring of the user-facing error message; empty skips the check.
		wantMessage      string
		wantNonRetryable bool
	}{
		{
			name:             "empty token is rejected before connecting",
			endpoint:         "http://127.0.0.1:1",
			token:            "",
			wantMessage:      "personal access token must not be empty",
			wantNonRetryable: true,
		},
		{
			// The core rejects it with the empty-token error.
			name:             "whitespace-only token is rejected before connecting",
			endpoint:         "http://127.0.0.1:1",
			token:            " \t",
			wantMessage:      "personal access token must not be empty",
			wantNonRetryable: true,
		},
		{
			name:             "token with a NUL byte is rejected before connecting",
			endpoint:         "http://127.0.0.1:1",
			token:            "dapi-go\x00-unit-test-pat",
			wantMessage:      "personal access token must not contain a NUL byte",
			wantNonRetryable: true,
		},
		{
			name:             "token with invalid UTF-8 is rejected before connecting",
			endpoint:         "http://127.0.0.1:1",
			token:            "dapi-\xff-unit",
			wantMessage:      "personal access token must be valid UTF-8",
			wantNonRetryable: true,
		},
		{
			// The core builds the request headers before it connects.
			name:             "token that is invalid in a header value is rejected before connecting",
			endpoint:         "http://127.0.0.1:1",
			token:            "dapi-go\r\nunit-test-pat",
			wantMessage:      "not a valid HTTP header value",
			wantNonRetryable: true,
		},
		{
			// Nothing listens on port 1, so the connection fails.
			name:     "unreachable endpoint surfaces ZerobusError without the token",
			endpoint: "http://127.0.0.1:1",
			token:    testPersonalAccessToken,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sdk, err := NewZerobusSdk(tt.endpoint, "https://workspace.cloud.databricks.com")
			if err != nil {
				t.Fatalf("NewZerobusSdk: %v", err)
			}
			defer sdk.Free()

			stream, err := sdk.CreateStreamWithPersonalAccessToken(
				TableProperties{TableName: "catalog.schema.table"},
				tt.token,
				patTestOptions(),
			)
			if err == nil {
				stream.Close()
				t.Fatal("expected CreateStreamWithPersonalAccessToken to fail")
			}

			var zbErr *ZerobusError
			if !errors.As(err, &zbErr) {
				t.Fatalf("expected *ZerobusError, got %T: %v", err, err)
			}
			if tt.wantMessage != "" && !strings.Contains(zbErr.Message, tt.wantMessage) {
				t.Errorf("error message %q does not contain %q", zbErr.Message, tt.wantMessage)
			}
			if tt.wantNonRetryable && zbErr.IsRetryable {
				t.Errorf("expected a non-retryable error, got: %v", err)
			}
			// The FFI would see a NUL-containing token only up to the NUL.
			prefix, _, _ := strings.Cut(tt.token, "\x00")
			if prefix != "" && strings.Contains(err.Error(), prefix) {
				t.Errorf("error message must not contain the token: %v", err)
			}
		})
	}
}

func TestCreateStreamWithPersonalAccessTokenAfterFree(t *testing.T) {
	sdk, err := NewZerobusSdk(
		"https://workspace.zerobus.databricks.com",
		"https://workspace.cloud.databricks.com",
	)
	if err != nil {
		t.Fatalf("NewZerobusSdk: %v", err)
	}
	sdk.Free()

	_, err = sdk.CreateStreamWithPersonalAccessToken(
		TableProperties{TableName: "catalog.schema.table"},
		testPersonalAccessToken,
		nil,
	)

	var zbErr *ZerobusError
	if !errors.As(err, &zbErr) {
		t.Fatalf("expected *ZerobusError, got %T: %v", err, err)
	}
	if zbErr.Message != "SDK has been freed" || zbErr.IsRetryable {
		t.Errorf("got %+v, want non-retryable \"SDK has been freed\"", zbErr)
	}
}
