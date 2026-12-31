package zerobus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
)

// OAuthToken is returned by [GetToken]. String and GoString redact AccessToken.
type OAuthToken struct {
	AccessToken string
	// ExpiresAt is measured from when the request was sent. It is the zero
	// time if the server reported no lifetime.
	ExpiresAt time.Time
}

func (t OAuthToken) String() string {
	expiresAt := "none"
	if !t.ExpiresAt.IsZero() {
		expiresAt = t.ExpiresAt.Format(time.RFC3339)
	}
	return "OAuthToken{AccessToken:<redacted> ExpiresAt:" + expiresAt + "}"
}

func (t OAuthToken) GoString() string {
	return fmt.Sprintf("zerobus.OAuthToken{AccessToken:%q, ExpiresAt:%#v}", "<redacted>", t.ExpiresAt)
}

// GetToken fetches the table-scoped OAuth token the SDK uses for its streams,
// e.g. for a Kafka client's SASL/OAUTHBEARER. Every call mints a new token.
// The request is bounded by ctx and a 30-second timeout. It uses the proxy
// environment variables in the README; a selected proxy URL that is not http:// or
// https:// returns a non-retryable error.
//
// The error is an *Error. A dropped connection or interrupted response body is
// retryable; invalid input, caller cancellation, 4xx, and malformed JSON are not.
func GetToken(
	ctx context.Context,
	workspaceURL, tableName, clientID, clientSecret, workspaceID string,
) (OAuthToken, error) {
	token, expiresAt, err := auth.MintToken(ctx, workspaceURL, tableName, clientID, clientSecret, workspaceID)
	if err != nil {
		var tokenErr *auth.TokenError
		return OAuthToken{}, &Error{
			Op:        "GetToken",
			cause:     err,
			retryable: errors.As(err, &tokenErr) && tokenErr.IsRetryable(),
		}
	}
	return OAuthToken{AccessToken: token, ExpiresAt: expiresAt}, nil
}
