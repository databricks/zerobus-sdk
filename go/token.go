package zerobus

import (
	"fmt"
	"time"
)

// OAuthToken is returned by [GetToken]. String and GoString redact AccessToken.
type OAuthToken struct {
	AccessToken string
	// ExpiresAt is measured from when the request was sent. It is the zero
	// time if the server reported no lifetime.
	ExpiresAt time.Time
}

func (t OAuthToken) String() string {
	return fmt.Sprintf("OAuthToken{AccessToken: <redacted>, ExpiresAt: %v}", t.ExpiresAt)
}

func (t OAuthToken) GoString() string {
	return t.String()
}

// GetToken fetches the table-scoped OAuth token the SDK uses for its streams,
// e.g. for a Kafka client's SASL/OAUTHBEARER. Every call mints a new token.
// It blocks for at most 30 seconds.
//
// The error is a *ZerobusError, non-retryable for invalid input or a rejected
// request.
func GetToken(workspaceURL, tableName, clientID, clientSecret, workspaceID string) (OAuthToken, error) {
	accessToken, expiresAtMs, err := getToken(workspaceURL, tableName, clientID, clientSecret, workspaceID)
	if err != nil {
		return OAuthToken{}, err
	}
	token := OAuthToken{AccessToken: accessToken}
	if expiresAtMs != 0 {
		token.ExpiresAt = time.UnixMilli(int64(expiresAtMs))
	}
	return token, nil
}
