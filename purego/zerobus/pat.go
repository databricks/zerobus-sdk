//go:build zerobus_pat

package zerobus

import (
	"context"
	"fmt"
	"io"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
)

// NewPersonalAccessTokenHeadersProvider returns a HeadersProvider that
// authenticates with a Databricks personal access token (PAT), for use with
// Headers. Most callers use PersonalAccessToken instead, which documents the
// behavior.
// The token is redacted when the provider is formatted with fmt.
//
// Private Preview: PAT authentication for Zerobus requires server-side
// enablement. This function is compiled only with the zerobus_pat build tag
// (go build -tags zerobus_pat).
//
// It returns a non-retryable error, which never contains the token, for an
// empty or whitespace-only token or one with control or non-ASCII characters.
func NewPersonalAccessTokenHeadersProvider(token string) (HeadersProvider, error) {
	provider, err := auth.NewPersonalAccessTokenHeadersProvider(token)
	if err != nil {
		return nil, &Error{Op: "NewPersonalAccessTokenHeadersProvider", cause: err, retryable: false}
	}
	return provider, nil
}

// The token is behind a pointer for the same reason as the OAuth secret.
type patAuth struct{ token *string }

func (patAuth) isAuth() {}

func (patAuth) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "PersonalAccessToken{token: <redacted>}")
}

func (a patAuth) headersProvider() (HeadersProvider, error) {
	return auth.NewPersonalAccessTokenHeadersProvider(*a.token)
}

// PersonalAccessToken authenticates with a personal access token (PAT). It is
// available only with the zerobus_pat build tag. PAT authentication for Zerobus
// is in Private Preview and requires server-side enablement.
//
// Create the PAT with the zerobus API scope in the workspace that the Zerobus
// endpoint belongs to. The SDK sends it as a bearer token and never exchanges,
// caches, or refreshes it. The workspace URL is not used for authentication.
// An expired or revoked token causes a non-retryable authentication error.
// Stream first-open does not retry an authentication rejection.
//
// An empty or whitespace-only token, or one with control or non-ASCII
// characters, is rejected before any connection is made. Errors never contain
// the token.
func PersonalAccessToken(token string) Auth {
	return patAuth{token: &token}
}

// CreateStreamWithPersonalAccessToken opens a stream with a PAT.
//
// Deprecated: use CreateStreamWithAuth with PersonalAccessToken(token).
// CreateStreamWithPersonalAccessToken will be removed before v1.0.0.
func (s *SDK) CreateStreamWithPersonalAccessToken(
	ctx context.Context,
	tableName, token string,
	opts ...StreamOption,
) (*Stream, error) {
	return s.createStreamWithAuth(ctx, "CreateStreamWithPersonalAccessToken", tableName, PersonalAccessToken(token), opts...)
}
