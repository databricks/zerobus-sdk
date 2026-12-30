//go:build zerobus_pat

package zerobus

import (
	"context"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
)

// NewPersonalAccessTokenHeadersProvider returns a HeadersProvider that
// authenticates with a Databricks personal access token (PAT), for use with
// CreateStreamWithProvider or NewUnaryClientWithProvider. Most callers use
// CreateStreamWithPersonalAccessToken instead, which documents the behavior.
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

// CreateStreamWithPersonalAccessToken opens an ingestion stream for tableName
// authenticated with a Databricks personal access token (PAT). Stream creation
// otherwise behaves like CreateStream, including WithWaitForReady.
//
// Private Preview: PAT authentication for Zerobus requires server-side
// enablement. This method is compiled only with the zerobus_pat build tag
// (go build -tags zerobus_pat).
//
// Create the PAT with the zerobus API scope in the workspace that the Zerobus
// endpoint belongs to. The SDK sends it as a bearer token when it creates or
// recovers the stream and never exchanges, caches, or refreshes it, so the
// workspace URL passed to New is not used. Once the token expires or is
// revoked, creating or recovering the stream fails with a non-retryable error;
// unlike CreateStream, the first open is not retried after an authentication
// rejection, because retrying cannot change the token.
//
// An empty or whitespace-only token, or one with control or non-ASCII
// characters, is rejected before any connection is made. Errors never contain
// the token. A tableName that is not catalog.schema.table (unquoted, three
// non-empty parts; no part can contain a dot) or a WithProto descriptor that
// does not parse also fails with a non-retryable *Error before it connects.
func (s *SDK) CreateStreamWithPersonalAccessToken(
	ctx context.Context,
	tableName, token string,
	opts ...StreamOption,
) (*Stream, error) {
	const op = "CreateStreamWithPersonalAccessToken"
	provider, err := auth.NewPersonalAccessTokenHeadersProvider(token)
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	return s.createStream(ctx, op, tableName, provider, opts...)
}
