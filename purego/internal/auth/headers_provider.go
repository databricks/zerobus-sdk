// Package auth provides authentication for the Zerobus pure-Go SDK.
//
// Authentication is expressed through [HeadersProvider], which supplies the gRPC
// metadata headers for a stream. Three implementations are provided:
// [OAuthHeadersProvider] mints Unity Catalog OAuth 2.0 tokens per table (backed
// by [OAuthTokenProvider]'s cache), [PersonalAccessTokenHeadersProvider] sends a
// fixed Databricks personal access token (Private Preview), and
// [StaticHeadersProvider] returns a fixed headers map for tests or externally
// managed credentials.
package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"unicode"
)

// HeadersProvider provides gRPC metadata headers for stream authentication.
//
// GetHeaders returns headers for the given tableName. The transport layer will
// always enforce the authoritative table-name header from stream-open params.
// Implementations may include it as well.
//
// Invalidate is called on server auth rejection so any cached credentials can
// be dropped before the next open attempt. It must not block on network I/O:
// transport Open calls it synchronously on the failure path, and the ctx it
// receives may already be cancelled.
//
// A provider may also implement CanRefresh() bool; returning false skips the
// one-shot first-open retry after an auth rejection, for a fixed credential.
type HeadersProvider interface {
	GetHeaders(ctx context.Context, tableName string) (map[string]string, error)
	Invalidate(ctx context.Context, tableName string)
}

var (
	_ HeadersProvider = (*OAuthHeadersProvider)(nil)
	_ HeadersProvider = (*PersonalAccessTokenHeadersProvider)(nil)
	_ HeadersProvider = (*StaticHeadersProvider)(nil)
)

// OAuthHeadersProvider adapts an [OAuthTokenProvider] to the [HeadersProvider]
// seam: it mints per-table Unity Catalog OAuth tokens on demand and formats them
// as gRPC auth metadata. The token cache and OAuth options are configured at
// construction via [NewOAuthHeadersProvider].
type OAuthHeadersProvider struct {
	tokenProvider *OAuthTokenProvider
}

// NewOAuthHeadersProvider creates an OAuth-backed headers provider. The
// arguments and options are those of [NewOAuthTokenProvider].
func NewOAuthHeadersProvider(
	clientID, clientSecret, zerobusEndpoint, ucEndpoint string,
	opts ...OAuthOption,
) (*OAuthHeadersProvider, error) {
	p, err := NewOAuthTokenProvider(clientID, clientSecret, zerobusEndpoint, ucEndpoint, opts...)
	if err != nil {
		return nil, err
	}
	return &OAuthHeadersProvider{tokenProvider: p}, nil
}

// GetHeaders mints (or serves a cached) token for tableName and returns it as a
// "Bearer" authorization header. It may block on the token mint, bounded by ctx.
// The table-name header is included as a convenience; transport open treats its
// own stream-open TableName as authoritative and overwrites it.
func (p *OAuthHeadersProvider) GetHeaders(ctx context.Context, tableName string) (map[string]string, error) {
	token, err := p.tokenProvider.Token(ctx, tableName)
	if err != nil {
		return nil, err
	}
	return map[string]string{
		"authorization":                   "Bearer " + token,
		"x-databricks-zerobus-table-name": strings.TrimSpace(tableName),
	}, nil
}

// Invalidate drops the cached token for tableName so the next GetHeaders
// re-mints. Transport open calls this on a server auth rejection.
func (p *OAuthHeadersProvider) Invalidate(ctx context.Context, tableName string) {
	p.tokenProvider.Invalidate(ctx, tableName)
}

// StaticHeadersProvider returns a fixed header set.
type StaticHeadersProvider struct {
	headers map[string]string
}

// NewStaticHeadersProvider returns a provider that returns the same headers on
// every call.
func NewStaticHeadersProvider(headers map[string]string) *StaticHeadersProvider {
	cloned := make(map[string]string, len(headers))
	for k, v := range headers {
		cloned[k] = strings.TrimSpace(v)
	}
	return &StaticHeadersProvider{headers: cloned}
}

// GetHeaders returns a copy of the configured headers.
func (p *StaticHeadersProvider) GetHeaders(_ context.Context, _ string) (map[string]string, error) {
	if len(p.headers) == 0 {
		return nil, fmt.Errorf("auth: static headers are empty")
	}
	out := make(map[string]string, len(p.headers))
	maps.Copy(out, p.headers)
	return out, nil
}

// Invalidate is a no-op for static headers.
func (p *StaticHeadersProvider) Invalidate(_ context.Context, _ string) {}

// PersonalAccessTokenHeadersProvider authenticates streams with a Databricks
// personal access token (PAT). Private Preview: PAT authentication for Zerobus
// requires server-side enablement.
//
// It sends the token as a "Bearer" authorization header on every stream open,
// holds no cache, and makes no network calls. A PAT cannot be refreshed, so
// Invalidate is a no-op and CanRefresh reports false: once the token expires or
// is revoked, opening a stream fails with an authentication error that is not
// retried. Formatting the provider with fmt redacts the token.
//
// Create it with [NewPersonalAccessTokenHeadersProvider]. The zero value has no
// token, and its GetHeaders returns a non-retryable error.
type PersonalAccessTokenHeadersProvider struct {
	// A pointer, so that fmt paths which skip Format (a bad verb such as %w,
	// or a provider in an unexported field) print an address, not the token.
	token *string
}

// errNoPersonalAccessToken is returned by GetHeaders on a zero-value provider.
var errNoPersonalAccessToken = &nonRetryableError{
	msg: "auth: personal access token provider has no token; create it with NewPersonalAccessTokenHeadersProvider",
}

// nonRetryableError is an error that stream recovery does not retry.
type nonRetryableError struct{ msg string }

func (e *nonRetryableError) Error() string   { return e.msg }
func (*nonRetryableError) IsRetryable() bool { return false }

// NewPersonalAccessTokenHeadersProvider returns a provider that sends token.
// Surrounding whitespace is trimmed. It rejects an empty or whitespace-only
// token, and one containing control or non-ASCII characters (which gRPC cannot
// send), without echoing the token in the error.
func NewPersonalAccessTokenHeadersProvider(token string) (*PersonalAccessTokenHeadersProvider, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, errors.New("auth: personal access token must not be empty")
	}
	// Must match transport.isUsableAsHeaderValue, or every open would fail.
	for _, r := range token {
		if r > unicode.MaxASCII || unicode.IsControl(r) {
			return nil, errors.New("auth: personal access token contains control or non-ASCII characters (check for embedded newlines or curly quotes)")
		}
	}
	return &PersonalAccessTokenHeadersProvider{token: &token}, nil
}

// GetHeaders returns the token as a "Bearer" authorization header. The
// table-name header is included as a convenience; transport open treats its own
// stream-open TableName as authoritative and overwrites it.
func (p *PersonalAccessTokenHeadersProvider) GetHeaders(_ context.Context, tableName string) (map[string]string, error) {
	if p.token == nil {
		return nil, errNoPersonalAccessToken
	}
	return map[string]string{
		"authorization":                   "Bearer " + *p.token,
		"x-databricks-zerobus-table-name": strings.TrimSpace(tableName),
	}, nil
}

// Invalidate is a no-op: a PAT has no cached state to drop or re-mint.
func (*PersonalAccessTokenHeadersProvider) Invalidate(context.Context, string) {}

// CanRefresh reports false. A rejected PAT stays rejected, so the stream
// lifecycle skips the credential-refresh retry it gives refreshable providers.
func (*PersonalAccessTokenHeadersProvider) CanRefresh() bool { return false }

// String returns a description of the provider with the token redacted.
func (PersonalAccessTokenHeadersProvider) String() string {
	return "PersonalAccessTokenHeadersProvider{token: <redacted>}"
}

// Format redacts the token for every fmt verb, including %#v and %d, which would
// otherwise print the struct's fields. String and Format use value receivers so
// a dereferenced copy is redacted too.
func (p PersonalAccessTokenHeadersProvider) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, p.String())
}
