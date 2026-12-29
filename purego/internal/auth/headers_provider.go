// Package auth provides authentication for the Zerobus pure-Go SDK.
//
// Authentication is expressed through [HeadersProvider], which supplies the gRPC
// metadata headers for a stream. [OAuthHeadersProvider] mints Unity Catalog
// OAuth 2.0 tokens per table (backed by [OAuthTokenProvider]'s cache), and
// [StaticHeadersProvider] returns a fixed headers map for tests or externally
// managed credentials. With the zerobus_pat build tag,
// PersonalAccessTokenHeadersProvider sends a fixed Databricks personal access
// token (Private Preview).
package auth

import (
	"context"
	"maps"
	"strings"
	"sync"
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
type HeadersProvider interface {
	GetHeaders(ctx context.Context, tableName string) (map[string]string, error)
	Invalidate(ctx context.Context, tableName string)
}

var (
	_ HeadersProvider = (*OAuthHeadersProvider)(nil)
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
	return bearerHeaders(token, tableName), nil
}

// Invalidate drops the cached token for tableName so the next GetHeaders
// re-mints. Transport open calls this on a server auth rejection.
func (p *OAuthHeadersProvider) Invalidate(ctx context.Context, tableName string) {
	p.tokenProvider.Invalidate(ctx, tableName)
}

// ForAttempt returns a view of p for one request attempt. Its Invalidate drops
// only the token that the attempt was served, so a late rejection cannot drop a
// newer token that a concurrent attempt minted.
func (p *OAuthHeadersProvider) ForAttempt() *OAuthAttemptProvider {
	return &OAuthAttemptProvider{owner: p}
}

// OAuthAttemptProvider is the per-attempt view returned by
// [OAuthHeadersProvider.ForAttempt]. Use one view per attempt.
type OAuthAttemptProvider struct {
	owner  *OAuthHeadersProvider
	mu     sync.Mutex
	served string
}

// GetHeaders behaves like [OAuthHeadersProvider.GetHeaders] and records the
// token it returns for a later Invalidate.
func (a *OAuthAttemptProvider) GetHeaders(ctx context.Context, tableName string) (map[string]string, error) {
	token, err := a.owner.tokenProvider.Token(ctx, tableName)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.served = token
	a.mu.Unlock()
	return bearerHeaders(token, tableName), nil
}

// Invalidate drops the token this attempt was served, if it is still cached.
// An attempt that was never served a token has nothing to drop.
func (a *OAuthAttemptProvider) Invalidate(_ context.Context, tableName string) {
	a.mu.Lock()
	token := a.served
	a.mu.Unlock()
	if token != "" {
		a.owner.tokenProvider.invalidateToken(tableName, token)
	}
}

// bearerHeaders formats a minted token as the authorization and table-name
// metadata that the server expects.
func bearerHeaders(token, tableName string) map[string]string {
	return map[string]string{
		"authorization":                   "Bearer " + token,
		"x-databricks-zerobus-table-name": strings.TrimSpace(tableName),
	}
}

// nonRetryableError is an error that stream recovery does not retry.
type nonRetryableError struct{ msg string }

func (e *nonRetryableError) Error() string   { return e.msg }
func (*nonRetryableError) IsRetryable() bool { return false }

// errEmptyStaticHeaders is returned by a StaticHeadersProvider with no headers.
// A retry cannot fix it, so the stream fails at once with this error.
var errEmptyStaticHeaders = &nonRetryableError{msg: "auth: static headers are empty"}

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
		return nil, errEmptyStaticHeaders
	}
	out := make(map[string]string, len(p.headers))
	maps.Copy(out, p.headers)
	return out, nil
}

// Invalidate is a no-op for static headers.
func (p *StaticHeadersProvider) Invalidate(_ context.Context, _ string) {}
