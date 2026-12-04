//go:build zerobus_pat

package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode"
)

var _ HeadersProvider = (*PersonalAccessTokenHeadersProvider)(nil)

// PersonalAccessTokenHeadersProvider authenticates streams with a Databricks
// personal access token (PAT). Private Preview: PAT authentication for Zerobus
// requires server-side enablement. It is compiled only with the zerobus_pat
// build tag.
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
