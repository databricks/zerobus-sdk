package zerobus

import (
	"fmt"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
)

// Auth selects how a stream or unary client authenticates. The interface is
// sealed so more kinds can be added without a breaking change. Create one with
// OAuth, Headers or, with the zerobus_pat build tag, PersonalAccessToken.
type Auth interface {
	isAuth()
}

// The secret and the provider are behind a pointer so that fmt cannot print
// them when an Auth is an unexported field of another struct, where Format is
// not called.
type oauthAuth struct {
	clientID     string
	clientSecret *string
}

type headersAuth struct {
	provider *HeadersProvider
}

func (oauthAuth) isAuth()   {}
func (headersAuth) isAuth() {}

func (oauthAuth) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, "OAuth{credentials: <redacted>}")
}

func (headersAuth) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, "Headers{provider: <redacted>}")
}

// OAuth authenticates with OAuth client credentials. Streams and unary clients
// share the SDK's token cache, unless WithTokenCacheEnabled(false) turns it
// off.
func OAuth(clientID, clientSecret string) Auth {
	return oauthAuth{clientID: clientID, clientSecret: &clientSecret}
}

// Headers authenticates with a custom headers provider.
func Headers(provider HeadersProvider) Auth {
	return headersAuth{provider: &provider}
}

// providerAuth is an Auth that builds its own provider, such as the
// PersonalAccessToken Auth of the zerobus_pat build tag.
type providerAuth interface {
	headersProvider() (HeadersProvider, error)
}

// resolveAuth preserves the provider validation and the caller's operation name.
func (s *SDK) resolveAuth(op string, a Auth) (HeadersProvider, error) {
	var provider HeadersProvider
	var err error
	switch a := a.(type) {
	case nil:
		err = fmt.Errorf("auth is required")
	case oauthAuth:
		opts := []auth.OAuthOption{auth.WithSharedTokenCache(s.tokenCache)}
		if s.httpClient != nil {
			opts = append(opts, auth.WithHTTPClient(s.httpClient))
		}
		provider, err = auth.NewOAuthHeadersProvider(a.clientID, *a.clientSecret, s.zerobusEndpoint, s.ucEndpoint, opts...)
	case headersAuth:
		if a.provider != nil {
			provider = *a.provider
		}
		if provider == nil {
			err = fmt.Errorf("headers provider is required")
		}
	case providerAuth:
		provider, err = a.headersProvider()
	default:
		err = fmt.Errorf("unsupported auth")
	}
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	return provider, nil
}
