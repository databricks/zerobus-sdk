package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IDPTokenSupplier returns the current token of an external identity provider.
type IDPTokenSupplier func(ctx context.Context) (string, error)

// NewFederatedHeadersProvider creates a provider that exchanges the supplier's
// token for a Databricks token (RFC 8693) and caches the result.
//
// An empty clientID selects account-level federation, where cached tokens are
// partitioned by accountIdentity. Otherwise clientID names the service
// principal of workload identity federation and partitions the cache.
func NewFederatedHeadersProvider(
	supplier IDPTokenSupplier,
	clientID, accountIdentity, zerobusEndpoint, ucEndpoint string,
	opts ...OAuthOption,
) (*OAuthHeadersProvider, error) {
	ucEndpoint, err := normalizeUCEndpoint(ucEndpoint)
	if err != nil {
		return nil, fmt.Errorf("auth: oauth: %w", err)
	}
	workspaceID, err := deriveWorkspaceIDFromEndpoint(zerobusEndpoint)
	if err != nil {
		return nil, fmt.Errorf("auth: oauth: %w", err)
	}
	// Federated entries have an empty secret, which an OAuth entry never has,
	// so the two cannot collide in a shared cache.
	cacheID := "fed-al:" + accountIdentity
	if clientID != "" {
		cacheID = "fed-wif:" + clientID
	}
	p := &OAuthTokenProvider{
		clientCredentials: clientCredentials{
			clientID:    clientID,
			workspaceID: workspaceID,
			ucEndpoint:  ucEndpoint,
			client:      &http.Client{Timeout: defaultHTTPTimeout},
		},
		cacheID:  cacheID,
		idpToken: supplier,
	}
	p.applyOptions(opts)
	return &OAuthHeadersProvider{tokenProvider: p}, nil
}

// exchangeToken gets the identity provider's token and exchanges it.
func (p *OAuthTokenProvider) exchangeToken(ctx context.Context, tableName string) (fetchedToken, error) {
	// Build the form first so a bad table name does not call the supplier.
	form, err := p.tokenForm(tableName)
	if err != nil {
		return fetchedToken{}, err
	}
	subjectToken, err := callIDPTokenSupplier(ctx, p.idpToken)
	if err != nil {
		return fetchedToken{}, err
	}
	// Never send a subject that has already expired; the server would only
	// reject it. A retry asks the supplier again.
	if remaining, ok := subjectRemainingLife(subjectToken, p.clock()); ok && remaining <= 0 {
		return fetchedToken{}, &TokenError{
			msg:       "IdP token supplier returned an expired token",
			retryable: true,
		}
	}
	form.Set("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange")
	form.Set("subject_token", subjectToken)
	form.Set("subject_token_type", "urn:ietf:params:oauth:token-type:jwt")
	if p.clientID != "" {
		form.Set("client_id", p.clientID)
	}
	fetched, err := p.requestToken(ctx, form, false)
	if err != nil {
		return fetchedToken{}, err
	}
	return capToSubjectExpiry(fetched, subjectToken, p.clock())
}

// clock returns the token cache's clock, so a test clock also governs the
// subject expiry check.
func (p *OAuthTokenProvider) clock() time.Time {
	if p.cache != nil && p.cache.now != nil {
		return p.cache.now()
	}
	return time.Now()
}

// capToSubjectExpiry caps the exchanged token's lifetime at the subject JWT's
// remaining life, as the Rust SDK does. The exchanged token inherits the
// subject's expiry, but expires_in can be longer. A subject that has already
// expired gives a retryable error, so the token is neither cached nor served.
// A missing expires_in, or a subject without a readable exp, keeps the server's
// value.
func capToSubjectExpiry(fetched fetchedToken, subjectToken string, now time.Time) (fetchedToken, error) {
	if fetched.expiresIn == nil {
		return fetched, nil
	}
	remaining, ok := subjectRemainingLife(subjectToken, now)
	if !ok {
		return fetched, nil
	}
	if remaining <= 0 {
		return fetchedToken{}, newExpiredOnArrivalError()
	}
	if remaining < *fetched.expiresIn {
		fetched.expiresIn = &remaining
	}
	return fetched, nil
}

// maxNumericDate bounds an exp claim before it is converted to a time. It is
// far beyond any real expiry and still an exact float64 value.
const maxNumericDate = 1 << 53

// subjectRemainingLife returns how long the subject JWT stays valid, from its
// exp claim (RFC 7519 NumericDate). It reads the claim without verifying the
// signature: exp only shortens our own cache TTL, and the server validates the
// subject during the exchange. It returns zero for an exp in the past, and
// ok false when the token is not a JWT with a numeric exp.
func subjectRemainingLife(subjectToken string, now time.Time) (remaining time.Duration, ok bool) {
	parts := strings.Split(subjectToken, ".")
	if len(parts) < 2 {
		return 0, false
	}
	// The spec uses unpadded base64url, but some issuers pad the payload.
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		payload, err = base64.URLEncoding.DecodeString(parts[1])
		if err != nil {
			return 0, false
		}
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		return 0, false
	}
	// JSON numbers decode as float64. A fractional exp is truncated to whole
	// seconds, which is far finer than a token TTL needs.
	exp, isNumber := claims["exp"].(float64)
	if !isNumber {
		return 0, false
	}
	exp = math.Max(0, math.Min(math.Trunc(exp), maxNumericDate))
	// time.Time.Sub saturates, so a very distant exp cannot overflow.
	return time.Unix(int64(exp), 0).Sub(now), true
}

// callIDPTokenSupplier calls supplier and classifies a failure as a
// [*TokenError]. An error is retryable unless it says otherwise through
// IsRetryable() bool or the caller's context ended. A panic and an empty token
// are permanent.
func callIDPTokenSupplier(ctx context.Context, supplier IDPTokenSupplier) (token string, err error) {
	defer func() {
		if r := recover(); r != nil {
			token, err = "", &TokenError{msg: fmt.Sprintf("IdP token supplier panicked: %v", r)}
		}
	}()
	token, err = supplier(ctx)
	if err != nil {
		retryable := true
		var classified retryableError
		if errors.As(err, &classified) {
			retryable = classified.IsRetryable()
		}
		if isCallerCancellation(ctx) &&
			(errors.Is(err, ctx.Err()) || errors.Is(err, context.Cause(ctx))) {
			retryable = false
		}
		return "", &TokenError{
			msg:       "IdP token supplier error: " + err.Error(),
			retryable: retryable,
			cause:     idpSupplierError{err},
		}
	}
	if strings.TrimSpace(token) == "" {
		return "", &TokenError{msg: "IdP token supplier returned an empty token"}
	}
	return token, nil
}

// idpSupplierError wraps a supplier error. A gRPC status inside it comes from
// the identity provider, not from Zerobus, so GRPCStatus hides it: an
// Unauthenticated or PermissionDenied status there must not read as a
// rejection of the Databricks token. errors.Is and errors.As still reach it.
type idpSupplierError struct{ err error }

func (e idpSupplierError) Error() string { return e.err.Error() }
func (e idpSupplierError) Unwrap() error { return e.err }

// GRPCStatus reports codes.Unknown, which carries no classification.
func (e idpSupplierError) GRPCStatus() *status.Status {
	return status.New(codes.Unknown, e.err.Error())
}
