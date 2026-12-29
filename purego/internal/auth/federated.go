package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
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
	form.Set("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange")
	form.Set("subject_token", subjectToken)
	form.Set("subject_token_type", "urn:ietf:params:oauth:token-type:jwt")
	if p.clientID != "" {
		form.Set("client_id", p.clientID)
	}
	return p.requestToken(ctx, form, false)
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
			cause:     err,
		}
	}
	if strings.TrimSpace(token) == "" {
		return "", &TokenError{msg: "IdP token supplier returned an empty token"}
	}
	return token, nil
}
