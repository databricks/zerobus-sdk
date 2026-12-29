package zerobus

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
)

// FederatedOption configures the Auth that Federated returns.
type FederatedOption func(*federatedAuth)

// WithClientID selects workload identity federation: the SDK authenticates as
// the Databricks service principal with this client ID, which has a federation
// policy and needs no secret. Leading and trailing whitespace is removed. An
// empty ID makes stream and unary client creation fail.
func WithClientID(id string) FederatedOption {
	id = strings.TrimSpace(id)
	return func(a *federatedAuth) { a.clientID = &id }
}

// The supplier and the client ID are behind pointers so that fmt cannot print
// them when an Auth is an unexported field of another struct, where Format is
// not called.
type federatedAuth struct {
	supplier *func(ctx context.Context) (string, error)
	// clientID is nil for account-level federation.
	clientID *string
	// identity partitions the token cache for account-level federation.
	identity string
}

func (federatedAuth) isAuth() {}

func (federatedAuth) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, "Federated{supplier: <redacted>}")
}

// federatedIdentities numbers the account-level identities. A number is never
// reused, unlike the address of a supplier.
var federatedIdentities atomic.Uint64

// Federated authenticates with a token from an external identity provider, such
// as Microsoft Entra ID. The SDK exchanges the token that supplier returns for
// a Databricks token (RFC 8693 token exchange), caches it, and on next use
// refreshes it before it expires. A federation policy must already exist in
// Databricks.
//
// The token that supplier returns must be a JWT from the identity provider, such
// as an OIDC ID token or a JWT access token. The SDK sends it as a subject token
// of type jwt. The cached Databricks token never outlives the subject's exp claim.
// A token whose exp claim has passed is not sent: the call fails with a
// retryable error, and a retry asks supplier again.
//
// Without options this is account-level federation: the token's subject
// resolves to an identity in the Databricks account. WithClientID selects
// workload identity federation.
//
// Tokens are cached per table in the SDK's token cache, which
// WithTokenCacheEnabled and WithTokenRefreshBuffer configure. For account-level
// federation, the streams and unary clients that use one Auth value share
// tokens, and two Federated calls do not. For workload identity federation,
// all uses of one client ID share tokens, so their suppliers must return tokens
// for the same identity.
//
// supplier is called only when a token must be exchanged, not for each record.
// It must be safe for concurrent use. It gets the context of the operation that
// needs the token; it must return when that context is done and should set its
// own timeouts, because the SDK waits for it.
//
// A supplier error is retried like a failed token request. For a permanent
// failure, return an error that implements IsRetryable() bool and returns
// false; it may be wrapped. An empty or whitespace-only token is a permanent
// failure. A panic in supplier is recovered and is a permanent failure.
func Federated(supplier func(ctx context.Context) (string, error), opts ...FederatedOption) Auth {
	a := federatedAuth{
		supplier: &supplier,
		identity: strconv.FormatUint(federatedIdentities.Add(1), 10),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&a)
		}
	}
	return a
}

func (a federatedAuth) validate() error {
	if a.supplier == nil || *a.supplier == nil {
		return errors.New("auth: oauth: IdP token supplier is required")
	}
	if a.clientID != nil && *a.clientID == "" {
		return errors.New("auth: oauth: federated client ID must not be empty")
	}
	return nil
}

// workloadClientID returns the workload identity client ID, or "" for
// account-level federation.
func (a federatedAuth) workloadClientID() string {
	if a.clientID == nil {
		return ""
	}
	return *a.clientID
}
