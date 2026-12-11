package stream

import "github.com/databricks/zerobus-sdk/purego/internal/transport"

// CanRefreshCredentials reports whether the one-shot retry after an auth
// rejection applies to p. It is for use by other internal clients.
func CanRefreshCredentials(p transport.HeadersProvider) bool {
	return canRefreshCredentials(p)
}
