//go:build zerobus_pat

package stream

import (
	"github.com/databricks/zerobus-sdk/purego/internal/auth"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// canRefreshCredentials reports whether the one-shot retry of a stream's first
// open after an auth rejection applies to p. It does not for the SDK's personal
// access token provider: a rejected PAT stays rejected, so the rejection
// surfaces at once. The check keys on that type rather than on a method a
// provider could implement, so every other provider keeps the retry whatever
// methods it has.
func canRefreshCredentials(p transport.HeadersProvider) bool {
	_, isPAT := p.(*auth.PersonalAccessTokenHeadersProvider)
	return !isPAT
}
