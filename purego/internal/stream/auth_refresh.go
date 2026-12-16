//go:build !zerobus_pat

package stream

import "github.com/databricks/zerobus-sdk/purego/internal/transport"

// canRefreshCredentials reports whether the one-shot retry of a stream's first
// open after an auth rejection applies to the stream's headers provider. Every
// provider gets that retry in a build without the zerobus_pat tag, so this
// reports true without inspecting the provider.
func canRefreshCredentials(transport.HeadersProvider) bool { return true }
