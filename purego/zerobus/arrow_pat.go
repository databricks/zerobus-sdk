//go:build zerobus_arrow && zerobus_pat

package zerobus

import (
	"context"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/databricks/zerobus-sdk/purego/internal/auth"
)

// CreateArrowStreamWithPersonalAccessToken opens a Beta Arrow stream with a PAT.
// PAT authentication is Private Preview and needs server-side enablement. This
// method requires both zerobus_arrow and zerobus_pat build tags.
func (s *SDK) CreateArrowStreamWithPersonalAccessToken(ctx context.Context, tableName, token string, schema *arrow.Schema, options *ArrowStreamOptions) (*ArrowStream, error) {
	const op = "CreateArrowStreamWithPersonalAccessToken"
	provider, err := auth.NewPersonalAccessTokenHeadersProvider(token)
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	return s.createArrowStream(ctx, op, tableName, provider, schema, options)
}
