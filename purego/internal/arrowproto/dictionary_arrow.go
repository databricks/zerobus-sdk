//go:build zerobus_arrow

package arrowproto

import (
	"context"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// The zerobus_arrow tag enables Flight dictionary hydration with arrow-go compute.
const dictionaryHydrationEnabled = true

func takeDictionary(dict *array.Dictionary, allocator memory.Allocator) (arrow.Array, error) {
	ctx := compute.WithAllocator(context.Background(), allocator)
	return compute.TakeArray(ctx, dict.Dictionary(), dict.Indices())
}
