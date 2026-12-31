//go:build !zerobus_arrow

package arrowproto

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

const dictionaryHydrationEnabled = false

func takeDictionary(*array.Dictionary, memory.Allocator) (arrow.Array, error) {
	return nil, dictionaryNotAvailable()
}
