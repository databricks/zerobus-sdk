//go:build !zerobus_arrow

package arrowproto

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
)

func TestDictionaryRequiresArrowBuildTag(t *testing.T) {
	dict := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dict}}, nil)
	_, err := New(schema, Options{})
	assertInvalidIPC(t, err, "arrow protocol: dictionary fields are not supported by Flight encoding")
}
