package arrowproto

import (
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// unionCodeSlackBytes is how far past its length the arrow-go IPC writer can
// read a union type-codes buffer. For a sliced union it reads the codes from
// the offset to a 64-byte padded length, and it caps that length at the whole
// buffer length, not at the bytes left after the offset. So a slice that ends
// near the buffer end reads up to 63 bytes past it.
const unionCodeSlackBytes = 64

// schemaHasSparseUnion reports whether any field, at any depth, is a sparse
// union. New rejects dense unions and union dictionary values.
func schemaHasSparseUnion(schema *arrow.Schema) bool {
	return slices.ContainsFunc(schema.Fields(), func(field arrow.Field) bool {
		return typeHasSparseUnion(field.Type)
	})
}

func typeHasSparseUnion(typ arrow.DataType) bool {
	switch typ := typ.(type) {
	case *arrow.SparseUnionType:
		return true
	case arrow.ExtensionType:
		return typeHasSparseUnion(typ.StorageType())
	case arrow.NestedType:
		return slices.ContainsFunc(typ.Fields(), func(field arrow.Field) bool {
			return typeHasSparseUnion(field.Type)
		})
	}
	return false
}

// padUnionCodes returns nil when batch is safe to write, or a copy whose
// sliced sparse-union type codes have unionCodeSlackBytes of spare capacity.
// The caller releases the copy. It runs only for schemas with a sparse union.
func (p *Protocol) padUnionCodes(batch arrow.RecordBatch) arrow.RecordBatch {
	if !p.hasSparseUnion {
		return nil
	}
	var columns []arrow.Array
	for index, column := range batch.Columns() {
		data := padUnionData(column.Data(), false)
		if data == nil {
			continue
		}
		if columns == nil {
			columns = slices.Clone(batch.Columns())
		}
		columns[index] = array.MakeFromData(data)
		data.Release()
		defer columns[index].Release()
	}
	if columns == nil {
		return nil
	}
	return array.NewRecordBatch(batch.Schema(), columns, batch.NumRows())
}

// padUnionData returns nil when data needs no copy, or new data that shares
// every buffer except the padded type codes. sliced is true when an ancestor
// may give data a non-zero offset at write time. Only struct and sparse-union
// parents pass their offset on as is; other parents count as sliced.
func padUnionData(data arrow.ArrayData, sliced bool) *array.Data {
	// New rejects union dictionary values, and the dictionary is not a child.
	if data.DataType().ID() == arrow.DICTIONARY {
		return nil
	}
	sliced = sliced || data.Offset() != 0
	childSliced := sliced
	switch data.DataType().ID() {
	case arrow.STRUCT, arrow.SPARSE_UNION, arrow.EXTENSION:
	default:
		childSliced = true
	}

	children := data.Children()
	var newChildren []arrow.ArrayData
	for index, child := range children {
		padded := padUnionData(child, childSliced)
		if padded == nil {
			continue
		}
		if newChildren == nil {
			newChildren = slices.Clone(children)
		}
		newChildren[index] = padded
		defer padded.Release()
	}

	buffers := data.Buffers()
	var newBuffers []*memory.Buffer
	if data.DataType().ID() == arrow.SPARSE_UNION && sliced &&
		len(buffers) > 1 && buffers[1] != nil &&
		cap(buffers[1].Bytes())-buffers[1].Len() < unionCodeSlackBytes {
		codes := make([]byte, buffers[1].Len(), buffers[1].Len()+unionCodeSlackBytes)
		copy(codes, buffers[1].Bytes())
		padded := memory.NewBufferBytes(codes)
		defer padded.Release()
		newBuffers = slices.Clone(buffers)
		newBuffers[1] = padded
	}

	if newChildren == nil && newBuffers == nil {
		return nil
	}
	if newChildren == nil {
		newChildren = children
	}
	if newBuffers == nil {
		newBuffers = buffers
	}
	return array.NewData(
		data.DataType(), data.Len(), newBuffers, newChildren, data.NullN(), data.Offset(),
	)
}
