package arrowproto

import (
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// unionCodeSlackBytes is how far past its length the arrow-go v18.7.0 IPC
// writer can read a union type-codes buffer. For a sliced union it reads the
// codes from the offset to a 64-byte padded length, and it caps that length at
// the whole buffer length, not at the bytes left after the offset. So a slice
// that ends near the buffer end reads up to 63 bytes past it.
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

// padUnionCodes returns nil when batch is safe to write, or a copy in which
// each sparse-union type-codes buffer that the writer would read past is
// copied into a buffer with unionCodeSlackBytes of spare capacity. The copy
// keeps the batch metadata, and the caller releases it. It runs only for
// schemas with a sparse union.
func (p *Protocol) padUnionCodes(batch arrow.RecordBatch) arrow.RecordBatch {
	if !p.hasSparseUnion {
		return nil
	}
	var columns []arrow.Array
	for index, column := range batch.Columns() {
		data := p.padUnionData(column.Data(), 0, int64(column.Len()), true)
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
	if annotated, ok := batch.(arrow.RecordBatchWithMetadata); ok {
		return array.NewRecordBatchWithMetadata(
			batch.Schema(), columns, batch.NumRows(), annotated.Metadata(),
		)
	}
	return array.NewRecordBatch(batch.Schema(), columns, batch.NumRows())
}

// padUnionData returns nil when data needs no copy, or new data that shares
// every buffer except the padded type codes.
//
// base is the offset that the ancestors add when the writer visits data,
// length is the row count the writer visits, and exact says that both are
// known. A struct or sparse-union parent slices each child to its own offset
// and length, so they stay exact. A list-like parent
// slices its child by value offsets, so below it every sliced union is
// copied when its codes have less than unionCodeSlackBytes to spare. An
// extension node follows the rule of its storage type.
func (p *Protocol) padUnionData(data arrow.ArrayData, base, length int64, exact bool) *array.Data {
	typ := data.DataType()
	if extension, ok := typ.(arrow.ExtensionType); ok {
		typ = extension.StorageType()
	}
	// New rejects union dictionary values, and the dictionary is not a child.
	if typ.ID() == arrow.DICTIONARY {
		return nil
	}
	offset := base + int64(data.Offset())
	childExact := exact
	switch typ.ID() {
	case arrow.STRUCT, arrow.SPARSE_UNION:
	default:
		childExact = false
	}

	children := data.Children()
	var newChildren []arrow.ArrayData
	for index, child := range children {
		padded := p.padUnionData(child, offset, length, childExact)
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
	if typ.ID() == arrow.SPARSE_UNION && len(buffers) > 1 && buffers[1] != nil &&
		codesOverrun(buffers[1], offset, length, exact) {
		padded := memory.NewResizableBuffer(p.allocator)
		padded.Reserve(buffers[1].Len() + unionCodeSlackBytes)
		padded.Resize(buffers[1].Len())
		copy(padded.Bytes(), buffers[1].Bytes())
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

// codesOverrun reports whether the writer can read codes past its capacity.
// With an exact offset it reads [offset, offset+min(padded length, Len)).
// Otherwise any non-zero offset is possible, so it needs the full slack.
func codesOverrun(codes *memory.Buffer, offset, length int64, exact bool) bool {
	capacity := int64(cap(codes.Bytes()))
	if !exact {
		return capacity-int64(codes.Len()) < unionCodeSlackBytes
	}
	if offset == 0 {
		return false
	}
	end := offset + min(paddedTo64(length), int64(codes.Len()))
	return end > capacity
}

// paddedTo64 rounds length up to a multiple of 64, as the writer pads.
func paddedTo64(length int64) int64 {
	return (length + 63) &^ 63
}
