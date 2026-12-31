package arrowproto

import (
	"fmt"
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// schemaHasListView reports whether any field, at any depth, is a list view.
func schemaHasListView(schema *arrow.Schema) bool {
	return slices.ContainsFunc(schema.Fields(), func(field arrow.Field) bool {
		return typeHasListView(field.Type)
	})
}

func typeHasListView(typ arrow.DataType) bool {
	switch typ := typ.(type) {
	case *arrow.ListViewType, *arrow.LargeListViewType:
		return true
	case *arrow.DictionaryType:
		return typeHasListView(typ.ValueType)
	case arrow.ExtensionType:
		return typeHasListView(typ.StorageType())
	case arrow.NestedType:
		return slices.ContainsFunc(typ.Fields(), func(field arrow.Field) bool {
			return typeHasListView(field.Type)
		})
	}
	return false
}

// rebaseListViews returns nil when batch is safe to write, or a copy in which
// each column that holds a list view and a non-zero offset is rebuilt at
// offset 0. The arrow-go v18.7.0 IPC writer cannot write a list view at a
// non-zero offset: it fails with "index out of range". Slices reach the
// writer from a sliced caller batch, from each Flight chunk after the first,
// and from Slice. Only schemas with a list view pay for the check and the
// copy. The caller releases the copy.
func (p *Protocol) rebaseListViews(batch arrow.RecordBatch) (arrow.RecordBatch, error) {
	if !p.hasListView {
		return nil, nil
	}
	var columns []arrow.Array
	var owned []arrow.Array
	defer func() {
		for _, column := range owned {
			column.Release()
		}
	}()
	for index, column := range batch.Columns() {
		if !typeHasListView(column.DataType()) || !hasNonZeroOffset(column.Data()) {
			continue
		}
		rebuilt, err := array.Concatenate([]arrow.Array{column}, p.allocator)
		if err != nil {
			return nil, fmt.Errorf(
				"arrow protocol: rebuild list view column %q: %w",
				batch.ColumnName(index), err,
			)
		}
		owned = append(owned, rebuilt)
		if columns == nil {
			columns = slices.Clone(batch.Columns())
		}
		columns[index] = rebuilt
	}
	if columns == nil {
		return nil, nil
	}
	return array.NewRecordBatch(batch.Schema(), columns, batch.NumRows()), nil
}

func hasNonZeroOffset(data arrow.ArrayData) bool {
	return data.Offset() != 0 || slices.ContainsFunc(data.Children(), hasNonZeroOffset)
}
