package arrowproto

import (
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// supportsDictionaryTake follows arrow-go's array_take kernel registrations.
func supportsDictionaryTake(typ arrow.DataType) bool {
	id := typ.ID()
	if arrow.IsPrimitive(id) || arrow.IsBinaryLike(id) || arrow.IsLargeBinaryLike(id) {
		return true
	}
	switch id {
	case arrow.NULL, arrow.DECIMAL128, arrow.DECIMAL256, arrow.FIXED_SIZE_BINARY:
		return true
	case arrow.EXTENSION:
		return supportsDictionaryTake(typ.(arrow.ExtensionType).StorageType())
	case arrow.LIST, arrow.LARGE_LIST, arrow.FIXED_SIZE_LIST, arrow.MAP, arrow.STRUCT:
		for _, field := range typ.(arrow.NestedType).Fields() {
			if !supportsDictionaryTake(field.Type) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func hydratedSchema(schema *arrow.Schema) (*arrow.Schema, int64) {
	fields := schema.Fields()
	var count int64
	for i := range fields {
		if dict, ok := fields[i].Type.(*arrow.DictionaryType); ok {
			fields[i].Type = dict.ValueType
			count++
		}
	}
	if count == 0 {
		return schema, 0
	}
	metadata := schema.Metadata()
	return arrow.NewSchemaWithEndian(fields, &metadata, schema.Endianness()), count
}

func (p *Protocol) hydrateBatch(batch arrow.RecordBatch) (arrow.RecordBatch, error) {
	if p.dictionaryColumns == 0 {
		batch.Retain()
		return batch, nil
	}
	columns := make([]arrow.Array, 0, batch.NumCols())
	defer func() {
		for _, column := range columns {
			column.Release()
		}
	}()
	for _, column := range batch.Columns() {
		if column.DataType().ID() == arrow.DICTIONARY {
			dict, ok := column.(*array.Dictionary)
			if !ok {
				dict = array.MakeFromData(column.Data()).(*array.Dictionary)
			}
			hydrated, err := takeDictionary(dict, p.allocator)
			if !ok {
				dict.Release()
			}
			if err != nil {
				return nil, err
			}
			columns = append(columns, hydrated)
		} else {
			column.Retain()
			columns = append(columns, column)
		}
	}
	var metadata arrow.Metadata
	if annotated, ok := batch.(interface{ Metadata() arrow.Metadata }); ok {
		metadata = annotated.Metadata()
	}
	return array.NewRecordBatchWithMetadata(p.schema, columns, batch.NumRows(), metadata), nil
}

// dictionaryExpansionBound covers a repeated dictionary value in every row.
// The extra per-buffer allowance covers offsets and validity for each copy.
func dictionaryExpansionBound(rows, bytes, entries int64) int64 {
	if rows <= 0 {
		return 0
	}
	if entries > math.MaxInt64/32 {
		return math.MaxInt64
	}
	perRow, err := addInt64Saturating(bytes, entries*32)
	if err != nil || perRow > math.MaxInt64/rows {
		return math.MaxInt64
	}
	return perRow * rows
}

// dictionaryBufferBytes counts shared buffers once per use. Hydration can copy
// each use into a separate output buffer.
func dictionaryBufferBytes(data arrow.ArrayData) int64 {
	if absentArrayData(data) {
		return 0
	}
	var total int64
	add := func(size int64) bool {
		var err error
		total, err = addInt64Saturating(total, size)
		return err == nil
	}
	for _, buffer := range data.Buffers() {
		if buffer != nil && !add(int64(buffer.Len())) {
			return math.MaxInt64
		}
	}
	for _, child := range data.Children() {
		if !add(dictionaryBufferBytes(child)) {
			return math.MaxInt64
		}
	}
	if !add(dictionaryBufferBytes(data.Dictionary())) {
		return math.MaxInt64
	}
	return total
}

func dictionaryBatchExpansion(batch arrow.RecordBatch) int64 {
	var total int64
	for _, col := range batch.Columns() {
		if col.DataType().ID() != arrow.DICTIONARY {
			continue
		}
		data := col.Data().Dictionary()
		size := dictionaryBufferBytes(data)
		bound := dictionaryExpansionBound(batch.NumRows(), size, bufferEntryCount(data))
		var err error
		total, err = addInt64Saturating(total, bound)
		if err != nil {
			return math.MaxInt64
		}
	}
	return total
}

func dictionaryNotAvailable() error {
	return fmt.Errorf("arrow protocol: dictionary fields are not supported by Flight encoding")
}
