package arrowproto

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// supportsDictionaryTake follows arrow-go's array_take kernel registrations.
// Null values are left out: arrow-go cannot read back their IPC dictionary.
func supportsDictionaryTake(typ arrow.DataType) bool {
	id := typ.ID()
	if arrow.IsPrimitive(id) {
		return typ.(arrow.FixedWidthDataType).BitWidth() <= 64
	}
	if arrow.IsBinaryLike(id) || arrow.IsLargeBinaryLike(id) {
		return true
	}
	switch id {
	case arrow.DECIMAL128, arrow.DECIMAL256, arrow.FIXED_SIZE_BINARY:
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

func dictionaryBatchExpansion(batch arrow.RecordBatch) int64 {
	var total int64
	for _, col := range batch.Columns() {
		if col.DataType().ID() != arrow.DICTIONARY {
			continue
		}
		// A custom column can report any index type; report it as invalid.
		dict, ok := col.DataType().(*arrow.DictionaryType)
		if !ok || !arrow.IsInteger(dict.IndexType.ID()) {
			return -1
		}
		bound := dictionaryTypedExpansion(col.Data())
		if bound < 0 {
			return bound
		}
		var err error
		total, err = addInt64Saturating(total, bound)
		if err != nil {
			return math.MaxInt64
		}
	}
	return total
}

// dictionaryTypedExpansion bounds the buffers produced by take. Binary values
// use the selected lengths, not the size of the entire dictionary per row.
func dictionaryTypedExpansion(indices arrow.ArrayData) int64 {
	return dictionaryTypedExpansionWithSizer(indices, dictionaryEntryBytes)
}

func dictionaryTypedExpansionWithSizer(
	indices arrow.ArrayData,
	sizeEntry func(arrow.ArrayData, rowWindow, map[*memory.Buffer]struct{}) int64,
) int64 {
	values := indices.Dictionary()
	if absentArrayData(values) {
		return math.MaxInt64
	}
	rows := int64(indices.Len())
	typ := values.DataType()
	validity := rows / 8
	if rows%8 != 0 {
		validity++
	}
	if fixed, ok := typ.(arrow.FixedWidthDataType); ok {
		valueBytes := validity
		if fixed.BitWidth() >= 8 {
			valueBytes = saturatingProduct(rows, int64(fixed.BitWidth()/8))
		}
		return saturatingSum(validity, valueBytes)
	}
	large := arrow.IsLargeBinaryLike(typ.ID())
	if arrow.IsBinaryLike(typ.ID()) || large {
		width := int64(4)
		if large {
			width = 8
		}
		total := saturatingSum(validity, saturatingProduct(saturatingSum(rows, 1), width))
		for row := int64(0); row < rows; row++ {
			index, valid, ok := dictionaryIndex(indices, row)
			if !ok {
				return math.MaxInt64
			}
			if !valid {
				continue
			}
			if index >= uint64(values.Len()) {
				return -1
			}
			window := rowWindow{offset: int64(values.Offset()) + int64(index), length: 1}
			first, last, ok := offsetRange(values, window, large)
			buffers := values.Buffers()
			if !ok || len(buffers) < 3 ||
				(buffers[2] == nil && last != 0) ||
				(buffers[2] != nil && last > int64(buffers[2].Len())) {
				return math.MaxInt64
			}
			total = saturatingSum(total, last-first)
		}
		return total
	}

	// Fixed-size children still need space for null selections.
	cacheEntrySizes := int64(values.Len()) <= rows
	var entrySizes []int64
	if cacheEntrySizes {
		entrySizes = make([]int64, values.Len())
	}
	// A null row costs the largest entry, or for a list or map only its
	// validity and two offsets, since nulls have no children.
	for typ.ID() == arrow.EXTENSION {
		typ = typ.(arrow.ExtensionType).StorageType()
	}
	var largest int64
	nullCharged := true
	switch typ.ID() {
	case arrow.LIST, arrow.MAP:
		largest = 9
	case arrow.LARGE_LIST:
		largest = 17
	default:
		nullCharged = false
	}
	seen := make(map[*memory.Buffer]struct{})
	if !nullCharged || cacheEntrySizes {
		for i := 0; i < max(values.Len(), 1); i++ {
			window := rowWindow{offset: int64(values.Offset()) + int64(i), length: 1}
			entrySize := sizeEntry(values, window, seen)
			if !nullCharged {
				largest = max(largest, entrySize)
			}
			if i < len(entrySizes) {
				entrySizes[i] = entrySize
			}
		}
	}
	overhead := saturatingProduct(bufferEntryCount(values), 32)
	if rows == 0 {
		return 0
	}
	total := overhead
	for row := int64(0); row < rows; row++ {
		index, valid, ok := dictionaryIndex(indices, row)
		if !ok {
			return math.MaxInt64
		}
		if !valid {
			total = saturatingSum(total, largest)
			continue
		}
		if index >= uint64(values.Len()) {
			return -1
		}
		entrySize := int64(0)
		if cacheEntrySizes {
			entrySize = entrySizes[index]
		} else {
			window := rowWindow{offset: int64(values.Offset()) + int64(index), length: 1}
			entrySize = sizeEntry(values, window, seen)
		}
		total = saturatingSum(total, entrySize)
	}
	return total
}

// dictionaryIndex reads an index without making an Arrow array or a row copy.
func dictionaryIndex(data arrow.ArrayData, row int64) (uint64, bool, bool) {
	position := int64(data.Offset()) + row
	buffers := data.Buffers()
	if position < 0 || len(buffers) == 0 {
		return 0, false, false
	}
	// With no nulls, arrow-go's take reads every index and ignores the bitmap.
	if buffers[0] != nil && data.NullN() != 0 {
		bitmap := buffers[0].Bytes()
		if position/8 >= int64(len(bitmap)) {
			return 0, false, false
		}
		if bitmap[position/8]&(1<<uint(position%8)) == 0 {
			return 0, false, true
		}
	}
	if len(buffers) < 2 || buffers[1] == nil {
		return 0, false, false
	}
	// A custom column can report any type; only an integer index is readable.
	dict, ok := data.DataType().(*arrow.DictionaryType)
	if !ok || !arrow.IsInteger(dict.IndexType.ID()) {
		return 0, false, false
	}
	indexType, ok := dict.IndexType.(arrow.FixedWidthDataType)
	if !ok {
		return 0, false, false
	}
	width := int64(indexType.Bytes())
	bytes := buffers[1].Bytes()
	if width <= 0 || position > (int64(len(bytes))-width)/width || int64(len(bytes)) < width {
		return 0, false, false
	}
	start := position * width
	switch width {
	case 1:
		return uint64(bytes[start]), true, true
	case 2:
		return uint64(binary.NativeEndian.Uint16(bytes[start:])), true, true
	case 4:
		return uint64(binary.NativeEndian.Uint32(bytes[start:])), true, true
	case 8:
		return binary.NativeEndian.Uint64(bytes[start:]), true, true
	default:
		return 0, false, false
	}
}

// validateRecordFull checks dictionary columns here, because arrow-go's check
// reads the raw index under a null slot, and its signed bound wraps when the
// dictionary length exceeds the signed index maximum. Other columns use
// arrow-go's check.
func validateRecordFull(batch arrow.RecordBatch) error {
	for i, col := range batch.Columns() {
		var err error
		if dict, ok := col.DataType().(*arrow.DictionaryType); ok {
			err = validateDictionaryColumn(col, dict)
		} else {
			err = array.ValidateFull(col)
		}
		if err != nil {
			return fmt.Errorf("column %d (%s): %w", i, batch.Schema().Field(i).Name, err)
		}
	}
	return nil
}

// signedIndexFits reports whether every entry of a dictionary of n values has
// an index below the maximum of a signed index of bits bits. It compares as
// uint64, so a 64-bit bound does not wrap.
func signedIndexFits(n int, bits uint) bool {
	return n >= 0 && uint64(n) < uint64(1)<<(bits-1)
}

// validateDictionaryColumn checks the layout, the values, and each index in a
// valid slot. An index under a null slot is never read by take.
func validateDictionaryColumn(col arrow.Array, dict *arrow.DictionaryType) error {
	// A custom column can report any index type; only integers are indices.
	if !arrow.IsInteger(dict.IndexType.ID()) {
		return fmt.Errorf("dictionary index type %s is not an integer type", dict.IndexType)
	}
	data := col.Data()
	indexType := dict.IndexType.(arrow.FixedWidthDataType)
	bits := uint(indexType.BitWidth())
	signed := arrow.IsSignedInteger(dict.IndexType.ID())
	// With no null slot and a signed bound that cannot wrap, arrow-go's own
	// check is exact.
	if data.NullN() == 0 && !absentArrayData(data.Dictionary()) &&
		(!signed || signedIndexFits(data.Dictionary().Len(), bits)) {
		return array.ValidateFull(col)
	}
	if err := array.Validate(col); err != nil {
		return err
	}
	if absentArrayData(data.Dictionary()) {
		return nil // Validate allows it only for an empty column
	}
	values := array.MakeFromData(data.Dictionary())
	defer values.Release()
	if err := array.ValidateFull(values); err != nil {
		return err
	}
	limit := uint64(values.Len())
	if signed {
		limit = min(limit, uint64(1)<<(bits-1))
	}
	outOfBounds := fmt.Errorf("dictionary indices: contains out of bounds index")
	buffers := data.Buffers()
	if len(buffers) < 2 || buffers[1] == nil {
		return outOfBounds
	}
	offset, rows, width := int64(data.Offset()), int64(data.Len()), int64(bits/8)
	indexBytes := buffers[1].Bytes()
	if offset < 0 || width <= 0 || offset+rows > int64(len(indexBytes))/width {
		return outOfBounds
	}
	// With no nulls, arrow-go's take reads every index and ignores the bitmap.
	var bitmap []byte
	if buffers[0] != nil && data.NullN() != 0 {
		bitmap = buffers[0].Bytes()
		if (offset+rows+7)/8 > int64(len(bitmap)) {
			return outOfBounds
		}
	}
	for position := offset; position < offset+rows; position++ {
		if bitmap != nil && bitmap[position/8]&(1<<uint(position%8)) == 0 {
			continue
		}
		var index uint64
		start := position * width
		switch width {
		case 1:
			index = uint64(indexBytes[start])
		case 2:
			index = uint64(binary.NativeEndian.Uint16(indexBytes[start:]))
		case 4:
			index = uint64(binary.NativeEndian.Uint32(indexBytes[start:]))
		case 8:
			index = binary.NativeEndian.Uint64(indexBytes[start:])
		default:
			return outOfBounds
		}
		if index >= limit {
			return outOfBounds
		}
	}
	return nil
}

// A take can copy the same input buffer into separate child buffers. It can
// also create validity buffers and fixed-size children for null selections.
func dictionaryEntryBytes(data arrow.ArrayData, window rowWindow, seen map[*memory.Buffer]struct{}) int64 {
	clear(seen)
	rows := window.length
	validity := rows/8 + min(rows%8, 1)
	typ := data.DataType()
	for typ.ID() == arrow.EXTENSION {
		typ = typ.(arrow.ExtensionType).StorageType()
	}
	total := ownedBufferSize(data, window, seen)
	if len(data.Buffers()) == 0 || data.Buffers()[0] == nil {
		total = saturatingSum(total, validity)
	}
	var minimum int64
	switch {
	case arrow.IsBinaryLike(typ.ID()) || typ.ID() == arrow.LIST || typ.ID() == arrow.MAP:
		minimum = saturatingProduct(saturatingSum(rows, 1), 4)
	case arrow.IsLargeBinaryLike(typ.ID()) || typ.ID() == arrow.LARGE_LIST:
		minimum = saturatingProduct(saturatingSum(rows, 1), 8)
	case typ.ID() == arrow.BOOL:
		minimum = validity
	default:
		if fixed, ok := typ.(arrow.FixedWidthDataType); ok {
			minimum = saturatingProduct(rows, int64(fixed.BitWidth()/8))
		}
	}
	total = max(total, saturatingSum(minimum, validity))
	for _, child := range data.Children() {
		if !absentArrayData(child) {
			total = saturatingSum(total, dictionaryEntryBytes(child, childWindow(data, window, child), seen))
		}
	}
	return total
}

func saturatingSum(a, b int64) int64 {
	total, err := addInt64Saturating(a, b)
	if err != nil {
		return math.MaxInt64
	}
	return total
}

func saturatingProduct(a, b int64) int64 {
	if a < 0 || b < 0 || (b != 0 && a > math.MaxInt64/b) {
		return math.MaxInt64
	}
	return a * b
}

func dictionaryNotAvailable() error {
	return fmt.Errorf("arrow protocol: dictionary fields require -tags zerobus_arrow")
}

func nestedDictionaryNotSupported() error {
	return fmt.Errorf("arrow protocol: only top-level dictionary fields are supported by Flight encoding")
}
