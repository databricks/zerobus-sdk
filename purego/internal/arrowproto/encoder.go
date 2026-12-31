// Package arrowproto implements Arrow IPC payloads and Flight frames. A payload
// holds only self-contained IPC bytes, so caller-owned arrays are not retained.
package arrowproto

import (
	"bytes"
	"fmt"
	"math"

	"github.com/databricks/zerobus-sdk/purego/internal/stream"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/protobuf/proto"
)

// payloadOverheadBytes charges the Payload container so tiny batches still
// consume byte capacity.
const payloadOverheadBytes = int64(96)

// admissionSlopBytes is headroom for IPC framing a buffer sum cannot see:
// buffer padding, end markers, message headers. It bounds the estimate, not
// occupancy — a smaller MaxBufferedPayloadBytes rejects every batch.
const admissionSlopBytes = int64(64 * 1024)

// MinimumBufferedPayloadBytes is the minimum admission charge before schema
// and batch data. Smaller limits cannot accept any batch.
const MinimumBufferedPayloadBytes = admissionSlopBytes + payloadOverheadBytes

// MinimumPayloadBytes is the 129-byte minimum Flight message limit. It allows
// at least one byte after the Flight frame overhead.
const MinimumPayloadBytes = 129

// metadataEntryOverheadBytes covers the flatbuffer vector, table, and offset
// overhead one custom metadata entry costs beyond its UTF-8 contents.
const metadataEntryOverheadBytes = int64(32)

// compressedBufferEntryBytes charges 16 bytes per compressed buffer entry for
// its size prefix and padding. Unsized output can reach 2x the input length.
const compressedBufferEntryBytes = int64(16)

// uncompressedBufferEntryBytes covers one entry's padding and 16-byte metadata
// slot, which the decoded body bound leaves out.
const uncompressedBufferEntryBytes = int64(24)

// Compression selects the compression used when serializing Arrow IPC batches.
type Compression uint8

const (
	CompressionNone Compression = iota
	CompressionLZ4
	CompressionZstd
)

// Options configures Arrow IPC materialization.
type Options struct {
	Compression Compression

	// Allocator is mainly a test seam. Nil uses Arrow's default.
	Allocator memory.Allocator

	// MaxBufferedPayloadBytes bounds each IPC message body. Zero or less uses
	// the stream default.
	MaxBufferedPayloadBytes int64
}

// Payload is one eagerly materialized, non-empty Arrow RecordBatch held as a
// canonical self-contained IPC stream: schema, dictionaries, batch, end marker.
type Payload struct {
	ipcBytes          []byte
	rows              uint64
	chunkRows         []int64
	maxWireBytes      int
	replayBound       int64
	recordHeaderStart int
	recordBodyStart   int
	recordBodyEnd     int
}

// UnitCount returns the number of row durability units in the payload.
func (p *Payload) UnitCount() uint64 {
	if p == nil {
		return 0
	}
	return p.rows
}

// RetainedSize returns a conservative heap charge for the payload.
func (p *Payload) RetainedSize() int64 {
	if p == nil {
		return 0
	}
	ipcBytes := int64(cap(p.ipcBytes))
	chunkCount := int64(cap(p.chunkRows))
	if ipcBytes > math.MaxInt64-payloadOverheadBytes ||
		chunkCount > (math.MaxInt64-payloadOverheadBytes-ipcBytes)/8 {
		return math.MaxInt64
	}
	return payloadOverheadBytes + ipcBytes + chunkCount*8
}

func (p *Payload) retainedSizeWithReplayBound() int64 {
	if p == nil {
		return 0
	}
	return saturatingSum(p.RetainedSize(), p.replayBound)
}

// IPCBytes returns a caller-owned copy of the self-contained IPC stream.
func (p *Payload) IPCBytes() []byte {
	if p == nil {
		return nil
	}
	return bytes.Clone(p.ipcBytes)
}

// Protocol owns one exact Arrow schema and the IPC encoding policy.
type Protocol struct {
	schema             *arrow.Schema
	inputSchema        *arrow.Schema
	dictionaryColumns  int64
	compression        Compression
	allocator          memory.Allocator
	schemaFrame        *flight.FlightData
	admissionBaseBytes int64
	maxBodyBytes       int64
	flightTarget       int
	maxPayloadBytes    int
	// hasViewColumns is set once from the wire schema in New.
	hasViewColumns bool
	// hasListView is set once from the wire schema in New.
	hasListView bool
}

// New constructs an Arrow protocol encoder, copying schema so the caller's
// Schema object is not retained.
func New(schema *arrow.Schema, options Options) (*Protocol, error) {
	if schema == nil {
		return nil, fmt.Errorf("arrow protocol: schema is required")
	}
	if err := validateFlightSchemaTypes(schema); err != nil {
		return nil, invalidIPC(err)
	}
	if _, err := compressionOption(options.Compression); err != nil {
		return nil, err
	}
	allocator := options.Allocator
	if allocator == nil {
		allocator = memory.DefaultAllocator
	}
	ownedSchema, err := cloneSchemaThroughIPC(schema, allocator)
	if err != nil {
		return nil, err
	}
	wireSchema, dictionaryColumns := hydratedSchema(ownedSchema)
	maxBodyBytes := options.MaxBufferedPayloadBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = stream.DefaultMaxBufferedPayloadBytes
	}
	p := &Protocol{
		schema:            wireSchema,
		inputSchema:       ownedSchema,
		dictionaryColumns: dictionaryColumns,
		compression:       options.Compression,
		allocator:         allocator,
		maxBodyBytes:      maxBodyBytes,
		flightTarget:      TargetFlightDataBytes,
		maxPayloadBytes:   stream.DefaultMaxPayloadBytes,
		hasViewColumns:    schemaHasViewColumns(wireSchema),
		hasListView:       schemaHasListView(wireSchema),
	}
	frame, err := p.makeSchemaFrame()
	if err != nil {
		return nil, err
	}
	p.schemaFrame = frame
	// Every payload repeats the schema, and materialization holds a second
	// copy of it while writing, so both are charged up front.
	p.admissionBaseBytes = admissionSlopBytes + 2*int64(proto.Size(frame))
	return p, nil
}

// EncodeRecordBatch serializes batch immediately. It hydrates top-level
// dictionary columns to their value types in the wire schema. The returned
// payload owns no references to batch, its columns, or their buffers.
func (p *Protocol) EncodeRecordBatch(batch arrow.RecordBatch) (*Payload, error) {
	if batch == nil {
		return nil, fmt.Errorf("arrow protocol: RecordBatch is required")
	}
	if err := p.validateBatch(batch); err != nil {
		return nil, err
	}
	if err := array.ValidateRecordFull(batch); err != nil {
		return nil, invalidIPC(fmt.Errorf("arrow protocol: RecordBatch is invalid: %w", err))
	}
	if p.dictionaryColumns > 0 {
		hydrated, err := p.hydrateBatch(batch)
		if err != nil {
			return nil, invalidIPC(fmt.Errorf("arrow protocol: hydrate RecordBatch: %w", err))
		}
		defer hydrated.Release()
		// A valid index can select a null dictionary value, so the nulls of
		// a non-nullable field are known only after the take.
		if err := checkColumnRows(hydrated); err != nil {
			return nil, err
		}
		batch = hydrated
	}
	serialized, err := p.serialize(batch)
	if err != nil {
		return nil, fmt.Errorf("arrow protocol: serialize RecordBatch: %w", err)
	}
	chunkRows, maxWireBytes, err := p.planCanonicalChunks(serialized, int64(batch.NumRows()))
	if err != nil {
		return nil, invalidIPC(err)
	}
	return p.payloadFromCanonicalIPC(serialized, uint64(batch.NumRows()), chunkRows, maxWireBytes)
}

// EncodeIPC accepts an Arrow IPC stream with the exact protocol schema,
// including metadata, or the hydrated wire schema, and exactly one non-empty
// RecordBatch. An end-of-stream marker is optional; no bytes may follow it.
// The stream can use LZ4_FRAME or ZSTD compression. Invalid inputs are
// non-retryable. Reserve EstimateIPCRetainedSize(data) first, using the same
// unmodified bytes. The returned payload keeps no reference to data. Top-level
// dictionary columns are hydrated to their value types in the wire schema.
func (p *Protocol) EncodeIPC(data []byte) (*Payload, error) {
	expansion, err := preflightIPCExpansion(data, nil, p.maxBodyBytes)
	if err != nil {
		return nil, invalidIPC(err)
	}
	batch, err := p.decodeIPC(data)
	if err != nil {
		return nil, invalidIPC(err)
	}
	defer batch.Release()

	if p.dictionaryColumns > 0 && !exactSchemaEqual(batch.Schema(), p.schema) {
		hydrated, err := p.hydrateBatch(batch)
		if err != nil {
			return nil, invalidIPC(fmt.Errorf("arrow protocol: hydrate IPC RecordBatch: %w", err))
		}
		defer hydrated.Release()
		if err := checkColumnRows(hydrated); err != nil {
			return nil, err
		}
		batch = hydrated
	}
	serialized, err := p.serializeIPC(batch, len(data), expansion)
	if err != nil {
		return nil, invalidIPC(fmt.Errorf(
			"arrow protocol: canonicalize IPC RecordBatch: %w",
			err,
		))
	}
	chunkRows, maxWireBytes, err := p.planCanonicalChunks(serialized, int64(batch.NumRows()))
	if err != nil {
		return nil, invalidIPC(err)
	}
	return p.payloadFromCanonicalIPC(serialized, uint64(batch.NumRows()), chunkRows, maxWireBytes)
}

// EstimateIPCRetainedSize reserves for the EncodeIPC contract: an Arrow IPC
// stream with the input or hydrated schema and metadata, and one non-empty
// RecordBatch. An end-of-stream marker is optional; no bytes may follow it.
// It supports LZ4_FRAME and ZSTD. Call it before EncodeIPC with the same
// unmodified bytes. For top-level compressed binary dictionaries, it reads only
// offsets to bound the largest entry. Compressed non-binary dictionaries and
// inputs the offsets scan cannot read use a coarse bound that may reject small
// batches. Invalid input is non-retryable; EncodeIPC does not retain data.
func (p *Protocol) EstimateIPCRetainedSize(data []byte) (int64, error) {
	var schema *arrow.Schema
	if p.dictionaryColumns > 0 {
		schema = p.inputSchema
	}
	expansion, err := preflightIPCExpansion(data, schema, p.maxBodyBytes)
	if err != nil {
		return 0, err
	}
	inputBytes := int64(len(data))
	if err := addDeclaredBufferBytes(&inputBytes, expansion.extraBytes); err != nil {
		return 0, invalidIPC(err)
	}
	if p.dictionaryColumns > 0 {
		bound := saturatingProduct(expansion.rows, expansion.dictionaryPerRow)
		bound = saturatingSum(bound, saturatingProduct(expansion.rows/8+min(expansion.rows%8, 1), expansion.dictionaryBitmaps))
		bound = saturatingSum(bound, expansion.dictionaryOverhead)
		inputBytes, err = addInt64Saturating(inputBytes, bound)
		if err != nil {
			return math.MaxInt64, nil
		}
	}
	if p.compression != CompressionNone {
		if err := addDeclaredBufferBytes(&inputBytes, expansion.bufferEntries*compressedBufferEntryBytes); err != nil {
			return 0, invalidIPC(err)
		}
	}
	return p.admissionEstimate(inputBytes), nil
}

// EstimateRecordBatchRetainedSize returns a conservative pre-materialization
// reservation. It charges the covered rows, dictionary hydration, custom
// metadata, and per-buffer framing. It then doubles that amount and adds the
// per-payload schema base. The core admits on this value before encoding, so
// an over-estimate rejects a batch that would have fit.
func (p *Protocol) EstimateRecordBatchRetainedSize(
	batch arrow.RecordBatch,
) (int64, error) {
	if batch == nil {
		return 0, fmt.Errorf("arrow protocol: RecordBatch is required")
	}
	if err := p.validateBatch(batch); err != nil {
		return 0, err
	}
	inputBytes, err := addInt64Saturating(
		totalRecordBufferSize(batch, p.dictionaryColumns > 0),
		recordBatchMetadataSize(batch),
	)
	if err != nil {
		return math.MaxInt64, nil
	}
	if p.dictionaryColumns > 0 {
		bound := dictionaryBatchExpansion(batch)
		if bound < 0 {
			if err := array.ValidateRecordFull(batch); err != nil {
				return 0, invalidIPC(fmt.Errorf("arrow protocol: RecordBatch is invalid: %w", err))
			}
			return 0, invalidIPC(fmt.Errorf("arrow protocol: RecordBatch has an invalid dictionary index"))
		}
		inputBytes, err = addInt64Saturating(inputBytes, bound)
		if err != nil {
			return math.MaxInt64, nil
		}
	}
	// Each buffer entry the writer emits carries framing the buffer sum leaves
	// out: padding to eight bytes plus a 16-byte metadata slot. A compressed
	// entry also stores an 8-byte size prefix. Compressed data can exceed the
	// uncompressed length, which the doubled total already covers.
	entries := recordBatchBufferEntries(batch)
	perEntry := uncompressedBufferEntryBytes
	if p.compression != CompressionNone {
		perEntry += compressedBufferEntryBytes
	}
	if entries > math.MaxInt64/perEntry {
		return math.MaxInt64, nil
	}
	inputBytes, err = addInt64Saturating(inputBytes, entries*perEntry)
	if err != nil {
		return math.MaxInt64, nil
	}
	return p.admissionEstimate(inputBytes), nil
}

func (p *Protocol) admissionEstimate(inputBytes int64) int64 {
	if inputBytes < 0 ||
		inputBytes > math.MaxInt64/2 ||
		p.admissionBaseBytes > math.MaxInt64-payloadOverheadBytes {
		return math.MaxInt64
	}
	total := payloadOverheadBytes + p.admissionBaseBytes
	if scaled := inputBytes * 2; scaled <= math.MaxInt64-total {
		return total + scaled
	}
	return math.MaxInt64
}

// Slice drops an acknowledged row prefix and reserializes the remaining suffix
// as a standalone IPC payload.
func (p *Protocol) Slice(payload *Payload, acknowledgedPrefix uint64) (*Payload, error) {
	if payload == nil {
		return nil, fmt.Errorf("arrow protocol: payload is nil")
	}
	// The core only slices a partially acknowledged payload, so a prefix outside
	// (0,rows) means its accounting is wrong. Say so rather than invent a payload.
	if acknowledgedPrefix == 0 || acknowledgedPrefix >= payload.rows {
		return nil, fmt.Errorf(
			"arrow protocol: acknowledged prefix %d is invalid for %d rows",
			acknowledgedPrefix,
			payload.rows,
		)
	}

	batch, err := p.decodeCanonicalIPC(payload.ipcBytes)
	if err != nil {
		return nil, fmt.Errorf("arrow protocol: decode payload for slicing: %w", err)
	}
	defer batch.Release()
	// The prefix was checked against the header count, so a decoded batch that
	// disagrees would make NewSlice panic on an out-of-range bound.
	if uint64(batch.NumRows()) != payload.rows {
		return nil, fmt.Errorf(
			"arrow protocol: payload row count changed: header=%d decoded=%d",
			payload.rows,
			batch.NumRows(),
		)
	}

	suffix := batch.NewSlice(int64(acknowledgedPrefix), batch.NumRows())
	defer suffix.Release()
	serialized, err := p.serialize(suffix)
	if err != nil {
		return nil, fmt.Errorf("arrow protocol: serialize sliced suffix: %w", err)
	}
	// Slicing is a replay path, so drop bytes.Buffer growth slack without copying
	// the hot-path payloads created by EncodeRecordBatch and EncodeIPC.
	if cap(serialized) > len(serialized) {
		exact := make([]byte, len(serialized))
		copy(exact, serialized)
		serialized = exact
	}
	chunkRows, maxWireBytes, err := p.planCanonicalChunks(serialized, suffix.NumRows())
	if err != nil {
		return nil, err
	}
	return p.payloadFromCanonicalIPC(serialized, uint64(suffix.NumRows()), chunkRows, maxWireBytes)
}

func (p *Protocol) payloadFromCanonicalIPC(
	data []byte,
	rows uint64,
	chunkRows []int64,
	maxWireBytes int,
) (*Payload, error) {
	if len(data) == 0 || rows == 0 || len(chunkRows) == 0 {
		return nil, fmt.Errorf("arrow protocol: canonical IPC payload is empty")
	}
	var planned int64
	for _, rowCount := range chunkRows {
		if rowCount <= 0 || planned > math.MaxInt64-rowCount {
			return nil, fmt.Errorf("arrow protocol: invalid Flight chunk plan")
		}
		planned += rowCount
	}
	if uint64(planned) != rows {
		return nil, fmt.Errorf(
			"arrow protocol: Flight chunk plan covers %d of %d rows",
			planned,
			rows,
		)
	}
	// data is the serializer's own buffer, which nothing else aliases, so the
	// payload can adopt it without a second full copy.
	payload := &Payload{ipcBytes: data, rows: rows, chunkRows: chunkRows, maxWireBytes: maxWireBytes}
	// This walk already bounds replay memory. It also locates the record batch
	// for a direct Flight send, without walking the IPC stream again on send.
	expansion, err := preflightIPCExpansion(data, nil, math.MaxInt64)
	if err != nil {
		payload.replayBound = math.MaxInt64
	} else {
		framing := saturatingProduct(expansion.bufferEntries, uncompressedBufferEntryBytes)
		payload.replayBound = saturatingSum(framing, expansion.replayGrowthBytes)
		payload.recordHeaderStart = expansion.recordHeaderStart
		payload.recordBodyStart = expansion.recordBodyStart
		payload.recordBodyEnd = expansion.recordBodyEnd
	}
	return payload, nil
}

func (p *Protocol) validateBatch(batch arrow.RecordBatch) error {
	if !exactSchemaEqual(batch.Schema(), p.inputSchema) {
		return fmt.Errorf(
			"arrow protocol: RecordBatch schema does not exactly match stream schema",
		)
	}
	if batch.NumRows() <= 0 {
		return fmt.Errorf("arrow protocol: RecordBatch must contain at least one row")
	}
	return checkColumnRows(batch)
}

// checkColumnRows rejects a column whose length differs from the batch row
// count, or a null in a non-nullable top-level field. NewRecordBatch only
// rejects a column shorter than the batch.
func checkColumnRows(batch arrow.RecordBatch) error {
	for index, column := range batch.Columns() {
		if int64(column.Len()) != batch.NumRows() {
			return invalidIPC(fmt.Errorf(
				"arrow protocol: column %d has %d rows, RecordBatch has %d",
				index, column.Len(), batch.NumRows(),
			))
		}
		if field := batch.Schema().Field(index); !field.Nullable && column.NullN() > 0 {
			return invalidIPC(fmt.Errorf(
				"arrow protocol: column %d (%q) is non-nullable but has %d nulls",
				index, field.Name, column.NullN(),
			))
		}
	}
	return nil
}

func exactSchemaEqual(left, right *arrow.Schema) bool {
	return left != nil && right != nil &&
		left.Equal(right) &&
		left.Metadata().Equal(right.Metadata())
}

func validateFlightSchemaTypes(schema *arrow.Schema) error {
	for _, field := range schema.Fields() {
		if err := validateFlightDataType(field.Type, true); err != nil {
			return err
		}
	}
	return nil
}

func validateFlightDataType(dataType arrow.DataType, topLevel bool) error {
	if dataType == nil {
		return fmt.Errorf("arrow protocol: schema field type is required")
	}
	switch dataType.ID() {
	case arrow.DICTIONARY:
		if !topLevel {
			return nestedDictionaryNotSupported()
		}
		if !dictionaryHydrationEnabled {
			return dictionaryNotAvailable()
		}
		valueType := dataType.(*arrow.DictionaryType).ValueType
		if valueType.ID() == arrow.EXTENSION {
			return fmt.Errorf("arrow protocol: dictionary extension values are not supported by Flight hydration")
		}
		if err := validateFlightDataType(valueType, false); err != nil {
			return err
		}
		if !supportsDictionaryTake(valueType) {
			return fmt.Errorf("arrow protocol: dictionary value type %s is not supported by Flight hydration", valueType)
		}
	case arrow.DENSE_UNION:
		return fmt.Errorf("arrow protocol: dense union fields are not supported by Flight encoding")
	case arrow.STRING_VIEW, arrow.BINARY_VIEW:
		if !topLevel {
			return fmt.Errorf("arrow protocol: nested view fields are not supported by Flight encoding")
		}
	case arrow.EXTENSION:
		return validateFlightDataType(dataType.(arrow.ExtensionType).StorageType(), false)
	}
	if nested, ok := dataType.(arrow.NestedType); ok {
		for _, field := range nested.Fields() {
			if err := validateFlightDataType(field.Type, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// rowWindow is the absolute row range of one array node that a batch covers.
// Slicing rebases only the top-level nodes: a struct's fields stay parallel to
// the parent's offset and a list's values are reached through its offsets
// buffer, so a child still spans the parent's whole extent and cannot report
// its own covered rows.
type rowWindow struct {
	offset int64
	length int64
}

func windowOf(data arrow.ArrayData) rowWindow {
	return rowWindow{offset: int64(data.Offset()), length: int64(data.Len())}
}

// absentArrayData reports whether data is missing. array.Data returns a nil
// *Data as a non-nil interface for a node without a dictionary, so the typed
// nil has to be caught before any method call on it.
func absentArrayData(data arrow.ArrayData) bool {
	if data == nil {
		return true
	}
	concrete, ok := data.(*array.Data)
	return ok && concrete == nil
}

// totalRecordBufferSize sums the bytes a batch's columns hold, except skipped
// dictionaries. A slice shares its parent's buffers, so their length reports the
// extent: charging that would reject a ten-row slice of a million-row batch.
// Every node — nested children included — is therefore charged from the row
// window the batch covers rather than from buffer lengths. Layouts with no
// per-row rule (list-view, union, run-end-encoded) still fall back to whole
// buffers, an over-estimate that reconciliation corrects once the payload
// exists.
func totalRecordBufferSize(batch arrow.RecordBatch, skipDictionaries bool) int64 {
	seen := make(map[*memory.Buffer]struct{})
	var total int64
	for _, column := range batch.Columns() {
		if skipDictionaries && column.DataType().ID() == arrow.DICTIONARY {
			continue
		}
		data := column.Data()
		size, err := addInt64Saturating(
			total,
			arrayDataSize(data, windowOf(data), seen),
		)
		if err != nil {
			return math.MaxInt64
		}
		total = size
	}
	return total
}

// recordBatchBufferEntries counts the buffer entries the writer emits for a
// batch: one per layout buffer of every array node and the variadic data
// buffers a view column adds. An overflow makes the estimate larger.
func recordBatchBufferEntries(batch arrow.RecordBatch) int64 {
	var total int64
	for _, column := range batch.Columns() {
		size, err := addInt64Saturating(total, bufferEntryCount(column.Data()))
		if err != nil {
			return math.MaxInt64
		}
		total = size
	}
	return total
}

// bufferEntryCount walks one array node the way the writer does. Every node
// declares its layout buffers in the message metadata, even the empty validity
// slots; a view node adds one entry per variadic data buffer it carries.
func bufferEntryCount(data arrow.ArrayData) int64 {
	if absentArrayData(data) {
		return 0
	}
	dataType := data.DataType()
	var layout arrow.DataTypeLayout
	switch dataType.ID() {
	case arrow.NULL:
		// The writer emits no buffers for a null array.
		return 0
	case arrow.RUN_END_ENCODED:
		// The writer visits the run ends and the values as separate nodes.
	case arrow.EXTENSION:
		// The storage shares this node's buffers and children.
		layout = dataType.(arrow.ExtensionType).StorageType().Layout()
	default:
		layout = dataType.Layout()
	}
	entries := int64(len(layout.Buffers))
	if layout.VariadicSpec != nil {
		entries += int64(max(len(data.Buffers())-2, 0))
	}
	for _, child := range data.Children() {
		size, err := addInt64Saturating(entries, bufferEntryCount(child))
		if err != nil {
			return math.MaxInt64
		}
		entries = size
	}
	return entries
}

func arrayDataSize(
	data arrow.ArrayData,
	window rowWindow,
	seen map[*memory.Buffer]struct{},
) int64 {
	if absentArrayData(data) {
		return 0
	}
	total := ownedBufferSize(data, window, seen)
	for _, child := range data.Children() {
		if absentArrayData(child) {
			continue
		}
		size, err := addInt64Saturating(
			total,
			arrayDataSize(child, childWindow(data, window, child), seen),
		)
		if err != nil {
			return math.MaxInt64
		}
		total = size
	}
	// A dictionary is shared whole rather than sliced per row, so it is charged
	// in full through the same recursion.
	dictionary := data.Dictionary()
	if absentArrayData(dictionary) {
		return total
	}
	size, err := addInt64Saturating(
		total,
		arrayDataSize(dictionary, windowOf(dictionary), seen),
	)
	if err != nil {
		return math.MaxInt64
	}
	return size
}

// childWindow maps a parent's covered rows onto one of its children. A child
// carries its own offset as well, so the parent's range is applied on top of
// it. An unrecognized nesting falls back to the child's whole extent.
func childWindow(
	parent arrow.ArrayData,
	window rowWindow,
	child arrow.ArrayData,
) rowWindow {
	base := int64(child.Offset())
	parentType := parent.DataType()
	for parentType.ID() == arrow.EXTENSION {
		parentType = parentType.(arrow.ExtensionType).StorageType()
	}
	switch dataType := parentType.(type) {
	case *arrow.StructType:
		return rowWindow{offset: base + window.offset, length: window.length}
	case *arrow.ListType, *arrow.MapType:
		if first, last, ok := offsetRange(parent, window, false); ok {
			return rowWindow{offset: base + first, length: last - first}
		}
	case *arrow.LargeListType:
		if first, last, ok := offsetRange(parent, window, true); ok {
			return rowWindow{offset: base + first, length: last - first}
		}
	case *arrow.FixedSizeListType:
		width := int64(dataType.Len())
		if width > 0 && window.offset <= math.MaxInt64/width &&
			window.length <= math.MaxInt64/width {
			return rowWindow{
				offset: base + window.offset*width,
				length: window.length * width,
			}
		}
	}
	return windowOf(child)
}

// ownedBufferSize charges one array node for the rows it actually covers.
func ownedBufferSize(
	data arrow.ArrayData,
	window rowWindow,
	seen map[*memory.Buffer]struct{},
) int64 {
	rows := window.length
	buffers := data.Buffers()
	if rows < 0 {
		return wholeBufferSize(buffers, seen)
	}
	var validityBytes int64
	if len(buffers) > 0 && buffers[0] != nil {
		validityBytes = bitmapBytes(rows)
	}
	dataType := data.DataType()
	for dataType.ID() == arrow.EXTENSION {
		dataType = dataType.(arrow.ExtensionType).StorageType()
	}
	switch dataType := dataType.(type) {
	case *arrow.StringType, *arrow.BinaryType:
		if valueBytes, ok := variableWidthValueBytes(data, window, false); ok {
			return validityBytes + (rows+1)*4 + valueBytes
		}
	case *arrow.LargeStringType, *arrow.LargeBinaryType:
		if valueBytes, ok := variableWidthValueBytes(data, window, true); ok {
			return validityBytes + (rows+1)*8 + valueBytes
		}
	case *arrow.ListType, *arrow.MapType:
		// The values are a child node, so only the offsets are charged here.
		if len(buffers) == 2 {
			return validityBytes + (rows+1)*4
		}
	case *arrow.LargeListType:
		if len(buffers) == 2 {
			return validityBytes + (rows+1)*8
		}
	case *arrow.StructType, *arrow.FixedSizeListType:
		// Both own a validity bitmap only; every value lives in a child.
		if len(buffers) <= 1 {
			return validityBytes
		}
	case arrow.FixedWidthDataType:
		// A wider layout would put row data in a buffer this arithmetic does not
		// know about, so only the canonical validity+values shape is derived.
		if len(buffers) <= 2 {
			return validityBytes + fixedWidthValueBytes(rows, dataType.BitWidth())
		}
	}
	return wholeBufferSize(buffers, seen)
}

// variableWidthValueBytes sizes exactly the values the covered rows reference.
func variableWidthValueBytes(
	data arrow.ArrayData,
	window rowWindow,
	large bool,
) (int64, bool) {
	if len(data.Buffers()) != 3 {
		return 0, false
	}
	first, last, ok := offsetRange(data, window, large)
	if !ok {
		return 0, false
	}
	return last - first, true
}

// offsetRange reads an offsets-buffer layout to find the first and last value
// index the covered rows reference.
func offsetRange(
	data arrow.ArrayData,
	window rowWindow,
	large bool,
) (first, last int64, ok bool) {
	buffers := data.Buffers()
	if len(buffers) < 2 || buffers[1] == nil {
		return 0, 0, false
	}
	start := window.offset
	end := start + window.length
	if start < 0 || end < start {
		return 0, 0, false
	}
	if large {
		offsets := arrow.Int64Traits.CastFromBytes(buffers[1].Bytes())
		if int64(len(offsets)) <= end {
			return 0, 0, false
		}
		first, last = offsets[start], offsets[end]
	} else {
		offsets := arrow.Int32Traits.CastFromBytes(buffers[1].Bytes())
		if int64(len(offsets)) <= end {
			return 0, 0, false
		}
		first, last = int64(offsets[start]), int64(offsets[end])
	}
	if first < 0 || last < first {
		return 0, 0, false
	}
	return first, last, true
}

func fixedWidthValueBytes(rows int64, bitWidth int) int64 {
	if bitWidth <= 0 {
		return 0
	}
	if bitWidth < 8 {
		return bitmapBytes(rows)
	}
	width := int64(bitWidth / 8)
	if rows > math.MaxInt64/width {
		return math.MaxInt64
	}
	return rows * width
}

func bitmapBytes(rows int64) int64 {
	return (rows + 7) / 8
}

func wholeBufferSize(
	buffers []*memory.Buffer,
	seen map[*memory.Buffer]struct{},
) int64 {
	var total int64
	for _, buffer := range buffers {
		if buffer == nil {
			continue
		}
		if _, exists := seen[buffer]; exists {
			continue
		}
		seen[buffer] = struct{}{}
		size, err := addInt64Saturating(total, int64(buffer.Len()))
		if err != nil {
			return math.MaxInt64
		}
		total = size
	}
	return total
}

// recordBatchMetadataSize charges a batch's custom metadata, which arrow-go
// writes into the IPC message header. A buffer walk cannot see it, so a batch
// carrying more of it than the slop covers would under-reserve.
func recordBatchMetadataSize(batch arrow.RecordBatch) int64 {
	withMetadata, ok := batch.(arrow.RecordBatchWithMetadata)
	if !ok {
		return 0
	}
	metadata := withMetadata.Metadata()
	values := metadata.Values()
	var total int64
	for index, key := range metadata.Keys() {
		entryBytes := metadataEntryOverheadBytes +
			int64(len(key)) + int64(len(values[index]))
		size, err := addInt64Saturating(total, entryBytes)
		if err != nil {
			return math.MaxInt64
		}
		total = size
	}
	return total
}

func addInt64Saturating(left, right int64) (int64, error) {
	if left < 0 || right < 0 || right > math.MaxInt64-left {
		return math.MaxInt64, fmt.Errorf("int64 size overflow")
	}
	return left + right, nil
}

// encodeSchemaIPC serializes schema as a schema-only Arrow IPC stream.
func encodeSchemaIPC(schema *arrow.Schema) ([]byte, error) {
	var output bytes.Buffer
	writer := ipc.NewWriter(&output, ipc.WithSchema(schema))
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("arrow protocol: serialize schema: %w", err)
	}
	return output.Bytes(), nil
}

// cloneSchemaThroughIPC rebuilds nested and dictionary DataTypes independently. A
// shallow field copy would still alias mutable pointer-backed types such as
// DictionaryType.
func cloneSchemaThroughIPC(
	schema *arrow.Schema,
	allocator memory.Allocator,
) (*arrow.Schema, error) {
	var output bytes.Buffer
	writer := ipc.NewWriter(
		&output,
		ipc.WithSchema(schema),
		ipc.WithAllocator(allocator),
	)
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("arrow protocol: serialize schema: %w", err)
	}
	reader, err := ipc.NewReader(
		bytes.NewReader(output.Bytes()),
		ipc.WithAllocator(allocator),
	)
	if err != nil {
		return nil, fmt.Errorf("arrow protocol: deserialize schema: %w", err)
	}
	defer reader.Release()
	decoded := reader.Schema()
	metadata := decoded.Metadata()
	return arrow.NewSchemaWithEndian(
		decoded.Fields(),
		&metadata,
		decoded.Endianness(),
	), nil
}

func (p *Protocol) decodeIPC(data []byte) (arrow.RecordBatch, error) {
	return p.decodeIPCWithValidation(data, true)
}

func (p *Protocol) decodeCanonicalIPC(data []byte) (arrow.RecordBatch, error) {
	return p.decodeIPCWithValidation(data, false)
}

func (p *Protocol) decodeIPCWithValidation(
	data []byte,
	validateRecord bool,
) (result arrow.RecordBatch, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("arrow protocol: IPC: invalid Arrow IPC stream: %v", recovered)
		}
		if err != nil && result != nil {
			result.Release()
			result = nil
		}
	}()
	if len(data) == 0 {
		return nil, fmt.Errorf("arrow protocol: IPC input is empty")
	}

	source := bytes.NewReader(data)
	// In arrow-go v18.7.0, NewReader does not pass size limits to its message
	// reader. Construct it separately so the configured body limit is enforced.
	messages := ipc.NewMessageReader(source,
		ipc.WithAllocator(p.allocator), ipc.WithBodySizeLimit(p.maxBodyBytes))
	reader, err := ipc.NewReaderFromMessageReader(messages, ipc.WithAllocator(p.allocator))
	if err != nil {
		messages.Release()
		return nil, fmt.Errorf("arrow protocol: IPC: invalid Arrow IPC stream: %w", err)
	}
	defer reader.Release()
	schema := p.schema
	if validateRecord {
		schema = p.inputSchema
	}
	if !exactSchemaEqual(reader.Schema(), schema) &&
		(!validateRecord || !exactSchemaEqual(reader.Schema(), p.schema)) {
		return nil, fmt.Errorf("arrow protocol: IPC schema does not exactly match stream schema")
	}
	if !reader.Next() {
		if err := reader.Err(); err != nil {
			return nil, fmt.Errorf("arrow protocol: IPC: record batch read failed: %w", err)
		}
		return nil, fmt.Errorf("arrow protocol: IPC stream contains no RecordBatch")
	}
	batch := reader.RecordBatch()
	if batch == nil {
		return nil, fmt.Errorf("arrow protocol: IPC stream contains an invalid RecordBatch")
	}
	batch.Retain()
	result = batch
	if batch.NumRows() <= 0 {
		return result, fmt.Errorf("arrow protocol: IPC RecordBatch must contain at least one row")
	}
	if err := checkColumnRows(batch); err != nil {
		return result, err
	}
	if validateRecord {
		if err := array.ValidateRecordFull(batch); err != nil {
			return result, fmt.Errorf("arrow protocol: IPC RecordBatch is invalid: %w", err)
		}
	}
	if reader.Next() {
		return result, fmt.Errorf(
			"arrow protocol: IPC stream must contain exactly one RecordBatch (found extra batch)",
		)
	}
	if err := reader.Err(); err != nil {
		return result, fmt.Errorf("arrow protocol: IPC: trailing message read failed: %w", err)
	}
	if source.Len() != 0 {
		return result, fmt.Errorf(
			"arrow protocol: IPC stream contains %d trailing bytes",
			source.Len(),
		)
	}
	return result, nil
}

func (p *Protocol) serialize(batch arrow.RecordBatch) ([]byte, error) {
	var output bytes.Buffer
	return p.serializeInto(&output, batch)
}

func (p *Protocol) serializeIPC(
	batch arrow.RecordBatch,
	inputBytes int,
	expansion ipcExpansion,
) ([]byte, error) {
	var output bytes.Buffer
	// Pre-size only uncompressed output. The payload keeps the whole backing
	// array, so a compressed output that was sized to the decoded bytes would be
	// charged at its uncompressed size.
	if p.compression == CompressionNone && p.dictionaryColumns == 0 {
		// The body is the decoded buffers plus per-entry framing. The wire input
		// bounds the same bytes, so the larger of the two sizes it.
		bodyBytes, err := addInt64Saturating(
			expansion.decodedBodyBytes,
			expansion.bufferEntries*uncompressedBufferEntryBytes,
		)
		if err != nil {
			return nil, err
		}
		capacity := max(int64(inputBytes), bodyBytes)
		schemaCapacity := p.admissionBaseBytes - admissionSlopBytes
		capacity, err = addInt64Saturating(capacity, schemaCapacity)
		if err != nil {
			return nil, err
		}
		if uint64(capacity) > uint64(^uint(0)>>1) {
			return nil, fmt.Errorf("arrow protocol: IPC output size exceeds platform limit")
		}
		output.Grow(int(capacity))
	}
	return p.serializeInto(&output, batch)
}

func (p *Protocol) serializeInto(
	output *bytes.Buffer,
	batch arrow.RecordBatch,
) ([]byte, error) {
	options, err := p.ipcOptions()
	if err != nil {
		return nil, err
	}
	options = append(options, ipc.WithSchema(p.schema))
	rebased, err := p.rebaseListViews(batch)
	if err != nil {
		return nil, err
	}
	if rebased != nil {
		defer rebased.Release()
		batch = rebased
	}
	writer := ipc.NewWriter(output, options...)
	if err := writer.Write(batch); err != nil {
		_ = writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

func (p *Protocol) ipcOptions() ([]ipc.Option, error) {
	compression, err := compressionOption(p.compression)
	if err != nil {
		return nil, err
	}
	options := []ipc.Option{ipc.WithAllocator(p.allocator)}
	if compression != nil {
		options = append(options, compression)
	}
	return options, nil
}

func compressionOption(compression Compression) (ipc.Option, error) {
	switch compression {
	case CompressionNone:
		return nil, nil
	case CompressionLZ4:
		return ipc.WithLZ4(), nil
	case CompressionZstd:
		return ipc.WithZstd(), nil
	default:
		return nil, fmt.Errorf(
			"arrow protocol: unsupported IPC compression %d",
			compression,
		)
	}
}
