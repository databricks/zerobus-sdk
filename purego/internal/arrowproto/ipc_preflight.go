package arrowproto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	flatbuffers "github.com/google/flatbuffers/go"
)

const (
	ipcContinuationToken = uint32(0xffffffff)

	ipcSizePrefixBytes = int64(8)

	ipcHeaderSchema          = byte(1)
	ipcHeaderDictionaryBatch = byte(2)
	ipcHeaderRecordBatch     = byte(3)

	messageVersionSlot    = uint64(4)
	messageHeaderTypeSlot = uint64(6)
	messageHeaderSlot     = uint64(8)
	messageBodyLengthSlot = uint64(10)

	// ipcMetadataV5 is the first metadata version without union and
	// run-end validity bitmaps.
	ipcMetadataV5 = int16(4)

	// idSlot is the id field of DictionaryBatch and DictionaryEncoding.
	idSlot                    = uint64(4)
	dictionaryRecordBatchSlot = uint64(6)

	recordBatchLengthSlot      = uint64(4)
	recordBatchNodesSlot       = uint64(6)
	recordBatchBuffersSlot     = uint64(8)
	recordBatchCompressionSlot = uint64(10)

	compressionCodecSlot  = uint64(4)
	compressionMethodSlot = uint64(6)

	messageCustomMetadataSlot = uint64(12)
	schemaFieldsSlot          = uint64(6)
	schemaCustomMetadataSlot  = uint64(8)
	fieldNameSlot             = uint64(4)
	fieldCustomMetadataSlot   = uint64(16)
	fieldChildrenSlot         = uint64(14)
	fieldDictionarySlot       = uint64(12)
	recordBatchVariadicSlot   = uint64(12)
	keyValueKeySlot           = uint64(4)
	keyValueValueSlot         = uint64(6)

	fieldTypeTypeSlot     = uint64(8)
	fieldTypeSlot         = uint64(10)
	timestampTimezoneSlot = uint64(6)
	// ipcTypeTimestamp is the Timestamp member of the IPC Type union.
	ipcTypeTimestamp = byte(10)

	// ipcMaxSchemaDepth bounds the field nesting the schema walk follows.
	ipcMaxSchemaDepth = 64
)

type invalidIPCInput struct {
	cause error
}

func (e *invalidIPCInput) Error() string   { return e.cause.Error() }
func (e *invalidIPCInput) Unwrap() error   { return e.cause }
func (*invalidIPCInput) IsRetryable() bool { return false }

func invalidIPC(err error) error {
	if err == nil {
		return nil
	}
	var inputErr *invalidIPCInput
	if errors.As(err, &inputErr) {
		return err
	}
	return &invalidIPCInput{cause: err}
}

// ipcExpansion sizes the buffers an IPC stream declares.
type ipcExpansion struct {
	// extraBytes is what decoding allocates beyond the wire input: compressed
	// buffers in full, uncompressed ones beyond the body, and custom metadata
	// once per entry.
	extraBytes int64
	// decodedBodyBytes bounds the body an uncompressed writer emits.
	decodedBodyBytes int64
	// bufferEntries counts buffer vector entries, variadic included.
	bufferEntries int64
}

func (e *ipcExpansion) add(other ipcExpansion) error {
	if err := addDeclaredBufferBytes(&e.extraBytes, other.extraBytes); err != nil {
		return err
	}
	if err := addDeclaredBufferBytes(&e.decodedBodyBytes, other.decodedBodyBytes); err != nil {
		return err
	}
	return addDeclaredBufferBytes(&e.bufferEntries, other.bufferEntries)
}

// ipcDemand is the buffer entries and variadic-count slots arrow-go reads for
// one or more columns.
type ipcDemand struct {
	// entries counts buffer entries for metadata V5 and later.
	entries int64
	// legacyEntries counts them for earlier metadata, which gives unions and
	// run-end arrays a validity slot.
	legacyEntries int64
	views         int64
	// nodes counts the field nodes arrow-go reads, one per type node.
	nodes int64
}

func newIPCDemand(dt arrow.DataType) ipcDemand {
	entries, views := ipcBufferDemand(dt, false)
	legacyEntries, _ := ipcBufferDemand(dt, true)
	return ipcDemand{
		entries:       entries,
		legacyEntries: legacyEntries,
		views:         views,
		nodes:         ipcNodes(dt),
	}
}

func (d ipcDemand) add(other ipcDemand) ipcDemand {
	return ipcDemand{
		entries:       d.entries + other.entries,
		legacyEntries: d.legacyEntries + other.legacyEntries,
		views:         d.views + other.views,
		nodes:         d.nodes + other.nodes,
	}
}

func (d ipcDemand) required(legacy bool) int64 {
	if legacy {
		return d.legacyEntries
	}
	return d.entries
}

// ipcShape is what the protocol schema requires of a stream: its schema
// summary, the least walk budget for a stream schema, the demand of its columns, and
// the demand of each dictionary-encoded field's value type in schema walk order.
type ipcShape struct {
	schema       ipcSchemaSummary
	schemaWork   int64
	columns      ipcDemand
	dictionaries []ipcDemand
}

// preflightIPCExpansion reads IPC framing and buffer declarations without
// materializing Arrow arrays.
func preflightIPCExpansion(data []byte, shape ipcShape) (expansion ipcExpansion, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("arrow protocol: invalid IPC metadata: %v", recovered)
		}
		if err != nil {
			expansion = ipcExpansion{}
			err = invalidIPC(err)
		}
	}()
	if len(data) == 0 {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: IPC input is empty")
	}

	position := int64(0)
	sawSchema := false
	sawRecordBatch := false
	var dictionaries map[int64]ipcDemand
	for position < int64(len(data)) {
		first, next, takeErr := takeIPCBytes(data, position, 4)
		if takeErr != nil {
			return ipcExpansion{}, takeErr
		}
		position = next
		indicator := binary.LittleEndian.Uint32(first)

		var metadataLength uint32
		switch indicator {
		case 0:
		case ipcContinuationToken:
			lengthBytes, next, lengthErr := takeIPCBytes(data, position, 4)
			if lengthErr != nil {
				return ipcExpansion{}, lengthErr
			}
			position = next
			metadataLength = binary.LittleEndian.Uint32(lengthBytes)
		default:
			metadataLength = indicator
		}
		if indicator == 0 ||
			(indicator == ipcContinuationToken && metadataLength == 0) {
			if position != int64(len(data)) {
				return ipcExpansion{}, fmt.Errorf(
					"arrow protocol: IPC stream contains %d trailing bytes",
					int64(len(data))-position,
				)
			}
			position = int64(len(data))
			continue
		}
		if metadataLength < 4 {
			return ipcExpansion{}, fmt.Errorf(
				"arrow protocol: invalid IPC message metadata length %d",
				metadataLength,
			)
		}
		metadata, next, metadataErr := takeIPCBytes(
			data,
			position,
			int64(metadataLength),
		)
		if metadataErr != nil {
			return ipcExpansion{}, metadataErr
		}
		position = next

		message, messageErr := ipcRootTable(metadata)
		if messageErr != nil {
			return ipcExpansion{}, messageErr
		}
		// arrow-go copies every entry into its own strings, so the charge
		// counts each entry even when entries alias one another.
		messageMetadata, _, keyValueErr := ipcKeyValueBytes(message, messageCustomMetadataSlot, math.MaxInt64)
		if keyValueErr != nil {
			return ipcExpansion{}, keyValueErr
		}
		err = expansion.add(ipcExpansion{extraBytes: messageMetadata})
		if err != nil {
			return ipcExpansion{}, err
		}
		headerTypePosition, hasHeaderType, fieldErr := ipcTableField(message, messageHeaderTypeSlot, 1)
		if fieldErr != nil {
			return ipcExpansion{}, fieldErr
		}
		var headerType byte
		if hasHeaderType {
			headerType = message.Bytes[headerTypePosition]
		}
		bodyLengthPosition, hasBodyLength, fieldErr := ipcTableField(message, messageBodyLengthSlot, 8)
		if fieldErr != nil {
			return ipcExpansion{}, fieldErr
		}
		var bodyLength int64
		if hasBodyLength {
			bodyLength = int64(binary.LittleEndian.Uint64(
				message.Bytes[bodyLengthPosition : bodyLengthPosition+8],
			))
		}
		if bodyLength < 0 {
			return ipcExpansion{}, fmt.Errorf(
				"arrow protocol: invalid IPC message body length %d",
				bodyLength,
			)
		}
		body, next, bodyErr := takeIPCBytes(data, position, bodyLength)
		if bodyErr != nil {
			return ipcExpansion{}, bodyErr
		}
		position = next

		switch headerType {
		case ipcHeaderSchema:
			if sawSchema || sawRecordBatch {
				return ipcExpansion{}, fmt.Errorf(
					"arrow protocol: IPC stream contains an unexpected schema message",
				)
			}
			sawSchema = true
			header, headerErr := ipcMessageHeader(message)
			if headerErr != nil {
				return ipcExpansion{}, headerErr
			}
			// The walk stops at its budget, so a budget of one unit per 4
			// input bytes keeps the work linear in the input. It admits wire
			// metadata that arrow-go drops, such as on a map's entries field,
			// beyond the protocol schema's work.
			budget := max(shape.schemaWork, int64(len(header.Bytes))/4)
			summary, schemaErr := summarizeIPCSchema(header, budget)
			if schemaErr != nil {
				return ipcExpansion{}, schemaErr
			}
			// The field count must match. Names may differ: arrow-go ignores
			// list child names when it compares types, and its IPC reader
			// renames map children. arrow-go copies every field name, time
			// zone and metadata entry it reads, so a stream whose field tables
			// alias one another pays for each copy here.
			if summary.fields != shape.schema.fields {
				return ipcExpansion{}, fmt.Errorf(
					"arrow protocol: IPC schema does not exactly match stream schema",
				)
			}
			extra, extraErr := addInt64Saturating(summary.metadataBytes, summary.nameBytes)
			if extraErr != nil {
				return ipcExpansion{}, extraErr
			}
			if err = expansion.add(ipcExpansion{extraBytes: extra}); err != nil {
				return ipcExpansion{}, err
			}
			dictionaries, schemaErr = ipcDictionaryDemandByID(summary.dictionaryIDs, shape.dictionaries)
			if schemaErr != nil {
				return ipcExpansion{}, schemaErr
			}
		case ipcHeaderDictionaryBatch:
			if !sawSchema {
				return ipcExpansion{}, fmt.Errorf("arrow protocol: IPC dictionary message is out of order")
			}
			header, headerErr := ipcMessageHeader(message)
			if headerErr != nil {
				return ipcExpansion{}, headerErr
			}
			recordBatch, recordErr := ipcDictionaryRecordBatch(header)
			if recordErr != nil {
				return ipcExpansion{}, recordErr
			}
			id, idErr := ipcID(header)
			if idErr != nil {
				return ipcExpansion{}, idErr
			}
			demand, known := dictionaries[id]
			if !known {
				return ipcExpansion{}, fmt.Errorf(
					"arrow protocol: IPC dictionary batch id %d matches no dictionary field",
					id,
				)
			}
			batchExpansion, expansionErr := ipcBatchBufferBytes(recordBatch, body)
			if expansionErr != nil {
				return ipcExpansion{}, expansionErr
			}
			// arrow-go loads dictionaries with version 0, so the legacy
			// validity slots always apply.
			err = checkIPCBufferDemand(recordBatch, batchExpansion.bufferEntries, demand, true)
			if err != nil {
				return ipcExpansion{}, err
			}
			err = expansion.add(batchExpansion)
			if err != nil {
				return ipcExpansion{}, err
			}
		case ipcHeaderRecordBatch:
			if !sawSchema {
				return ipcExpansion{}, fmt.Errorf(
					"arrow protocol: IPC stream contains a RecordBatch before its schema",
				)
			}
			if sawRecordBatch {
				return ipcExpansion{}, fmt.Errorf(
					"arrow protocol: IPC stream must contain exactly one RecordBatch (found extra batch)",
				)
			}
			sawRecordBatch = true
			recordBatch, headerErr := ipcMessageHeader(message)
			if headerErr != nil {
				return ipcExpansion{}, headerErr
			}
			batchExpansion, expansionErr := ipcBatchBufferBytes(recordBatch, body)
			if expansionErr != nil {
				return ipcExpansion{}, expansionErr
			}
			legacy, legacyErr := ipcLegacyMetadata(message)
			if legacyErr != nil {
				return ipcExpansion{}, legacyErr
			}
			err = checkIPCBufferDemand(recordBatch, batchExpansion.bufferEntries, shape.columns, legacy)
			if err != nil {
				return ipcExpansion{}, err
			}
			err = expansion.add(batchExpansion)
			if err != nil {
				return ipcExpansion{}, err
			}
		default:
			return ipcExpansion{}, fmt.Errorf(
				"arrow protocol: unsupported IPC message header type %d",
				headerType,
			)
		}
	}
	if !sawSchema {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: IPC stream contains no schema")
	}
	if !sawRecordBatch {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: IPC stream contains no RecordBatch")
	}
	return expansion, nil
}

func takeIPCBytes(data []byte, position, length int64) ([]byte, int64, error) {
	if position < 0 || length < 0 ||
		position > int64(len(data)) ||
		length > int64(len(data))-position {
		return nil, position, fmt.Errorf(
			"arrow protocol: IPC message extends beyond %d-byte input",
			len(data),
		)
	}
	end := position + length
	return data[int(position):int(end)], end, nil
}

func ipcRootTable(metadata []byte) (flatbuffers.Table, error) {
	if len(metadata) < 8 {
		return flatbuffers.Table{}, fmt.Errorf(
			"arrow protocol: IPC message metadata is %d bytes, need at least 8",
			len(metadata),
		)
	}
	root := binary.LittleEndian.Uint32(metadata[:4])
	if root < 4 || uint64(root)+4 > uint64(len(metadata)) {
		return flatbuffers.Table{}, fmt.Errorf(
			"arrow protocol: IPC metadata root offset %d exceeds %d-byte metadata",
			root,
			len(metadata),
		)
	}
	return flatbuffers.Table{Bytes: metadata, Pos: flatbuffers.UOffsetT(root)}, nil
}

func ipcMessageHeader(message flatbuffers.Table) (flatbuffers.Table, error) {
	position, present, err := ipcTableField(message, messageHeaderSlot, 4)
	if err != nil {
		return flatbuffers.Table{}, err
	}
	if !present {
		return flatbuffers.Table{}, fmt.Errorf("arrow protocol: IPC message has no header")
	}
	return ipcIndirectTable(message.Bytes, position)
}

func ipcDictionaryRecordBatch(
	dictionary flatbuffers.Table,
) (flatbuffers.Table, error) {
	position, present, err := ipcTableField(dictionary, dictionaryRecordBatchSlot, 4)
	if err != nil {
		return flatbuffers.Table{}, err
	}
	if !present {
		return flatbuffers.Table{}, fmt.Errorf(
			"arrow protocol: IPC dictionary message has no RecordBatch header",
		)
	}
	return ipcIndirectTable(dictionary.Bytes, position)
}

func ipcTableField(
	table flatbuffers.Table,
	vtableOffset uint64,
	width uint64,
) (uint64, bool, error) {
	dataLength := uint64(len(table.Bytes))
	tablePosition := uint64(table.Pos)
	if tablePosition > dataLength || dataLength-tablePosition < 4 {
		return 0, false, fmt.Errorf("arrow protocol: invalid IPC table position")
	}
	vtableDelta := int64(int32(binary.LittleEndian.Uint32(
		table.Bytes[tablePosition : tablePosition+4],
	)))
	vtablePosition := int64(tablePosition) - vtableDelta
	if vtablePosition < 0 || uint64(vtablePosition) > dataLength ||
		dataLength-uint64(vtablePosition) < 4 {
		return 0, false, fmt.Errorf("arrow protocol: invalid IPC table vtable position")
	}
	vtableStart := uint64(vtablePosition)
	vtableLength := uint64(binary.LittleEndian.Uint16(
		table.Bytes[vtableStart : vtableStart+2],
	))
	objectLength := uint64(binary.LittleEndian.Uint16(
		table.Bytes[vtableStart+2 : vtableStart+4],
	))
	if vtableLength < 4 || vtableLength%2 != 0 || vtableLength > dataLength-vtableStart ||
		objectLength < 4 || objectLength > dataLength-tablePosition {
		return 0, false, fmt.Errorf("arrow protocol: invalid IPC table bounds")
	}
	if vtableOffset >= vtableLength {
		return 0, false, nil
	}
	fieldOffset := uint64(binary.LittleEndian.Uint16(
		table.Bytes[vtableStart+vtableOffset : vtableStart+vtableOffset+2],
	))
	if fieldOffset == 0 {
		return 0, false, nil
	}
	if fieldOffset > objectLength || width > objectLength-fieldOffset ||
		fieldOffset > dataLength-tablePosition ||
		width > dataLength-tablePosition-fieldOffset {
		return 0, false, fmt.Errorf("arrow protocol: invalid IPC table field bounds")
	}
	return tablePosition + fieldOffset, true, nil
}

func ipcIndirectTable(data []byte, fieldPosition uint64) (flatbuffers.Table, error) {
	dataLength := uint64(len(data))
	if fieldPosition > dataLength || dataLength-fieldPosition < 4 {
		return flatbuffers.Table{}, fmt.Errorf("arrow protocol: invalid IPC table offset")
	}
	tablePosition := fieldPosition + uint64(binary.LittleEndian.Uint32(
		data[fieldPosition:fieldPosition+4],
	))
	if tablePosition > dataLength || dataLength-tablePosition < 4 ||
		tablePosition > math.MaxUint32 {
		return flatbuffers.Table{}, fmt.Errorf("arrow protocol: invalid IPC table target")
	}
	return flatbuffers.Table{Bytes: data, Pos: flatbuffers.UOffsetT(tablePosition)}, nil
}

func ipcBatchBufferBytes(recordBatch flatbuffers.Table, body []byte) (ipcExpansion, error) {
	compressionPosition, hasCompression, err := ipcTableField(
		recordBatch,
		recordBatchCompressionSlot,
		4,
	)
	if err != nil {
		return ipcExpansion{}, err
	}
	compressed := hasCompression
	if compressed {
		compression, tableErr := ipcIndirectTable(recordBatch.Bytes, compressionPosition)
		if tableErr != nil {
			return ipcExpansion{}, tableErr
		}
		codecPosition, hasCodec, fieldErr := ipcTableField(
			compression,
			compressionCodecSlot,
			1,
		)
		if fieldErr != nil {
			return ipcExpansion{}, fieldErr
		}
		var codec int8
		if hasCodec {
			codec = int8(compression.Bytes[codecPosition])
		}
		methodPosition, hasMethod, fieldErr := ipcTableField(
			compression,
			compressionMethodSlot,
			1,
		)
		if fieldErr != nil {
			return ipcExpansion{}, fieldErr
		}
		var method int8
		if hasMethod {
			method = int8(compression.Bytes[methodPosition])
		}
		if codec != 0 && codec != 1 {
			return ipcExpansion{}, fmt.Errorf("arrow protocol: unsupported IPC compression codec %d", codec)
		}
		if method != 0 {
			return ipcExpansion{}, fmt.Errorf("arrow protocol: unsupported IPC compression method %d", method)
		}
	}

	buffersStart, buffersLength, hasBuffers, err := ipcVectorField(recordBatch, recordBatchBuffersSlot, 16)
	if err != nil {
		return ipcExpansion{}, err
	}
	if !hasBuffers {
		return ipcExpansion{}, nil
	}

	// compressedCharge sums the decoded sizes of compressed buffers.
	// uncompressedDeclared sums the wire lengths of uncompressed buffers.
	// uncompressedBody sums the bytes each buffer holds once decoded.
	var compressedCharge, uncompressedDeclared, uncompressedBody int64
	for index := uint64(0); index < buffersLength; index++ {
		bufferPosition := buffersStart + index*16
		offset := int64(binary.LittleEndian.Uint64(
			recordBatch.Bytes[bufferPosition : bufferPosition+8],
		))
		length := int64(binary.LittleEndian.Uint64(
			recordBatch.Bytes[bufferPosition+8 : bufferPosition+16],
		))
		if offset < 0 || length < 0 || offset > int64(len(body)) ||
			length > int64(len(body))-offset {
			return ipcExpansion{}, fmt.Errorf(
				"arrow protocol: IPC buffer %d range at %d for %d bytes exceeds %d-byte body",
				index,
				offset,
				length,
				len(body),
			)
		}

		if compressed && length > 0 {
			if length < 8 {
				return ipcExpansion{}, fmt.Errorf(
					"arrow protocol: compressed IPC buffer %d is %d bytes, smaller than its size prefix",
					index,
					length,
				)
			}
			prefix := int64(binary.LittleEndian.Uint64(
				body[int(offset) : int(offset)+8],
			))
			switch {
			case prefix == -1:
				// Stored uncompressed: the wire length includes the size prefix,
				// and the bytes after it are the decoded body.
				err = addDeclaredBufferBytes(&uncompressedDeclared, length)
				if err == nil {
					err = addDeclaredBufferBytes(
						&uncompressedBody,
						length-ipcSizePrefixBytes,
					)
				}
			case prefix < 0:
				return ipcExpansion{}, fmt.Errorf(
					"arrow protocol: compressed IPC buffer %d declares invalid uncompressed size %d",
					index,
					prefix,
				)
			default:
				err = addDeclaredBufferBytes(&compressedCharge, prefix)
			}
		} else {
			err = addDeclaredBufferBytes(&uncompressedDeclared, length)
			if err == nil {
				err = addDeclaredBufferBytes(&uncompressedBody, length)
			}
		}
		if err != nil {
			return ipcExpansion{}, err
		}
	}
	// Uncompressed bytes already count once in the wire input. Only the part of
	// their declared sizes that the body does not hold is extra. An alias of one
	// body range is charged per entry this way. Compressed buffers add their
	// decoded size in full.
	extra := max(uncompressedDeclared-int64(len(body)), 0)
	total := compressedCharge
	if err := addDeclaredBufferBytes(&total, extra); err != nil {
		return ipcExpansion{}, err
	}
	decoded := compressedCharge
	if err := addDeclaredBufferBytes(&decoded, uncompressedBody); err != nil {
		return ipcExpansion{}, err
	}
	return ipcExpansion{extraBytes: total, decodedBodyBytes: decoded, bufferEntries: int64(buffersLength)}, nil
}

// addDeclaredBufferBytes adds value to sum. It is the only place the declared
// size overflow is reported.
func addDeclaredBufferBytes(sum *int64, value int64) error {
	total, err := addInt64Saturating(*sum, value)
	if err != nil {
		return fmt.Errorf("arrow protocol: declared IPC buffer sizes overflow: %w", err)
	}
	*sum = total
	return nil
}

// ipcVectorField returns the first element and element count of the vector at
// slot, with width bytes per element. present is false when the field is absent.
func ipcVectorField(table flatbuffers.Table, slot, width uint64) (uint64, uint64, bool, error) {
	position, present, err := ipcTableField(table, slot, 4)
	if err != nil || !present {
		return 0, 0, false, err
	}
	size := uint64(len(table.Bytes))
	vector := position + uint64(binary.LittleEndian.Uint32(table.Bytes[position:position+4]))
	if vector > size || size-vector < 4 {
		return 0, 0, false, fmt.Errorf("arrow protocol: invalid IPC vector position")
	}
	count := uint64(binary.LittleEndian.Uint32(table.Bytes[vector : vector+4]))
	start := vector + 4
	if count > (size-start)/width {
		return 0, 0, false, fmt.Errorf("arrow protocol: invalid IPC vector bounds")
	}
	return start, count, true, nil
}

// ipcStringBytes returns the length of the string at slot, or 0 when absent.
func ipcStringBytes(table flatbuffers.Table, slot uint64) (int64, error) {
	position, present, err := ipcTableField(table, slot, 4)
	if err != nil || !present {
		return 0, err
	}
	size := uint64(len(table.Bytes))
	text := position + uint64(binary.LittleEndian.Uint32(table.Bytes[position:position+4]))
	if text > size || size-text < 4 {
		return 0, fmt.Errorf("arrow protocol: invalid IPC string position")
	}
	length := uint64(binary.LittleEndian.Uint32(table.Bytes[text : text+4]))
	if length > size-text-4 {
		return 0, fmt.Errorf("arrow protocol: invalid IPC string bounds")
	}
	return int64(length), nil
}

// ipcKeyValueBytes sums the key and value bytes of the KeyValue vector at slot,
// plus metadataEntryOverheadBytes per entry, and returns its entry count. A
// vector of more than limit entries is rejected before its entries are read.
func ipcKeyValueBytes(table flatbuffers.Table, slot uint64, limit int64) (total, entries int64, err error) {
	start, count, _, err := ipcVectorField(table, slot, 4)
	if err != nil {
		return 0, 0, err
	}
	if count > uint64(limit) {
		return 0, 0, errIPCSchemaWork
	}
	for index := range count {
		entry, err := ipcIndirectTable(table.Bytes, start+index*4)
		if err != nil {
			return 0, 0, err
		}
		for _, fieldSlot := range []uint64{keyValueKeySlot, keyValueValueSlot} {
			size, err := ipcStringBytes(entry, fieldSlot)
			if err != nil {
				return 0, 0, err
			}
			if total, err = addInt64Saturating(total, size); err != nil {
				return 0, 0, err
			}
		}
		// arrow-go also builds the key and value strings and their slice
		// entries for every entry, also for an entry that aliases another.
		if total, err = addInt64Saturating(total, metadataEntryOverheadBytes); err != nil {
			return 0, 0, err
		}
	}
	return total, int64(count), nil
}

var errIPCSchemaWork = errors.New("arrow protocol: IPC schema has too many field or metadata references")

// ipcSchemaSummary is what the schema walk reads from an IPC Schema table:
// the field count, name and time zone bytes, custom metadata bytes, the work
// spent, and each dictionary-encoded field's id in walk order.
type ipcSchemaSummary struct {
	fields, nameBytes, metadataBytes, work int64
	dictionaryIDs                          []int64
}

// summarizeIPCSchema walks every field of schema, depth first, parents first,
// the order arrow-go assigns dictionary ids in. budget caps the field visits
// plus field metadata entries read, so fields or metadata shared by many
// parents cannot blow up the walk.
func summarizeIPCSchema(schema flatbuffers.Table, budget int64) (ipcSchemaSummary, error) {
	var summary ipcSchemaSummary
	var err error
	summary.metadataBytes, _, err = ipcKeyValueBytes(schema, schemaCustomMetadataSlot, math.MaxInt64)
	if err != nil {
		return summary, err
	}
	start, count, _, err := ipcVectorField(schema, schemaFieldsSlot, 4)
	if err != nil {
		return summary, err
	}
	err = walkIPCFields(schema.Bytes, start, count, 0, func(field flatbuffers.Table) error {
		summary.fields++
		if summary.work++; summary.work > budget {
			return errIPCSchemaWork
		}
		name, err := ipcStringBytes(field, fieldNameSlot)
		if err != nil {
			return err
		}
		summary.nameBytes += name
		// arrow-go also copies a Timestamp time zone for each field, also
		// when fields share one type table.
		timezone, err := ipcTimestampTimezoneBytes(field)
		if err != nil {
			return err
		}
		summary.nameBytes += timezone
		size, entries, err := ipcKeyValueBytes(field, fieldCustomMetadataSlot, budget-summary.work)
		if err != nil {
			return err
		}
		summary.work += entries
		if summary.metadataBytes, err = addInt64Saturating(summary.metadataBytes, size); err != nil {
			return err
		}
		encodingPosition, present, err := ipcTableField(field, fieldDictionarySlot, 4)
		if err != nil || !present {
			return err
		}
		encoding, err := ipcIndirectTable(field.Bytes, encodingPosition)
		if err != nil {
			return err
		}
		id, err := ipcID(encoding)
		summary.dictionaryIDs = append(summary.dictionaryIDs, id)
		return err
	})
	return summary, err
}

// ipcTimestampTimezoneBytes returns the time zone length of a Timestamp field,
// else 0.
func ipcTimestampTimezoneBytes(field flatbuffers.Table) (int64, error) {
	position, present, err := ipcTableField(field, fieldTypeTypeSlot, 1)
	if err != nil || !present || field.Bytes[position] != ipcTypeTimestamp {
		return 0, err
	}
	position, present, err = ipcTableField(field, fieldTypeSlot, 4)
	if err != nil || !present {
		return 0, err
	}
	typ, err := ipcIndirectTable(field.Bytes, position)
	if err != nil {
		return 0, err
	}
	return ipcStringBytes(typ, timestampTimezoneSlot)
}

// ipcDictionaryDemandByID maps each dictionary id in the stream schema to the
// demand of its value type. Fields pair with demands in walk order, so a stream
// whose dictionary fields differ in count from the protocol schema is rejected.
// Fields may share an id, as arrow-go allows, only with an equal demand.
func ipcDictionaryDemandByID(ids []int64, demands []ipcDemand) (map[int64]ipcDemand, error) {
	if len(ids) != len(demands) {
		return nil, fmt.Errorf(
			"arrow protocol: IPC schema has %d dictionary fields, protocol schema has %d",
			len(ids),
			len(demands),
		)
	}
	byID := make(map[int64]ipcDemand, len(demands))
	for index, id := range ids {
		if existing, repeated := byID[id]; repeated && existing != demands[index] {
			return nil, fmt.Errorf("arrow protocol: IPC schema gives dictionary id %d two value types", id)
		}
		byID[id] = demands[index]
	}
	return byID, nil
}

// walkIPCFields visits the count field offsets at start, then each field's
// children. depth caps the nesting.
func walkIPCFields(data []byte, start, count uint64, depth int, visit func(flatbuffers.Table) error) error {
	for index := range count {
		field, err := ipcIndirectTable(data, start+index*4)
		if err != nil {
			return err
		}
		if err := visit(field); err != nil {
			return err
		}
		childStart, childCount, _, err := ipcVectorField(field, fieldChildrenSlot, 4)
		if err != nil {
			return err
		}
		if childCount == 0 {
			continue
		}
		if depth == ipcMaxSchemaDepth {
			return fmt.Errorf("arrow protocol: IPC schema nests deeper than %d levels", ipcMaxSchemaDepth)
		}
		if err := walkIPCFields(data, childStart, childCount, depth+1, visit); err != nil {
			return err
		}
	}
	return nil
}

// ipcID reads the id field of a DictionaryBatch or DictionaryEncoding table.
// An absent id reads as 0.
func ipcID(table flatbuffers.Table) (int64, error) {
	position, present, err := ipcTableField(table, idSlot, 8)
	if err != nil || !present {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(table.Bytes[position : position+8])), nil
}

// ipcLegacyMetadata reports whether a message predates metadata V5. An absent
// version reads as V1. The version is signed, as arrow-go reads it, so a
// negative version predates V5 too.
func ipcLegacyMetadata(message flatbuffers.Table) (bool, error) {
	position, present, err := ipcTableField(message, messageVersionSlot, 2)
	if err != nil {
		return false, err
	}
	if !present {
		return true, nil
	}
	version := int16(binary.LittleEndian.Uint16(message.Bytes[position : position+2]))
	return version < ipcMetadataV5, nil
}

// ipcStreamSchemaSummary summarizes the schema of a schema-only IPC stream
// written by this package.
func ipcStreamSchemaSummary(data []byte) (ipcSchemaSummary, error) {
	if len(data) < 8 {
		return ipcSchemaSummary{}, fmt.Errorf("arrow protocol: schema IPC is %d bytes, need at least 8", len(data))
	}
	metadata, _, err := takeIPCBytes(data, 8, int64(binary.LittleEndian.Uint32(data[4:8])))
	if err != nil {
		return ipcSchemaSummary{}, err
	}
	message, err := ipcRootTable(metadata)
	if err != nil {
		return ipcSchemaSummary{}, err
	}
	header, err := ipcMessageHeader(message)
	if err != nil {
		return ipcSchemaSummary{}, err
	}
	return summarizeIPCSchema(header, math.MaxInt64)
}

// ipcBufferDemand returns the RecordBatch buffer entries arrow-go's reader takes
// for a column of type dt, and its variadic-count slots. legacy selects the
// reader's pre-V5 validity slots. Each variadic count is one more entry, added
// by the caller.
func ipcBufferDemand(dt arrow.DataType, legacy bool) (entries, views int64) {
	switch t := dt.(type) {
	case *arrow.DictionaryType:
		// arrow-go reads a dictionary-encoded column as its index type.
		return ipcBufferDemand(t.IndexType, legacy)
	case arrow.ExtensionType:
		return ipcBufferDemand(t.StorageType(), legacy)
	}
	entries, views = ipcOwnDemand(dt, legacy)
	for _, child := range ipcChildTypes(dt) {
		childEntries, childViews := ipcBufferDemand(child, legacy)
		entries += childEntries
		views += childViews
	}
	return entries, views
}

// ipcOwnDemand returns the buffer entries and variadic-count slots a column of
// type dt reads itself, before its children.
func ipcOwnDemand(dt arrow.DataType, legacy bool) (own, views int64) {
	switch t := dt.(type) {
	case *arrow.NullType:
		return 0, 0
	case arrow.BinaryViewDataType:
		return 2, 1
	case *arrow.BinaryType, *arrow.StringType, *arrow.LargeBinaryType, *arrow.LargeStringType:
		return 3, 0
	case *arrow.FixedSizeBinaryType:
		return 2, 0
	case *arrow.ListType, *arrow.LargeListType, *arrow.MapType:
		return 2, 0
	case *arrow.ListViewType, *arrow.LargeListViewType:
		return 3, 0
	case *arrow.FixedSizeListType, *arrow.StructType:
		return 1, 0
	case *arrow.RunEndEncodedType:
		if legacy {
			return 1, 0
		}
		return 0, 0
	case arrow.UnionType:
		// Unions have no validity bitmap from V5: type ids, plus offsets when dense.
		own = 1
		if t.Mode() == arrow.DenseMode {
			own = 2
		}
		if legacy {
			own++
		}
		return own, 0
	default:
		// Fixed-width values: a validity bitmap and the values buffer.
		return 2, 0
	}
}

// ipcNodes returns the field nodes arrow-go reads for a column of type dt.
// Every type reads one node, a dictionary's index read included.
func ipcNodes(dt arrow.DataType) int64 {
	switch t := dt.(type) {
	case arrow.ExtensionType:
		return ipcNodes(t.StorageType())
	case *arrow.DictionaryType:
		return 1
	}
	nodes := int64(1)
	for _, child := range ipcChildTypes(dt) {
		nodes += ipcNodes(child)
	}
	return nodes
}

// ipcChildTypes returns the child types arrow-go loads after a column's own
// buffers, in load order.
func ipcChildTypes(dt arrow.DataType) []arrow.DataType {
	switch t := dt.(type) {
	case arrow.ListLikeType:
		return []arrow.DataType{t.Elem()}
	case *arrow.StructType:
		return structFieldTypes(t.Fields())
	case arrow.UnionType:
		return structFieldTypes(t.Fields())
	case *arrow.RunEndEncodedType:
		return []arrow.DataType{t.RunEnds(), t.Encoded()}
	}
	return nil
}

func structFieldTypes(fields []arrow.Field) []arrow.DataType {
	types := make([]arrow.DataType, 0, len(fields))
	for _, field := range fields {
		types = append(types, field.Type)
	}
	return types
}

// ipcDictionaryDemands appends the value-type demand of each dictionary-encoded
// field under dt. The walk order matches ipcDictionaryDemandByID.
func ipcDictionaryDemands(dt arrow.DataType, out []ipcDemand) []ipcDemand {
	switch t := dt.(type) {
	case *arrow.DictionaryType:
		// arrow-go numbers a dictionary before the dictionaries in its values.
		out = append(out, newIPCDemand(t.ValueType))
		dt = t.ValueType
	case arrow.ExtensionType:
		return ipcDictionaryDemands(t.StorageType(), out)
	}
	for _, child := range ipcChildTypes(dt) {
		out = ipcDictionaryDemands(child, out)
	}
	return out
}

// checkIPCBufferDemand rejects a RecordBatch, or a dictionary's RecordBatch,
// whose node or buffer vector is shorter than the type reads, or whose variadic
// counts do not match its view columns. arrow-go's flatbuffer accessors read
// past these vectors without a bounds check.
func checkIPCBufferDemand(recordBatch flatbuffers.Table, declared int64, demand ipcDemand, legacy bool) error {
	_, nodes, _, err := ipcVectorField(recordBatch, recordBatchNodesSlot, 16)
	if err != nil {
		return err
	}
	if int64(nodes) < demand.nodes {
		return fmt.Errorf(
			"arrow protocol: IPC RecordBatch has %d field nodes, schema needs %d",
			nodes,
			demand.nodes,
		)
	}
	start, count, _, err := ipcVectorField(recordBatch, recordBatchVariadicSlot, 8)
	if err != nil {
		return err
	}
	if int64(count) != demand.views {
		return fmt.Errorf(
			"arrow protocol: IPC RecordBatch has %d variadic buffer counts, schema has %d view columns",
			count,
			demand.views,
		)
	}
	needed := demand.required(legacy)
	for index := range count {
		variadic := int64(binary.LittleEndian.Uint64(
			recordBatch.Bytes[start+index*8 : start+index*8+8],
		))
		if variadic < 0 || variadic > declared {
			return fmt.Errorf("arrow protocol: IPC RecordBatch variadic buffer count %d is invalid", variadic)
		}
		needed += variadic
	}
	if needed > declared {
		return fmt.Errorf(
			"arrow protocol: IPC RecordBatch declares %d buffer entries, schema needs %d",
			declared,
			needed,
		)
	}
	return nil
}
