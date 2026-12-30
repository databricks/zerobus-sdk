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

	messageHeaderTypeSlot     = uint64(6)
	messageHeaderSlot         = uint64(8)
	messageBodyLengthSlot     = uint64(10)
	messageCustomMetadataSlot = uint64(12)

	dictionaryRecordBatchSlot = uint64(6)

	recordBatchLengthSlot      = uint64(4)
	recordBatchNodesSlot       = uint64(6)
	recordBatchBuffersSlot     = uint64(8)
	recordBatchCompressionSlot = uint64(10)

	compressionCodecSlot  = uint64(4)
	compressionMethodSlot = uint64(6)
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
	// extraBytes is the declared size the wire input does not hold. Compressed
	// buffers count in full; uncompressed ones count beyond the body.
	extraBytes int64
	// decodedBodyBytes bounds the body an uncompressed writer emits.
	decodedBodyBytes int64
	// bufferEntries counts buffer vector entries, variadic included.
	bufferEntries int64
	// replayGrowthBytes bounds how much compressed buffers can grow on replay.
	replayGrowthBytes int64
	// compressionCodec is the codec of one batch (0 LZ4, 1 ZSTD, -1 none).
	// add does not merge it; a stream-level expansion holds -1.
	compressionCodec int8
	// Dictionary entries and batch rows bound hydration before admission.
	dictionaryPerRow   int64
	dictionaryBitmaps  int64
	dictionaryOverhead int64
	rows               int64
	// Direct record-batch ranges are set only when no metadata or dictionary
	// message needs the Flight re-encoder. The body follows the header.
	recordHeaderStart int
	recordBodyStart   int
	recordBodyEnd     int
}

func (e *ipcExpansion) add(other ipcExpansion) error {
	var err error
	if e.extraBytes, err = addInt64Saturating(e.extraBytes, other.extraBytes); err != nil {
		return err
	}
	if e.decodedBodyBytes, err = addInt64Saturating(e.decodedBodyBytes, other.decodedBodyBytes); err != nil {
		return err
	}
	if e.bufferEntries, err = addInt64Saturating(e.bufferEntries, other.bufferEntries); err != nil {
		return err
	}
	e.replayGrowthBytes, err = addInt64Saturating(e.replayGrowthBytes, other.replayGrowthBytes)
	return err
}

// preflightIPCExpansion reads IPC framing and buffer declarations without
// materializing Arrow arrays. bodyLimit caps the dictionary offsets it decodes.
func preflightIPCExpansion(data []byte, schema *arrow.Schema, bodyLimit int64) (expansion ipcExpansion, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("arrow protocol: invalid IPC metadata: %v", recovered)
		}
		if err != nil {
			expansion = ipcExpansion{}
			err = invalidIPC(err)
		}
	}()
	// The stream-level codec is not one value. Batch codecs are read per batch.
	expansion.compressionCodec = -1
	if len(data) == 0 {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: IPC input is empty")
	}

	position := int64(0)
	sawSchema := false
	sawRecordBatch := false
	sawDictionary := false
	var dictionaryTypes map[int64]ipcDictionaryType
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
		metadataStart := position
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
		bodyStart := position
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
			if schema != nil && schema.IsNativeEndian() {
				dictionaryTypes, err = ipcDictionaryTypes(message, schema)
				if err != nil {
					return ipcExpansion{}, err
				}
			}
		case ipcHeaderDictionaryBatch:
			sawDictionary = true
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
			batchExpansion, expansionErr := ipcBatchBufferBytes(recordBatch, body)
			if expansionErr != nil {
				return ipcExpansion{}, expansionErr
			}
			err = expansion.add(batchExpansion)
			if err != nil {
				return ipcExpansion{}, err
			}
			perRow, bitmaps, overhead, ok := ipcDictionaryPerRow(header, recordBatch, body, dictionaryTypes, batchExpansion.compressionCodec, bodyLimit)
			if !ok {
				uses := int64(1)
				if schema != nil {
					uses = max(int64(schema.NumFields()), 1)
					if id, valid := ipcInt64Field(header, 4); valid && dictionaryTypes[id].uses > 0 {
						uses = dictionaryTypes[id].uses
					}
				}
				perRow = saturatingProduct(uses, saturatingSum(batchExpansion.decodedBodyBytes, saturatingProduct(batchExpansion.bufferEntries, 32)))
				if id, valid := ipcInt64Field(header, 4); valid && dictionaryTypes[id].value != nil {
					typ := dictionaryTypes[id].value
					if arrow.IsBinaryLike(typ.ID()) || arrow.IsLargeBinaryLike(typ.ID()) {
						width := int64(4)
						if arrow.IsLargeBinaryLike(typ.ID()) {
							width = 8
						}
						perRow = saturatingProduct(uses, saturatingSum(batchExpansion.decodedBodyBytes, width))
						bitmaps = uses
						overhead = saturatingProduct(uses, saturatingSum(width, saturatingProduct(batchExpansion.bufferEntries, 32)))
					}
				}
			}
			expansion.dictionaryPerRow = saturatingSum(expansion.dictionaryPerRow, perRow)
			expansion.dictionaryBitmaps = saturatingSum(expansion.dictionaryBitmaps, bitmaps)
			expansion.dictionaryOverhead = saturatingSum(expansion.dictionaryOverhead, overhead)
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
			_, hasMetadata, metadataErr := ipcTableField(message, messageCustomMetadataSlot, 4)
			if metadataErr != nil {
				return ipcExpansion{}, metadataErr
			}
			if !hasMetadata {
				expansion.recordHeaderStart = int(metadataStart)
				expansion.recordBodyStart = int(bodyStart)
				expansion.recordBodyEnd = int(position)
			}
			recordBatch, headerErr := ipcMessageHeader(message)
			if headerErr != nil {
				return ipcExpansion{}, headerErr
			}
			rowPosition, hasRows, rowErr := ipcTableField(recordBatch, recordBatchLengthSlot, 8)
			if rowErr != nil {
				return ipcExpansion{}, rowErr
			}
			if hasRows {
				expansion.rows = int64(binary.LittleEndian.Uint64(recordBatch.Bytes[rowPosition : rowPosition+8]))
				if expansion.rows < 0 {
					return ipcExpansion{}, fmt.Errorf("arrow protocol: invalid IPC RecordBatch row count %d", expansion.rows)
				}
			}
			batchExpansion, expansionErr := ipcBatchBufferBytes(recordBatch, body)
			if expansionErr != nil {
				return ipcExpansion{}, expansionErr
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
	if sawDictionary {
		expansion.recordHeaderStart = 0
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
	if vtableLength < 4 || vtableLength > dataLength-vtableStart ||
		objectLength < 4 || objectLength > dataLength-tablePosition {
		return 0, false, fmt.Errorf("arrow protocol: invalid IPC table bounds")
	}
	if vtableOffset > vtableLength || vtableLength-vtableOffset < 2 {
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
	codec := int8(-1)
	if compressed {
		codec = 0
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

	buffersPosition, hasBuffers, err := ipcTableField(
		recordBatch,
		recordBatchBuffersSlot,
		4,
	)
	if err != nil {
		return ipcExpansion{}, err
	}
	if !hasBuffers {
		return ipcExpansion{compressionCodec: codec}, nil
	}
	metadataLength := uint64(len(recordBatch.Bytes))
	if buffersPosition > metadataLength || metadataLength-buffersPosition < 4 {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: invalid IPC buffer vector position")
	}
	vectorPosition := buffersPosition + uint64(binary.LittleEndian.Uint32(
		recordBatch.Bytes[buffersPosition:buffersPosition+4],
	))
	if vectorPosition > metadataLength || metadataLength-vectorPosition < 4 {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: invalid IPC buffer vector bounds")
	}
	buffersLength := uint64(binary.LittleEndian.Uint32(
		recordBatch.Bytes[vectorPosition : vectorPosition+4],
	))
	buffersStart := vectorPosition + 4
	if buffersLength > (metadataLength-buffersStart)/16 {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: invalid IPC buffer vector bounds")
	}

	// compressedCharge sums the decoded sizes of compressed buffers.
	// uncompressedDeclared sums the wire lengths of uncompressed buffers.
	// uncompressedBody sums the bytes each buffer holds once decoded.
	var compressedCharge, uncompressedDeclared, uncompressedBody, replayGrowthBytes int64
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
				worstWireLength := saturatingSum(prefix, ipcSizePrefixBytes)
				replayGrowthBytes = saturatingSum(replayGrowthBytes, max(worstWireLength-length, 0))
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
	total, err := addInt64Saturating(compressedCharge, extra)
	if err != nil {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: declared IPC buffer sizes overflow: %w", err)
	}
	decoded, err := addInt64Saturating(compressedCharge, uncompressedBody)
	if err != nil {
		return ipcExpansion{}, fmt.Errorf("arrow protocol: declared IPC buffer sizes overflow: %w", err)
	}
	return ipcExpansion{
		extraBytes:        total,
		decodedBodyBytes:  decoded,
		bufferEntries:     int64(buffersLength),
		replayGrowthBytes: replayGrowthBytes,
		compressionCodec:  codec,
	}, nil
}

func addDeclaredBufferBytes(sum *int64, value int64) error {
	total, err := addInt64Saturating(*sum, value)
	if err != nil {
		return fmt.Errorf("arrow protocol: declared IPC buffer sizes overflow: %w", err)
	}
	*sum = total
	return nil
}
