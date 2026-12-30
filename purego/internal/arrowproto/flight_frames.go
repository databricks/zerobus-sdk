package arrowproto

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/protobuf/proto"
)

// TargetFlightDataBytes is the Arrow Flight encoder's approximate split target.
const TargetFlightDataBytes = 2 * 1024 * 1024

// FlightBatchMetadata rides on record-batch FlightData frames. The server assigns
// physical offsets only to record-batch frames, not to dictionary frames.
type FlightBatchMetadata struct {
	OffsetID int64 `json:"offset_id"`
}

// SchemaFlightData returns a caller-owned schema frame for the first DoPut.
func (p *Protocol) SchemaFlightData() *flight.FlightData {
	if p == nil || p.schemaFrame == nil {
		return nil
	}
	return proto.Clone(p.schemaFrame).(*flight.FlightData)
}

// EncodeFlightData returns non-schema frames for one payload and the next
// connection-local offset after those frames. startOffset is the first record
// frame offset. The returned frames own their data.
func (p *Protocol) EncodeFlightData(
	payload *Payload,
	startOffset int64,
) ([]*flight.FlightData, int64, error) {
	if p == nil {
		return nil, startOffset, fmt.Errorf("arrow protocol: protocol is nil")
	}
	if startOffset < 0 {
		return nil, startOffset, fmt.Errorf(
			"arrow protocol: Flight frame offset must be non-negative, got %d",
			startOffset,
		)
	}
	var frames []*flight.FlightData
	emitter := &flightFrameEmitter{
		send: func(frame *flight.FlightData) error {
			frames = append(frames, &flight.FlightData{
				FlightDescriptor: frame.GetFlightDescriptor(),
				DataHeader:       bytes.Clone(frame.GetDataHeader()),
				AppMetadata:      bytes.Clone(frame.GetAppMetadata()),
				DataBody:         bytes.Clone(frame.GetDataBody()),
			})
			return nil
		},
		nextOffset: startOffset,
		wantSchema: true,
	}
	options, err := p.flightWriterOptions()
	if err != nil {
		return nil, startOffset, err
	}
	writer := flight.NewRecordWriter(emitter, options...)
	if err := p.emitPayload(payload, writer, emitter); err != nil {
		_ = writer.Close()
		return nil, startOffset, err
	}
	if err := writer.Close(); err != nil {
		return nil, startOffset, fmt.Errorf("arrow protocol: close Flight encoder: %w", err)
	}
	return frames, emitter.nextOffset, nil
}

// flightFrameEmitter stamps record-batch offsets and sends each frame directly
// to its sink. A single writer preserves dictionary state across row chunks.
type flightFrameEmitter struct {
	send       func(*flight.FlightData) error
	nextOffset int64
	exhausted  bool
	wantSchema bool
}

func (e *flightFrameEmitter) Send(frame *flight.FlightData) error {
	if frame == nil {
		return fmt.Errorf("arrow protocol: Flight encoder emitted a nil frame")
	}
	messageType, err := flightMessageType(frame)
	if err != nil {
		return err
	}
	if messageType == ipc.MessageSchema {
		if !e.wantSchema {
			return fmt.Errorf("arrow protocol: Flight encoder emitted a duplicate schema frame")
		}
		e.wantSchema = false
		if len(frame.GetDataBody()) != 0 || len(frame.GetAppMetadata()) != 0 {
			return fmt.Errorf("arrow protocol: encoded Flight schema has a body or metadata")
		}
		return nil
	}
	if e.wantSchema {
		return fmt.Errorf("arrow protocol: Flight encoder omitted its schema frame")
	}

	switch messageType {
	case ipc.MessageRecordBatch:
		if e.exhausted {
			return fmt.Errorf("arrow protocol: Flight frame offset space exhausted")
		}
	default:
		return fmt.Errorf("arrow protocol: unsupported Flight IPC message type %d", messageType)
	}

	metadata, err := json.Marshal(FlightBatchMetadata{OffsetID: e.nextOffset})
	if err != nil {
		return fmt.Errorf("arrow protocol: marshal Flight frame metadata: %w", err)
	}
	frame.AppMetadata = metadata
	if err := e.send(frame); err != nil {
		return err
	}
	if e.nextOffset == math.MaxInt64 {
		e.exhausted = true
	} else {
		e.nextOffset++
	}
	return nil
}

func flightMessageType(frame *flight.FlightData) (ipc.MessageType, error) {
	if len(frame.GetDataHeader()) == 0 {
		return ipc.MessageNone, fmt.Errorf("arrow protocol: Flight frame has no IPC header")
	}
	meta := memory.NewBufferBytes(frame.GetDataHeader())
	body := memory.NewBufferBytes(frame.GetDataBody())
	message := ipc.NewMessage(meta, body)
	meta.Release()
	body.Release()
	defer message.Release()
	return message.Type(), nil
}

func (p *Protocol) makeSchemaFrame() (*flight.FlightData, error) {
	collector := new(flightDataCollector)
	options, err := p.flightWriterOptions()
	if err != nil {
		return nil, err
	}
	writer := flight.NewRecordWriter(collector, options...)
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("arrow protocol: encode Flight schema: %w", err)
	}
	if len(collector.frames) != 1 {
		return nil, fmt.Errorf(
			"arrow protocol: Flight schema encoding produced %d frames, want 1",
			len(collector.frames),
		)
	}
	frame := collector.frames[0]
	if len(frame.GetDataHeader()) == 0 ||
		len(frame.GetDataBody()) != 0 ||
		len(frame.GetAppMetadata()) != 0 {
		return nil, fmt.Errorf("arrow protocol: malformed encoded Flight schema frame")
	}
	return frame, nil
}

func (p *Protocol) emitPayload(
	payload *Payload,
	writer *flight.Writer,
	emitter *flightFrameEmitter,
) error {
	if payload == nil {
		return fmt.Errorf("arrow protocol: payload is nil")
	}
	batch, err := p.decodeCanonicalIPC(payload.ipcBytes)
	if err != nil {
		return fmt.Errorf("arrow protocol: decode Flight payload: %w", err)
	}
	defer batch.Release()
	if uint64(batch.NumRows()) != payload.rows {
		return fmt.Errorf(
			"arrow protocol: payload row count changed: header=%d decoded=%d",
			payload.rows,
			batch.NumRows(),
		)
	}

	rowStart := int64(0)
	for _, rowCount := range payload.chunkRows {
		if rowCount <= 0 || rowCount > batch.NumRows()-rowStart {
			return fmt.Errorf("arrow protocol: invalid Flight chunk plan")
		}
		rowEnd := rowStart + rowCount
		chunk, err := p.flightChunk(batch, rowStart, rowCount)
		if err != nil {
			return err
		}
		err = writer.Write(chunk)
		chunk.Release()
		if err != nil {
			return fmt.Errorf(
				"arrow protocol: encode/send Flight rows [%d,%d): %w",
				rowStart,
				rowEnd,
				err,
			)
		}
		rowStart = rowEnd
	}
	if rowStart != batch.NumRows() {
		return fmt.Errorf(
			"arrow protocol: Flight chunk plan covers %d of %d rows",
			rowStart,
			batch.NumRows(),
		)
	}
	return nil
}

type chunkSearch struct {
	bytesPerRow float64
	priorRows   int64
	wholeTried  bool
}

func (p *Protocol) planCanonicalChunks(data []byte, rows int64) ([]int64, error) {
	if len(data) == 0 || rows <= 0 {
		return nil, fmt.Errorf("arrow protocol: canonical IPC payload is empty")
	}
	if len(data) <= TargetFlightDataBytes-1024 {
		return []int64{rows}, nil
	}
	batch, err := p.decodeCanonicalIPC(data)
	if err != nil {
		return nil, fmt.Errorf("arrow protocol: decode canonical IPC for Flight planning: %w", err)
	}
	defer batch.Release()
	return p.planChunks(batch, len(data))
}

func (p *Protocol) planChunks(
	batch arrow.RecordBatch,
	canonicalIPCBytes int,
) ([]int64, error) {
	if batch == nil || batch.NumRows() <= 0 {
		return nil, fmt.Errorf("arrow protocol: Flight chunk input must contain at least one row")
	}
	if canonicalIPCBytes <= TargetFlightDataBytes-1024 {
		return []int64{batch.NumRows()}, nil
	}
	average := float64(totalRecordBufferSize(batch)) / float64(batch.NumRows())
	if average < 1 {
		average = 1
	}
	search := chunkSearch{bytesPerRow: average}
	chunks := make([]int64, 0, 1)
	for rowStart := int64(0); rowStart < batch.NumRows(); {
		rowCount, err := p.findChunkRows(batch, rowStart, &search)
		if err != nil {
			return nil, err
		}
		chunks = append(chunks, rowCount)
		rowStart += rowCount
	}
	return chunks, nil
}

func (p *Protocol) findChunkRows(
	batch arrow.RecordBatch,
	rowStart int64,
	search *chunkSearch,
) (int64, error) {
	remaining := batch.NumRows() - rowStart
	if remaining <= 0 {
		return 0, fmt.Errorf("arrow protocol: no rows remain for Flight chunk")
	}
	measure := func(rows int64) (int, error) {
		return p.measureChunk(batch, rowStart, rows)
	}
	if !search.wholeTried {
		search.wholeTried = true
		wholeSize, err := measure(remaining)
		if err != nil {
			return 0, err
		}
		if wholeSize <= TargetFlightDataBytes {
			search.priorRows = remaining
			search.bytesPerRow = max(1, float64(wholeSize)/float64(remaining))
			return remaining, nil
		}
		estimated := int64(float64(remaining) *
			float64(TargetFlightDataBytes) / float64(wholeSize))
		if estimated < 1 {
			estimated = 1
		}
		return searchChunkRows(remaining, estimated, measure, search)
	}
	estimated := search.priorRows
	if estimated <= 0 {
		estimated = int64(float64(TargetFlightDataBytes-1024) / search.bytesPerRow)
	}
	if estimated > remaining {
		estimated = remaining
	}
	return searchChunkRows(remaining, estimated, measure, search)
}

// searchChunkRows uses at most three measured prefixes. It scales the candidate
// by the measured frame size instead of searching for the largest prefix.
func searchChunkRows(
	remaining, estimated int64,
	measure func(int64) (int, error),
	search *chunkSearch,
) (int64, error) {
	if remaining <= 0 {
		return 0, fmt.Errorf("arrow protocol: no rows remain for Flight chunk")
	}
	candidate := min(max(estimated, 1), remaining)
	var bestFit int64
	for probe := 0; probe < 3; probe++ {
		size, err := measure(candidate)
		if err != nil {
			return 0, err
		}
		if size > TargetFlightDataBytes && candidate == 1 {
			return 1, nil
		}
		if size <= TargetFlightDataBytes {
			bestFit = candidate
			search.priorRows = candidate
			if size > 0 {
				search.bytesPerRow = max(1, float64(size)/float64(candidate))
			}
			if candidate == remaining || size >= TargetFlightDataBytes*9/10 || probe == 2 {
				return candidate, nil
			}
		}
		scaled := int64(float64(candidate) *
			float64(TargetFlightDataBytes) / float64(max(size, 1)))
		if size <= TargetFlightDataBytes {
			scaled = max(candidate+1, scaled)
		} else {
			scaled = min(candidate-1, scaled)
		}
		if scaled < 1 {
			scaled = 1
		}
		if scaled > remaining {
			scaled = remaining
		}
		if scaled == candidate {
			if size <= TargetFlightDataBytes {
				return candidate, nil
			}
			scaled = candidate - 1
		}
		candidate = scaled
	}
	if bestFit > 0 {
		return bestFit, nil
	}
	return 1, nil
}

func (p *Protocol) measureChunk(
	batch arrow.RecordBatch,
	rowStart, rowCount int64,
) (int, error) {
	if rowCount <= 0 || rowStart < 0 || rowStart > batch.NumRows()-rowCount {
		return 0, fmt.Errorf("arrow protocol: invalid Flight chunk range")
	}
	sizer := &flightDataSizer{wantSchema: true}
	options, err := p.flightWriterOptions()
	if err != nil {
		return 0, err
	}
	writer := flight.NewRecordWriter(sizer, options...)
	chunk, err := p.flightChunk(batch, rowStart, rowCount)
	if err != nil {
		return 0, err
	}
	err = writer.Write(chunk)
	chunk.Release()
	if err != nil {
		_ = writer.Close()
		return 0, fmt.Errorf("arrow protocol: size Flight row chunk: %w", err)
	}
	if err := writer.Close(); err != nil {
		return 0, fmt.Errorf("arrow protocol: close Flight chunk sizer: %w", err)
	}
	if sizer.recordFrames != 1 {
		return 0, fmt.Errorf(
			"arrow protocol: Flight row chunk produced %d record frames, want 1",
			sizer.recordFrames,
		)
	}
	return sizer.recordBytes, nil
}

func (p *Protocol) flightChunk(
	batch arrow.RecordBatch,
	rowStart, rowCount int64,
) (arrow.RecordBatch, error) {
	if rowCount <= 0 || rowStart < 0 || rowStart > batch.NumRows()-rowCount {
		return nil, fmt.Errorf("arrow protocol: invalid Flight chunk range")
	}
	slice := batch.NewSlice(rowStart, rowStart+rowCount)
	defer slice.Release()
	columns := make([]arrow.Array, slice.NumCols())
	owned := make([]arrow.Array, 0, slice.NumCols())
	for index, column := range slice.Columns() {
		switch view := column.(type) {
		case *array.StringView:
			builder := array.NewStringViewBuilder(p.allocator)
			builder.Reserve(view.Len())
			for row := 0; row < view.Len(); row++ {
				if view.IsNull(row) {
					builder.AppendNull()
				} else {
					builder.Append(view.Value(row))
				}
			}
			columns[index] = builder.NewArray()
			builder.Release()
			owned = append(owned, columns[index])
		case *array.BinaryView:
			builder := array.NewBinaryViewBuilder(p.allocator)
			builder.Reserve(view.Len())
			for row := 0; row < view.Len(); row++ {
				if view.IsNull(row) {
					builder.AppendNull()
				} else {
					builder.Append(view.Value(row))
				}
			}
			columns[index] = builder.NewArray()
			builder.Release()
			owned = append(owned, columns[index])
		default:
			columns[index] = column
		}
	}
	chunk := array.NewRecordBatch(batch.Schema(), columns, rowCount)
	for _, column := range owned {
		column.Release()
	}
	return chunk, nil
}

type flightDataSizer struct {
	wantSchema   bool
	recordFrames int
	recordBytes  int
}

func (s *flightDataSizer) Send(frame *flight.FlightData) error {
	if frame == nil {
		return fmt.Errorf("arrow protocol: Flight encoder emitted a nil frame")
	}
	messageType, err := flightMessageType(frame)
	if err != nil {
		return err
	}
	if messageType == ipc.MessageSchema {
		if !s.wantSchema {
			return fmt.Errorf("arrow protocol: Flight chunk sizer received duplicate schema")
		}
		s.wantSchema = false
		return nil
	}
	if s.wantSchema {
		return fmt.Errorf("arrow protocol: Flight chunk sizer did not receive schema")
	}
	switch messageType {
	case ipc.MessageRecordBatch:
		// Measure with the largest possible offset, so every connection-local
		// offset fits without needing a second row-plan pass.
		frame.AppMetadata = []byte(`{"offset_id":9223372036854775807}`)
		s.recordFrames++
		if size := proto.Size(frame); size > s.recordBytes {
			s.recordBytes = size
		}
	case ipc.MessageDictionaryBatch:
		return fmt.Errorf("arrow protocol: dictionary fields are not supported by Flight encoding")
	default:
		return fmt.Errorf("arrow protocol: unsupported Flight IPC message type %d", messageType)
	}
	return nil
}

func (p *Protocol) flightWriterOptions() ([]ipc.Option, error) {
	options, err := p.ipcOptions()
	if err != nil {
		return nil, err
	}
	return append(options, ipc.WithSchema(p.schema)), nil
}

type flightDataCollector struct {
	frames []*flight.FlightData
}

func (c *flightDataCollector) Send(frame *flight.FlightData) error {
	if frame == nil {
		return fmt.Errorf("arrow protocol: Flight encoder emitted a nil frame")
	}
	c.frames = append(c.frames, proto.Clone(frame).(*flight.FlightData))
	return nil
}
