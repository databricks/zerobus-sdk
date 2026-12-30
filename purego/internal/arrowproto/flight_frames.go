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
	emitter := &flightFrameEmitter{nextOffset: startOffset, wantSchema: true}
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
	return emitter.frames, emitter.nextOffset, nil
}

// flightFrameEmitter stamps record-batch offsets and collects owned frames.
type flightFrameEmitter struct {
	frames     []*flight.FlightData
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
	e.frames = append(e.frames, &flight.FlightData{
		FlightDescriptor: frame.GetFlightDescriptor(),
		DataHeader:       bytes.Clone(frame.GetDataHeader()),
		AppMetadata:      metadata,
		DataBody:         bytes.Clone(frame.GetDataBody()),
	})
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
	priorRows int64
}

func (p *Protocol) planCanonicalChunks(data []byte, rows int64) ([]int64, error) {
	if len(data) == 0 || rows <= 0 {
		return nil, fmt.Errorf("arrow protocol: canonical IPC payload is empty")
	}
	if len(data) <= TargetFlightDataBytes-1024 {
		views := false
		for _, field := range p.schema.Fields() {
			views = views || field.Type.ID() == arrow.STRING_VIEW || field.Type.ID() == arrow.BINARY_VIEW
		}
		if !views {
			return []int64{rows}, nil
		}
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
	search := chunkSearch{priorRows: initialChunkRows(batch.NumRows(), canonicalIPCBytes, len(p.schemaFrame.DataHeader))}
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

func initialChunkRows(rows int64, canonicalBytes, schemaBytes int) int64 {
	batchBytes := max(canonicalBytes-schemaBytes, 1)
	return min(rows, max(1, int64(float64(rows)*float64(TargetFlightDataBytes)/float64(batchBytes))))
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
	return searchChunkRows(remaining, search.priorRows, measure, search)
}

// searchChunkRows scales measured prefixes, then halves an oversized prefix
// until it finds a fit. A single oversized row is sent alone.
func searchChunkRows(
	remaining, estimated int64,
	measure func(int64) (int, error),
	search *chunkSearch,
) (int64, error) {
	if remaining <= 0 {
		return 0, fmt.Errorf("arrow protocol: no rows remain for Flight chunk")
	}
	candidate := min(max(estimated, 1), remaining)
	var bestFit, smallestOversized int64
	for probe := 0; ; probe++ {
		size, err := measure(candidate)
		if err != nil {
			return 0, err
		}
		if size <= TargetFlightDataBytes || candidate == 1 {
			bestFit = max(bestFit, candidate)
			search.priorRows = bestFit
			if candidate == remaining || size >= TargetFlightDataBytes*9/10 || probe >= 2 {
				return bestFit, nil
			}
		} else {
			if smallestOversized == 0 || candidate < smallestOversized {
				smallestOversized = candidate
			}
			if probe >= 2 {
				if bestFit > 0 {
					return bestFit, nil
				}
				candidate = max(1, smallestOversized/2)
				continue
			}
		}
		scaled := int64(float64(candidate) *
			float64(TargetFlightDataBytes*95/100) / float64(max(size, 1)))
		if size <= TargetFlightDataBytes {
			scaled = max(candidate+1, scaled)
		} else {
			scaled = min(candidate-1, scaled)
		}
		candidate = min(max(scaled, 1), remaining)
	}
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
			if rebuilt := p.compactStringViews(view); rebuilt != nil {
				columns[index] = rebuilt
				owned = append(owned, rebuilt)
			} else {
				columns[index] = column
			}
		case *array.BinaryView:
			if rebuilt := p.compactBinaryViews(view); rebuilt != nil {
				columns[index] = rebuilt
				owned = append(owned, rebuilt)
			} else {
				columns[index] = column
			}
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

// compactStringViews copies a sliced view column so a chunk carries only the
// out-of-line data its rows reference. Keeping the shared slice instead sends
// every data buffer the parent holds, so a copy is kept only when it is
// smaller than those referenced bytes.
func (p *Protocol) compactStringViews(view *array.StringView) arrow.Array {
	builder := array.NewStringViewBuilder(p.allocator)
	builder.Reserve(view.Len())
	for row := 0; row < view.Len(); row++ {
		if view.IsNull(row) {
			builder.AppendNull()
		} else {
			builder.Append(view.Value(row))
		}
	}
	return p.compactedView(builder.NewArray(), view.Data())
}

// compactBinaryViews is compactStringViews for binary view columns.
func (p *Protocol) compactBinaryViews(view *array.BinaryView) arrow.Array {
	builder := array.NewBinaryViewBuilder(p.allocator)
	builder.Reserve(view.Len())
	for row := 0; row < view.Len(); row++ {
		if view.IsNull(row) {
			builder.AppendNull()
		} else {
			builder.Append(view.Value(row))
		}
	}
	return p.compactedView(builder.NewArray(), view.Data())
}

// compactedView keeps a rebuilt view column only when it holds fewer bytes
// than the shared buffers it replaces. Otherwise it releases the copy and
// returns nil so the caller keeps the shared slice.
func (p *Protocol) compactedView(rebuilt arrow.Array, shared arrow.ArrayData) arrow.Array {
	viewCopyBytes, referencedDataBytes := viewBufferBytes(rebuilt.Data()), viewBufferBytes(shared)
	if viewCopyBytes >= referencedDataBytes {
		rebuilt.Release()
		return nil
	}
	return rebuilt
}

// viewBufferBytes sums a view column's views and out-of-line data buffers,
// the bytes a Flight frame carries for the column.
func viewBufferBytes(data arrow.ArrayData) int64 {
	buffers := data.Buffers()
	if len(buffers) < 2 {
		return 0
	}
	var total int64
	for _, buffer := range buffers[1:] {
		if buffer != nil {
			total += int64(buffer.Len())
		}
	}
	return total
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
