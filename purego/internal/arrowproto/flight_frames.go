package arrowproto

import (
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"google.golang.org/protobuf/proto"
)

// TargetFlightDataBytes is the Arrow Flight encoder's approximate split target.
const TargetFlightDataBytes = 2 * 1024 * 1024

// canonicalMetadataLimitBytes bounds the metadata of each IPC message that
// decodeCanonicalIPC reads. Flight planning decodes a payload only when it is
// larger than this or the body limit, because a smaller one cannot exceed them.
const canonicalMetadataLimitBytes = 64 * 1024 * 1024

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
	emitter.sink = func(frame *flight.FlightData) error {
		emitter.frames = append(emitter.frames, proto.Clone(frame).(*flight.FlightData))
		return nil
	}
	if err := p.writeFlightPayload(payload, emitter); err != nil {
		return nil, startOffset, err
	}
	return emitter.frames, emitter.nextOffset, nil
}

func (p *Protocol) writeFlightPayload(payload *Payload, emitter *flightFrameEmitter) error {
	if header, body, ok := p.singleChunkFlightMessage(payload); ok {
		return emitter.sendCanonicalRecordBatch(header, body)
	}

	options, err := p.flightWriterOptions()
	if err != nil {
		return err
	}
	writer := flight.NewRecordWriter(emitter, options...)
	if err := p.emitPayload(payload, writer, emitter); err != nil {
		_ = writer.Close()
		return err
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("arrow protocol: close Flight encoder: %w", err)
	}
	return nil
}

func (p *Protocol) singleChunkFlightMessage(
	payload *Payload,
) (header, body []byte, direct bool) {
	if payload == nil || len(payload.chunkRows) != 1 || payload.chunkRows[0] <= 0 ||
		uint64(payload.chunkRows[0]) != payload.rows || payload.recordHeaderStart == 0 ||
		p.hasViewColumns {
		return nil, nil, false
	}
	return payload.ipcBytes[payload.recordHeaderStart:payload.recordBodyStart],
		payload.ipcBytes[payload.recordBodyStart:payload.recordBodyEnd], true
}

// schemaHasViewColumns reports whether any field is a string or binary view.
func schemaHasViewColumns(schema *arrow.Schema) bool {
	for _, field := range schema.Fields() {
		switch field.Type.ID() {
		case arrow.STRING_VIEW, arrow.BINARY_VIEW:
			return true
		}
	}
	return false
}

// flightFrameEmitter stamps record-batch offsets and sends each frame to its sink.
// A sink copies any frame it keeps past the call: the next frame rewrites offsetMetadata.
type flightFrameEmitter struct {
	frames         []*flight.FlightData
	sink           func(*flight.FlightData) error
	nextOffset     int64
	exhausted      bool
	wantSchema     bool
	directFrame    flight.FlightData
	offsetMetadata [33]byte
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

	if messageType != ipc.MessageRecordBatch {
		return fmt.Errorf("arrow protocol: unsupported Flight IPC message type %d", messageType)
	}
	return e.deliver(frame)
}

func (e *flightFrameEmitter) sendCanonicalRecordBatch(header, body []byte) error {
	if !e.wantSchema {
		return fmt.Errorf("arrow protocol: Flight encoder emitted a duplicate schema frame")
	}
	e.wantSchema = false
	frame := &e.directFrame
	frame.DataHeader = header
	frame.DataBody = body
	return e.deliver(frame)
}

func appendOffsetMetadata(dst []byte, offset int64) []byte {
	dst = append(dst, `{"offset_id":`...)
	dst = strconv.AppendInt(dst, offset, 10)
	return append(dst, '}')
}

func (e *flightFrameEmitter) deliver(frame *flight.FlightData) error {
	if e.exhausted {
		return fmt.Errorf("arrow protocol: Flight frame offset space exhausted")
	}
	frame.AppMetadata = appendOffsetMetadata(e.offsetMetadata[:0], e.nextOffset)
	if err := e.sink(frame); err != nil {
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
	priorRows int64
	maxBytes  int
	target    int
	hard      int
}

// planCanonicalChunks splits batch into Flight chunks. batch must be the batch
// that data encodes, after dictionary hydration. data is decoded to check the
// IPC reader limits, and for a list view schema the plan is measured on it.
func (p *Protocol) planCanonicalChunks(data []byte, batch arrow.RecordBatch) ([]int64, int, error) {
	if len(data) == 0 || batch == nil || batch.NumRows() <= 0 {
		return nil, 0, fmt.Errorf("arrow protocol: canonical IPC payload is empty")
	}
	if len(data) <= p.flightTarget-1024 && !p.hasViewColumns {
		// IPC includes the schema and framing; allow extra Flight protobuf metadata.
		return []int64{batch.NumRows()}, len(data) + 128, nil
	}
	// Stream length alone cannot prove whether a message exceeds a reader limit.
	// A list view must be planned on the batch that is sent: at offset 0 the IPC
	// writer sends a list view's whole child, so the first chunk of the offset-0
	// decode can be much larger than the same rows of a sliced input.
	if int64(len(data)) > p.maxBodyBytes || len(data) > canonicalMetadataLimitBytes ||
		p.hasListView {
		decoded, err := p.decodeCanonicalIPC(data)
		if err != nil {
			return nil, 0, fmt.Errorf("arrow protocol: decode canonical IPC for Flight planning: %w", err)
		}
		defer decoded.Release()
		if p.hasListView {
			batch = decoded
		}
	}
	return p.planChunks(batch, len(data))
}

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

func (p *Protocol) planChunks(
	batch arrow.RecordBatch,
	canonicalIPCBytes int,
) ([]int64, int, error) {
	if batch == nil || batch.NumRows() <= 0 {
		return nil, 0, fmt.Errorf("arrow protocol: Flight chunk input must contain at least one row")
	}
	search := chunkSearch{target: p.flightTarget, hard: p.maxPayloadBytes, priorRows: initialChunkRows(batch.NumRows(), canonicalIPCBytes, len(p.schemaFrame.DataHeader), p.flightTarget)}
	chunks := make([]int64, 0, 1)
	for rowStart := int64(0); rowStart < batch.NumRows(); {
		rowCount, err := p.findChunkRows(batch, rowStart, &search)
		if err != nil {
			return nil, 0, err
		}
		chunks = append(chunks, rowCount)
		rowStart += rowCount
	}
	return chunks, search.maxBytes, nil
}

func initialChunkRows(rows int64, canonicalBytes, schemaBytes, target int) int64 {
	batchBytes := max(canonicalBytes-schemaBytes, 1)
	return min(rows, max(1, int64(float64(rows)*float64(target)/float64(batchBytes))))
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
// until it finds a fit. A single row over the target is sent alone; a single
// row over search.hard fails with ErrPayloadTooLarge.
func searchChunkRows(
	remaining, estimated int64,
	measure func(int64) (int, error),
	search *chunkSearch,
) (int64, error) {
	if remaining <= 0 {
		return 0, fmt.Errorf("arrow protocol: no rows remain for Flight chunk")
	}
	target := search.target
	if target == 0 {
		target = TargetFlightDataBytes
	}
	candidate := min(max(estimated, 1), remaining)
	var bestFit, smallestOversized int64
	for probe := 0; ; probe++ {
		size, err := measure(candidate)
		if err != nil {
			return 0, err
		}
		if candidate == 1 && search.hard > 0 && size > search.hard {
			return 0, fmt.Errorf("%w: %d bytes exceeds MaxPayloadBytes=%d", stream.ErrPayloadTooLarge, size, search.hard)
		}
		if size <= target || candidate == 1 {
			bestFit = max(bestFit, candidate)
			search.maxBytes = max(search.maxBytes, size)
			search.priorRows = bestFit
			if candidate == remaining || size >= target*9/10 || probe >= 2 {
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
			float64(target*95/100) / float64(max(size, 1)))
		if size <= target {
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
		columns[index] = column
		if rebuilt := p.compactView(column); rebuilt != nil {
			columns[index] = rebuilt
			owned = append(owned, rebuilt)
		}
	}
	chunk := array.NewRecordBatch(batch.Schema(), columns, rowCount)
	for _, column := range owned {
		column.Release()
	}
	return chunk, nil
}

// compactView copies a view only when it can reduce the wire size.
func (p *Protocol) compactView(column arrow.Array) arrow.Array {
	var view interface {
		arrow.Array
		ValueLen(int) int
	}
	switch v := column.(type) {
	case *array.StringView:
		view = v
	case *array.BinaryView:
		view = v
	default:
		return nil
	}
	copied := 16 * int64(view.Len())
	for row := 0; row < view.Len(); row++ {
		if view.IsNull(row) {
			continue
		}
		if n := view.ValueLen(row); n > 12 {
			copied += int64(n)
		}
	}
	if copied >= viewWireBytes(view.Data()) {
		return nil
	}
	var value func(int) string
	var builder interface {
		array.Builder
		AppendString(string)
	}
	switch v := column.(type) {
	case *array.StringView:
		value, builder = v.Value, array.NewStringViewBuilder(p.allocator)
	case *array.BinaryView:
		value, builder = v.ValueString, array.NewBinaryViewBuilder(p.allocator)
	}
	defer builder.Release()
	builder.Reserve(view.Len())
	for row := 0; row < view.Len(); row++ {
		if view.IsNull(row) {
			builder.AppendNull()
		} else {
			builder.AppendString(value(row))
		}
	}
	return p.compactedView(builder.NewArray(), view.Data())
}

func (p *Protocol) compactedView(rebuilt arrow.Array, shared arrow.ArrayData) arrow.Array {
	if viewWireBytes(rebuilt.Data()) >= viewWireBytes(shared) {
		rebuilt.Release()
		return nil
	}
	return rebuilt
}

// viewWireBytes includes row views and untrimmed data buffers with framing.
func viewWireBytes(data arrow.ArrayData) int64 {
	buffers := data.Buffers()
	if len(buffers) < 2 {
		return 0
	}
	total := 16 * int64(data.Len())
	for _, buffer := range buffers[2:] {
		if buffer != nil {
			total += int64(buffer.Len()) + uncompressedBufferEntryBytes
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
