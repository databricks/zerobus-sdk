package arrowproto

import (
	"encoding/json"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/protobuf/proto"

	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

// TargetFlightDataBytes is the Arrow Flight encoder's default per-message limit.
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

// EncodeFlightData returns caller-owned non-schema frames for one payload.
// startOffset is the first record-batch frame offset on this connection.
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
			frames = append(frames, proto.Clone(frame).(*flight.FlightData))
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
	highest    *atomic.Int64

	currentRowEnd uint64
	receipt       *stream.SubmissionReceipt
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
		if size := proto.Size(frame); size > TargetFlightDataBytes {
			return fmt.Errorf(
				"arrow protocol: encoded Flight schema is %d bytes, exceeds %d-byte target",
				size,
				TargetFlightDataBytes,
			)
		}
		return nil
	}
	if e.wantSchema {
		return fmt.Errorf("arrow protocol: Flight encoder omitted its schema frame")
	}

	switch messageType {
	case ipc.MessageDictionaryBatch:
		// Dictionary messages do not consume physical offsets in the Flight
		// protocol. They also carry no application metadata.
		frame.AppMetadata = nil
		if size := proto.Size(frame); size > TargetFlightDataBytes {
			return fmt.Errorf(
				"arrow protocol: dictionary FlightData is %d bytes, exceeds %d-byte target",
				size,
				TargetFlightDataBytes,
			)
		}
		return e.send(frame)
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
	if size := proto.Size(frame); size > TargetFlightDataBytes {
		return fmt.Errorf(
			"arrow protocol: encoded FlightData is %d bytes, exceeds %d-byte target",
			size,
			TargetFlightDataBytes,
		)
	}
	if e.highest != nil {
		// Publish before Send: the server can respond as soon as gRPC accepts
		// the frame, while Send is still returning.
		e.highest.Store(e.nextOffset)
	}
	if err := e.send(frame); err != nil {
		return err
	}
	if e.receipt != nil {
		e.receipt.SubmittedUnits = e.currentRowEnd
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
	if size := proto.Size(frame); size > TargetFlightDataBytes {
		return nil, fmt.Errorf(
			"arrow protocol: encoded Flight schema is %d bytes, exceeds %d-byte target",
			size,
			TargetFlightDataBytes,
		)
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
	batch, err := p.decodeIPC(payload.ipcBytes)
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
		chunk := batch.NewSlice(rowStart, rowEnd)
		emitter.currentRowEnd = uint64(rowEnd)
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
}

func (p *Protocol) planChunks(batch arrow.RecordBatch) ([]int64, error) {
	if batch == nil || batch.NumRows() <= 0 {
		return nil, fmt.Errorf("arrow protocol: Flight chunk input must contain at least one row")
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
	estimated := search.priorRows
	if estimated <= 0 {
		estimated = int64(float64(TargetFlightDataBytes-1024) / search.bytesPerRow)
	}
	if estimated < 1 {
		estimated = 1
	}
	if estimated > remaining {
		estimated = remaining
	}

	cache := make(map[int64]int)
	measure := func(rows int64) (int, error) {
		if size, ok := cache[rows]; ok {
			return size, nil
		}
		size, err := p.measureChunk(batch, rowStart, rows)
		if err == nil {
			cache[rows] = size
		}
		return size, err
	}
	return searchChunkRows(remaining, estimated, measure, search)
}

// searchChunkRows uses measured frame sizes. It grows or shrinks a bracket
// exponentially, then finds the largest fitting row prefix within that bracket.
func searchChunkRows(
	remaining, estimated int64,
	measure func(int64) (int, error),
	search *chunkSearch,
) (int64, error) {
	if remaining <= 0 {
		return 0, fmt.Errorf("arrow protocol: no rows remain for Flight chunk")
	}
	if estimated < 1 {
		estimated = 1
	}
	if estimated > remaining {
		estimated = remaining
	}
	fits := func(rows int64) (bool, int, error) {
		size, err := measure(rows)
		return size <= TargetFlightDataBytes, size, err
	}

	fit, measured, err := fits(estimated)
	if err != nil {
		return 0, err
	}
	var best, failed int64
	var low, high int64
	if fit {
		best = estimated
		if best == remaining {
			search.priorRows = best
			if measured > 0 {
				search.bytesPerRow = max(1, float64(measured)/float64(best))
			}
			return best, nil
		}
		step := int64(1)
		for {
			candidate := estimated + step
			if candidate < estimated || candidate > remaining {
				candidate = remaining
			}
			candidateFits, candidateSize, err := fits(candidate)
			if err != nil {
				return 0, err
			}
			if !candidateFits {
				failed = candidate
				low, high = best+1, candidate-1
				break
			}
			best = candidate
			if candidate == remaining {
				search.priorRows = best
				if candidateSize > 0 {
					search.bytesPerRow = max(1, float64(candidateSize)/float64(best))
				}
				return best, nil
			}
			if step > math.MaxInt64/2 {
				step = remaining - estimated
			} else {
				step *= 2
			}
		}
	} else {
		failed = estimated
		if estimated == 1 {
			return 0, fmt.Errorf(
				"arrow protocol: one-row FlightData is %d bytes, exceeds %d-byte target",
				measured,
				TargetFlightDataBytes,
			)
		}
		step := int64(1)
		for {
			candidate := estimated - step
			if candidate < 1 || candidate > estimated {
				candidate = 1
			}
			candidateFits, candidateSize, err := fits(candidate)
			if err != nil {
				return 0, err
			}
			if candidateFits {
				best = candidate
				low, high = candidate+1, failed-1
				measured = candidateSize
				break
			}
			failed = candidate
			if candidate == 1 {
				return 0, fmt.Errorf(
					"arrow protocol: one-row FlightData is %d bytes, exceeds %d-byte target",
					candidateSize,
					TargetFlightDataBytes,
				)
			}
			if step > math.MaxInt64/2 {
				step = estimated - 1
			} else {
				step *= 2
			}
		}
	}

	for low <= high {
		mid := low + (high-low)/2
		candidateFits, candidateSize, err := fits(mid)
		if err != nil {
			return 0, err
		}
		if candidateFits {
			best = mid
			measured = candidateSize
			low = mid + 1
		} else {
			high = mid - 1
		}
	}
	if best <= 0 {
		return 0, fmt.Errorf("arrow protocol: no Flight chunk fits the size target")
	}
	search.priorRows = best
	if measured > 0 {
		search.bytesPerRow = max(1, float64(measured)/float64(best))
	}
	return best, nil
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
	chunk := batch.NewSlice(rowStart, rowStart+rowCount)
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
	if sizer.maxDictionaryBytes > TargetFlightDataBytes {
		return 0, fmt.Errorf(
			"arrow protocol: dictionary FlightData is %d bytes, exceeds %d-byte target",
			sizer.maxDictionaryBytes,
			TargetFlightDataBytes,
		)
	}
	return sizer.recordBytes, nil
}

type flightDataSizer struct {
	wantSchema         bool
	recordFrames       int
	recordBytes        int
	maxDictionaryBytes int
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
		frame.AppMetadata = nil
		if size := proto.Size(frame); size > s.maxDictionaryBytes {
			s.maxDictionaryBytes = size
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
	return append(options, ipc.WithSchema(p.schema), ipc.WithDictionaryDeltas(true)), nil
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
