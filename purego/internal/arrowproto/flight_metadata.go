package arrowproto

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"

	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

// FlightStreamReadyOffset marks successful DoPut setup before any batch ack.
const FlightStreamReadyOffset int64 = -1

// FlightAckMetadata is the JSON object returned in PutResult.AppMetadata.
type FlightAckMetadata struct {
	// AckUpToOffset is the last physical offset acknowledged by the server.
	AckUpToOffset int64
	// AckUpToRecords is the cumulative number of acknowledged records.
	AckUpToRecords uint64
	// CloseStreamDurationMS is the optional delay before stream rotation.
	CloseStreamDurationMS *uint64
}

// IsStreamReady reports whether the offset is the -1 sentinel.
func (m FlightAckMetadata) IsStreamReady() bool {
	return m.AckUpToOffset == FlightStreamReadyOffset
}

// ParseFlightBatchMetadata parses the required offset_id field from FlightData.
// Unknown fields are ignored for additive compatibility. Duplicate fields fail.
func ParseFlightBatchMetadata(data []byte) (FlightBatchMetadata, error) {
	fields, err := parseFlightJSONObject("batch", data)
	if err != nil {
		return FlightBatchMetadata{}, err
	}
	raw, ok := fields["offset_id"]
	if !ok {
		return FlightBatchMetadata{}, fmt.Errorf(
			"arrow protocol: Flight batch metadata is missing required field %q",
			"offset_id",
		)
	}
	offset, err := parseInt64Field("batch", "offset_id", raw)
	if err != nil {
		return FlightBatchMetadata{}, err
	}
	if offset < 0 {
		return FlightBatchMetadata{}, fmt.Errorf(
			"arrow protocol: Flight batch metadata field %q must be non-negative",
			"offset_id",
		)
	}
	return FlightBatchMetadata{OffsetID: offset}, nil
}

// ParseFlightAckMetadata parses required ack fields and an optional rotation
// duration. Unknown fields are ignored. Duplicate fields fail. A null duration
// means absent.
func ParseFlightAckMetadata(data []byte) (FlightAckMetadata, error) {
	fields, err := parseFlightJSONObject("ack", data)
	if err != nil {
		return FlightAckMetadata{}, err
	}
	offsetRaw, ok := fields["ack_up_to_offset"]
	if !ok {
		return FlightAckMetadata{}, fmt.Errorf(
			"arrow protocol: Flight ack metadata is missing required field %q",
			"ack_up_to_offset",
		)
	}
	recordsRaw, ok := fields["ack_up_to_records"]
	if !ok {
		return FlightAckMetadata{}, fmt.Errorf(
			"arrow protocol: Flight ack metadata is missing required field %q",
			"ack_up_to_records",
		)
	}
	offset, err := parseInt64Field("ack", "ack_up_to_offset", offsetRaw)
	if err != nil {
		return FlightAckMetadata{}, err
	}
	if offset < FlightStreamReadyOffset {
		return FlightAckMetadata{}, fmt.Errorf(
			"arrow protocol: Flight ack metadata field %q must be at least %d",
			"ack_up_to_offset",
			FlightStreamReadyOffset,
		)
	}
	records, err := parseUint64Field("ack", "ack_up_to_records", recordsRaw)
	if err != nil {
		return FlightAckMetadata{}, err
	}

	metadata := FlightAckMetadata{
		AckUpToOffset:  offset,
		AckUpToRecords: records,
	}
	if raw, ok := fields["close_stream_duration_ms"]; ok && !isJSONNull(raw) {
		duration, err := parseUint64Field("ack", "close_stream_duration_ms", raw)
		if err != nil {
			return FlightAckMetadata{}, err
		}
		maxMillis := uint64(math.MaxInt64 / int64(time.Millisecond))
		if duration > maxMillis {
			return FlightAckMetadata{}, fmt.Errorf(
				"arrow protocol: Flight ack metadata field %q exceeds maximum representable duration",
				"close_stream_duration_ms",
			)
		}
		metadata.CloseStreamDurationMS = &duration
	}
	return metadata, nil
}

// AckModelHooks parses Flight responses and resolves cumulative row counts with
// the stream package's shared submitted-range validator. After setup, offset -1
// with zero records and no duration is no progress. With a duration it pauses;
// with a duration and records it acknowledges those records and pauses.
func (p *Protocol) AckModelHooks() stream.AckModelHooks[*flight.PutResult] {
	return stream.AckModelHooks[*flight.PutResult]{
		Classify: func(response *flight.PutResult) stream.ResponseClassification {
			classified := stream.ResponseClassification{
				Status: stream.ResponseOK,
				HasAck: true,
			}
			if response == nil {
				return classified
			}
			metadata, err := ParseFlightAckMetadata(response.GetAppMetadata())
			if err != nil {
				// Resolve reports the exact parse error as a terminal acknowledgment.
				return classified
			}
			if metadata.IsStreamReady() && metadata.AckUpToRecords == 0 {
				classified.HasAck = false
				if metadata.CloseStreamDurationMS == nil {
					classified.Status = stream.ResponseIgnore
				}
			}
			if metadata.CloseStreamDurationMS != nil {
				classified.HasPause = true
				classified.PauseDuration = time.Duration(*metadata.CloseStreamDurationMS) *
					time.Millisecond
			}
			return classified
		},
		Resolve: func(
			response *flight.PutResult,
			state stream.AckState,
		) (stream.AckResolution, error) {
			if response == nil {
				return stream.AckResolution{}, stream.NewInvalidAcknowledgmentError(
					fmt.Errorf("arrow protocol: Flight ack PutResult is nil"),
				)
			}
			metadata, err := ParseFlightAckMetadata(response.GetAppMetadata())
			if err != nil {
				return stream.AckResolution{}, stream.NewInvalidAcknowledgmentError(err)
			}
			if metadata.IsStreamReady() && metadata.CloseStreamDurationMS == nil && metadata.AckUpToRecords != 0 {
				return stream.AckResolution{}, stream.NewInvalidAcknowledgmentError(
					fmt.Errorf("arrow protocol: stream-ready response received after setup"),
				)
			}
			resolution, err := stream.ResolveAcknowledgedUnits(metadata.AckUpToRecords, state)
			if err != nil {
				return stream.AckResolution{}, stream.NewInvalidAcknowledgmentError(err)
			}
			return resolution, nil
		},
	}
}

func parseFlightJSONObject(kind string, data []byte) (map[string]json.RawMessage, error) {
	prefix := "arrow protocol: Flight " + kind + " metadata"
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("%s is empty", prefix)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	start, err := decoder.Token()
	if err != nil {
		return nil, fmt.Errorf("%s is not valid JSON", prefix)
	}
	if delimiter, ok := start.(json.Delim); !ok || delimiter != '{' {
		return nil, fmt.Errorf("%s must be a JSON object", prefix)
	}

	fields := make(map[string]json.RawMessage)
	seen := make(map[string]struct{})
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, fmt.Errorf("%s is not valid JSON", prefix)
		}
		key, ok := token.(string)
		if !ok {
			return nil, fmt.Errorf("%s field name is not a string", prefix)
		}
		if _, exists := seen[key]; exists {
			return nil, fmt.Errorf("%s contains duplicate field %q", prefix, key)
		}
		seen[key] = struct{}{}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, fmt.Errorf("%s is not valid JSON", prefix)
		}
		fields[key] = value
	}
	if _, err := decoder.Token(); err != nil {
		return nil, fmt.Errorf("%s is not valid JSON", prefix)
	}
	if _, err := decoder.Token(); err == nil {
		return nil, fmt.Errorf("%s contains trailing JSON", prefix)
	} else if err != io.EOF {
		return nil, fmt.Errorf("%s is not valid JSON", prefix)
	}
	return fields, nil
}

func parseInt64Field(kind, name string, raw json.RawMessage) (int64, error) {
	prefix := "arrow protocol: Flight " + kind + " metadata field " + fmt.Sprintf("%q", name)
	if isJSONNull(raw) {
		return 0, fmt.Errorf("%s must not be null", prefix)
	}
	var value int64
	if err := json.Unmarshal(raw, &value); err != nil {
		return 0, fmt.Errorf("%s must be an integer", prefix)
	}
	return value, nil
}

func parseUint64Field(kind, name string, raw json.RawMessage) (uint64, error) {
	prefix := "arrow protocol: Flight " + kind + " metadata field " + fmt.Sprintf("%q", name)
	if isJSONNull(raw) {
		return 0, fmt.Errorf("%s must not be null", prefix)
	}
	var value uint64
	if err := json.Unmarshal(raw, &value); err != nil {
		return 0, fmt.Errorf("%s must be a non-negative integer", prefix)
	}
	return value, nil
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}
