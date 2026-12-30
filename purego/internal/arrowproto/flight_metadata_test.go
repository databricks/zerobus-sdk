package arrowproto

import (
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"

	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

func TestParseFlightAckMetadata(t *testing.T) {
	const base = `"ack_up_to_offset":4,"ack_up_to_records":9`
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "empty", input: ``, want: "arrow protocol: Flight ack metadata is empty"},
		{name: "invalid JSON", input: `{`, want: "arrow protocol: Flight ack metadata is not valid JSON"},
		{name: "not an object", input: `[]`, want: "arrow protocol: Flight ack metadata must be a JSON object"},
		{name: "trailing JSON", input: `{` + base + `} {}`, want: "arrow protocol: Flight ack metadata contains trailing JSON"},
		{name: "duplicate field", input: `{"ack_up_to_offset":4,"ack_up_to_offset":5,"ack_up_to_records":9}`, want: `arrow protocol: Flight ack metadata contains duplicate field "ack_up_to_offset"`},
		{name: "missing offset", input: `{"ack_up_to_records":9}`, want: `arrow protocol: Flight ack metadata is missing required field "ack_up_to_offset"`},
		{name: "missing records", input: `{"ack_up_to_offset":4}`, want: `arrow protocol: Flight ack metadata is missing required field "ack_up_to_records"`},
		{name: "null offset", input: `{"ack_up_to_offset":null,"ack_up_to_records":9}`, want: `arrow protocol: Flight ack metadata field "ack_up_to_offset" must not be null`},
		{name: "fractional offset", input: `{"ack_up_to_offset":4.5,"ack_up_to_records":9}`, want: `arrow protocol: Flight ack metadata field "ack_up_to_offset" must be an integer`},
		{name: "offset below ready sentinel", input: `{"ack_up_to_offset":-2,"ack_up_to_records":9}`, want: `arrow protocol: Flight ack metadata field "ack_up_to_offset" must be at least -1`},
		{name: "null record count", input: `{"ack_up_to_offset":4,"ack_up_to_records":null}`, want: `arrow protocol: Flight ack metadata field "ack_up_to_records" must not be null`},
		{name: "negative record count", input: `{"ack_up_to_offset":4,"ack_up_to_records":-1}`, want: `arrow protocol: Flight ack metadata field "ack_up_to_records" must be a non-negative integer`},
		{name: "record count overflow", input: `{"ack_up_to_offset":4,"ack_up_to_records":18446744073709551616}`, want: `arrow protocol: Flight ack metadata field "ack_up_to_records" must be a non-negative integer`},
		{name: "duration is not an integer", input: `{` + base + `,"close_stream_duration_ms":"3"}`, want: `arrow protocol: Flight ack metadata field "close_stream_duration_ms" must be a non-negative integer`},
		{name: "negative duration", input: `{` + base + `,"close_stream_duration_ms":-1}`, want: `arrow protocol: Flight ack metadata field "close_stream_duration_ms" must be a non-negative integer`},
		{name: "duration overflow", input: `{` + base + `,"close_stream_duration_ms":9223372036854775807}`, want: `arrow protocol: Flight ack metadata field "close_stream_duration_ms" exceeds maximum representable duration`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := ParseFlightAckMetadata([]byte(test.input))
			if err == nil || err.Error() != test.want {
				t.Fatalf("ParseFlightAckMetadata error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestParseFlightAckMetadataValidCases(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		wantOffset  int64
		wantRecords uint64
		wantClose   *uint64
		wantReady   bool
	}{
		{name: "ack and unknown future field", input: `{"ack_up_to_offset":4,"ack_up_to_records":9,"future":true}`, wantOffset: 4, wantRecords: 9},
		{name: "explicit null duration", input: `{"ack_up_to_offset":4,"ack_up_to_records":9,"close_stream_duration_ms":null}`, wantOffset: 4, wantRecords: 9},
		{name: "rotation duration", input: `{"ack_up_to_offset":4,"ack_up_to_records":9,"close_stream_duration_ms":2500}`, wantOffset: 4, wantRecords: 9, wantClose: uint64Pointer(2500)},
		{name: "ready sentinel", input: `{"ack_up_to_offset":-1,"ack_up_to_records":0}`, wantOffset: FlightStreamReadyOffset, wantReady: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			metadata, err := ParseFlightAckMetadata([]byte(test.input))
			if err != nil {
				t.Fatalf("ParseFlightAckMetadata: %v", err)
			}
			if metadata.AckUpToOffset != test.wantOffset ||
				metadata.AckUpToRecords != test.wantRecords ||
				metadata.IsStreamReady() != test.wantReady {
				t.Fatalf("metadata = %+v, want offset=%d records=%d ready=%t",
					metadata, test.wantOffset, test.wantRecords, test.wantReady)
			}
			if test.wantClose == nil {
				if metadata.CloseStreamDurationMS != nil {
					t.Fatalf("close duration = %d, want absent", *metadata.CloseStreamDurationMS)
				}
			} else if metadata.CloseStreamDurationMS == nil ||
				*metadata.CloseStreamDurationMS != *test.wantClose {
				t.Fatalf("close duration = %v, want %d", metadata.CloseStreamDurationMS, *test.wantClose)
			}
		})
	}
}

func TestParseFlightBatchMetadataErrors(t *testing.T) {
	for _, test := range []struct {
		name  string
		input string
		want  string
	}{
		{name: "empty", input: ``, want: "arrow protocol: Flight batch metadata is empty"},
		{name: "missing offset", input: `{}`, want: `arrow protocol: Flight batch metadata is missing required field "offset_id"`},
		{name: "null offset", input: `{"offset_id":null}`, want: `arrow protocol: Flight batch metadata field "offset_id" must not be null`},
		{name: "negative offset", input: `{"offset_id":-1}`, want: `arrow protocol: Flight batch metadata field "offset_id" must be non-negative`},
		{name: "invalid offset type", input: `{"offset_id":"1"}`, want: `arrow protocol: Flight batch metadata field "offset_id" must be an integer`},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := ParseFlightBatchMetadata([]byte(test.input))
			if err == nil || err.Error() != test.want {
				t.Fatalf("ParseFlightBatchMetadata error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestFlightAckHooksResolveSharedRanges(t *testing.T) {
	protocol, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	hooks := protocol.AckModelHooks()
	response := &flight.PutResult{AppMetadata: []byte(
		`{"ack_up_to_offset":99,"ack_up_to_records":4,"close_stream_duration_ms":2000}`,
	)}
	classified := hooks.Classify(response)
	if classified.Status != stream.ResponseOK || !classified.HasAck ||
		!classified.HasPause || classified.PauseDuration != 2*time.Second {
		t.Fatalf("classification = %+v, want ack plus a two-second pause", classified)
	}
	state := stream.AckState{
		Ranges: []stream.SubmittedRange{
			{LogicalOffset: 10, UnitStart: 0, UnitEnd: 3, ItemUnitEnd: 3},
			{LogicalOffset: 11, UnitStart: 3, UnitEnd: 5, ItemUnitEnd: 5},
		},
		SubmittedUnits: 5,
	}
	resolution, err := hooks.Resolve(response, state)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	want := stream.AckResolution{
		AcknowledgedUnits:       4,
		FullyAcknowledgedOffset: 10,
		PartialOffset:           11,
		PartialUnits:            1,
	}
	if resolution != want {
		t.Fatalf("resolution = %+v, want %+v", resolution, want)
	}
}

func TestFlightAckHooksClassifyCloseOnlyRotation(t *testing.T) {
	protocol, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	hooks := protocol.AckModelHooks()
	for _, test := range []struct {
		name       string
		duration   string
		wantAck    bool
		wantPause  bool
		wantMillis time.Duration
		wantErr    bool
	}{
		{name: "duration omitted", wantAck: true, wantErr: true},
		{name: "duration null", duration: `,"close_stream_duration_ms":null`, wantAck: true, wantErr: true},
		{name: "zero duration", duration: `,"close_stream_duration_ms":0`, wantPause: true},
		{name: "positive duration", duration: `,"close_stream_duration_ms":2500`, wantPause: true, wantMillis: 2500 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := &flight.PutResult{AppMetadata: []byte(
				`{"ack_up_to_offset":-1,"ack_up_to_records":0` + test.duration + `}`,
			)}
			classified := hooks.Classify(response)
			if classified.HasAck != test.wantAck ||
				classified.HasPause != test.wantPause ||
				classified.PauseDuration != test.wantMillis {
				t.Fatalf("classification = %+v, want ack=%t pause=%t duration=%s",
					classified, test.wantAck, test.wantPause, test.wantMillis)
			}
			if test.wantErr {
				_, err := hooks.Resolve(response, stream.AckState{})
				want := "stream: invalid acknowledgment: arrow protocol: stream-ready response received after setup"
				if err == nil || err.Error() != want || stream.IsRetryable(err) {
					t.Fatalf("Resolve error = %v, want terminal %q", err, want)
				}
			}
		})
	}
}

// TestFlightAckHooksSkipUnparsableMetadata pins that an unparsable ack is
// skipped rather than failing the stream: the next good cumulative ack
// resolves the records the unparsable one left in flight.
func TestFlightAckHooksSkipUnparsableMetadata(t *testing.T) {
	protocol, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	hooks := protocol.AckModelHooks()
	unparsable := &flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":`)}
	if classified := hooks.Classify(unparsable); classified.Status != stream.ResponseIgnore ||
		classified.HasAck || classified.HasPause {
		t.Fatalf("classification = %+v, want an ignored response", classified)
	}
	good := &flight.PutResult{AppMetadata: []byte(
		`{"ack_up_to_offset":1,"ack_up_to_records":2}`,
	)}
	if classified := hooks.Classify(good); classified.Status != stream.ResponseOK ||
		!classified.HasAck {
		t.Fatalf("classification = %+v, want an ack", classified)
	}
	state := stream.AckState{
		Ranges:         []stream.SubmittedRange{{LogicalOffset: 7, UnitStart: 0, UnitEnd: 2, ItemUnitEnd: 2}},
		SubmittedUnits: 2,
	}
	resolution, err := hooks.Resolve(good, state)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if resolution.AcknowledgedUnits != 2 || resolution.FullyAcknowledgedOffset != 7 {
		t.Fatalf("resolution = %+v, want both units resolved at offset 7", resolution)
	}
}

func TestFlightAckParseAndRangeErrorsAreTerminal(t *testing.T) {
	protocol, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	hooks := protocol.AckModelHooks()
	state := stream.AckState{SubmittedUnits: 5}
	for _, test := range []struct {
		name     string
		response *flight.PutResult
		want     string
	}{
		{
			name:     "malformed metadata",
			response: &flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":1}`)},
			want:     `stream: invalid acknowledgment: arrow protocol: Flight ack metadata is missing required field "ack_up_to_records"`,
		},
		{
			name:     "ack beyond submitted rows",
			response: &flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":1,"ack_up_to_records":6}`)},
			want:     "stream: invalid acknowledgment: stream: server ack claims 6 units, but only 5 units were submitted",
		},
		{
			name:     "ready after setup",
			response: &flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":0}`)},
			want:     "stream: invalid acknowledgment: arrow protocol: stream-ready response received after setup",
		},
		{
			name: "nil response",
			want: "stream: invalid acknowledgment: arrow protocol: Flight ack PutResult is nil",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := hooks.Resolve(test.response, state)
			if err == nil || err.Error() != test.want {
				t.Fatalf("Resolve error = %v, want %q", err, test.want)
			}
			if stream.IsRetryable(err) {
				t.Fatalf("Resolve error %v is retryable", err)
			}
		})
	}
}

func uint64Pointer(value uint64) *uint64 { return &value }
