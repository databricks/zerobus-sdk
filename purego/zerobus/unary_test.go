package zerobus_test

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

// --- request body ---

func recs(rs ...string) [][]byte {
	out := make([][]byte, len(rs))
	for i, r := range rs {
		out[i] = []byte(r)
	}
	return out
}

func TestUnaryBodyJoinsRecordsIntoOneJSONArray(t *testing.T) {
	body, err := zerobus.BuildUnaryBody(recs(`{"id":1}`, ` {"id":2} `, `{"id":3}`), math.MaxInt)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(body), `[{"id":1}, {"id":2} ,{"id":3}]`; got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
	var parsed []json.RawMessage
	if err := json.Unmarshal(body, &parsed); err != nil || len(parsed) != 3 {
		t.Fatalf("body is not a 3-element JSON array: %v", err)
	}
}

func TestUnaryBodyEmptyBatchBuildsNoBody(t *testing.T) {
	body, err := zerobus.BuildUnaryBody(nil, math.MaxInt)
	if err != nil || body != nil {
		t.Fatalf("got (%q, %v), want (nil, nil)", body, err)
	}
}

func TestUnaryBodyRejectsInvalidRecordsWithTheirIndex(t *testing.T) {
	for _, tc := range []struct{ record, problem string }{
		{"", "it is empty"},
		{"  \n", "it is empty"},
		{"[1]", "it does not start with '{'"},
		{`{"a":}`, "invalid character"},
		{`{"a":1},{"a":2}`, "after top-level value"},
	} {
		_, err := zerobus.BuildUnaryBody(recs("{}", tc.record), math.MaxInt)
		if err == nil {
			t.Fatalf("%q: expected an error", tc.record)
		}
		msg := err.Error()
		if !strings.HasPrefix(msg, "record 1 is not a single JSON object: ") || !strings.Contains(msg, tc.problem) {
			t.Errorf("%q: %s", tc.record, msg)
		}
	}
}

func TestUnaryBodySizeLimitCountsTheWholeBody(t *testing.T) {
	// `[{},{}]` is 7 bytes: 4 record bytes, 1 comma, 2 brackets.
	if _, err := zerobus.BuildUnaryBody(recs("{}", "{}"), 7); err != nil {
		t.Fatalf("7-byte limit: %v", err)
	}
	_, err := zerobus.BuildUnaryBody(recs("{}", "{}"), 6)
	const want = "ingest payload too large: 7 bytes (the records joined into a JSON array) exceeds the configured limit of 6 bytes"
	if err == nil || err.Error() != want {
		t.Fatalf("6-byte limit: got %v, want %q", err, want)
	}
	// The limit is checked before the records are parsed.
	if _, err := zerobus.BuildUnaryBody(recs("{not json"), 5); err == nil || !strings.Contains(err.Error(), "payload too large") {
		t.Fatalf("unparsed record: got %v, want a payload-too-large error", err)
	}
}
