package zerobus

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"
)

// buildUnaryBody joins records into one JSON array. It returns nil for an
// empty batch, which is not sent.
func buildUnaryBody(records [][]byte, maxPayloadBytes int) ([]byte, error) {
	if len(records) == 0 {
		return nil, nil
	}
	// The server limits the whole body, so the commas and brackets count.
	// Checked before validation, which parses every record.
	bodyLen := len(records) + 1
	for _, r := range records {
		if len(r) > math.MaxInt-bodyLen {
			bodyLen = math.MaxInt
			break
		}
		bodyLen += len(r)
	}
	if bodyLen > maxPayloadBytes || bodyLen == math.MaxInt {
		return nil, fmt.Errorf(
			"ingest payload too large: %d bytes (the records joined into a JSON array) exceeds the configured limit of %d bytes",
			bodyLen, maxPayloadBytes)
	}

	for i, r := range records {
		if !utf8.Valid(r) {
			return nil, fmt.Errorf("record %d is not valid UTF-8", i)
		}
		if err := validateJSONObject(r); err != nil {
			return nil, fmt.Errorf("record %d is not a single JSON object: %v", i, err)
		}
	}

	body := make([]byte, 0, bodyLen)
	body = append(body, '[')
	for i, r := range records {
		if i > 0 {
			body = append(body, ',')
		}
		body = append(body, r...)
	}
	body = append(body, ']')
	return body, nil
}

// validateJSONObject checks that record is exactly one valid JSON object.
// Joining records removes their boundaries, so `{"a":1},{"a":2}` would
// otherwise become two rows. Field names and types are checked by the server.
func validateJSONObject(record []byte) error {
	trimmed := bytes.TrimLeft(record, " \t\n\r")
	if len(trimmed) == 0 {
		return errors.New("it is empty")
	}
	if trimmed[0] != '{' {
		return errors.New("it does not start with '{'")
	}
	if json.Valid(record) {
		return nil
	}
	// Unmarshal only for its error text, which names the problem.
	var v json.RawMessage
	if err := json.Unmarshal(record, &v); err != nil {
		return err
	}
	return errors.New("it is not valid JSON")
}
