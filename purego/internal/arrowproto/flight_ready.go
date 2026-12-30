//go:build zerobus_arrow

package arrowproto

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow/flight"
)

// ValidateFlightReady checks the first DoPut response before the stream opens.
// It accepts offset -1 with a duration and discards that duration.
func ValidateFlightReady(result *flight.PutResult) error {
	if result == nil {
		return &flightSetupError{fmt.Errorf("arrow protocol: Flight setup response is nil")}
	}
	metadata, err := ParseFlightAckMetadata(result.GetAppMetadata())
	if err != nil {
		return &flightSetupError{fmt.Errorf("arrow protocol: malformed Flight setup response: %w", err)}
	}
	if !metadata.IsStreamReady() {
		return &flightSetupError{fmt.Errorf("arrow protocol: expected Flight ready signal, got ack for offset %d", metadata.AckUpToOffset)}
	}
	return nil
}

type flightSetupError struct{ cause error }

func (e *flightSetupError) Error() string   { return e.cause.Error() }
func (e *flightSetupError) Unwrap() error   { return e.cause }
func (*flightSetupError) IsRetryable() bool { return false }
