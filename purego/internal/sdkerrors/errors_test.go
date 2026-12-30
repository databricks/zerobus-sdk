package sdkerrors_test

import (
	"errors"
	"testing"

	"github.com/databricks/zerobus-sdk/purego/internal/sdkerrors"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

type classifiedError struct{ retryable bool }

func (*classifiedError) Error() string       { return "classified cause" }
func (e *classifiedError) IsRetryable() bool { return e.retryable }

func TestMarkPreservesCauseClassification(t *testing.T) {
	for _, retryable := range []bool{false, true} {
		cause := &classifiedError{retryable: retryable}
		err := sdkerrors.Mark(cause, sdkerrors.ErrInvalidArgument)
		var got *classifiedError
		if !errors.Is(err, sdkerrors.ErrInvalidArgument) || !errors.As(err, &got) || got != cause {
			t.Fatalf("marked error lost marker or cause: %v", err)
		}
		if err.Error() != cause.Error() || stream.IsRetryable(err) != retryable {
			t.Fatalf("marked error changed text or classification: %v", err)
		}
	}
}
