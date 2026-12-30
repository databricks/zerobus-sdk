// Package sdkerrors holds error markers shared by the SDK's internal packages.
package sdkerrors

import "errors"

// Permanent is a message that is not retryable.
type Permanent string

func (e Permanent) Error() string   { return string(e) }
func (Permanent) IsRetryable() bool { return false }

var (
	ErrClosed          error = Permanent("zerobus: closed")
	ErrInvalidArgument error = Permanent("zerobus: invalid argument")
)

// Mark associates a cause with a marker without changing its text or hiding it.
type marked struct {
	cause  error
	marker error
}

func (e *marked) Error() string        { return e.cause.Error() }
func (e *marked) Unwrap() error        { return e.cause }
func (e *marked) Is(target error) bool { return target == e.marker }
func (e *marked) IsRetryable() bool    { return false }

func Mark(err, marker error) error {
	if err == nil || errors.Is(err, marker) {
		return err
	}
	return &marked{cause: err, marker: marker}
}
