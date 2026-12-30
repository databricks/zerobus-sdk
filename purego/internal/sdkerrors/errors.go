// Package sdkerrors holds error markers shared by the SDK's internal packages.
package sdkerrors

import "errors"

var (
	ErrClosed          = errors.New("zerobus: closed")
	ErrInvalidArgument = errors.New("zerobus: invalid argument")
)

// Mark associates a cause with a marker without changing its text or hiding it.
type marked struct {
	cause  error
	marker error
}

func (e *marked) Error() string        { return e.cause.Error() }
func (e *marked) Unwrap() error        { return e.cause }
func (e *marked) Is(target error) bool { return target == e.marker }

func Mark(err, marker error) error {
	if err == nil || errors.Is(err, marker) {
		return err
	}
	return &marked{cause: err, marker: marker}
}
