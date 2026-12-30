package zerobus

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// Stats must build its own *Error, never set an operation on one already in
// the chain: concurrent Stats calls would race on that field.
func TestNewLastStreamErrorDoesNotAliasChainError(t *testing.T) {
	shared := &Error{cause: errors.New("provider down"), retryable: true}
	chain := fmt.Errorf("stream: open: %w", shared)

	e := newLastStreamError(chain, time.Now())
	if e.Err == error(shared) {
		t.Fatal("LastError.Err aliases the *Error already in the chain")
	}
	if shared.Op != "" {
		t.Fatalf("shared *Error mutated in place: Op = %q", shared.Op)
	}
	var inner *Error
	if !errors.As(e.Err, &inner) {
		t.Fatalf("LastError.Err = %v, want an *Error in the chain", e.Err)
	}
	if !e.Retryable {
		t.Fatal("LastError.Retryable = false, want the chain's retryability")
	}
	if e.Message != chain.Error() {
		t.Fatalf("LastError.Message = %q, want %q", e.Message, chain.Error())
	}
}
