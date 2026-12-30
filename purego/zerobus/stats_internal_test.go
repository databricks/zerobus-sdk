package zerobus

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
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

// newLastStreamError copies the gRPC status code and the server's RetryInfo
// hint from the recorded error, so Stats can report them after the live error
// is gone.
func TestNewLastStreamErrorCopiesStatusAndRetryHint(t *testing.T) {
	sts, err := status.New(codes.Unavailable, "server busy").
		WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(1500 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	chain := fmt.Errorf("stream: run failed: %w", sts.Err())

	e := newLastStreamError(chain, time.Now())
	if code, ok := e.GRPCCode(); !ok || code != uint32(codes.Unavailable) {
		t.Fatalf("GRPCCode() = %d, %v; want Unavailable", code, ok)
	}
	if d, ok := e.RetryDelay(); !ok || d != 1500*time.Millisecond {
		t.Fatalf("RetryDelay() = %v, %v; want 1.5s, true", d, ok)
	}
	if !e.Retryable {
		t.Fatal("Retryable = false, want the Unavailable retryability")
	}
}
