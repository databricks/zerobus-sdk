package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"syscall"
	"time"

	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// supervise runs the connect, stream, and recovery lifecycle. firstOpenCtx
// bounds every attempt and backoff before the first successful open;
// lifecycleCtx owns the live stream and every later reconnect.
// Durable progress or a connection that survives RecoveryResetAfter resets the
// retry budget.
func (cs *CoreStream[Req, Resp]) supervise(lifecycleCtx, firstOpenCtx context.Context) {
	defer func() {
		if lifecycleCtx.Err() != nil {
			cs.signalReady(errClosedBeforeReady)
			// Wake waiters whose targets are now unreachable.
			cs.wm.closeForClean()
			if cs.dispatcher != nil {
				items := cs.buf.drain()
				cs.retainUnacked(items)
				if len(items) > 0 {
					// The records are not lost: GetUnackedRecords returns them,
					// and an error callback that requeues on Retryable must
					// still see them as temporary.
					cs.dispatcher.enqueueErrors(
						items[0].offset, items[len(items)-1].offset,
						&temporaryError{cause: errWatermarkClosed},
					)
				}
			}
		}
		// Publish completion before waiting for callbacks.
		close(cs.done)
		cs.dispatcher.shutdown(cs.cfg.CallbackTeardownTimeout)
	}()

	var err error
	failedAttempts := 0
	// Whether the current run of failures began with an established stream
	// failing rather than with an Open failing. Like the Rust core
	// (rust/sdk/src/stream/grpc/supervisor.rs), the loss of an established
	// stream does not spend a retry: recovery gets RecoveryRetries+1
	// reconnect attempts, with a backoff before each, including the first.
	afterLostStream := false
	// The failure whose server RetryInfo delay, if any, applies to the next
	// backoff. It is cleared once that backoff has been waited out, so a later
	// wait, for example after a pause, doesn't apply the same delay again.
	var retryHint error
	openedOnce := false
	initialAuthRefreshUsed := false
superviseLoop:
	for {
		if lifecycleCtx.Err() != nil {
			// Cancelled by Close — clean exit, no error.
			return
		}
		if !openedOnce && firstOpenCtx.Err() != nil {
			err = firstOpenCtx.Err()
			break
		}

		if failedAttempts > 0 {
			budget := cs.cfg.RecoveryRetries
			if afterLostStream && budget < math.MaxInt {
				budget++
			}
			allowed := cs.cfg.Recovery.enabled()
			// The first open is budgeted by the create-retries setting: an
			// explicit WithCreateRetries applies whether or not recovery is
			// enabled, and replaces the budget; when it is unset, the first
			// open follows the recovery setting and budget exactly as before.
			// A stream lost after failed opens (openedOnce by then) still gets
			// the fresh RecoveryRetries+1 reconnect budget above.
			if !openedOnce && cs.cfg.CreateRetries != nil {
				budget = *cs.cfg.CreateRetries
				allowed = true
			}
			if !allowed || failedAttempts > budget {
				if !openedOnce && cs.cfg.CreateRetries != nil {
					err = fmt.Errorf("stream: first open failed after %d attempt(s): %w",
						failedAttempts, err)
				} else {
					err = fmt.Errorf("stream: recovery exhausted after %d attempt(s): %w",
						failedAttempts, err)
				}
				break
			}
			backoffCtx := lifecycleCtx
			if !openedOnce {
				backoffCtx = firstOpenCtx
			}
			// Jittered, and at least the server's RetryInfo delay or the token
			// endpoint's Retry-After when one was sent, matching the Rust core, so
			// streams rejected together don't all retry together.
			timer := time.NewTimer(retryDelay(cs.cfg.RecoveryBackoff, retryHint))
			select {
			case <-timer.C:
				retryHint = nil
			case <-lifecycleCtx.Done():
				timer.Stop()
				return
			case <-backoffCtx.Done():
				timer.Stop()
				if lifecycleCtx.Err() != nil {
					return
				}
				err = backoffCtx.Err()
				break superviseLoop
			}
			// runOnce requeues after Open succeeds.
		}

		openingCtx := lifecycleCtx
		if !openedOnce {
			openingCtx = firstOpenCtx
		}
		runErr, resetRecoveryBudget := cs.runOnce(lifecycleCtx, openingCtx)

		// Lifecycle cancellation is a clean exit via Close. Don't treat
		// server-side EOF as clean.
		if lifecycleCtx.Err() != nil {
			// A definitive rejection still invalidates the credential that
			// caused it, even when Close raced the completed Open/Recv. The
			// provider contract requires Invalidate to be non-blocking.
			if transport.IsAuthRejection(runErr) &&
				cs.params.HeadersProvider != nil {
				cs.params.HeadersProvider.Invalidate(
					context.WithoutCancel(lifecycleCtx), cs.params.TableName,
				)
			}
			return
		}

		// Reset after durable progress or sufficient connection uptime.
		if resetRecoveryBudget {
			failedAttempts = 0
			afterLostStream = false
		}

		// Pauses do not consume the retry budget.
		var ps pauseSignal
		if errors.As(runErr, &ps) {
			// With an explicit create budget, failed first opens must not count
			// against reconnects or introduce a retry wait after this pause; the
			// Rust core works this way, giving every reconnect a fresh budget.
			// With the option unset, the pre-existing accounting is kept so unset
			// behavior stays identical to earlier releases: the failed first opens
			// remain in failedAttempts and do count against the post-pause
			// reconnect budget. That is a deliberate divergence from the Rust
			// core, pinned by TestCreateRetriesUnsetPauseCountsFirstOpensAgainstReconnects.
			if !openedOnce && cs.cfg.CreateRetries != nil {
				failedAttempts = 0
			}
			// A pause can only come from an established stream. Authentication
			// failures on the following Open are therefore reconnect failures,
			// not candidates for the one initial credential refresh.
			openedOnce = true
			if !cs.cfg.Recovery.enabled() {
				err = fmt.Errorf(
					"stream: server requested pause and recovery is disabled: %w",
					runErr,
				)
				break
			}
			if !cs.pauseWait(lifecycleCtx, ps.resumeAt) {
				return
			}
			continue
		}

		if runErr == nil {
			// Server closed the stream cleanly (EOF). Treat as a retryable
			// disconnect and recover. Unlike the Rust gRPC path, which reconnects at once
			// after a clean end of stream, this waits the retry delay first.
			runErr = &temporaryError{cause: errors.New("stream: server closed the stream")}
		}

		var openErr *openFailure
		isOpenFailure := errors.As(runErr, &openErr)
		// The one-shot credential refresh belongs to the first open: it is
		// available only while a first-open retry remains, under the same
		// effective budget the open itself retries with. Unlike Rust's
		// can_refresh, PureGo recognizes only its built-in PAT provider as
		// non-refreshable; caller providers keep main's behavior even if they
		// implement CanRefresh. TestCoreStreamInitialAuthRefreshIgnoresCanRefreshMethod
		// pins this divergence.
		initialAuthRefresh := !openedOnce &&
			!initialAuthRefreshUsed &&
			isOpenFailure &&
			transport.IsAuthRejection(runErr) &&
			cs.params.HeadersProvider != nil &&
			canRefreshCredentials(cs.params.HeadersProvider) &&
			failedAttempts < cs.cfg.createRetryBudget()
		if initialAuthRefresh {
			initialAuthRefreshUsed = true
		}
		if !isOpenFailure {
			openedOnce = true
		}
		if transport.IsAuthRejection(runErr) &&
			cs.params.HeadersProvider != nil {
			cs.params.HeadersProvider.Invalidate(lifecycleCtx, cs.params.TableName)
		}

		err = runErr
		retryHint = runErr
		if !isRetryable(runErr) && !initialAuthRefresh {
			break
		}
		if !isOpenFailure {
			// An established stream was lost. Failed opens before it don't count
			// against its budget, once per run; a stream that keeps dying right
			// after opening still uses up the budget, as before.
			if !afterLostStream && failedAttempts > 0 {
				failedAttempts = 0
			}
			afterLostStream = true
		}
		failedAttempts++
	}

	// Terminal failure path. Publish the error before waking the waiters: a
	// waiter whose flush timeout runs out once woken must find the stream
	// failure, not report a retryable timeout for a failed stream.
	cs.setTerminalErr(err)
	cs.signalReady(err)
	cs.wm.fail(err)

	if cs.dispatcher != nil {
		// Retain records and queue one callback range.
		items := cs.buf.drain()
		cs.retainUnacked(items)
		if len(items) > 0 {
			cs.dispatcher.enqueueErrors(
				items[0].offset, items[len(items)-1].offset, err,
			)
		}
	} else {
		// No callback: just close the buffer so enqueue callers unblock. The
		// items remain retrievable via GetUnacked, which calls drain() itself.
		cs.buf.close()
	}
}

// retryableError lets errors classify their retry behavior.
type retryableError interface {
	IsRetryable() bool
}

// IsRetryable reports whether err represents a transient failure that a retry
// or a fresh stream could recover from, using the same classification the
// supervisor applies to reconnect decisions. It is exported for the public
// zerobus package to derive the retryability of the errors it surfaces.
func IsRetryable(err error) bool { return isRetryable(err) }

// isRetryable reports whether err is temporary: a retry, a reconnect or a fresh
// stream may succeed. It is an allowlist, so an error that is not listed is
// permanent. The checks run in this order; the first that matches decides:
//
//  1. a validation failure is permanent.
//  2. an error that reports IsRetryable() decides by its result. The SDK's own
//     temporary errors report true: an open that ran out of its time budget, a
//     flush or WaitForOffset timeout, no acknowledgment within the lack-of-ack
//     timeout, a clean close by the server, a server-requested pause, a failed
//     redial and a wait that a stream close ended before the offset was
//     acknowledged. So do a token endpoint failure that is 408, 429 or 5xx, a
//     headers provider error that says so, and a network timeout of the
//     headers provider while the SDK's context is live (it matches
//     DeadlineExceeded, so the transport marks it).
//  3. a cancel or deadline of the caller's context is permanent. This runs
//     before the next checks because a context error satisfies net.Error, and
//     after the previous one because a flush timeout matches DeadlineExceeded.
//  4. a gRPC status from the server is temporary unless it is one of the seven
//     terminal ones (InvalidArgument, Unauthenticated, PermissionDenied,
//     OutOfRange, Unimplemented, NotFound, FailedPrecondition). A server
//     Canceled or Unknown status is temporary.
//  5. a lost connection is temporary: io.EOF, io.ErrUnexpectedEOF, a
//     connection reset, abort, broken pipe or refusal, a network timeout or a
//     failed connection (*net.OpError). gRPC reports a broken stream to Send
//     as io.EOF. Another net.Error, such as a raw errno, is permanent.
//
// Everything else is permanent. This covers an invalid header from the headers
// provider, ErrPayloadTooLarge, ErrOffsetExhausted, an unsupported record type,
// an unusable or over-large acknowledgment from the server, a closed stream
// (errClosed, ErrStreamStillActive) and any error that carries no
// classification.
func isRetryable(err error) bool {
	if err == nil {
		return false
	}
	// Validation failures are deterministic.
	var ve *validationError
	if errors.As(err, &ve) {
		return false
	}
	// Honor self-classifying wrapped errors.
	var re retryableError
	if errors.As(err, &re) {
		return re.IsRetryable()
	}
	// A context error satisfies net.Error, so it is excluded first.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	// Permanent gRPC status codes (bad request, auth, unimplemented, ...) can't
	// be fixed by reconnecting; retrying only burns the budget and resends data.
	if _, ok := status.FromError(err); ok {
		return !transport.IsTerminalStatus(err)
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	// A network timeout or a failed connection (*net.OpError, which also wraps
	// a DNS miss during a dial) is temporary. Any other net.Error is not: a raw
	// syscall.Errno (ENOENT, EINVAL), a bare DNS lookup error or an address that
	// does not parse is a config error.
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr)
}

// deniesRetry reports whether err already classifies itself as permanently
// failed for a reason other than a deadline. A provider failure can be permanent
// without carrying a terminal gRPC status — an OAuth TokenError for HTTP 401 is
// codes.Unknown — and isRetryable consults the outermost classification, so
// wrapping such an error as a retryable timeout would turn a rejected credential
// into repeated token requests. An error that reports itself non-retryable only
// because a deadline cut it short does not qualify: that is the timeout
// openBudgetExceeded exists to retry.
func deniesRetry(err error) bool {
	var re retryableError
	if !errors.As(err, &re) || re.IsRetryable() {
		return false
	}
	return !errors.Is(err, context.DeadlineExceeded)
}

// validationError marks errors that are configuration/validation failures
// rather than transient transport failures.
type validationError struct{ cause error }

func (e *validationError) Error() string { return e.cause.Error() }
func (e *validationError) Unwrap() error { return e.cause }

// wrapValidation wraps err so the supervisor recognises it as non-retryable.
func wrapValidation(err error) error {
	if err == nil {
		return nil
	}
	return &validationError{cause: err}
}
