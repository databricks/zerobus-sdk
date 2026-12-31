package stream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/logutil"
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
					cs.dispatcher.enqueueErrors(
						items[0].offset, items[len(items)-1].offset, errWatermarkClosed,
					)
				}
			}
		}
		// Publish completion before waiting for callbacks.
		close(cs.done)
		cs.dispatcher.close()
	}()

	var err error
	failedAttempts := 0
	// Whether one of the budget-exhaustion warnings below already reported the
	// terminal failure. When none ran, the terminal path logs one "stream
	// failed" warning, so every failed stream logs at least one warning that
	// names the reason.
	loggedFailure := false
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
				// Distinct cases get distinct messages, with the attempts
				// actually made and the real maximum: a first-open budget
				// counts retries, so the first try makes budget+1 attempts;
				// after a lost stream the loss itself is not an attempt, so a
				// reconnect run has made failedAttempts-1; after a pause with
				// no earlier loss, every failedAttempts is a failed reopen and
				// the pause spends no retry, so the run gets budget+1.
				attempts, maxAttempts := retryAttempts(failedAttempts, budget, afterLostStream)
				switch {
				case !allowed:
					// Recovery disabled allows one attempt and no reconnects.
					// A stream that opened and then failed is an Error, as below.
					level := slog.LevelWarn
					if openedOnce {
						level = slog.LevelError
					}
					cs.cfg.Logger.Log(lifecycleCtx, level, "stream recovery is disabled",
						"table", cs.params.TableName, "stream_id", cs.clientID,
						"attempt", failedAttempts, "max_attempts", 1,
						"reason", logReason(err), "retryable", isRetryable(err))
				case !openedOnce:
					cs.cfg.Logger.WarnContext(lifecycleCtx, "stream first open failed",
						"table", cs.params.TableName, "stream_id", cs.clientID,
						"attempt", attempts, "max_attempts", maxAttempts,
						"reason", logReason(err), "retryable", isRetryable(err))
				default:
					// The stream opened and then gave up: an Error, as in the
					// Rust core.
					cs.cfg.Logger.ErrorContext(lifecycleCtx, "stream recovery exhausted",
						"table", cs.params.TableName, "stream_id", cs.clientID,
						"attempt", attempts, "max_attempts", maxAttempts,
						"reason", logReason(err), "retryable", isRetryable(err))
				}
				loggedFailure = true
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
			// Jittered, and at least the server's RetryInfo delay when it sent one,
			// matching the Rust core, so streams rejected together don't all retry
			// together.
			delay := retryDelay(cs.cfg.RecoveryBackoff, retryHint)
			// Log the drawn delay, not the configured base, and say which
			// failure is being retried: reason names the gRPC code or error
			// class, never the error text, which can carry response bodies or
			// credentials. A first-open retry is not a reconnect, so it gets
			// its own message and does not read as Stats.Reconnects.
			msg := "reconnecting stream"
			if !openedOnce {
				msg = "retrying first open"
			}
			attempts, maxAttempts := retryAttempts(failedAttempts, budget, afterLostStream)
			cs.cfg.Logger.WarnContext(lifecycleCtx, msg,
				"table", cs.params.TableName, "stream_id", cs.clientID,
				"attempt", attempts, "max_attempts", maxAttempts,
				"reason", logReason(err), "retryable", isRetryable(err),
				"backoff_ms", delay.Milliseconds())
			timer := time.NewTimer(delay)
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
			// A server status or bare EOF read before Close cancelled the run
			// still reaches Stats, by the same rule as the Close drain.
			if record, _ := cs.runEnd(runErr, true); record != nil {
				cs.recordError(record)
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
			// A server pause is routine, so it is not recorded for Stats.
			cs.cfg.Logger.InfoContext(lifecycleCtx, "server requested stream reconnect",
				"table", cs.params.TableName, "stream_id", cs.clientID)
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
			// The close carries no close signal, so it is recorded for Stats;
			// a rotation (close signal, then EOF) is the pause path above and
			// stays unrecorded.
			runErr = errServerClosedStream
		}

		var openErr *openFailure
		isOpenFailure := errors.As(runErr, &openErr)
		record, lost := cs.runEnd(runErr, false)
		if record != nil {
			cs.recordError(record)
		}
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
			// An established stream was lost. Log the loss once at Error when
			// recovery follows. With recovery disabled, the disabled event is
			// the Error.
			if lost && cs.cfg.Recovery.enabled() {
				cs.cfg.Logger.ErrorContext(lifecycleCtx, "stream lost",
					"table", cs.params.TableName, "stream_id", cs.clientID,
					"reason", logReason(runErr), "retryable", true)
			}
			// Failed opens before it don't count
			// against its budget, once per run; a stream that keeps dying right
			// after opening still uses up the budget, as before.
			if !afterLostStream && failedAttempts > 0 {
				failedAttempts = 0
			}
			afterLostStream = true
		}
		failedAttempts++
	}

	// Terminal failure path. When none of the budget events ran — a
	// non-retryable status, an expired first-open context, a pause with
	// recovery disabled — log one event that names why the stream failed: an
	// Error once the stream has opened, as in the Rust core, else a Warn.
	if !loggedFailure {
		level := slog.LevelWarn
		if openedOnce {
			level = slog.LevelError
		}
		cs.cfg.Logger.Log(lifecycleCtx, level, "stream failed",
			"table", cs.params.TableName, "stream_id", cs.clientID,
			"reason", logReason(err), "retryable", isRetryable(err))
	}
	cs.signalReady(err)
	cs.recordError(err)
	cs.wm.fail(err)
	cs.setTerminalErr(err)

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

// retryAttempts returns the failed attempts and the attempt limit that the
// retry and budget events log. After a lost stream the loss itself is not an
// attempt, so the run has made failedAttempts-1 of budget reconnects; else the
// first try is an attempt too, so the run gets budget+1.
func retryAttempts(failedAttempts, budget int, afterLostStream bool) (attempts, maxAttempts int) {
	if afterLostStream {
		return failedAttempts - 1, budget
	}
	if budget == math.MaxInt {
		return failedAttempts, budget
	}
	return failedAttempts, budget + 1
}

// retryableError lets errors classify their retry behavior.
type retryableError interface {
	IsRetryable() bool
}

// logReason names an error for a log field. The error text can carry response
// bodies or credentials, so a log never includes it: the reason is the gRPC
// status code name when the error carries one, then an SDK stream class, and
// otherwise the class logutil.FailureReason gives token mint logs.
func logReason(err error) string {
	if st, ok := status.FromError(err); ok {
		return st.Code().String()
	}
	var ve *validationError
	if errors.As(err, &ve) {
		return "validation"
	}
	var pe pauseSignal
	if errors.As(err, &pe) {
		return "server_pause"
	}
	var ob *openBudgetExceeded
	if errors.As(err, &ob) {
		return "open_timeout"
	}
	switch {
	case errors.Is(err, errServerClosedStream):
		return "server_closed"
	case errors.Is(err, errClosed) &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded):
		return "closed"
	}
	return logutil.FailureReason(err)
}

// runEnd maps how a run ended to what Stats().LastError records (nil for
// nothing) and whether the supervisor logs a lost stream. closing is true when
// Close cancelled the run. A pause records nothing. A failed open records
// nothing while a later attempt can still fix it; the terminal path records
// the final cause. A clean server close is recorded but is not a lost stream;
// while closing, it is recorded only if records stay unacknowledged. While
// closing, other ends are recorded only for a server status other than
// Canceled, which is the SDK's own abort.
func (cs *CoreStream[Req, Resp]) runEnd(runErr error, closing bool) (record error, lost bool) {
	var ps pauseSignal
	var openErr *openFailure
	switch {
	case runErr == nil:
		if closing {
			return nil, false
		}
		return errServerClosedStream, false
	case errors.As(runErr, &ps), errors.As(runErr, &openErr):
		return nil, false
	case errors.Is(runErr, errServerClosedStream):
		if closing && cs.buf.outstandingRecords.Load() == 0 {
			return nil, false
		}
		return runErr, false
	case closing:
		if st, ok := status.FromError(runErr); ok && st.Code() != codes.Canceled {
			return runErr, false
		}
		return nil, false
	}
	return runErr, true
}

// IsRetryable reports whether err represents a transient failure that a retry
// or a fresh stream could recover from, using the same classification the
// supervisor applies to reconnect decisions. It is exported for the public
// zerobus package to derive the retryability of the errors it surfaces.
func IsRetryable(err error) bool { return isRetryable(err) }

// LogReason names an error for a log field, the same class the stream retry
// logs use: the gRPC status code name when the error carries one, and a fixed
// error class otherwise, never the error text. It is exported for the public
// zerobus package to log its own retries with the same field semantics.
func LogReason(err error) string { return logReason(err) }

// isRetryable reports whether reconnecting may succeed.
func isRetryable(err error) bool {
	if err == nil {
		return false
	}
	// Validation failures are deterministic.
	var ve *validationError
	if errors.As(err, &ve) {
		return false
	}
	if errors.Is(err, errClosed) {
		return false
	}
	// Honor self-classifying wrapped errors.
	var re retryableError
	if errors.As(err, &re) {
		return re.IsRetryable()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	// Permanent gRPC status codes (bad request, auth, unimplemented, ...) can't
	// be fixed by reconnecting; retrying only burns the budget and resends data.
	if transport.IsTerminalStatus(err) {
		return false
	}
	// Treat remaining failures as transient.
	return true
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
