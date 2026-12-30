package zerobus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
	"github.com/databricks/zerobus-sdk/purego/internal/sdkerrors"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// UnaryClient ingests JSON records into one table without opening a stream.
//
// Each IngestRecords call sends its batch in one unary InsertRecords request
// and returns once the server confirms the batch is durable. Nothing is
// buffered client-side: there are no offsets, no flush, and no close. Use it for
// sparse traffic, such as a few batches per minute, when keeping a stream open
// is not worth it.
//
// Each call waits for the server, so sending one record per call is slow. For
// continuous ingestion, use a Stream and the ingest-then-Flush pattern, which
// keeps many records in flight instead of waiting on each batch.
//
// Create one with SDK.NewUnaryClient or SDK.NewUnaryClientWithProvider. All
// unary clients of one SDK share one connection, separate from stream
// connections. A UnaryClient is safe for concurrent use; concurrent calls run in
// parallel. It has no Close: the SDK owns the connection and SDK.Close releases
// it.
type UnaryClient struct {
	sdk       *SDK
	conn      *transport.Conn
	tableName string
	provider  HeadersProvider
	cfg       unaryConfig
}

// UnaryIngestResult is the result of a successful IngestRecords or
// IngestRecord call. It has no fields: the server returns no data for
// InsertRecords. Fields can be added if the server starts returning data,
// without a breaking change.
type UnaryIngestResult struct{}

// UnaryOption configures a client created with NewUnaryClient or
// NewUnaryClientWithProvider.
type UnaryOption func(*unaryConfig)

type unaryConfig struct {
	// json is set by WithUnaryJSON, the only record format.
	json            bool
	recovery        RecoverySetting
	retries         int
	backoff         time.Duration
	attemptTimeout  time.Duration
	maxPayloadBytes int
}

func defaultUnaryConfig() unaryConfig {
	return unaryConfig{
		recovery:        RecoveryEnabled,
		retries:         stream.DefaultRecoveryRetries,
		backoff:         stream.DefaultRecoveryBackoff,
		attemptTimeout:  stream.DefaultLackOfAckTimeout,
		maxPayloadBytes: stream.DefaultMaxPayloadBytes,
	}
}

// WithUnaryJSON selects JSON records, sent as one JSON array: `[r0,r1,...]`.
// It is required; unary calls support only JSON.
func WithUnaryJSON() UnaryOption {
	return func(c *unaryConfig) { c.json = true }
}

// WithUnaryRecovery sets whether retryable failures are retried. Recovery is
// enabled by default. With RecoveryDisabled nothing is retried, so the SDK never
// writes a batch twice.
func WithUnaryRecovery(r RecoverySetting) UnaryOption {
	return func(c *unaryConfig) { c.recovery = r }
}

// WithUnaryRecoveryRetries sets how many times a failed call is retried. A
// negative value uses the default (4); zero disables retries.
func WithUnaryRecoveryRetries(n int) UnaryOption {
	return func(c *unaryConfig) { c.retries = n }
}

// WithUnaryRecoveryBackoff sets the base delay between attempts. Without a
// server hint, the wait is in [base, 2*base), including random jitter. With
// the default base of 2 seconds, it is in [2 seconds, 4 seconds). For a
// ResourceExhausted rejection with a RetryInfo delay, the wait is in
// [floor, 2*floor), where floor is the larger of the hint and base. A
// non-positive value uses the default.
func WithUnaryRecoveryBackoff(d time.Duration) UnaryOption {
	return func(c *unaryConfig) { c.backoff = d }
}

// WithUnaryLackOfAckTimeout bounds each attempt, including the header fetch. A
// non-positive value uses the default (60 seconds). Every header fetch, also a
// first token mint or a custom provider's GetHeaders, gets at most half of it.
func WithUnaryLackOfAckTimeout(d time.Duration) UnaryOption {
	return func(c *unaryConfig) { c.attemptTimeout = d }
}

// WithUnaryMaxPayloadBytes caps the size of one request body, separators and
// brackets included. A non-positive value uses the default (just under the
// 10 MiB service limit).
func WithUnaryMaxPayloadBytes(n int) UnaryOption {
	return func(c *unaryConfig) { c.maxPayloadBytes = n }
}

// sanitizeUnaryConfig replaces invalid values with defaults.
func sanitizeUnaryConfig(c unaryConfig) unaryConfig {
	d := defaultUnaryConfig()
	if c.retries < 0 {
		c.retries = d.retries
	}
	if c.backoff <= 0 {
		c.backoff = d.backoff
	}
	if c.attemptTimeout <= 0 {
		c.attemptTimeout = d.attemptTimeout
	}
	if c.maxPayloadBytes <= 0 {
		c.maxPayloadBytes = d.maxPayloadBytes
	}
	return c
}

// NewUnaryClient creates an OAuth-authenticated unary client for tableName. It
// sends nothing; the connection opens on the first call.
//
// It returns a non-retryable *Error if the SDK is closed, tableName is not
// catalog.schema.table, WithUnaryJSON is not passed, the OAuth provider
// cannot be created, or the connection cannot be set up.
func (s *SDK) NewUnaryClient(tableName, clientID, clientSecret string, opts ...UnaryOption) (*UnaryClient, error) {
	authOpts := []auth.OAuthOption{auth.WithSharedTokenCache(s.tokenCache)}
	if s.httpClient != nil {
		authOpts = append(authOpts, auth.WithHTTPClient(s.httpClient))
	}
	provider, err := auth.NewOAuthHeadersProvider(
		clientID, clientSecret, s.zerobusEndpoint, s.ucEndpoint,
		authOpts...,
	)
	if err != nil {
		return nil, &Error{Op: "NewUnaryClient", cause: sdkerrors.Mark(err, sdkerrors.ErrInvalidArgument), retryable: false}
	}
	return s.newUnaryClient("NewUnaryClient", tableName, provider, opts)
}

// NewUnaryClientWithProvider creates a unary client with a custom
// HeadersProvider.
//
// It returns a non-retryable *Error if the SDK is closed, tableName is not
// catalog.schema.table, WithUnaryJSON is not passed, provider is nil, or the
// connection cannot be set up.
func (s *SDK) NewUnaryClientWithProvider(tableName string, provider HeadersProvider, opts ...UnaryOption) (*UnaryClient, error) {
	if provider == nil {
		return nil, &Error{
			Op:        "NewUnaryClientWithProvider",
			cause:     sdkerrors.Mark(fmt.Errorf("headers provider is required"), sdkerrors.ErrInvalidArgument),
			retryable: false,
		}
	}
	return s.newUnaryClient("NewUnaryClientWithProvider", tableName, provider, opts)
}

// resolveUnaryConfig applies opts to the defaults, then replaces invalid values
// with defaults.
func resolveUnaryConfig(opts []UnaryOption) unaryConfig {
	cfg := defaultUnaryConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return sanitizeUnaryConfig(cfg)
}

func (s *SDK) newUnaryClient(op, tableName string, provider HeadersProvider, opts []UnaryOption) (*UnaryClient, error) {
	cfg := resolveUnaryConfig(opts)
	tableName = strings.TrimSpace(tableName)
	if tableName == "" {
		return nil, &Error{Op: op, cause: sdkerrors.Mark(fmt.Errorf("table name is required"), sdkerrors.ErrInvalidArgument), retryable: false}
	}
	if err := auth.ValidateTableName(tableName); err != nil {
		return nil, &Error{Op: op, cause: sdkerrors.Mark(err, sdkerrors.ErrInvalidArgument), retryable: false}
	}
	if !cfg.json {
		return nil, &Error{
			Op:        op,
			cause:     sdkerrors.Mark(fmt.Errorf("record format is required: pass WithUnaryJSON"), sdkerrors.ErrInvalidArgument),
			retryable: false,
		}
	}
	conn, err := s.unaryConnection()
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	return &UnaryClient{sdk: s, conn: conn, tableName: tableName, provider: provider, cfg: cfg}, nil
}

// unaryConnection returns the connection shared by every unary client of this
// SDK, dialing it on first use. It is never the stream connection, whatever
// WithConnectionPerStream says.
func (s *SDK) unaryConnection() (*transport.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errUnarySDKClosed
	}
	if s.unaryConn != nil {
		return s.unaryConn, nil
	}
	dial := s.dialUnaryConn
	if dial == nil {
		return nil, fmt.Errorf("connection dialer is unavailable")
	}
	conn, err := dial()
	if err != nil {
		return nil, err
	}
	s.unaryConn = conn
	return conn, nil
}

// IngestRecord sends one record; the same as IngestRecords with one record.
// Each call waits until the record is durable, so for anything but very sparse
// traffic, collect records and send them with IngestRecords instead.
func (c *UnaryClient) IngestRecord(ctx context.Context, record []byte) (*UnaryIngestResult, error) {
	return c.ingest(ctx, "IngestRecord", [][]byte{record})
}

// IngestRecords sends all records in one InsertRecords call and returns once
// the server confirms they are durable. On success the result is non-nil; on
// error it is nil.
//
// All-or-nothing: one invalid record rejects the whole batch. Retryable
// failures are retried per the client's retry settings. A retried batch can be
// written more than once if an earlier attempt already reached the server
// (at-least-once, like stream recovery). With RecoveryDisabled nothing is
// retried. In both modes, an error returned after the request was sent leaves
// it unknown whether the batch was written; only the validation errors below
// guarantee that nothing was written.
//
// Each record must be exactly one JSON object. Field names and types are
// checked by the server, not here. An empty batch succeeds without sending
// anything.
//
// Errors (all *Error):
//   - validation: a record that is not valid UTF-8 or not exactly one JSON
//     object (the message names its 0-based index), or a body larger than the
//     payload limit. Non-retryable; nothing was sent. The cause is a
//     *ValidationError, which names the failed check and the 0-based index
//     of the bad record (for a size error, the first record that takes the
//     body over the limit).
//   - the server's gRPC status, a connection failure, or an attempt timeout:
//     at once if not retryable, else after retries are exhausted. One
//     Unauthenticated or PermissionDenied rejection invalidates the credential
//     and uses one retry; a second one is final. A personal access token
//     provider (zerobus_pat build tag) gets no retry: its rejection is final.
//     Retryable reports the classification.
//   - errors from the headers provider, such as a failed token mint. An
//     error that implements IsRetryable() bool is retried if it returns true.
//     Other errors are retried unless they carry a terminal gRPC status or
//     wrap a context error; an attempt timeout is retried.
//   - ctx is done: wraps ctx.Err() and the last attempt's error. Not retryable.
//   - the SDK is closed, also while a call is in flight (an empty batch still
//     succeeds). Not retryable.
func (c *UnaryClient) IngestRecords(ctx context.Context, records [][]byte) (*UnaryIngestResult, error) {
	return c.ingest(ctx, "IngestRecords", records)
}

func (c *UnaryClient) ingest(ctx context.Context, op string, records [][]byte) (*UnaryIngestResult, error) {
	body, err := buildUnaryBody(records, c.cfg.maxPayloadBytes)
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	if body != nil {
		if err := c.sendWithRetries(ctx, op, body); err != nil {
			return nil, err
		}
	}
	return &UnaryIngestResult{}, nil
}

// unaryClosedError is returned once the SDK that owns the client is closed. It
// is not retryable.
type unaryClosedError struct{}

func (unaryClosedError) Error() string        { return "SDK is closed" }
func (unaryClosedError) IsRetryable() bool    { return false }
func (unaryClosedError) Is(target error) bool { return target == sdkerrors.ErrClosed }

var errUnarySDKClosed error = unaryClosedError{}

// unaryAttemptTimeout marks an attempt cut short by the per-attempt timeout
// rather than by the caller's context. It is retryable.
type unaryAttemptTimeout struct{ timeout time.Duration }

func (e *unaryAttemptTimeout) Error() string {
	return fmt.Sprintf("InsertRecords attempt timed out after %d ms", e.timeout.Milliseconds())
}

func (e *unaryAttemptTimeout) IsRetryable() bool { return true }

// deniesRetry reports whether err, such as a headers provider's error, marks
// itself as not retryable.
func deniesRetry(err error) bool {
	var re interface{ IsRetryable() bool }
	return errors.As(err, &re) && !re.IsRetryable()
}

// sendWithRetries sends the body, retrying retryable errors up to retries times
// with a jittered backoff, or at least the server's RetryInfo delay after a
// ResourceExhausted rejection. One auth rejection may spend a retry so the
// invalidated credential is re-minted; a second one is terminal. A personal
// access token provider (zerobus_pat build tag) gets no such retry, because a
// PAT cannot be refreshed, so its rejection is terminal.
func (c *UnaryClient) sendWithRetries(ctx context.Context, op string, body []byte) error {
	maxAttempts := 1
	if c.cfg.recovery == RecoveryEnabled {
		maxAttempts = math.MaxInt
		if c.cfg.retries < math.MaxInt {
			maxAttempts = c.cfg.retries + 1
		}
	}
	authRetryAvailable := c.cfg.retries > 0 && stream.CanRefreshCredentials(c.provider)
	for attempt := 1; ; attempt++ {
		err := c.sendAttempt(ctx, body)
		if err == nil {
			return nil
		}
		if ctxErr := callerErr(ctx); ctxErr != nil {
			return &Error{Op: op, cause: fmt.Errorf("%w (last attempt: %w)", ctxErr, err), retryable: false}
		}
		if closedErr := c.closedError(err); closedErr != nil {
			return &Error{Op: op, cause: closedErr, retryable: false}
		}
		retryable := stream.IsRetryable(err)
		retry := false
		if attempt < maxAttempts {
			switch {
			case retryable:
				retry = true
			case transport.IsAuthRejection(err) && authRetryAvailable:
				authRetryAvailable = false
				retry = true
			}
		}
		if !retry {
			return &Error{Op: op, cause: err, retryable: retryable}
		}
		timer := time.NewTimer(stream.RetryDelay(c.cfg.backoff, err))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return &Error{Op: op, cause: fmt.Errorf("%w (last attempt: %w)", ctx.Err(), err), retryable: false}
		case <-c.sdk.closeCtx.Done():
			timer.Stop()
			return &Error{Op: op, cause: c.closedError(err), retryable: false}
		}
	}
}

// closedError returns the closed error, with the attempt's error attached, if
// the SDK is closed. Closing the SDK fails an in-flight call with a retryable
// Canceled status, which must not be retried.
func (c *UnaryClient) closedError(attemptErr error) error {
	if !c.sdk.isClosed() {
		return nil
	}
	if errors.Is(attemptErr, errUnarySDKClosed) {
		return attemptErr
	}
	return fmt.Errorf("%w (last attempt: %w)", errUnarySDKClosed, attemptErr)
}

// attemptProvider returns the provider for one attempt. An OAuth provider is
// shared by concurrent calls, so each attempt gets its own view that
// invalidates only the token it sent. A custom provider is used as is, and its
// Invalidate is called as before.
func (c *UnaryClient) attemptProvider() HeadersProvider {
	if oauth, ok := c.provider.(*auth.OAuthHeadersProvider); ok {
		return oauth.ForAttempt()
	}
	return c.provider
}

// sendAttempt makes one attempt, bounded by the per-attempt timeout and ended
// early by SDK.Close. Getting the headers has half of the timeout, so a stalled
// token refresh leaves time for the call. After an auth rejection it
// invalidates the credential it sent.
func (c *UnaryClient) sendAttempt(ctx context.Context, body []byte) error {
	if c.sdk.isClosed() {
		return errUnarySDKClosed
	}
	attemptCtx, cancel := context.WithTimeout(ctx, c.cfg.attemptTimeout)
	defer cancel()
	stopOnClose := context.AfterFunc(c.sdk.closeCtx, cancel)
	defer stopOnClose()
	attemptDeadline, _ := attemptCtx.Deadline()
	provider := c.attemptProvider()
	err := c.conn.InsertRecords(attemptCtx, c.tableName, provider, body, c.cfg.attemptTimeout/2)
	if err == nil {
		return nil
	}
	timedOut := callerErr(ctx) == nil && !deniesRetry(err) && isDeadlineOrCancel(err) &&
		(errors.Is(err, authctx.ErrHeadersBudgetExceeded) || !time.Now().Before(attemptDeadline))
	if transport.IsAuthRejection(err) {
		// The provider contract requires Invalidate not to block.
		provider.Invalidate(context.WithoutCancel(ctx), c.tableName)
	}
	if timedOut {
		return fmt.Errorf("%w: %w", &unaryAttemptTimeout{timeout: c.cfg.attemptTimeout}, err)
	}
	return err
}

// isDeadlineOrCancel reports whether err comes from an ended context: a
// context error or the headers budget cause, or a DeadlineExceeded or Canceled
// gRPC status. Any other error that arrives at the deadline keeps its own
// classification.
func isDeadlineOrCancel(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.Is(err, authctx.ErrHeadersBudgetExceeded) {
		return true
	}
	code := status.Code(err)
	return code == codes.DeadlineExceeded || code == codes.Canceled
}

// callerErr returns ctx.Err(), or DeadlineExceeded once ctx's deadline has
// passed. The server can end a call at the deadline before ctx's own timer
// fires, so ctx.Err() alone can still be nil then.
func callerErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// ValidationKind says which input check IngestRecords or IngestRecord
// failed. It is non-exhaustive: new kinds can be added, so a switch over it
// must have a default case.
type ValidationKind int

const (
	// ValidationPayloadTooLarge means the records joined into one JSON array
	// exceed the configured payload limit.
	ValidationPayloadTooLarge ValidationKind = iota + 1 // 0 stays "unknown"
	// ValidationInvalidUTF8 means a record is not valid UTF-8.
	ValidationInvalidUTF8
	// ValidationNotJSONObject means a record is not exactly one JSON object.
	ValidationNotJSONObject
)

// String returns the constant name, or "ValidationKind(N)" for an unknown kind.
func (k ValidationKind) String() string {
	switch k {
	case ValidationPayloadTooLarge:
		return "ValidationPayloadTooLarge"
	case ValidationInvalidUTF8:
		return "ValidationInvalidUTF8"
	case ValidationNotJSONObject:
		return "ValidationNotJSONObject"
	default:
		return fmt.Sprintf("ValidationKind(%d)", int(k))
	}
}

// ValidationError is the cause an *Error from IngestRecords or IngestRecord
// wraps when the input was rejected before anything was sent. Find it with
// errors.As:
//
//	var ve *zerobus.ValidationError
//	if errors.As(err, &ve) { ... }
//
// The fields identify the failed check. Error returns the validation message;
// the wrapping *Error adds the "zerobus: <Op>: " prefix. Only the SDK creates
// a ValidationError; one built by a caller has no size or parse detail.
type ValidationError struct {
	// Kind is which check failed.
	Kind ValidationKind
	// RecordIndex is the 0-based index of the rejected record. For a size
	// error, it is the first record that takes the body over the limit.
	RecordIndex int

	// bodyLen and limit hold the computed body size and the configured
	// limit for ValidationPayloadTooLarge; problem holds why a record is
	// not one JSON object for ValidationNotJSONObject.
	bodyLen, limit int
	problem        string
}

// Is reports whether the validation failure matches a public error value.
func (e *ValidationError) Is(target error) bool {
	if e.Kind == ValidationPayloadTooLarge {
		return target == ErrPayloadTooLarge
	}
	return target == ErrInvalidArgument && (e.Kind == ValidationInvalidUTF8 || e.Kind == ValidationNotJSONObject)
}

// IsRetryable reports false: the same input fails the same check again.
func (*ValidationError) IsRetryable() bool { return false }

// Error returns the validation message without the "zerobus: <Op>: " prefix
// that the wrapping *Error adds.
func (e *ValidationError) Error() string {
	switch e.Kind {
	case ValidationPayloadTooLarge:
		return fmt.Sprintf(
			"ingest payload too large: %d bytes (the records joined into a JSON array) exceeds the configured limit of %d bytes",
			e.bodyLen, e.limit)
	case ValidationInvalidUTF8:
		return fmt.Sprintf("record %d is not valid UTF-8", e.RecordIndex)
	case ValidationNotJSONObject:
		return fmt.Sprintf("record %d is not a single JSON object: %s", e.RecordIndex, e.problem)
	default:
		return fmt.Sprintf("invalid input: %s", e.Kind)
	}
}

// buildUnaryBody joins records into one JSON array. It returns nil for an
// empty batch, which is not sent. A non-nil error is a *ValidationError.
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
		// Keep the whole-batch size in the error message.
		prefixLen := 2
		recordIndex := 0
		for i, r := range records {
			if i > 0 {
				prefixLen++
			}
			if len(r) > math.MaxInt-prefixLen {
				recordIndex = i
				break
			}
			prefixLen += len(r)
			if prefixLen > maxPayloadBytes || prefixLen == math.MaxInt {
				recordIndex = i
				break
			}
		}
		return nil, &ValidationError{
			Kind:        ValidationPayloadTooLarge,
			RecordIndex: recordIndex,
			bodyLen:     bodyLen,
			limit:       maxPayloadBytes,
		}
	}

	for i, r := range records {
		if !utf8.Valid(r) {
			return nil, &ValidationError{Kind: ValidationInvalidUTF8, RecordIndex: i}
		}
		if err := validateJSONObject(r); err != nil {
			return nil, &ValidationError{Kind: ValidationNotJSONObject, RecordIndex: i, problem: err.Error()}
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
