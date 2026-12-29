package stream

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// WithCreateRetries(0) must fail stream creation on the first retryable open
// failure even with recovery enabled at its default budget.
func TestCreateRetriesZeroFailsFirstOpenWithRecoveryOn(t *testing.T) {
	cfg := testConfig()
	cfg.CreateRetries = new(int) // explicit 0: no retries on the first open
	cfg.RecoveryBackoff = time.Millisecond
	opener := &fakeOpener{openErr: status.Error(codes.Unavailable, "server under pressure")}
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.openCount(); got != 1 {
		t.Fatalf("Open attempts = %d, want 1 with CreateRetries = 0", got)
	}
	if err := cs.terminalErr(); err == nil || !strings.Contains(err.Error(), "server under pressure") {
		t.Fatalf("terminal error = %v, want the refused open failure", err)
	}
}

// CreateRetries governs the first open only: a stream that opened and is then
// lost still reconnects under the recovery rule (RecoveryRetries+1 reconnects,
// as TestCoreStreamRecoveryAfterLostStreamGetsRetriesPlusOneReconnects pins).
func TestCreateRetriesZeroStillReconnectsAfterLostStream(t *testing.T) {
	rpc := newFakeRPC()
	rpc.close()
	// One stream opens and ends; every reconnect then fails to open.
	fo := newFakeOpener(rpc)
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.CreateRetries = new(int)
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := fo.openCount(); got != 1+cfg.RecoveryRetries+1 {
		t.Fatalf("want %d Open attempts, got %d", 1+cfg.RecoveryRetries+1, got)
	}
	if got, want := cs.terminalErr().Error(), "stream: recovery exhausted after 4 attempt(s): stream: open: fakeOpener: no more RPCs"; got != want {
		t.Fatalf("terminal error = %q, want %q", got, want)
	}
}

// An explicit CreateRetries replaces RecoveryRetries for the first open.
func TestCreateRetriesOverridesRecoveryRetriesOnFirstOpen(t *testing.T) {
	cfg := testConfig()
	cfg.RecoveryRetries = 1
	cfg.CreateRetries = ptrInt(3)
	cfg.RecoveryBackoff = time.Millisecond
	opener := &fakeOpener{openErr: status.Error(codes.Unavailable, "try again")}
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	// The first open plus CreateRetries retries.
	if got := opener.openCount(); got != 4 {
		t.Fatalf("Open attempts = %d, want 4 with CreateRetries = 3", got)
	}
}

// An explicit CreateRetries applies even when recovery is disabled: the first
// open is retried, while a stream lost afterwards still reconnects never.
func TestCreateRetriesWithoutRecoveryRetriesFirstOpen(t *testing.T) {
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cfg.CreateRetries = ptrInt(2)
	cfg.RecoveryBackoff = time.Millisecond
	opener := &fakeOpener{openErr: errTransient("connection refused")}
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	// The first open plus CreateRetries retries.
	if got := opener.openCount(); got != 3 {
		t.Fatalf("Open attempts = %d, want 3 with recovery off and CreateRetries = 2", got)
	}
}

func TestCreateRetriesWithoutRecoveryDoesNotReconnectAfterLostStream(t *testing.T) {
	rpc := newFakeRPC()
	rpc.close()
	fo := newFakeOpener(rpc)
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cfg.CreateRetries = ptrInt(2)
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := fo.openCount(); got != 1 {
		t.Fatalf("Open attempts = %d, want 1: recovery off must not reconnect even with CreateRetries", got)
	}
}

// Unset with recovery disabled keeps today's behavior: a failing first open
// fails stream creation after one attempt.
// TestCoreStreamWaitReadyReturnsTerminalOpenFailure pins that the terminal
// open failure surfaces; this pins the attempt count.
func TestCreateRetriesUnsetWithoutRecoveryOpensOnce(t *testing.T) {
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cfg.RecoveryBackoff = time.Millisecond
	if cfg.CreateRetries != nil {
		t.Fatalf("CreateRetries = %v, want unset by default", *cfg.CreateRetries)
	}
	opener := &fakeOpener{openErr: errTransient("connection refused")}
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.openCount(); got != 1 {
		t.Fatalf("Open attempts = %d, want 1 without recovery and without CreateRetries", got)
	}
}

// WithCreateRetries(0) also withholds the one-shot credential refresh: an
// auth rejection on the first open fails stream creation at once and surfaces
// as the raw rejection. The old recovery-based refresh rule granted the
// refresh here (recovery on, budget unspent), and the failure only surfaced
// afterwards as a wrapped "first open failed after 1 attempt(s)" exhaustion
// error — so the error shape below is what distinguishes the two rules.
func TestCreateRetriesZeroSkipsInitialAuthRefresh(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	opener := &authRefreshOpener{rpc: newFakeRPC(), rejections: 1}
	cfg := testConfig()
	cfg.CreateRetries = new(int)
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(params, cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := cs.WaitReady(ctx)
	want := "stream: open: rpc error: code = Unauthenticated desc = stale credentials"
	if err == nil || err.Error() != want {
		t.Fatalf("first-open error = %v, want %q", err, want)
	}
	if got := opener.openCount(); got != 1 {
		t.Fatalf("Open attempts = %d, want 1: no refresh retry with CreateRetries = 0", got)
	}
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
}

// The one-shot credential refresh follows the first-open budget, not the
// recovery budget: with recovery on, RecoveryRetries = 1 and CreateRetries = 3,
// an auth rejection arriving after a failed non-auth open is refreshed under
// the create budget (failedAttempts = 1 is past the recovery budget but within
// the create one). Under the old recovery-based refresh rule the refresh was
// refused and the stream died on the rejection after two opens.
func TestCreateRetriesAuthRefreshBeyondRecoveryBudget(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	opener := &scriptedOpenOpener{steps: []openStep{
		{err: status.Error(codes.Unavailable, "try again")},
		{err: status.Error(codes.Unauthenticated, "stale credentials")},
		{rpc: newFakeRPC()},
	}}
	cfg := testConfig()
	cfg.RecoveryRetries = 1
	cfg.CreateRetries = ptrInt(3)
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(params, cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatalf("first open: %v", err)
	}
	if got := opener.openCount(); got != 3 {
		t.Fatalf("Open attempts = %d, want 3: the create budget allows the refresh retry the recovery budget refuses", got)
	}
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
}

// The credential refresh follows the first-open budget, not recovery: with
// recovery off and CreateRetries = 2, one refresh retry is allowed and a
// second auth rejection is terminal.
func TestCreateRetriesAuthRefreshWithoutRecovery(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	opener := &authRefreshOpener{rpc: newFakeRPC(), rejections: 2}
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cfg.CreateRetries = ptrInt(2)
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(params, cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.openCount(); got != 2 {
		t.Fatalf("Open attempts = %d, want 2: one refresh retry with CreateRetries = 2", got)
	}
	if got := provider.invalidations.Load(); got != 2 {
		t.Fatalf("Invalidate calls = %d, want one per rejection", got)
	}
}

// Failed first opens under a large CreateRetries must not spend the reconnect
// budget: once a stream establishes and is lost, that run still gets
// RecoveryRetries+1 reconnects.
func TestCreateRetriesLostStreamStillGetsRetriesPlusOne(t *testing.T) {
	rpc := newFakeRPC()
	rpc.close()
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{err: status.Error(codes.Unavailable, "try again")},
			{err: status.Error(codes.Unavailable, "try again")},
			{err: status.Error(codes.Unavailable, "try again")},
			{rpc: rpc}, // establishes and is lost immediately
		},
	}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.CreateRetries = ptrInt(5)
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, 2*time.Second)
	// Three failed first opens, one open that establishes and is lost, then
	// RecoveryRetries+1 reconnect attempts.
	if got, want := opener.openCount(), 3+1+cfg.RecoveryRetries+1; got != want {
		t.Fatalf("want %d Open attempts, got %d", want, got)
	}
}

// First-open failures beyond the recovery budget must not exhaust recovery
// when the newly established stream is paused before any durable progress.
func TestCreateRetriesPauseAfterFirstOpenPreservesReconnectBudget(t *testing.T) {
	rpc := newFakeRPC()
	reconnectErr := errTransient("reconnect refused")
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{err: status.Error(codes.Unavailable, "try again")},
			{err: status.Error(codes.Unavailable, "try again")},
			{err: errWithRetryInfo(t, codes.ResourceExhausted, time.Millisecond)},
			{rpc: rpc},
			{err: reconnectErr},
			{err: reconnectErr},
			{err: reconnectErr},
		},
	}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.CreateRetries = ptrInt(5)
	cfg.RecoveryBackoff = time.Millisecond
	cfg.RecoveryResetAfter = time.Hour
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatalf("first open: %v", err)
	}
	rpc.closeSignal()
	select {
	case <-cs.done:
	case <-ctx.Done():
		t.Fatal("timed out waiting for reconnects")
	}
	// Three failed first opens, one successful open, then the immediate
	// pause reconnect and two retries. The pause itself spends no retries.
	if got, want := opener.openCount(), 3+1+1+cfg.RecoveryRetries; got != want {
		t.Fatalf("opens after pause = %d, want %d; terminal error: %v", got, want, cs.terminalErr())
	}
	err := cs.terminalErr()
	if err == nil {
		t.Fatal("missing terminal error after reconnects failed")
	}
	if got, want := err.Error(), "stream: recovery exhausted after 3 attempt(s): stream: open: reconnect refused"; got != want {
		t.Fatalf("terminal error = %q, want %q", got, want)
	}
	if !errors.Is(err, reconnectErr) {
		t.Fatalf("terminal error does not wrap reconnect failure: %v", err)
	}
}

// With CreateRetries unset, failed first opens keep the pre-existing pause
// accounting: they still count against the reconnect budget after a pause.
// This is a deliberate divergence from the Rust core, which gives every
// reconnect a fresh budget; it is kept so the unset path stays identical to
// earlier releases. With RecoveryRetries = 2 and two failed first opens, a
// stream that pauses right after opening therefore gets a single reconnect
// attempt before the budget is exhausted — TestCreateRetriesPauseAfterFirstOpen
// PreservesReconnectBudget pins the different unset-vs-set outcome.
func TestCreateRetriesUnsetPauseCountsFirstOpensAgainstReconnects(t *testing.T) {
	rpc := newFakeRPC()
	reconnectErr := errTransient("reconnect refused")
	opener := &scriptedOpenOpener{steps: []openStep{
		{err: status.Error(codes.Unavailable, "try again")},
		{err: status.Error(codes.Unavailable, "try again")},
		{rpc: rpc},
		{err: reconnectErr},
	}}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryBackoff = time.Millisecond
	cfg.RecoveryResetAfter = time.Hour
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatalf("first open: %v", err)
	}
	rpc.closeSignal()
	select {
	case <-cs.done:
	case <-ctx.Done():
		t.Fatal("timed out waiting for reconnects")
	}
	// Two failed first opens, one successful open, then exactly one reconnect
	// attempt: the first-open failures are still on the budget, so one more
	// failure exhausts recovery.
	if got, want := opener.openCount(), 2+1+1; got != want {
		t.Fatalf("opens = %d, want %d; terminal error: %v", got, want, cs.terminalErr())
	}
	wantErr := "stream: recovery exhausted after 3 attempt(s): stream: open: reconnect refused"
	if err := cs.terminalErr(); err == nil || err.Error() != wantErr {
		t.Fatalf("terminal error = %v, want %q", err, wantErr)
	}
}

// After a later recovery run has spent retries, a pause must not reset them.
func TestCreateRetriesLaterPauseKeepsReconnectFailures(t *testing.T) {
	first := newFakeRPC()
	first.close()
	paused := newFakeRPC()
	paused.closeSignal()
	reconnectErr := errTransient("reconnect refused")
	opener := &scriptedOpenOpener{steps: []openStep{
		{rpc: first},
		{err: reconnectErr},
		{err: reconnectErr},
		{rpc: paused},
		{err: reconnectErr},
	}}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.CreateRetries = ptrInt(5)
	cfg.RecoveryBackoff = time.Millisecond
	cfg.RecoveryResetAfter = time.Hour
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case <-cs.done:
	case <-ctx.Done():
		t.Fatal("timed out waiting for reconnects")
	}
	if got, want := opener.openCount(), 5; got != want {
		t.Fatalf("opens = %d, want %d; terminal error: %v", got, want, cs.terminalErr())
	}
	if err := cs.terminalErr(); err == nil || err.Error() != "stream: recovery exhausted after 4 attempt(s): stream: open: reconnect refused" {
		t.Fatalf("terminal error = %v, want recovery exhausted after 4 attempts", err)
	}
}

type notifyingScriptedOpener struct {
	*scriptedOpenOpener
	attempts chan time.Time
}

func (o *notifyingScriptedOpener) Open(ctx context.Context, params transport.StreamParams) (wireStream[encodedMsg, ephemeralResp], error) {
	wire, err := o.scriptedOpenOpener.Open(ctx, params)
	o.attempts <- time.Now()
	return wire, err
}

// A first-open RetryInfo delay is honored once, and neither it nor the base
// retry wait is applied again when the first established stream is paused.
//
// No assertion here bounds the scheduler: the only upper bounds are on the
// observed gap between opens, compared against the configured waits, which are
// seconds long. A regression that repeats a first-open wait after the pause
// waits at least RecoveryBackoff (a reapplied RetryInfo hint, at least the
// hint), while the healthy path reconnects at once, so the gap assertions have
// seconds of margin; the context timeout only guards against a hung supervisor.
func TestCreateRetriesPauseDoesNotRepeatFirstOpenWait(t *testing.T) {
	const backoff = 2 * time.Second
	const hint = 3 * time.Second
	first := newFakeRPC()
	opener := &notifyingScriptedOpener{
		scriptedOpenOpener: &scriptedOpenOpener{steps: []openStep{
			{err: errWithRetryInfo(t, codes.ResourceExhausted, hint)},
			{rpc: first},
			{rpc: newFakeRPC()},
		}},
		attempts: make(chan time.Time, 3),
	}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.CreateRetries = ptrInt(5)
	cfg.RecoveryBackoff = backoff
	cfg.RecoveryResetAfter = time.Hour
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatalf("first open: %v", err)
	}
	attempt1, attempt2 := <-opener.attempts, <-opener.attempts
	if gap := attempt2.Sub(attempt1); gap < hint {
		t.Fatalf("first-open retry waited %v, want at least the %v RetryInfo delay", gap, hint)
	}
	first.closeSignal()
	select {
	case attempt3 := <-opener.attempts:
		if gap := attempt3.Sub(attempt2); gap >= backoff {
			t.Fatalf("pause reconnect waited %v, want less than the %v base backoff: the first-open wait was repeated", gap, backoff)
		}
	case <-cs.done:
		t.Fatalf("stream closed before reconnect: %v", cs.terminalErr())
	case <-ctx.Done():
		t.Fatal("timed out waiting for the pause reconnect")
	}
}

func TestCreateRetriesFirstOpenExhaustionError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recovery RecoverySetting
		create   *int
		want     string
		attempts int
	}{
		{"explicit zero with recovery", RecoveryEnabled, ptrInt(0), "stream: first open failed after 1 attempt(s): stream: open: refused", 1},
		{"explicit retries without recovery", RecoveryDisabled, ptrInt(2), "stream: first open failed after 3 attempt(s): stream: open: refused", 3},
		{"unset with recovery", RecoveryEnabled, nil, "stream: recovery exhausted after 3 attempt(s): stream: open: refused", 3},
		{"unset without recovery", RecoveryDisabled, nil, "stream: recovery exhausted after 1 attempt(s): stream: open: refused", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cause := errTransient("refused")
			opener := &fakeOpener{openErr: cause}
			cfg := testConfig()
			cfg.Recovery = tc.recovery
			cfg.RecoveryRetries = 2
			cfg.CreateRetries = tc.create
			cfg.RecoveryBackoff = time.Millisecond
			cs := newCoreForTest(testParams(), cfg, opener, nil)
			t.Cleanup(func() { cs.Close() })

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := cs.WaitReady(ctx)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("first-open error = %v, want %q", err, tc.want)
			}
			if !errors.Is(err, cause) || !IsRetryable(err) {
				t.Fatalf("error %v does not retain retryable cause", err)
			}
			if got := opener.openCount(); got != tc.attempts {
				t.Fatalf("opens = %d, want %d", got, tc.attempts)
			}
		})
	}
}

func TestSanitizeConfigCreateRetries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value *int
		want  *int
	}{
		{"unset", nil, nil},
		{"negative", ptrInt(-1), nil},
		{"zero", ptrInt(0), ptrInt(0)},
		{"positive", ptrInt(3), ptrInt(3)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.CreateRetries = tc.value
			got := sanitizeConfig(cfg).CreateRetries
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("sanitized CreateRetries = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNewCoreStreamClonesCreateRetries(t *testing.T) {
	retries := 3
	cfg := testConfig()
	cfg.CreateRetries = &retries
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(newFakeRPC()), nil)
	t.Cleanup(func() { cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatalf("first open: %v", err)
	}
	// Stop the supervisor before changing caller-owned memory so the test also
	// remains race-free if the implementation regresses and retains the pointer.
	if err := cs.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	retries = 9
	if cs.cfg.CreateRetries == nil || *cs.cfg.CreateRetries != 3 {
		t.Fatalf("core CreateRetries = %v, want 3 after caller mutation", cs.cfg.CreateRetries)
	}
	if cs.cfg.CreateRetries == cfg.CreateRetries {
		t.Fatal("core CreateRetries aliases the caller's pointer")
	}
}

func ptrInt(n int) *int { return &n }
