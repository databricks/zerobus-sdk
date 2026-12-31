package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
	"github.com/databricks/zerobus-sdk/purego/internal/logutil"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// ---- tests -----------------------------------------------------------------
func TestCoreStreamIDsAcrossRecovery(t *testing.T) {
	first := newFakeRPC()
	second := newFakeRPC()
	opener := newFakeOpener(first, second)
	opener.serverIDs = []string{"server-1", "server-2"}
	cs := newTestStream(t, opener)

	logicalID := cs.ID()
	if logicalID == "" {
		t.Fatal("ID returned an empty logical stream ID")
	}
	waitCondition(t, func() bool {
		return cs.ServerID() == "server-1"
	}, time.Second)

	stopReads := make(chan struct{})
	readErr := make(chan string, 1)
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-stopReads:
				return
			default:
				if got := cs.ID(); got != logicalID {
					select {
					case readErr <- got:
					default:
					}
					return
				}
				_ = cs.ServerID()
			}
		}
	}()

	first.close()
	waitCondition(t, func() bool {
		return cs.ServerID() == "server-2"
	}, time.Second)
	close(stopReads)
	readers.Wait()

	select {
	case got := <-readErr:
		t.Fatalf("ID changed during recovery: got %q, want %q", got, logicalID)
	default:
	}
	if got := cs.ID(); got != logicalID {
		t.Fatalf("ID after recovery = %q, want %q", got, logicalID)
	}
}

func TestCoreStreamIDsAreUnique(t *testing.T) {
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	first := newCoreForTest(testParams(), cfg, &fakeOpener{openErr: errors.New("open failed")}, nil)
	second := newCoreForTest(testParams(), cfg, &fakeOpener{openErr: errors.New("open failed")}, nil)
	t.Cleanup(func() { first.Close() })
	t.Cleanup(func() { second.Close() })

	if first.ID() == second.ID() {
		t.Fatalf("two streams received the same ID %q", first.ID())
	}
}

func TestCoreStreamFailedRecoveryPreservesServerID(t *testing.T) {
	rpc := newFakeRPC()
	opener := newFakeOpener(rpc)
	opener.serverIDs = []string{"server-1"}
	cs := newTestStream(t, opener)

	waitCondition(t, func() bool {
		return cs.ServerID() == "server-1"
	}, time.Second)
	rpc.close()
	waitCondition(t, func() bool {
		return opener.openCount() >= 2
	}, time.Second)

	if got := cs.ServerID(); got != "server-1" {
		t.Fatalf("ServerID after failed recovery = %q, want %q", got, "server-1")
	}
}

func TestCoreStreamWaitReadyReturnsOnFirstSuccessfulOpen(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if got := cs.ServerID(); got == "" {
		t.Fatal("ServerID is empty after WaitReady success")
	}
}

func TestCoreStreamWaitReadyReturnsTerminalOpenFailure(t *testing.T) {
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(testParams(), cfg, &fakeOpener{openErr: errors.New("open failed")}, nil)
	t.Cleanup(func() { _ = cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := cs.WaitReady(ctx)
	if err == nil || !strings.Contains(err.Error(), "open failed") {
		t.Fatalf("WaitReady error = %v, want open failure", err)
	}
}

func TestCoreStreamWaitReadyRetriesOpenBeforeSuccess(t *testing.T) {
	cfg := testConfig()
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{err: status.Error(codes.Unavailable, "transient open failure")},
			{rpc: newFakeRPC()},
		},
	}
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { _ = cs.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if got := opener.openCount(); got != 2 {
		t.Fatalf("Open attempts = %d, want 2", got)
	}
}

func TestCoreStreamWaitReadyPrefersPublishedResultOverCanceledContext(t *testing.T) {
	cases := []struct {
		name     string
		readyErr error
	}{
		{name: "success", readyErr: nil},
		{name: "terminal failure", readyErr: errors.New("open failed")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cs := &CoreStream[encodedMsg, ephemeralResp]{readyCh: make(chan struct{})}
			cs.signalReady(tc.readyErr)

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			err := cs.WaitReady(ctx)
			if tc.readyErr == nil {
				if err != nil {
					t.Fatalf("WaitReady error = %v, want nil published ready result", err)
				}
				return
			}
			if !errors.Is(err, tc.readyErr) {
				t.Fatalf("WaitReady error = %v, want published ready error %v", err, tc.readyErr)
			}
		})
	}
}

func TestCoreStreamFirstOpenContextCancelsRecoveryBackoff(t *testing.T) {
	openingCtx, cancelOpening := context.WithCancel(context.Background())
	cfg := testConfig()
	cfg.RecoveryBackoff = time.Hour
	opener := &fakeOpener{openErr: status.Error(codes.Unavailable, "try again")}
	cs := NewCoreStream[encodedMsg, ephemeralResp](
		openingCtx,
		testParams(),
		cfg,
		opener,
		jsonEncoder{},
		offsetAckModel{},
		nil,
	)
	t.Cleanup(func() { _ = cs.Close() })

	waitCondition(t, func() bool { return opener.openCount() == 1 }, time.Second)
	cancelOpening()

	waitCtx, cancelWait := context.WithTimeout(context.Background(), time.Second)
	defer cancelWait()
	if err := cs.WaitReady(waitCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReady error = %v, want context.Canceled", err)
	}
	if got := opener.openCount(); got != 1 {
		t.Fatalf("Open attempts = %d, want 1 after cancelling retry backoff", got)
	}
}

func TestCoreStreamOpeningContextDetachesAfterReady(t *testing.T) {
	rpc := newFakeRPC()
	openingCtx, cancelOpening := context.WithCancel(context.Background())
	cs := NewCoreStream[encodedMsg, ephemeralResp](
		openingCtx,
		testParams(),
		testConfig(),
		newFakeOpener(rpc),
		jsonEncoder{},
		offsetAckModel{},
		nil,
	)
	t.Cleanup(func() { _ = cs.Close() })

	waitCtx, cancelWait := context.WithTimeout(context.Background(), time.Second)
	defer cancelWait()
	if err := cs.WaitReady(waitCtx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	cancelOpening()

	offset, err := cs.Ingest(context.Background(), []byte(`{"id":1}`))
	if err != nil {
		t.Fatalf("Ingest after opening-context cancellation: %v", err)
	}
	<-rpc.sends
	rpc.ack(offset)
	if err := cs.WaitForOffset(waitCtx, offset); err != nil {
		t.Fatalf("WaitForOffset after opening-context cancellation: %v", err)
	}
}

func TestCoreStreamIngestAndFlush(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))

	offset, err := cs.Ingest(context.Background(), []byte(`{"k":"v"}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if offset != 0 {
		t.Fatalf("want offset 0, got %d", offset)
	}

	// Drain the send channel and ack.
	waitCondition(t, func() bool { return len(rpc.sends) > 0 }, time.Second)
	<-rpc.sends
	rpc.ack(0)

	if err := cs.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

func TestCoreStreamOffsetMonotonic(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))

	for i := int64(0); i < 5; i++ {
		off, err := cs.Ingest(context.Background(), []byte(`{}`))
		if err != nil {
			t.Fatalf("Ingest %d: %v", i, err)
		}
		if off != i {
			t.Fatalf("want offset %d, got %d", i, off)
		}
	}
}

func TestCoreStreamWaitForOffset(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))

	for i := range 3 {
		if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
			t.Fatalf("Ingest %d: %v", i, err)
		}
	}

	// Drain all three sends then ack offset 2 (covers 0, 1, 2).
	waitCondition(t, func() bool { return len(rpc.sends) == 3 }, time.Second)
	for range 3 {
		<-rpc.sends
	}
	rpc.ack(2)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, 2); err != nil {
		t.Fatalf("WaitForOffset: %v", err)
	}
}

func TestCoreStreamFlushNothingIngested(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))
	if err := cs.Flush(context.Background()); err != nil {
		t.Fatalf("Flush with no ingests: %v", err)
	}
}

func TestCoreStreamFlushContextExpires(t *testing.T) {
	rpc := newFakeRPC()
	// Intentionally never ack.
	_ = rpc
	cs := newTestStream(t, newFakeOpener(rpc))

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := cs.Flush(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
}

func TestCoreStreamWaitForOffsetNoDeadlineStillTimesOut(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.FlushTimeout = 25 * time.Millisecond
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	t.Cleanup(func() { cs.Close() })

	start := time.Now()
	err := cs.WaitForOffset(context.Background(), 42)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("WaitForOffset exceeded FlushTimeout hard cap: %v", time.Since(start))
	}
}

func TestCoreStreamCloseIsIdempotent(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))
	if err := cs.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := cs.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestCoreStreamCloseMemoizesFlushError(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.FlushTimeout = 25 * time.Millisecond
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)

	firstErr := cs.Close()
	if !errors.Is(firstErr, context.DeadlineExceeded) {
		t.Fatalf("first Close error = %v, want DeadlineExceeded", firstErr)
	}
	if secondErr := cs.Close(); secondErr != firstErr {
		t.Fatalf("second Close error = %v, want memoized %v", secondErr, firstErr)
	}
}

func TestCoreStreamCloseLinearizesWithIngest(t *testing.T) {
	rpc := newFakeRPC()
	release := make(chan struct{})
	enc := &blockingNthEncoder{
		blockAt: 2,
		entered: make(chan struct{}),
		release: release,
	}
	cs := NewCoreStream[encodedMsg, ephemeralResp](
		context.Background(),
		testParams(),
		testConfig(),
		newFakeOpener(rpc),
		enc,
		offsetAckModel{},
		nil,
	)

	firstOffset, err := cs.Ingest(context.Background(), []byte(`{"first":true}`))
	if err != nil {
		t.Fatalf("first Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends

	ingestErr := make(chan error, 1)
	go func() {
		_, err := cs.Ingest(context.Background(), []byte(`{"second":true}`))
		ingestErr <- err
	}()
	select {
	case <-enc.entered:
	case <-time.After(time.Second):
		t.Fatal("second Ingest did not enter encoder")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- cs.Close() }()
	waitCondition(t, func() bool {
		cs.offsetMu.Lock()
		defer cs.offsetMu.Unlock()
		return cs.closing
	}, time.Second)

	close(release)
	if err := <-ingestErr; !errors.Is(err, errClosed) {
		t.Fatalf("concurrent Ingest error = %v, want errClosed", err)
	}

	rpc.ack(firstOffset)
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not return after its captured target was acknowledged")
	}
}

func TestCoreStreamCloseWaitsForFlushBeforeShutdown(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.FlushTimeout = time.Second
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	t.Cleanup(func() { cs.Close() })

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends

	done := make(chan struct{})
	go func() {
		cs.Close()
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("Close returned before flush ack")
	case <-time.After(50 * time.Millisecond):
		// expected: still waiting for durability
	}

	rpc.ack(offset)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not return after ack")
	}
}

// TestCoreStreamCloseDrainsGracefully verifies that Close flushes first, then
// half-closes the send side and drains Recv to EOF.
func TestCoreStreamCloseDrainsGracefully(t *testing.T) {
	rpc := newGracefulFakeRPC()
	cb := &recordingCallback{}
	cs := newCoreForTest(testParams(), testConfig(), &gracefulOpener{rpc: rpc}, cb)

	off, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) > 0 }, time.Second)
	<-rpc.sends

	// Close in the background; it must wait for flush before teardown.
	done := make(chan struct{})
	go func() { cs.Close(); close(done) }()

	select {
	case <-done:
		t.Fatal("Close returned before flush ack")
	case <-time.After(50 * time.Millisecond):
		// expected: waiting for ack
	}

	// Ack to unblock the flush phase, then expect graceful half-close.
	rpc.ack(off)
	select {
	case <-rpc.closeSent:
	case <-time.After(time.Second):
		t.Fatal("Close did not half-close the send side after flush")
	}

	// End the stream so Recv returns EOF and graceful drain completes.
	rpc.serverEnd()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the server ended the stream")
	}

	waitCondition(t, func() bool { return cb.ackCount() == 1 }, time.Second)
}

// TestCoreStreamCloseRecordsDrainStatus pins that a server status that ends
// Close's drain reaches Stats, as in Rust, except Canceled, the SDK's own
// abort; and that a bare EOF does when it leaves records unacknowledged.
func TestCoreStreamCloseRecordsDrainStatus(t *testing.T) {
	for _, tc := range []struct {
		name    string
		endErr  error
		unacked bool
		want    error
	}{
		{"Unavailable", status.Error(codes.Unavailable, "server closing"), false, status.Error(codes.Unavailable, "server closing")},
		{"Canceled", status.Error(codes.Canceled, "aborted"), false, nil},
		{"EOF with unacknowledged records", nil, true, errServerClosedStream},
		{"EOF after every ack", nil, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := newGracefulFakeRPC()
			rpc.endErr = tc.endErr
			cfg := testConfig()
			cfg.FlushTimeout = 25 * time.Millisecond
			cs := newCoreForTest(testParams(), cfg, &gracefulOpener{rpc: rpc}, &recordingCallback{})
			if err := cs.WaitReady(context.Background()); err != nil {
				t.Fatal(err)
			}
			if tc.unacked {
				if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
				waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
			}
			done := make(chan error, 1)
			go func() { done <- cs.Close() }()
			select {
			case <-rpc.closeSent:
			case <-time.After(time.Second):
				t.Fatal("Close did not half-close the send side")
			}
			rpc.serverEnd()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("Close did not return after the server ended the stream")
			}
			got := cs.Counters().LastError
			match := errors.Is(got, tc.want)
			if _, isStatus := status.FromError(tc.want); isStatus && tc.want != nil {
				match = got != nil && status.Code(got) == status.Code(tc.want)
			}
			if !match {
				t.Fatalf("LastError = %v, want %v", got, tc.want)
			}
		})
	}
}

// A server status or a bare EOF that ends the stream with a record still
// unacknowledged reaches LastError the same way, whether the run reads it
// before Close cancels, while Close cancels the run that took it, or in the
// Close drain.
func TestCoreStreamCloseRecordsStatusReadBeforeCancel(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "server closing")
	for _, tc := range []struct {
		name   string
		order  string
		endErr error // nil is a bare EOF
		want   error
	}{
		{"status before cancel", "run", unavailable, unavailable},
		{"EOF before cancel", "run", nil, errServerClosedStream},
		{"status while Close cancels", "cancel", unavailable, unavailable},
		{"EOF while Close cancels", "cancel", nil, errServerClosedStream},
		{"status in the drain", "drain", unavailable, unavailable},
		{"EOF in the drain", "drain", nil, errServerClosedStream},
		// gRPC reports a clean server close to Send as io.EOF.
		{"send EOF and server EOF together", "send EOF", nil, errServerClosedStream},
		{"server EOF in the send EOF wait while Close cancels", "send EOF cancel", nil, errServerClosedStream},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recvErr := tc.endErr
			if recvErr == nil {
				recvErr = io.EOF
			}
			cfg := testConfig()
			cfg.FlushTimeout = 10 * time.Millisecond
			var cs *testStream
			switch tc.order {
			case "run":
				// The run reads the end and fails the stream before Close.
				rpc := newBlockedSendTerminalRPC()
				cfg.Recovery = RecoveryDisabled
				cs = newCoreForTest(testParams(), cfg, &blockedSendTerminalOpener{rpc: rpc}, nil)
				if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
				<-rpc.started
				rpc.recvErr <- recvErr
				waitCondition(t, func() bool { return cs.Counters().LastError != nil }, time.Second)
				_ = cs.Close()
			case "cancel":
				// The run took the end and waits for a stuck Send while Close
				// cancels it.
				rpc := &stuckSendRPC{blockedSendTerminalRPC: newBlockedSendTerminalRPC(), release: make(chan struct{})}
				cs = newCoreForTest(testParams(), cfg, &stuckSendOpener{rpc: rpc}, nil)
				cancelled := make(chan struct{})
				cancel := cs.cancelSupervisor
				cs.cancelSupervisor = func() { cancel(); close(cancelled) }
				if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
				<-rpc.started
				rpc.recvErr <- recvErr
				<-rpc.aborted // the run took the end and aborts the stream
				done := make(chan error, 1)
				go func() { done <- cs.Close() }()
				<-cancelled
				close(rpc.release)
				<-done
			case "send EOF":
				// Send fails with io.EOF, then Recv reads the end. The run can
				// take either report first; TestRunCause pins each order.
				rpc := newBlockedSendTerminalRPC()
				cfg.Recovery = RecoveryDisabled
				cfg.DrainTimeout = time.Second
				cs = newCoreForTest(testParams(), cfg, &blockedSendTerminalOpener{rpc: rpc}, nil)
				if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
				<-rpc.started
				rpc.result <- io.EOF
				rpc.recvErr <- recvErr
				waitCondition(t, func() bool { return cs.Counters().LastError != nil }, time.Second)
				_ = cs.Close()
			case "send EOF cancel":
				// Send fails with io.EOF; Close cancels the run while it waits
				// for the receiver, then Recv reads the end.
				rpc := newBlockedSendTerminalRPC()
				cfg.DrainTimeout = time.Second
				cs = newCoreForTest(testParams(), cfg, &blockedSendTerminalOpener{rpc: rpc}, nil)
				cancelled := make(chan struct{})
				cancel := cs.cancelSupervisor
				cs.cancelSupervisor = func() { cancel(); close(cancelled) }
				if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
				<-rpc.started
				rpc.result <- io.EOF
				done := make(chan error, 1)
				go func() { done <- cs.Close() }()
				<-cancelled
				rpc.recvErr <- recvErr
				<-done
			case "drain":
				// Close cancels first; the end arrives after its half-close.
				rpc := newGracefulFakeRPC()
				rpc.endErr = tc.endErr
				cs = newCoreForTest(testParams(), cfg, &gracefulOpener{rpc: rpc}, nil)
				if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
				waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
				done := make(chan error, 1)
				go func() { done <- cs.Close() }()
				select {
				case <-rpc.closeSent:
				case <-time.After(time.Second):
					t.Fatal("Close did not half-close the send side")
				}
				rpc.serverEnd()
				<-done
			}
			got := cs.Counters().LastError
			match := errors.Is(got, tc.want)
			if tc.want == unavailable {
				match = status.Code(got) == codes.Unavailable
			}
			if !match {
				t.Fatalf("LastError = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestRunCause pins how the sender's and the receiver's reports combine into
// the cause of a run.
func TestRunCause(t *testing.T) {
	sendEOF := fmt.Errorf("send offset 0: %w", io.EOF)
	sendFailed := errors.New("send offset 0: failed")
	unavailable := status.Error(codes.Unavailable, "server closing")
	for _, tc := range []struct {
		name             string
		sendErr, recvErr error
		want             error
	}{
		{"bare EOF", nil, nil, errServerClosedStream},
		{"bare EOF after send EOF", sendEOF, nil, errServerClosedStream},
		{"bare EOF after another send failure", sendFailed, nil, sendFailed},
		{"receiver failure wins over send EOF", sendEOF, unavailable, unavailable},
		{"receiver Canceled keeps the send failure", sendFailed, context.Canceled, sendFailed},
		{"receiver failure with no send failure", nil, unavailable, unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := runCause(tc.sendErr, tc.recvErr); got != tc.want {
				t.Fatalf("runCause(%v, %v) = %v, want %v", tc.sendErr, tc.recvErr, got, tc.want)
			}
		})
	}
}

func TestCoreStreamCloseAbortsBlockedGracefulRecv(t *testing.T) {
	rpc := newGracefulFakeRPC()
	cfg := testConfig()
	cfg.DrainTimeout = 25 * time.Millisecond
	cfg.FlushTimeout = time.Second
	cs := newCoreForTest(testParams(), cfg, &gracefulOpener{rpc: rpc}, nil)

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	rpc.ack(offset) // make flush succeed before graceful teardown

	done := make(chan struct{})
	go func() {
		cs.Close()
		close(done)
	}()

	select {
	case <-rpc.closeSent:
	case <-time.After(time.Second):
		t.Fatal("Close did not half-close the send side")
	}
	select {
	case <-rpc.aborted:
	case <-time.After(time.Second):
		t.Fatal("Close did not abort Recv after DrainTimeout")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close remained blocked after aborting Recv")
	}
}

func TestCoreStreamIsClosed(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))
	if cs.IsClosed() {
		t.Fatal("want not closed before Close()")
	}
	cs.Close()
	if !cs.IsClosed() {
		t.Fatal("want closed after Close()")
	}
}

func TestCoreStreamGetUnackedReturnsItems(t *testing.T) {
	rpc := newFakeRPC()
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), nil)
	record := []byte(`{"a":1}`)
	if _, err := cs.Ingest(context.Background(), record); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if _, err := cs.GetUnacked(); !errors.Is(err, ErrStreamStillActive) {
		t.Fatalf("want ErrStreamStillActive on active stream, got %v", err)
	}
	cs.Close()
	unacked, err := cs.GetUnacked()
	if err != nil {
		t.Fatalf("GetUnacked: %v", err)
	}
	if len(unacked) != 1 || !bytes.Equal(unacked[0], record) {
		t.Fatalf("want exact unacked record %q, got %q", record, unacked)
	}
}

// GetUnacked must be a repeatable, non-destructive read: a diagnostic call must
// not empty the retained set, and mutating the result must not corrupt it.
func TestCoreStreamGetUnackedRepeatable(t *testing.T) {
	rpc := newFakeRPC()
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), nil)
	record := []byte(`{"a":1}`)
	if _, err := cs.Ingest(context.Background(), record); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	cs.Close()

	first, err := cs.GetUnacked()
	if err != nil {
		t.Fatalf("first GetUnacked: %v", err)
	}
	if len(first) != 1 || !bytes.Equal(first[0], record) {
		t.Fatalf("first GetUnacked: want %q, got %q", record, first)
	}
	// Mutate the first result; it must not be an alias of the retained payload.
	for i := range first[0] {
		first[0][i] = 'X'
	}

	second, err := cs.GetUnacked()
	if err != nil {
		t.Fatalf("second GetUnacked: %v", err)
	}
	if len(second) != 1 || !bytes.Equal(second[0], record) {
		t.Fatalf("second GetUnacked: want original %q, got %q", record, second)
	}
}

// Replaying unacked records requires knowing which of them shared an offset,
// since the server acks a batch atomically. GetUnackedBatches keeps that
// grouping; GetUnacked is its flattening.
func TestCoreStreamGetUnackedBatchesPreservesGrouping(t *testing.T) {
	rpc := newFakeRPC()
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), nil)
	single := []byte(`{"a":1}`)
	batch := [][]byte{[]byte(`{"b":2}`), []byte(`{"c":3}`)}
	if _, err := cs.Ingest(context.Background(), single); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if _, err := cs.IngestBatch(context.Background(), batch); err != nil {
		t.Fatalf("IngestBatch: %v", err)
	}
	cs.Close()

	groups, err := cs.GetUnackedBatches()
	if err != nil {
		t.Fatalf("GetUnackedBatches: %v", err)
	}
	want := [][][]byte{{single}, batch}
	equalGroups := slices.EqualFunc(groups, want, func(got, exp [][]byte) bool {
		return slices.EqualFunc(got, exp, bytes.Equal)
	})
	if !equalGroups {
		t.Fatalf("GetUnackedBatches = %q, want %q", groups, want)
	}

	flat, err := cs.GetUnacked()
	if err != nil {
		t.Fatalf("GetUnacked: %v", err)
	}
	wantFlat := [][]byte{single, batch[0], batch[1]}
	if !slices.EqualFunc(flat, wantFlat, bytes.Equal) {
		t.Fatalf("GetUnacked = %q, want %q", flat, wantFlat)
	}

	// The grouped view clones too, so a caller mutating it cannot corrupt the
	// retained payloads that a later replay reads.
	for i := range groups[0][0] {
		groups[0][0][i] = 'X'
	}
	again, err := cs.GetUnackedBatches()
	if err != nil {
		t.Fatalf("second GetUnackedBatches: %v", err)
	}
	if !bytes.Equal(again[0][0], single) {
		t.Fatalf("second GetUnackedBatches = %q, want original %q", again[0][0], single)
	}
}

func TestCoreStreamConcurrentIngest(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))

	const n = 50
	var wg sync.WaitGroup
	offsets := make([]int64, n)
	wg.Add(n)
	for i := range n {
		go func(i int) {
			defer wg.Done()
			record := fmt.Appendf(nil, `{"record":%d}`, i)
			off, err := cs.Ingest(context.Background(), record)
			if err != nil {
				t.Errorf("goroutine %d Ingest: %v", i, err)
				return
			}
			offsets[i] = off
		}(i)
	}
	wg.Wait()

	// Verify all offsets are unique.
	seen := make(map[int64]bool)
	for _, off := range offsets {
		if seen[off] {
			t.Fatalf("duplicate offset %d", off)
		}
		seen[off] = true
	}

	waitCondition(t, func() bool { return len(rpc.sends) == n }, time.Second)
	sentRecords := make(map[string]int64, n)
	for range n {
		msg := <-rpc.sends
		record := msg.GetIngestRecord()
		sentRecords[record.GetJsonRecord()] = record.GetOffsetId()
	}
	for i := range n {
		record := fmt.Sprintf(`{"record":%d}`, i)
		got, ok := sentRecords[record]
		if !ok {
			t.Fatalf("record %q was not sent", record)
		}
		if got != offsets[i] {
			t.Fatalf("record %q wire offset = %d, returned offset = %d", record, got, offsets[i])
		}
	}
	rpc.ack(n - 1)
	if err := cs.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

func TestCoreStreamEncodesConcurrentIngestsOutsideOffsetLock(t *testing.T) {
	rpc := newFakeRPC()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseAll()

	enc := &concurrentEncoder{entered: entered, release: release}
	cs := NewCoreStream[encodedMsg, ephemeralResp](
		context.Background(),
		testParams(),
		testConfig(),
		newFakeOpener(rpc),
		enc,
		offsetAckModel{},
		nil,
	)
	t.Cleanup(func() { cs.Close() })

	errs := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := cs.Ingest(context.Background(), []byte(`{}`))
			errs <- err
		}()
	}
	for i := range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatalf("only %d encode call(s) entered concurrently", i)
		}
	}
	releaseAll()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("Ingest: %v", err)
		}
	}
}

func TestCoreStreamRecoveryRequeuesUnacked(t *testing.T) {
	rpc1 := newFakeRPC()
	rpc2 := newFakeRPC()
	fo := newFakeOpener(rpc1, rpc2)

	cfg := testConfig()
	cfg.RecoveryRetries = 1
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	first, err := cs.Ingest(context.Background(), []byte(`{"first":true}`))
	if err != nil {
		t.Fatalf("first Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc1.sends) == 1 }, time.Second)
	firstSend := <-rpc1.sends
	if got := firstSend.GetIngestRecord().GetOffsetId(); got != 0 {
		t.Fatalf("first physical offset: want 0, got %d", got)
	}
	rpc1.ack(0)
	if err := cs.WaitForOffset(context.Background(), first); err != nil {
		t.Fatalf("first WaitForOffset: %v", err)
	}

	replayed, err := cs.Ingest(context.Background(), []byte(`{"replayed":true}`))
	if err != nil {
		t.Fatalf("second Ingest: %v", err)
	}
	last, err := cs.Ingest(context.Background(), []byte(`{"last":true}`))
	if err != nil {
		t.Fatalf("third Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc1.sends) == 2 }, time.Second)
	secondSend := <-rpc1.sends
	if got := secondSend.GetIngestRecord().GetOffsetId(); got != 1 {
		t.Fatalf("second physical offset: want 1, got %d", got)
	}
	thirdSend := <-rpc1.sends
	if got := thirdSend.GetIngestRecord().GetOffsetId(); got != 2 {
		t.Fatalf("third physical offset: want 2, got %d", got)
	}
	rpc1.close()

	waitCondition(t, func() bool { return len(rpc2.sends) == 2 }, 2*time.Second)
	replayedSend := <-rpc2.sends
	if got := replayedSend.GetIngestRecord().GetOffsetId(); got != 0 {
		t.Fatalf("replayed physical offset: want 0, got %d", got)
	}
	lastSend := <-rpc2.sends
	if got := lastSend.GetIngestRecord().GetOffsetId(); got != 1 {
		t.Fatalf("last physical offset: want 1, got %d", got)
	}
	rpc2.ack(1)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, replayed); err != nil {
		t.Fatalf("replayed WaitForOffset: %v", err)
	}
	if err := cs.WaitForOffset(ctx, last); err != nil {
		t.Fatalf("last WaitForOffset: %v", err)
	}
}

func TestCoreStreamImmediateEOFExhaustsRecovery(t *testing.T) {
	rpcs := []*fakeRPC{newFakeRPC(), newFakeRPC(), newFakeRPC(), newFakeRPC()}
	for _, rpc := range rpcs {
		rpc.close()
	}
	fo := newFakeOpener(rpcs...)
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	// The first open, then RecoveryRetries+1 reconnects: the lost stream that
	// starts recovery doesn't spend a retry. Opens that make no progress
	// don't reset the budget, so recovery still runs out.
	if got := fo.openCount(); got != 4 {
		t.Fatalf("want 4 Open attempts, got %d", got)
	}
}

// The extra reconnect after a lost stream must not overflow a RecoveryRetries
// of math.MaxInt, which callers use to retry indefinitely.
func TestCoreStreamMaxRecoveryRetriesKeepsReconnecting(t *testing.T) {
	rpc := newFakeRPC()
	rpc.close()
	// One stream opens and ends; every reconnect then fails to open.
	fo := newFakeOpener(rpc)
	cfg := testConfig()
	cfg.RecoveryRetries = math.MaxInt
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, func() bool { return fo.openCount() >= 4 || cs.IsClosed() }, 5*time.Second)
	if cs.IsClosed() {
		t.Fatalf("stream gave up after %d Open attempts with RecoveryRetries = MaxInt", fo.openCount())
	}
}

// Matches the Rust core's gRPC recovery (rust/sdk/src/stream/grpc/supervisor.rs):
// once an established stream is lost, recovery makes RecoveryRetries+1
// reconnect attempts, each after a backoff, before it gives up.
func TestCoreStreamRecoveryAfterLostStreamGetsRetriesPlusOneReconnects(t *testing.T) {
	rpc := newFakeRPC()
	rpc.close()
	// One stream opens and ends; every reconnect then fails to open.
	fo := newFakeOpener(rpc)
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := fo.openCount(); got != 1+cfg.RecoveryRetries+1 {
		t.Fatalf("want %d Open attempts, got %d", 1+cfg.RecoveryRetries+1, got)
	}
}

func TestCoreStreamRecoveryWaitsJitteredBaseBeforeEachReconnect(t *testing.T) {
	rpcs := []*fakeRPC{newFakeRPC(), newFakeRPC(), newFakeRPC(), newFakeRPC(), newFakeRPC()}
	for _, rpc := range rpcs {
		rpc.close()
	}
	fo := newFakeOpener(rpcs...)
	cfg := testConfig()
	cfg.RecoveryRetries = 3
	cfg.RecoveryBackoff = 20 * time.Millisecond
	start := time.Now()
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, 5*time.Second)
	elapsed := time.Since(start)
	// The first open, then RecoveryRetries+1 reconnects.
	if got := fo.openCount(); got != 5 {
		t.Fatalf("want 5 Open attempts, got %d", got)
	}
	// Four waits, each at least the 20ms base: 80ms in total.
	if elapsed < 80*time.Millisecond {
		t.Fatalf("four retries from a 20ms base must each wait the base, took %v", elapsed)
	}
}

func TestCoreStreamStableIdleConnectionResetsRecovery(t *testing.T) {
	rpc1 := newFakeRPC()
	rpc1.close()
	rpc2 := newFakeRPC()
	rpc3 := newFakeRPC()
	fo := newFakeOpener(rpc1, rpc2, rpc3)
	cfg := testConfig()
	cfg.RecoveryRetries = 1
	cfg.RecoveryBackoff = time.Millisecond
	cfg.RecoveryResetAfter = 25 * time.Millisecond
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, func() bool { return fo.openCount() == 2 }, time.Second)
	time.Sleep(50 * time.Millisecond)
	rpc2.close()
	waitCondition(t, func() bool { return fo.openCount() == 3 }, time.Second)
}

func TestCoreStreamDefersAckUntilSendSucceeds(t *testing.T) {
	rpc := newControlledSendRPC()
	cs := newCoreForTest(testParams(), testConfig(), &controlledSendOpener{rpc}, nil)
	t.Cleanup(func() { cs.Close() })

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	<-rpc.started
	rpc.ack(offset)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := cs.WaitForOffset(ctx, offset); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ack completed before Send: %v", err)
	}

	rpc.result <- nil
	<-rpc.sends
	rpc.close()
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, offset); err != nil {
		t.Fatalf("deferred ack after Send and EOF: %v", err)
	}
}

func TestCoreStreamReusesSendCompletionSignal(t *testing.T) {
	rpc := newControlledSendRPC()
	cs := newCoreForTest(testParams(), testConfig(), &controlledSendOpener{rpc}, nil)
	t.Cleanup(func() { cs.Close() })

	first, err := cs.Ingest(context.Background(), []byte(`{"first":true}`))
	if err != nil {
		t.Fatalf("first Ingest: %v", err)
	}
	second, err := cs.Ingest(context.Background(), []byte(`{"second":true}`))
	if err != nil {
		t.Fatalf("second Ingest: %v", err)
	}
	select {
	case <-rpc.started:
	case <-time.After(time.Second):
		t.Fatal("first Send did not start")
	}
	rpc.ack(0)
	rpc.result <- nil
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)

	rpc.result <- nil
	waitCondition(t, func() bool { return len(rpc.sends) == 2 }, time.Second)
	for range 2 {
		<-rpc.sends
	}
	rpc.ack(1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, second); err != nil {
		t.Fatalf("second WaitForOffset: %v", err)
	}
	if err := cs.WaitForOffset(ctx, first); err != nil {
		t.Fatalf("first WaitForOffset: %v", err)
	}
}

func TestCoreStreamRecvPumpStaysOutstandingDuringClassification(t *testing.T) {
	rpc := newScriptedRPC()
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseModel := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseModel()
	model := &blockingAckModel{entered: make(chan struct{}), release: release}
	cs := NewCoreStream[encodedMsg, ephemeralResp](
		context.Background(),
		testParams(),
		testConfig(),
		&scriptedOpener{rpc: rpc},
		jsonEncoder{},
		model,
		nil,
	)
	t.Cleanup(func() { cs.Close() })

	select {
	case call := <-rpc.recvStarted:
		if call != 1 {
			t.Fatalf("first Recv call = %d", call)
		}
	case <-time.After(time.Second):
		t.Fatal("first Recv did not start")
	}
	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	rpc.ack(0)
	select {
	case <-model.entered:
	case <-time.After(time.Second):
		t.Fatal("ack classification did not start")
	}
	select {
	case call := <-rpc.recvStarted:
		if call != 2 {
			t.Fatalf("next Recv call = %d, want 2", call)
		}
	case <-time.After(time.Second):
		t.Fatal("next Recv was not outstanding during classification")
	}
	releaseModel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, offset); err != nil {
		t.Fatalf("WaitForOffset: %v", err)
	}
}

func TestCoreStreamReceiverFailureWinsWhileSendIsBlocked(t *testing.T) {
	tests := []struct {
		name       string
		fail       func(*blockedSendTerminalRPC)
		wantText   string
		wantCode   codes.Code
		wantAuthIn int64
	}{
		{
			name: "authentication rejection",
			fail: func(rpc *blockedSendTerminalRPC) {
				rpc.recvErr <- status.Error(codes.Unauthenticated, "expired credentials")
			},
			wantText:   "expired credentials",
			wantCode:   codes.Unauthenticated,
			wantAuthIn: 1,
		},
		{
			name:     "malformed response",
			fail:     func(rpc *blockedSendTerminalRPC) { rpc.malformedAck() },
			wantText: "unusable server response",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			provider := &countingHeadersProvider{}
			params := testParams()
			params.HeadersProvider = provider
			rpc := newBlockedSendTerminalRPC()
			cfg := testConfig()
			cfg.Recovery = RecoveryDisabled
			cs := newCoreForTest(params, cfg, &blockedSendTerminalOpener{rpc: rpc}, nil)

			if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
				t.Fatalf("Ingest: %v", err)
			}
			select {
			case <-rpc.started:
			case <-time.After(time.Second):
				t.Fatal("Send did not block")
			}
			tc.fail(rpc)

			waitCondition(t, cs.IsClosed, time.Second)
			err := cs.terminalErr()
			if err == nil || !strings.Contains(err.Error(), tc.wantText) {
				t.Fatalf("terminal error = %v, want %q", err, tc.wantText)
			}
			if tc.wantCode != codes.OK && status.Code(err) != tc.wantCode {
				t.Fatalf("status code = %v, want %v", status.Code(err), tc.wantCode)
			}
			if got := provider.invalidations.Load(); got != tc.wantAuthIn {
				t.Fatalf("Invalidate calls = %d, want %d", got, tc.wantAuthIn)
			}
			cs.Close()
		})
	}
}

func TestCoreStreamDefersTranslatedAckAfterReconnect(t *testing.T) {
	firstRPC := newFakeRPC()
	secondRPC := newControlledSendRPC()
	opener := &reconnectControlledOpener{first: firstRPC, second: secondRPC}
	cfg := testConfig()
	cfg.RecoveryRetries = 1
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	first, err := cs.Ingest(context.Background(), []byte(`{"first":true}`))
	if err != nil {
		t.Fatalf("first Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(firstRPC.sends) == 1 }, time.Second)
	<-firstRPC.sends
	firstRPC.ack(0)
	if err := cs.WaitForOffset(context.Background(), first); err != nil {
		t.Fatalf("first WaitForOffset: %v", err)
	}

	replayed, err := cs.Ingest(context.Background(), []byte(`{"replayed":true}`))
	if err != nil {
		t.Fatalf("second Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(firstRPC.sends) == 1 }, time.Second)
	<-firstRPC.sends
	firstRPC.close()
	<-secondRPC.started
	secondRPC.ack(0)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := cs.WaitForOffset(ctx, replayed); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("translated ack completed before Send: %v", err)
	}

	secondRPC.result <- nil
	sent := <-secondRPC.sends
	if got := sent.GetIngestRecord().GetOffsetId(); got != 0 {
		t.Fatalf("replayed physical offset: want 0, got %d", got)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, replayed); err != nil {
		t.Fatalf("translated deferred ack: %v", err)
	}
}

func TestCoreStreamRejectsAckWhenSendFails(t *testing.T) {
	rpc := newControlledSendRPC()
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(testParams(), cfg, &controlledSendOpener{rpc}, nil)
	t.Cleanup(func() { cs.Close() })

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	<-rpc.started
	rpc.ack(offset)
	rpc.result <- errors.New("send failed")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, offset); err == nil {
		t.Fatal("ack from failed Send established durability")
	}
}

// TestCoreStreamRecoversAfterAckDuringFailedSend covers a server that
// acknowledges a record while the client's Send for it is still outstanding and
// then aborts the stream. The unusable acknowledgment must be discarded and the
// retryable send failure must drive recovery: the core does not know how much of
// that Send reached the server, which is not a server protocol violation.
func TestCoreStreamRecoversAfterAckDuringFailedSend(t *testing.T) {
	blocked := newControlledSendRPC()
	replay := newFakeRPC()
	opener := &mixedOpener{streams: []wireStream[encodedMsg, ephemeralResp]{
		transport.NewFakeStreamForTesting(blocked),
		transport.NewFakeStreamForTesting(replay),
	}}

	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Terminate() })

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	<-blocked.started
	blocked.ack(offset)
	blocked.result <- errors.New("send failed")

	// The record was never confirmed submitted, so it must be replayed rather
	// than the stream dying with a non-retryable protocol error.
	waitCondition(t, func() bool { return len(replay.sends) > 0 }, 3*time.Second)
	replay.ack(0)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, offset); err != nil {
		t.Fatalf("WaitForOffset after recovery: %v (terminal=%v)", err, cs.terminalErr())
	}
}

// mixedOpener hands out pre-built connections of differing fake types in order.
type mixedOpener struct {
	mu      sync.Mutex
	streams []wireStream[encodedMsg, ephemeralResp]
	idx     int
}

func (o *mixedOpener) Open(
	context.Context, transport.StreamParams,
) (wireStream[encodedMsg, ephemeralResp], error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.idx >= len(o.streams) {
		return nil, fmt.Errorf("mixedOpener: no connection left")
	}
	stream := o.streams[o.idx]
	o.idx++
	return stream, nil
}

// TestCoreStreamMalformedAckTearsDownAndRecovers verifies that an
// uninterpretable server response (an ack missing its offset) tears the stream
// down instead of being silently ignored, and the supervisor reconnects.
func TestCoreStreamMalformedAckTearsDownAndRecovers(t *testing.T) {
	rpc1 := newFakeRPC()
	rpc2 := newFakeRPC()
	fo := newFakeOpener(rpc1, rpc2)

	cfg := testConfig()
	cfg.RecoveryRetries = 1
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	off, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	// Wait for the send to land on rpc1, then feed a malformed ack. The receiver
	// must fail the stream, so the supervisor recovers to rpc2 and re-sends.
	waitCondition(t, func() bool { return len(rpc1.sends) > 0 }, time.Second)
	rpc1.malformedAck()

	waitCondition(t, func() bool { return len(rpc2.sends) > 0 }, 2*time.Second)
	<-rpc2.sends
	rpc2.ack(off)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, off); err != nil {
		t.Fatalf("WaitForOffset after recovery: %v", err)
	}
}

// TestCoreStreamIngestOnClosedStreamErrors verifies that Ingest on a cleanly
// closed stream returns (-1, err), matching the original Go SDK.
func TestCoreStreamIngestOnClosedStreamErrors(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))
	cs.Close()

	off, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err == nil {
		t.Fatal("want error from Ingest on closed stream, got nil")
	}
	if off != -1 {
		t.Fatalf("closed Ingest offset = %d, want -1", off)
	}
}

// TestCoreStreamFailedIngestDoesNotAdvanceFlushTarget verifies that a
// ctx-cancelled Ingest does not leave a gap that blocks Flush forever.
func TestCoreStreamFailedIngestDoesNotAdvanceFlushTarget(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))

	// First Ingest succeeds.
	off, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("first Ingest: %v", err)
	}

	// Second Ingest fails (cancelled context) — must not consume an offset.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = cs.Ingest(cancelledCtx, []byte(`{}`))
	if err == nil {
		t.Fatal("want error from cancelled Ingest, got nil")
	}

	// Ack the first offset and flush — must not block waiting for offset 1.
	waitCondition(t, func() bool { return len(rpc.sends) > 0 }, time.Second)
	<-rpc.sends
	rpc.ack(off)

	ctx, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := cs.Flush(ctx); err != nil {
		t.Fatalf("Flush blocked on gap from failed Ingest: %v", err)
	}
}

// TestCoreStreamCloseUnblocksEnqueueAtCapacity verifies that a caller blocked
// in Ingest (buffer at capacity) unblocks when the stream is closed, rather
// than hanging forever on the semaphore.
func TestCoreStreamCloseUnblocksEnqueueAtCapacity(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.MaxInflight = 1
	cfg.FlushTimeout = 25 * time.Millisecond
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	t.Cleanup(func() { cs.Close() })

	// Fill the single slot.
	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("first Ingest: %v", err)
	}

	// A second Ingest should block; close the stream from another goroutine.
	errCh := make(chan error, 1)
	go func() {
		_, err := cs.Ingest(context.Background(), []byte(`{}`))
		errCh <- err
	}()

	time.Sleep(20 * time.Millisecond)
	cs.Close()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("want error from blocked Ingest after Close, got nil")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Ingest did not unblock after Close")
	}
}

func TestCoreStreamByteBackpressureResumesAfterAck(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	record := []byte(`{"value":1}`)
	cfg.MaxInflight = 2
	cfg.MaxBufferedPayloadBytes = jsonEncoder{}.retainedSize(len(record), 1)
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	t.Cleanup(func() { cs.Close() })

	first, err := cs.Ingest(context.Background(), record)
	if err != nil {
		t.Fatalf("first Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends

	secondResult := make(chan struct {
		offset int64
		err    error
	}, 1)
	go func() {
		offset, ingestErr := cs.Ingest(context.Background(), record)
		secondResult <- struct {
			offset int64
			err    error
		}{offset: offset, err: ingestErr}
	}()
	waitCondition(t, func() bool { return cs.buf.waiterCount() == 1 }, time.Second)

	rpc.ack(first)
	var second int64
	select {
	case result := <-secondResult:
		if result.err != nil {
			t.Fatalf("second Ingest: %v", result.err)
		}
		second = result.offset
	case <-time.After(time.Second):
		t.Fatal("second Ingest did not resume after ack released byte capacity")
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	rpc.ack(second)
}

func TestCoreStreamGetUnackedWithoutCallback(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)

	records := [][]byte{[]byte(`{"first":1}`), []byte(`{"second":2}`)}
	for _, record := range records {
		if _, err := cs.Ingest(context.Background(), record); err != nil {
			t.Fatalf("Ingest(%q): %v", record, err)
		}
	}
	waitCondition(t, func() bool { return len(rpc.sends) == len(records) }, time.Second)
	rpc.malformedAck()

	waitCondition(t, cs.IsClosed, 2*time.Second)
	unacked, err := cs.GetUnacked()
	if err != nil {
		t.Fatalf("GetUnacked: %v", err)
	}
	if len(unacked) != len(records) {
		t.Fatalf("GetUnacked returned %d records, want %d", len(unacked), len(records))
	}
	for i := range records {
		if !bytes.Equal(unacked[i], records[i]) {
			t.Fatalf("GetUnacked[%d] = %q, want %q", i, unacked[i], records[i])
		}
	}
}

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "validation", err: wrapValidation(errors.New("invalid")), want: false},
		{name: "closed", err: errClosed, want: false},
		{name: "classified retryable", err: fmt.Errorf("wrapped: %w", &classifiedError{retryable: true}), want: true},
		{name: "classified terminal", err: &classifiedError{retryable: false}, want: false},
		// An acknowledgment the submitted ranges cannot support is a protocol
		// violation: reconnecting would replay into the same disagreement.
		{
			name: "invalid acknowledgment",
			err:  &invalidAcknowledgment{cause: errors.New("ack of 9 units")},
			want: false,
		},
		{
			name: "invalid acknowledgment when wrapped",
			err:  fmt.Errorf("recv: %w", &invalidAcknowledgment{cause: errors.New("bad ack")}),
			want: false,
		},
		{name: "open budget", err: &openBudgetExceeded{cause: context.DeadlineExceeded}, want: true},
		{name: "context deadline", err: context.DeadlineExceeded, want: false},
		{name: "ordinary transport", err: errors.New("connection reset"), want: true},
		{name: "status invalid argument", err: status.Error(codes.InvalidArgument, "bad"), want: false},
		{name: "status unauthenticated", err: status.Error(codes.Unauthenticated, "auth"), want: false},
		{name: "status permission denied", err: status.Error(codes.PermissionDenied, "denied"), want: false},
		{name: "status out of range", err: status.Error(codes.OutOfRange, "range"), want: false},
		{name: "status unimplemented", err: status.Error(codes.Unimplemented, "nope"), want: false},
		{name: "status not found", err: status.Error(codes.NotFound, "gone"), want: false},
		{name: "status wrapped invalid argument", err: fmt.Errorf("recv: %w", status.Error(codes.InvalidArgument, "bad")), want: false},
		{name: "status unavailable", err: status.Error(codes.Unavailable, "try later"), want: true},
		// Terminal here and in the Rust core; pinned so that cannot change silently.
		{name: "status failed precondition", err: status.Error(codes.FailedPrecondition, "schema changed"), want: false},
		// A server-sent Canceled status is not the caller's context.Canceled.
		{name: "status canceled", err: status.Error(codes.Canceled, "server canceled"), want: true},
		{name: "status resource exhausted", err: status.Error(codes.ResourceExhausted, "throttled"), want: true},
		// The outermost self-classifying error outranks both the status code and any
		// classification beneath it, which is why runOnce must not wrap a cause that
		// is already known to be permanent. TestCoreStreamOpenTimeoutKeepsTerminalStatus
		// covers that for a terminal status and
		// TestCoreStreamOpenTimeoutKeepsNonRetryableClassification for an error that
		// carries no status at all.
		{name: "open budget outranks wrapped status", err: &openBudgetExceeded{
			cause: &openFailure{cause: status.Error(codes.InvalidArgument, "bad table")},
		}, want: true},
		{name: "open budget outranks wrapped classification", err: &openBudgetExceeded{
			cause: &openFailure{cause: &classifiedError{retryable: false}},
		}, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRetryable(tc.err); got != tc.want {
				t.Fatalf("isRetryable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestCoreStreamRetriesOpenTimeout(t *testing.T) {
	opener := &timeoutOpener{}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryTimeout = 10 * time.Millisecond
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.attempts.Load(); got != 3 {
		t.Fatalf("Open attempts = %d, want 3", got)
	}
	if got := opener.timedOut.Load(); got != 3 {
		t.Fatalf("OpenTimedOut calls = %d, want one per timed-out attempt", got)
	}
	if err := cs.terminalErr(); err == nil || !strings.Contains(err.Error(), "open budget exceeded") {
		t.Fatalf("terminal error = %v, want open budget exhaustion", err)
	}
}

// An Open that returns a permanent rejection just as its deadline expires must
// stay terminal. Wrapping it as openBudgetExceeded made it self-classify as
// retryable, so a bad table name burned the whole recovery budget.
func TestCoreStreamOpenTimeoutKeepsTerminalStatus(t *testing.T) {
	opener := &terminalTimeoutOpener{}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryTimeout = 10 * time.Millisecond
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.attempts.Load(); got != 1 {
		t.Fatalf("Open attempts = %d, want 1 (terminal status must not be retried)", got)
	}
	if got := opener.timedOut.Load(); got != 0 {
		t.Fatalf("OpenTimedOut calls = %d, want 0: a rejection must not discard the connection", got)
	}
	if err := cs.terminalErr(); err == nil ||
		!strings.Contains(err.Error(), "bad table name") {
		t.Fatalf("terminal error = %v, want the InvalidArgument rejection", err)
	}
}

// The same masking applies to a rejection that carries no gRPC status at all: an
// OAuth TokenError is codes.Unknown, so IsTerminalStatus cannot see it and the
// openBudgetExceeded wrapper outranked its own non-retryable classification,
// re-requesting a rejected credential for the whole recovery budget.
func TestCoreStreamOpenTimeoutKeepsNonRetryableClassification(t *testing.T) {
	opener := &classifiedTimeoutOpener{err: &classifiedError{retryable: false}}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryTimeout = 10 * time.Millisecond
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.attempts.Load(); got != 1 {
		t.Fatalf("Open attempts = %d, want 1 (a self-classified rejection must not be retried)", got)
	}
	if got := opener.timedOut.Load(); got != 0 {
		t.Fatalf("OpenTimedOut calls = %d, want 0: a rejection must not discard the connection", got)
	}
	err := cs.terminalErr()
	if err == nil || !strings.Contains(err.Error(), "classified error") {
		t.Fatalf("terminal error = %v, want the provider rejection", err)
	}
	if strings.Contains(err.Error(), "open budget exceeded") {
		t.Fatalf("terminal error = %v, want no budget wrapper over a classified rejection", err)
	}
}

// The converse must keep working: an error that reports itself non-retryable only
// because the open budget cut it short is the timeout openBudgetExceeded exists
// for, so it must still be retried rather than killing the stream on one slow
// token fetch.
func TestCoreStreamOpenTimeoutRetriesDeadlineClassifiedError(t *testing.T) {
	opener := &classifiedTimeoutOpener{err: &deadlineClassifiedError{}}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryTimeout = 10 * time.Millisecond
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.attempts.Load(); got != 3 {
		t.Fatalf("Open attempts = %d, want the initial attempt plus two retries", got)
	}
	if got := opener.timedOut.Load(); got != 3 {
		t.Fatalf("OpenTimedOut calls = %d, want one per timed-out attempt", got)
	}
	if err := cs.terminalErr(); err == nil ||
		!strings.Contains(err.Error(), "open budget exceeded") {
		t.Fatalf("terminal error = %v, want open budget exhaustion", err)
	}
}

func TestDeniesRetry(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "unclassified", err: errors.New("connection reset"), want: false},
		{name: "classified retryable", err: &classifiedError{retryable: true}, want: false},
		{name: "classified terminal", err: &classifiedError{retryable: false}, want: true},
		{
			name: "classified terminal when wrapped",
			err:  fmt.Errorf("open: %w", &classifiedError{retryable: false}),
			want: true,
		},
		// Non-retryable only because a deadline cut it short: still a timeout.
		{name: "classified deadline", err: &deadlineClassifiedError{}, want: false},
		{name: "bare deadline", err: context.DeadlineExceeded, want: false},
		{name: "status rejection carries no classification", err: status.Error(codes.InvalidArgument, "bad"), want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := deniesRetry(tc.err); got != tc.want {
				t.Fatalf("deniesRetry(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestCoreStreamOpenAuthRejectionInvalidatesOnce(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(params, cfg, &authRejectingOpener{}, nil)

	waitCondition(t, cs.IsClosed, time.Second)
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
}

func TestCoreStreamCloseRacingAuthRejectionStillInvalidates(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	opener := &cancelThenAuthOpener{started: make(chan struct{})}
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(params, cfg, opener, nil)

	select {
	case <-opener.started:
	case <-time.After(time.Second):
		t.Fatal("Open did not start")
	}
	if err := cs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
}

func TestCoreStreamCloseRacingLiveAuthRejectionStillInvalidates(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	stream := newAuthOnCloseStream()
	cs := newCoreForTest(
		params, testConfig(), &authOnCloseOpener{stream: stream}, nil,
	)

	select {
	case <-stream.recvStarted:
	case <-time.After(time.Second):
		t.Fatal("Recv did not start")
	}
	if err := cs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
}

func TestCoreStreamInitialAuthRejectionRefreshesOnce(t *testing.T) {
	for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
		t.Run(code.String(), func(t *testing.T) {
			provider := &countingHeadersProvider{}
			params := testParams()
			params.HeadersProvider = provider
			opener := &authRefreshOpener{
				rpc:        newFakeRPC(),
				rejections: 1,
				code:       code,
			}
			cfg := testConfig()
			cfg.Recovery = RecoveryEnabled
			cfg.RecoveryRetries = 3
			cfg.RecoveryBackoff = time.Millisecond
			cs := newCoreForTest(params, cfg, opener, nil)
			t.Cleanup(func() { cs.Close() })

			waitCondition(t, func() bool { return opener.openCount() == 2 }, time.Second)
			if cs.IsClosed() {
				t.Fatal("stream closed instead of retrying with refreshed credentials")
			}
			if got := provider.invalidations.Load(); got != 1 {
				t.Fatalf("Invalidate calls = %d, want 1", got)
			}
		})
	}
}

func TestCoreStreamSecondInitialAuthRejectionIsTerminal(t *testing.T) {
	for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
		t.Run(code.String(), func(t *testing.T) {
			provider := &countingHeadersProvider{}
			params := testParams()
			params.HeadersProvider = provider
			opener := &authRefreshOpener{
				rpc:        newFakeRPC(),
				rejections: 2,
				code:       code,
			}
			cfg := testConfig()
			cfg.Recovery = RecoveryEnabled
			cfg.RecoveryRetries = 3
			cfg.RecoveryBackoff = time.Millisecond
			cs := newCoreForTest(params, cfg, opener, nil)

			waitCondition(t, cs.IsClosed, time.Second)
			if got := opener.openCount(); got != 2 {
				t.Fatalf("Open attempts = %d, want 2", got)
			}
			if got := provider.invalidations.Load(); got != 2 {
				t.Fatalf("Invalidate calls = %d, want one per rejection", got)
			}
			cs.Close()
		})
	}
}

// The one-shot refresh retry does not depend on methods a provider has beyond
// HeadersProvider: a provider with a CanRefresh method gets the retry whatever
// the method returns, and the method is never called.
func TestCoreStreamInitialAuthRefreshIgnoresCanRefreshMethod(t *testing.T) {
	for _, canRefresh := range []bool{false, true} {
		for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
			t.Run(fmt.Sprintf("CanRefresh=%v/%v", canRefresh, code), func(t *testing.T) {
				provider := &canRefreshMethodProvider{canRefresh: canRefresh}
				params := testParams()
				params.HeadersProvider = provider
				opener := &authRefreshOpener{
					rpc:        newFakeRPC(),
					rejections: 1,
					code:       code,
				}
				cfg := testConfig()
				cfg.Recovery = RecoveryEnabled
				cfg.RecoveryRetries = 3
				cfg.RecoveryBackoff = time.Millisecond
				cs := newCoreForTest(params, cfg, opener, nil)
				t.Cleanup(func() { cs.Close() })

				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := cs.WaitReady(ctx); err != nil {
					t.Fatalf("WaitReady: %v, want the refreshed open to succeed", err)
				}
				if got := opener.openCount(); got != 2 {
					t.Fatalf("Open attempts = %d, want 2", got)
				}
				if got := provider.invalidations.Load(); got != 1 {
					t.Fatalf("Invalidate calls = %d, want 1", got)
				}
				if got := provider.canRefreshCalls.Load(); got != 0 {
					t.Fatalf("CanRefresh calls = %d, want 0", got)
				}
			})
		}
	}
}

func TestCoreStreamInitialAuthRefreshAfterTransientOpenFailure(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{err: errors.New("temporary connection failure")},
			{err: status.Error(codes.Unauthenticated, "stale credentials")},
			{rpc: newFakeRPC()},
		},
	}
	cfg := testConfig()
	cfg.RecoveryRetries = 3
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(params, cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, func() bool { return opener.openCount() == 3 }, time.Second)
	if cs.IsClosed() {
		t.Fatal("stream closed instead of trying refreshed credentials")
	}
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
}

func TestCoreStreamInitialAuthRefreshConsumesRetryBudget(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{err: status.Error(codes.Unauthenticated, "stale credentials")},
			{err: errors.New("first transient failure")},
			{err: errors.New("second transient failure")},
			{rpc: newFakeRPC()},
		},
	}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(params, cfg, opener, nil)

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.openCount(); got != 3 {
		t.Fatalf("Open attempts = %d, want initial attempt plus two retries", got)
	}
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
	cs.Close()
}

func TestCoreStreamAuthRejectionWithoutProviderIsTerminal(t *testing.T) {
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{err: status.Error(codes.Unauthenticated, "credentials rejected")},
			{rpc: newFakeRPC()},
		},
	}
	cfg := testConfig()
	cfg.RecoveryRetries = 3
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)

	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.openCount(); got != 1 {
		t.Fatalf("Open attempts = %d, want 1 without a refreshable provider", got)
	}
	cs.Close()
}

func TestCoreStreamAuthRejectionAfterPauseIsTerminal(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	rpc := newFakeRPC()
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{rpc: rpc},
			{err: status.Error(codes.Unauthenticated, "reconnect credentials rejected")},
			{rpc: newFakeRPC()},
		},
	}
	cfg := testConfig()
	cfg.RecoveryRetries = 3
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(params, cfg, opener, nil)

	waitCondition(t, func() bool { return opener.openCount() == 1 }, time.Second)
	rpc.closeSignal()
	waitCondition(t, cs.IsClosed, time.Second)
	if got := opener.openCount(); got != 2 {
		t.Fatalf("Open attempts = %d, want pause reconnect plus terminal auth rejection", got)
	}
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
	cs.Close()
}

func TestCoreStreamHeadersAuthRejectionInvalidatesOnce(t *testing.T) {
	provider := &countingHeadersProvider{
		getErr: status.Error(codes.PermissionDenied, "header credentials rejected"),
	}
	params := testParams()
	params.TableName = "  c.s.t  "
	params.HeadersProvider = provider
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(params, cfg, &headersResolvingOpener{}, nil)

	waitCondition(t, cs.IsClosed, time.Second)
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
	if got, _ := provider.lastGet.Load().(string); got != "c.s.t" {
		t.Fatalf("GetHeaders table = %q, want normalized table", got)
	}
	if got, _ := provider.lastInvalidate.Load().(string); got != "c.s.t" {
		t.Fatalf("Invalidate table = %q, want normalized table", got)
	}
}

func TestCoreStreamLiveAuthRejectionInvalidatesOnce(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	rpc := newTerminalRecvRPC()
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(params, cfg, &terminalRecvOpener{rpc: rpc}, nil)

	waitCondition(t, func() bool { return !cs.IsClosed() }, time.Second)
	rpc.recvErr <- status.Error(codes.Unauthenticated, "expired credentials")
	waitCondition(t, cs.IsClosed, time.Second)
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
}

// gRPC reports a server-side abort to Send as an opaque io.EOF and puts the real
// status on Recv. Taking the send error as the cause and discarding the receiver's
// result made a permanent rejection look like a generic disconnect: the stream
// reconnected with rejected credentials and resent the records.
func TestCoreStreamSendEOFYieldsToReceiverStatus(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	rpc := newEOFSendRPC()
	opener := &eofSendOpener{rpc: rpc}
	cfg := testConfig()
	cfg.RecoveryRetries = 3
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(params, cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	// Recv stays parked until the status below, so the sender's io.EOF is
	// necessarily the cause that ends the run — the case that used to be misread.
	select {
	case <-rpc.sendStarted:
	case <-time.After(time.Second):
		t.Fatal("Send did not run")
	}
	rpc.recvErr <- status.Error(codes.Unauthenticated, "credentials rejected")

	waitCondition(t, cs.IsClosed, 2*time.Second)
	err := cs.terminalErr()
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("terminal error = %v, want the Unauthenticated status rather than the send EOF", err)
	}
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
	if got := opener.opens.Load(); got != 1 {
		t.Fatalf("Open attempts = %d, want no reconnect after a permanent rejection", got)
	}
}

func TestCoreStreamLiveAuthRejectionIsTerminalEvenWithRecoveryEnabled(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	rpc := newTerminalRecvRPC()
	opener := &terminalRecvCountingOpener{rpc: rpc}
	cfg := testConfig()
	cfg.Recovery = RecoveryEnabled
	cfg.RecoveryRetries = 3
	cs := newCoreForTest(params, cfg, opener, nil)

	waitCondition(t, func() bool { return opener.attempts.Load() == 1 }, time.Second)
	rpc.recvErr <- status.Error(codes.Unauthenticated, "expired credentials")
	waitCondition(t, cs.IsClosed, time.Second)
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
	if got := opener.attempts.Load(); got != 1 {
		t.Fatalf("unexpected recovery attempt count = %d, want 1", got)
	}
}

func TestCoreStreamIngestBatch(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))

	off, err := cs.IngestBatch(context.Background(), [][]byte{[]byte(`{"a":1}`), []byte(`{"b":2}`)})
	if err != nil {
		t.Fatalf("IngestBatch: %v", err)
	}
	if off != 0 {
		t.Fatalf("want offset 0 for the batch, got %d", off)
	}

	waitCondition(t, func() bool { return len(rpc.sends) > 0 }, time.Second)
	sent := <-rpc.sends
	ib := sent.GetIngestRecordBatch()
	if ib == nil {
		t.Fatal("want an IngestRecordBatch on the wire, got a single-record message")
	}
	if got := len(ib.GetJsonBatch().GetRecords()); got != 2 {
		t.Fatalf("want 2 records in the batch, got %d", got)
	}
	rpc.ack(off)

	if err := cs.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

func TestCoreStreamEmptyBatchRecordsConsumeBufferedByteBudget(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBufferedPayloadBytes = 1024
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(newFakeRPC()), nil)
	t.Cleanup(func() { cs.Close() })

	records := make([][]byte, 100)
	if _, err := cs.IngestBatch(context.Background(), records); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("IngestBatch error = %v, want ErrPayloadTooLarge", err)
	}
	if items, bytes := cs.buf.usage(); items != 0 || bytes != 0 {
		t.Fatalf("buffer usage after rejection = (%d, %d), want (0, 0)", items, bytes)
	}
}

func TestCoreStreamIngestBatchEmptyIsNoOp(t *testing.T) {
	rpc := newFakeRPC()
	cs := newTestStream(t, newFakeOpener(rpc))

	offset, err := cs.IngestBatch(context.Background(), nil)
	if err != nil {
		t.Fatalf("IngestBatch(nil): %v", err)
	}
	if offset != -1 {
		t.Fatalf("empty batch offset = %d, want -1 sentinel", offset)
	}
	if len(rpc.sends) != 0 {
		t.Fatalf("empty batch should not send, got %d sends", len(rpc.sends))
	}

	nextOffset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest after empty batch: %v", err)
	}
	if nextOffset != 0 {
		t.Fatalf("empty batch consumed offset; next offset = %d, want 0", nextOffset)
	}
}

func TestWatermarkAlreadyCancelledContextReturnsImmediately(t *testing.T) {
	w := newWatermark()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() { done <- w.waitFor(ctx, 0) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("waitFor missed context cancellation")
	}
}

func TestCoreStreamCloseUnblocksBlockedSend(t *testing.T) {
	rpc := newBlockedSendRPC()
	cfg := testConfig()
	cfg.DrainTimeout = 25 * time.Millisecond
	cfg.FlushTimeout = 25 * time.Millisecond
	cs := newCoreForTest(testParams(), cfg, &blockedSendOpener{rpc: rpc}, nil)

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	select {
	case <-rpc.sendStarted:
	case <-time.After(time.Second):
		t.Fatal("Send did not start")
	}

	done := make(chan struct{})
	go func() {
		cs.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Close hung behind blocked Send")
	}
}

// A waiter on an offset the stream will never reach must be woken by Close with
// errWatermarkClosed. FlushTimeout stays long on purpose: if the wait could time
// out on its own, the test would pass without the wakeup happening at all.
func TestCoreStreamCloseWakesOffsetWaiters(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.FlushTimeout = 30 * time.Second
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	// Ack what was ingested so Close's own flush completes and cannot be the
	// thing that fails the watermark: only the clean-close path is left.
	rpc.ack(offset)
	waitCondition(t, func() bool { return cs.wm.current() == offset }, time.Second)

	waitDone := make(chan error, 1)
	go func() {
		// One past the close boundary, so the target is unreachable by design.
		waitDone <- cs.WaitForOffset(context.Background(), offset+1)
	}()
	cs.Close()

	select {
	case err := <-waitDone:
		if !errors.Is(err, errWatermarkClosed) {
			t.Fatalf("WaitForOffset = %v, want errWatermarkClosed", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("WaitForOffset remained blocked after Close")
	}
}

func TestCoreStreamAckCallbackCanClose(t *testing.T) {
	rpc := newFakeRPC()
	callbackDone := make(chan struct{})
	var cs *testStream
	cb := &callbackFuncs{
		onAck: func(int64) {
			cs.Close()
			close(callbackDone)
		},
	}
	cs = newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), cb)

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	rpc.ack(offset)

	select {
	case <-callbackDone:
	case <-time.After(time.Second):
		t.Fatal("OnAck calling Close deadlocked")
	}
}

func TestCoreStreamCloseReportsAbandonedOffsets(t *testing.T) {
	rpc := newFakeRPC()
	cb := &recordingCallback{}
	cfg := testConfig()
	cfg.FlushTimeout = 25 * time.Millisecond
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), cb)

	record := []byte(`{"retained":true}`)
	offset, err := cs.Ingest(context.Background(), record)
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	cs.Close()
	waitCondition(t, func() bool { return len(cb.errorOffsets()) == 1 }, time.Second)
	if got := cb.errorOffsets()[0]; got != offset {
		t.Fatalf("want OnError offset %d, got %d", offset, got)
	}
	unacked, err := cs.GetUnacked()
	if err != nil {
		t.Fatalf("GetUnacked: %v", err)
	}
	if len(unacked) != 1 || !bytes.Equal(unacked[0], record) {
		t.Fatalf("callback drain lost GetUnacked payload: %q", unacked)
	}
}

func TestCoreStreamErrorCallbackCanClose(t *testing.T) {
	rpc := newFakeRPC()
	callbackDone := make(chan struct{})
	var cs *testStream
	cb := &callbackFuncs{
		onError: func(int64, error) {
			cs.Close()
			close(callbackDone)
		},
	}
	cfg := testConfig()
	cfg.FlushTimeout = 25 * time.Millisecond
	cs = newCoreForTest(testParams(), cfg, newFakeOpener(rpc), cb)
	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)

	closeDone := make(chan struct{})
	go func() {
		cs.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close blocked while dispatching OnError")
	}
	select {
	case <-callbackDone:
	case <-time.After(time.Second):
		t.Fatal("OnError calling Close deadlocked")
	}
}

func TestCoreStreamRejectsAckBeyondInFlight(t *testing.T) {
	rpc1 := newFakeRPC()
	rpc2 := newFakeRPC()
	cfg := testConfig()
	cfg.RecoveryRetries = 1
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc1, rpc2), nil)
	t.Cleanup(func() { cs.Close() })

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc1.sends) == 1 }, time.Second)
	<-rpc1.sends
	rpc1.ack(offset + 100)

	waitCondition(t, func() bool { return len(rpc2.sends) == 1 }, time.Second)
	<-rpc2.sends
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := cs.WaitForOffset(shortCtx, offset); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("future ack falsely advanced durability watermark: %v", err)
	}

	rpc2.ack(offset)
	ctx, cancelWait := context.WithTimeout(context.Background(), time.Second)
	defer cancelWait()
	if err := cs.WaitForOffset(ctx, offset); err != nil {
		t.Fatalf("WaitForOffset after valid ack: %v", err)
	}
}

func TestCoreStreamCumulativeAckDispatchesEveryOffset(t *testing.T) {
	rpc := newFakeRPC()
	cb := &recordingCallback{}
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), cb)
	t.Cleanup(func() { cs.Close() })

	for range 3 {
		if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
			t.Fatalf("Ingest: %v", err)
		}
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 3 }, time.Second)
	for range 3 {
		<-rpc.sends
	}
	rpc.ack(2)
	waitCondition(t, func() bool { return len(cb.ackOffsets()) == 3 }, time.Second)
	for i, got := range cb.ackOffsets() {
		if got != int64(i) {
			t.Fatalf("callback %d: want offset %d, got %d", i, i, got)
		}
	}
}

func TestCoreStreamCallbacksPreserveAckThenErrorOrder(t *testing.T) {
	events := make(chan string, 4)
	cb := &callbackFuncs{
		onAck: func(offset int64) {
			events <- fmt.Sprintf("ack:%d", offset)
		},
		onError: func(offset int64, _ error) {
			events <- fmt.Sprintf("error:%d", offset)
		},
	}
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), cb)

	for range 4 {
		if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
			t.Fatalf("Ingest: %v", err)
		}
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 4 }, time.Second)
	for range 4 {
		<-rpc.sends
	}
	rpc.ack(1)
	rpc.malformedAck()
	waitCondition(t, cs.IsClosed, time.Second)

	var got []string
	for range 4 {
		select {
		case event := <-events:
			got = append(got, event)
		case <-time.After(time.Second):
			t.Fatalf("callback events = %v, want four events", got)
		}
	}
	want := []string{"ack:0", "ack:1", "error:2", "error:3"}
	if !slices.Equal(got, want) {
		t.Fatalf("callback events = %v, want %v", got, want)
	}
}

func TestCallbackDispatcherDoesNotDropLargeAckRange(t *testing.T) {
	cb := &recordingCallback{}
	dispatcher := newCallbackDispatcher(cb, slog.New(slog.DiscardHandler), "test-stream")
	dispatcher.enqueueAcks(0, 2047)
	dispatcher.close()
	dispatcher.wait(time.Second)

	offsets := cb.ackOffsets()
	if len(offsets) != 2048 {
		t.Fatalf("want 2048 callbacks, got %d", len(offsets))
	}
	for i, offset := range offsets {
		if offset != int64(i) {
			t.Fatalf("callback %d: want offset %d, got %d", i, i, offset)
		}
	}
}

func TestCallbackDispatcherRecoversPanicAndContinues(t *testing.T) {
	delivered := make(chan int64, 1)
	panicPath := make(chan struct{}, 1)
	cb := &callbackFuncs{
		onAck: func(offset int64) {
			if offset == 0 {
				panicPath <- struct{}{}
				panic("callback failure")
			}
			delivered <- offset
		},
	}
	dispatcher := newCallbackDispatcher(cb, slog.New(slog.DiscardHandler), "test-stream")
	dispatcher.enqueueAcks(0, 1)
	dispatcher.close()
	dispatcher.wait(time.Second)

	select {
	case <-panicPath:
	default:
		t.Fatal("panicking callback was not invoked")
	}
	select {
	case got := <-delivered:
		if got != 1 {
			t.Fatalf("callback offset = %d, want 1", got)
		}
	default:
		t.Fatal("callback after panic was not delivered")
	}
}

func TestCallbackDispatcherWaitIsBounded(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	cb := &callbackFuncs{
		onAck: func(int64) {
			close(entered)
			<-release
		},
	}
	dispatcher := newCallbackDispatcher(cb, slog.New(slog.DiscardHandler), "test-stream")
	dispatcher.enqueueAcks(0, 0)
	<-entered

	var releaseOnce sync.Once
	releaseCallback := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCallback()
	shutdownDone := make(chan struct{})
	go func() {
		dispatcher.close()
		dispatcher.wait(20 * time.Millisecond)
		close(shutdownDone)
	}()
	select {
	case <-shutdownDone:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("wait did not honor its timeout")
	}
	releaseCallback()
	select {
	case <-dispatcher.done:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not finish after callback returned")
	}
}

func TestCoreStreamPauseDrainsLateAck(t *testing.T) {
	rpc := newFakeRPC()
	rpc2 := newFakeRPC()
	fo := newFakeOpener(rpc, rpc2)
	cfg := testConfig()
	cfg.StreamPausedMaxWait = durationPtr(200 * time.Millisecond)
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	rpc.closeSignalWithDuration(150 * time.Millisecond)
	rpc.ack(offset)

	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Millisecond)
	defer cancel()
	if err := cs.WaitForOffset(ctx, offset); err != nil {
		t.Fatalf("late ack was not drained during pause: %v", err)
	}
	waitCondition(t, func() bool { return fo.openCount() == 2 }, time.Second)
}

// An explicit zero StreamPausedMaxWait must reconnect immediately, ignoring the
// server-requested pause duration. A nil cap (the zero value) cannot express
// this, which is why the field is a pointer.
func TestCoreStreamPauseZeroCapReconnectsImmediately(t *testing.T) {
	rpc := newFakeRPC()
	rpc2 := newFakeRPC()
	fo := newFakeOpener(rpc, rpc2)
	cfg := testConfig()
	cfg.StreamPausedMaxWait = durationPtr(0) // explicit zero: don't honor the pause
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	// A record stays in flight (never acked) and the server asks for a long pause.
	// Without the explicit zero cap the supervisor would wait ~1h before reopening.
	rpc.closeSignalWithDuration(time.Hour)

	waitCondition(t, func() bool { return fo.openCount() == 2 }, time.Second)
	_ = offset
}

// StreamPausedMaxWait is an upper bound — min(cap, server duration) — so a pause
// carrying no duration must reconnect immediately rather than wait out the cap.
func TestCoreStreamPauseCapDoesNotExtendUnspecifiedDuration(t *testing.T) {
	rpc := newFakeRPC()
	fo := newFakeOpener(rpc, newFakeRPC())
	cfg := testConfig()
	cfg.StreamPausedMaxWait = durationPtr(time.Hour)
	cfg.FlushTimeout = 25 * time.Millisecond // the record is never acked
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	// A record stays in flight, so the pause is not short-circuited as idle.
	rpc.closeSignal() // no duration

	waitCondition(t, func() bool { return fo.openCount() == 2 }, time.Second)
}

func TestEffectivePauseWaitCapsWithoutExtending(t *testing.T) {
	hour := time.Hour
	tests := []struct {
		name    string
		maxWait *time.Duration
		server  time.Duration
		want    time.Duration
	}{
		{name: "no cap honors server", server: time.Minute, want: time.Minute},
		{name: "no cap unspecified", server: 0, want: 0},
		{name: "cap shortens server", maxWait: durationPtr(time.Second), server: time.Minute, want: time.Second},
		{name: "cap above server", maxWait: &hour, server: time.Minute, want: time.Minute},
		{name: "cap does not extend unspecified", maxWait: &hour, server: 0, want: 0},
		{name: "explicit zero cap", maxWait: durationPtr(0), server: time.Minute, want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cs := &testStream{cfg: Config{StreamPausedMaxWait: tc.maxWait}}
			if got := cs.effectivePauseWait(tc.server); got != tc.want {
				t.Fatalf("effectivePauseWait(%v) = %v, want %v", tc.server, got, tc.want)
			}
		})
	}
}

func TestCoreStreamCopiesPauseCap(t *testing.T) {
	rpc := newFakeRPC()
	rpc2 := newFakeRPC()
	fo := newFakeOpener(rpc, rpc2)
	pauseCap := time.Duration(0)
	cfg := testConfig()
	cfg.FlushTimeout = 25 * time.Millisecond
	cfg.StreamPausedMaxWait = &pauseCap
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	// Mutating the caller-owned config after construction must not affect the
	// live stream's explicit-zero pause cap.
	pauseCap = time.Hour

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	rpc.closeSignalWithDuration(time.Hour)

	waitCondition(t, func() bool { return fo.openCount() == 2 }, time.Second)
}

func TestCoreStreamPauseHonorsRecoveryDisabled(t *testing.T) {
	rpc := newFakeRPC()
	fo := newFakeOpener(rpc)
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cs := newCoreForTest(testParams(), cfg, fo, nil)

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	rpc.closeSignal()
	waitCondition(t, cs.IsClosed, time.Second)
	if got := fo.openCount(); got != 1 {
		t.Fatalf("RecoveryDisabled pause reopened stream %d times", got)
	}
}

func TestCoreStreamPauseRemainsStickyAcrossEOF(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cfg.StreamPausedMaxWait = durationPtr(time.Second)
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends

	rpc.closeSignalWithDuration(time.Second)
	rpc.close()
	waitCondition(t, cs.IsClosed, time.Second)
	if err := cs.terminalErr(); err == nil ||
		!strings.Contains(err.Error(), "server requested pause and recovery is disabled") {
		t.Fatalf("terminal error = %v, want recovery-disabled pause", err)
	}
}

func TestCoreStreamPauseDoesNotMaskReceiverFailure(t *testing.T) {
	tests := []struct {
		name      string
		queueFail func(*scriptedRPC)
		want      string
		wantCode  codes.Code
		wantErr   error
	}{
		{
			name:      "malformed response",
			queueFail: func(rpc *scriptedRPC) { rpc.malformed() },
			want:      "unusable server response",
		},
		{
			name: "auth rejection",
			queueFail: func(rpc *scriptedRPC) {
				rpc.fail(status.Error(codes.Unauthenticated, "expired credentials"))
			},
			want:     "expired credentials",
			wantCode: codes.Unauthenticated,
		},
		{
			name:      "transport error",
			queueFail: func(rpc *scriptedRPC) { rpc.fail(io.ErrUnexpectedEOF) },
			want:      "unexpected EOF",
			wantErr:   io.ErrUnexpectedEOF,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rpc := newScriptedRPC()
			cfg := testConfig()
			cfg.Recovery = RecoveryDisabled
			cs := newCoreForTest(testParams(), cfg, &scriptedOpener{rpc: rpc}, nil)

			if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
				t.Fatalf("Ingest: %v", err)
			}
			waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
			<-rpc.sends
			rpc.pause(time.Second)
			tc.queueFail(rpc)

			waitCondition(t, cs.IsClosed, time.Second)
			err := cs.terminalErr()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("terminal error = %v, want %q", err, tc.want)
			}
			var ps pauseSignal
			if errors.As(err, &ps) {
				t.Fatalf("terminal error = %v, want receiver failure rather than pause", err)
			}
			if tc.wantCode != codes.OK && status.Code(err) != tc.wantCode {
				t.Fatalf("status code = %v, want %v", status.Code(err), tc.wantCode)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("terminal error = %v, want errors.Is(%v)", err, tc.wantErr)
			}
		})
	}
}

func TestCoreStreamPauseOwnsConcurrentSendFailure(t *testing.T) {
	rpc := newControlledSendRPC()
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cfg.StreamPausedMaxWait = durationPtr(time.Second)
	cs := newCoreForTest(testParams(), cfg, &controlledSendOpener{rpc: rpc}, nil)

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	select {
	case <-rpc.started:
	case <-time.After(time.Second):
		t.Fatal("Send did not start")
	}
	rpc.closeSignalWithDuration(time.Second)
	select {
	case <-rpc.pauseRead:
	case <-time.After(time.Second):
		t.Fatal("pause response was not read")
	}
	// The receive pump hands the response to the receiver immediately after
	// Recv returns. Leave the send blocked long enough for the supervisor to
	// observe the buffered pause before releasing the transport failure.
	time.Sleep(10 * time.Millisecond)
	rpc.result <- io.ErrClosedPipe

	waitCondition(t, cs.IsClosed, time.Second)
	if err := cs.terminalErr(); err == nil ||
		!strings.Contains(err.Error(), "server requested pause and recovery is disabled") {
		t.Fatalf("terminal error = %v, want recovery-disabled pause", err)
	}
}

// Rotation waits for an outstanding Send instead of aborting it, so an ack that
// arrived while it was active still becomes durable and the record is not
// replayed.
func TestCoreStreamPauseAwaitsSlowSendAndKeepsAck(t *testing.T) {
	fo := &controlledThenPlainOpener{first: newControlledSendRPC(), second: newFakeRPC()}
	cfg := testConfig()
	// A generous budget so only the Send's timing decides the outcome.
	cfg.DrainTimeout = 2 * time.Second
	cfg.StreamPausedMaxWait = durationPtr(100 * time.Millisecond)
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	select {
	case <-fo.first.started:
	case <-time.After(time.Second):
		t.Fatal("Send did not start")
	}
	// Rotation and the ack both arrive while the Send is outstanding, so the ack
	// stays buffered until the Send reports what it submitted.
	fo.first.closeSignalWithDuration(100 * time.Millisecond)
	fo.first.ack(offset)
	select {
	case <-fo.first.pauseRead:
	case <-time.After(time.Second):
		t.Fatal("pause response was not read")
	}
	// Outlast the pause deadline, then let the Send succeed.
	time.Sleep(150 * time.Millisecond)
	fo.first.result <- nil

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, offset); err != nil {
		t.Fatalf("ack buffered during rotation was not applied: %v", err)
	}
	select {
	case <-fo.first.closeSent:
	case <-time.After(time.Second):
		t.Fatal("rotation did not half-close the request stream")
	}
	waitCondition(t, func() bool { return fo.openCount() == 2 }, time.Second)
	time.Sleep(50 * time.Millisecond)
	if got := len(fo.second.sends); got != 0 {
		t.Fatalf("replayed %d acknowledged records after rotation", got)
	}
}

// A Send that never returns cannot hold rotation open: teardown falls back to a
// bounded abort and the record is replayed.
func TestCoreStreamPauseStuckSendStaysBounded(t *testing.T) {
	tests := []struct {
		name   string
		before func(*controlledSendRPC)
	}{
		{name: "no buffered ack", before: func(*controlledSendRPC) {}},
		// A buffered ack makes the receiver pay the drain budget before
		// aborting; the ack is then unusable and the record replays.
		{name: "ack buffered mid send", before: func(rpc *controlledSendRPC) { rpc.ack(0) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fo := &controlledThenPlainOpener{
				first:  newControlledSendRPC(),
				second: newFakeRPC(),
			}
			cfg := testConfig()
			cfg.DrainTimeout = 100 * time.Millisecond
			cfg.StreamPausedMaxWait = durationPtr(0)
			cs := newCoreForTest(testParams(), cfg, fo, nil)
			t.Cleanup(func() { cs.Close() })

			if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
				t.Fatalf("Ingest: %v", err)
			}
			select {
			case <-fo.first.started:
			case <-time.After(time.Second):
				t.Fatal("Send did not start")
			}
			tc.before(fo.first)
			// The Send is never released, so only the drain budget ends rotation.
			fo.first.closeSignalWithDuration(time.Hour)

			select {
			case <-fo.first.aborted:
			case <-time.After(2 * time.Second):
				t.Fatal("stuck Send was not aborted after the drain budget")
			}
			waitCondition(t, func() bool { return len(fo.second.sends) == 1 }, 2*time.Second)
		})
	}
}

// A real receiver failure after a pause must not be reported as the pause: it has
// to surface to the caller and consume the recovery budget.
func TestCoreStreamReceiverErrorAfterPauseWins(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cfg.StreamPausedMaxWait = durationPtr(2 * time.Second)
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	t.Cleanup(func() { cs.Close() })

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends

	rpc.closeSignalWithDuration(2 * time.Second)
	rpc.malformedAck()

	waitCondition(t, cs.IsClosed, 3*time.Second)
	if err := cs.terminalErr(); err == nil ||
		!strings.Contains(err.Error(), "unusable server response") {
		t.Fatalf("terminal error = %v, want the protocol violation, not the pause", err)
	}
}

// The same masking also bypassed credential invalidation, so a rejected cached
// token could be reused indefinitely.
func TestCoreStreamAuthRejectionAfterPauseInvalidates(t *testing.T) {
	provider := &countingHeadersProvider{}
	params := testParams()
	params.HeadersProvider = provider
	rpc := newTerminalRecvRPC()
	cfg := testConfig()
	cfg.StreamPausedMaxWait = durationPtr(2 * time.Second)
	cs := newCoreForTest(params, cfg, &terminalRecvOpener{rpc: rpc}, nil)
	t.Cleanup(func() { cs.Close() })

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends

	// Let the pause be consumed before injecting the rejection, so Recv does not
	// pick between the two.
	rpc.closeSignalWithDuration(2 * time.Second)
	waitCondition(t, func() bool { return len(rpc.recvs) == 0 }, time.Second)
	rpc.recvErr <- status.Error(codes.Unauthenticated, "credentials rejected")

	waitCondition(t, cs.IsClosed, 2*time.Second)
	if got := provider.invalidations.Load(); got != 1 {
		t.Fatalf("Invalidate calls = %d, want 1", got)
	}
}

func TestCoreStreamPauseRecoveryPreservesAckMapping(t *testing.T) {
	rpc1 := newFakeRPC()
	rpc2 := newFakeRPC()
	fo := newFakeOpener(rpc1, rpc2)
	cb := &recordingCallback{}
	cfg := testConfig()
	cfg.StreamPausedMaxWait = durationPtr(30 * time.Millisecond)
	cs := newCoreForTest(testParams(), cfg, fo, cb)
	t.Cleanup(func() { cs.Close() })

	for i := range 3 {
		if _, err := cs.Ingest(context.Background(), fmt.Appendf(nil, `{"record":%d}`, i)); err != nil {
			t.Fatalf("Ingest %d: %v", i, err)
		}
	}
	waitCondition(t, func() bool { return len(rpc1.sends) == 3 }, time.Second)
	for range 3 {
		<-rpc1.sends
	}

	rpc1.closeSignalWithDuration(30 * time.Millisecond)
	rpc1.ack(0)
	waitCondition(t, func() bool { return cb.ackCount() == 1 }, time.Second)
	waitCondition(t, func() bool { return fo.openCount() == 2 }, time.Second)

	waitCondition(t, func() bool { return len(rpc2.sends) == 2 }, time.Second)
	firstReplay := <-rpc2.sends
	secondReplay := <-rpc2.sends
	if got := firstReplay.GetIngestRecord().GetOffsetId(); got != 0 {
		t.Fatalf("first replay physical offset = %d, want 0", got)
	}
	if got := secondReplay.GetIngestRecord().GetOffsetId(); got != 1 {
		t.Fatalf("second replay physical offset = %d, want 1", got)
	}
	rpc2.ack(1)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.WaitForOffset(ctx, 2); err != nil {
		t.Fatalf("WaitForOffset(2): %v", err)
	}
	waitCondition(t, func() bool { return cb.ackCount() == 3 }, time.Second)
	if got := cb.ackOffsets(); !slices.Equal(got, []int64{0, 1, 2}) {
		t.Fatalf("callback offsets = %v, want [0 1 2]", got)
	}
}

func TestCoreStreamIdlePauseHonorsDeadline(t *testing.T) {
	rpc1 := newScriptedRPC()
	rpc2 := newFakeRPC()
	fo := &streamSequenceOpener{streams: []wireStream[encodedMsg, ephemeralResp]{
		transport.NewFakeStreamForTesting(rpc1),
		transport.NewFakeStreamForTesting(rpc2),
	}}
	cs := newCoreForTest(testParams(), testConfig(), fo, nil)
	t.Cleanup(func() { cs.Close() })
	waitStarted := make(chan time.Time, 1)
	releaseWait := make(chan struct{})
	cs.pauseWait = func(ctx context.Context, deadline time.Time) bool {
		waitStarted <- deadline
		select {
		case <-releaseWait:
			return true
		case <-ctx.Done():
			return false
		}
	}

	waitCondition(t, func() bool { return fo.openCount() == 1 }, time.Second)
	rpc1.pause(time.Second)
	var deadline time.Time
	select {
	case deadline = <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("supervisor did not begin pause wait")
	}
	if time.Until(deadline) <= 0 {
		t.Fatalf("pause deadline %v is not in the future", deadline)
	}
	if got := fo.openCount(); got != 1 {
		t.Fatalf("reopened before pause deadline: %d opens", got)
	}
	close(releaseWait)
	waitCondition(t, func() bool { return fo.openCount() == 2 }, time.Second)
}

func TestCoreStreamCloseInterruptsPauseDeadline(t *testing.T) {
	rpc := newScriptedRPC()
	cs := newCoreForTest(testParams(), testConfig(), &scriptedOpener{rpc: rpc}, nil)

	rpc.pause(time.Hour)
	select {
	case <-rpc.aborted:
	case <-time.After(time.Second):
		t.Fatal("paused connection was not closed")
	}
	done := make(chan struct{})
	go func() {
		cs.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not interrupt pause deadline")
	}
}

func TestCoreStreamLackOfAckBudgetStartsWithFlight(t *testing.T) {
	rpc := newFakeRPC()
	fo := newFakeOpener(rpc)
	cfg := testConfig()
	cfg.LackOfAckTimeout = 200 * time.Millisecond
	cs := newCoreForTest(testParams(), cfg, fo, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, func() bool { return fo.openCount() == 1 }, time.Second)
	time.Sleep(175 * time.Millisecond)
	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	time.Sleep(50 * time.Millisecond)
	if cs.IsClosed() || fo.openCount() != 1 {
		t.Fatal("record inherited an almost-expired idle ack timer")
	}
	rpc.ack(offset)
}

// A cumulative ack legitimately repeats, so a stale one must not refresh the
// ack-silence budget: otherwise a server re-sending one offset could postpone
// recovery indefinitely while later offsets stay unacknowledged.
func TestCoreStreamStaleAckDoesNotPostponeLackOfAck(t *testing.T) {
	rpc := newGracefulFakeRPC()
	cfg := testConfig()
	cfg.Recovery = RecoveryDisabled
	cfg.LackOfAckTimeout = 150 * time.Millisecond
	cs := newCoreForTest(testParams(), cfg, &gracefulOpener{rpc: rpc}, nil)
	t.Cleanup(func() { cs.Close() })

	for range 3 {
		if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
			t.Fatalf("Ingest: %v", err)
		}
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 3 }, time.Second)
	for range 3 {
		<-rpc.sends
	}

	// Ack offset 0, then keep re-sending that same ack for longer than the wait
	// below, so the teardown cannot be an artifact of the acks stopping. Offsets 1
	// and 2 stay unacknowledged, so the budget must expire while acks still
	// arrive. ack is a no-op once the stream has torn down.
	rpc.ack(0)
	stopAcks := make(chan struct{})
	acksDone := make(chan struct{})
	go func() {
		defer close(acksDone)
		for {
			select {
			case <-stopAcks:
				return
			case <-time.After(20 * time.Millisecond):
				rpc.ack(0)
			}
		}
	}()
	t.Cleanup(func() {
		close(stopAcks)
		<-acksDone
	})

	waitCondition(t, cs.IsClosed, time.Second)
	if err := cs.terminalErr(); err == nil ||
		!strings.Contains(err.Error(), "no ack from server") {
		t.Fatalf("terminal error = %v, want lack-of-ack teardown", err)
	}
}

func TestCoreStreamRejectsOversizedPayloadWithoutConsumingOffset(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.MaxPayloadBytes = 64
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	t.Cleanup(func() { cs.Close() })

	if off, err := cs.Ingest(context.Background(), bytes.Repeat([]byte("x"), 65)); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("want ErrPayloadTooLarge for record, got %v", err)
	} else if off != -1 {
		t.Fatalf("oversized Ingest offset = %d, want -1", off)
	}
	if off, err := cs.IngestBatch(context.Background(), [][]byte{
		bytes.Repeat([]byte("x"), 40),
		bytes.Repeat([]byte("y"), 30),
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("want ErrPayloadTooLarge for batch, got %v", err)
	} else if off != -1 {
		t.Fatalf("oversized IngestBatch offset = %d, want -1", off)
	}
	cs.cfg.MaxBatchRecords = 1
	if off, err := cs.IngestBatch(context.Background(), [][]byte{
		[]byte(`{}`), []byte(`{}`),
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("want ErrPayloadTooLarge for batch record count, got %v", err)
	} else if off != -1 {
		t.Fatalf("oversized batch count offset = %d, want -1", off)
	}
	cs.cfg.MaxBatchRecords = DefaultMaxBatchRecords
	offset, err := cs.Ingest(context.Background(), []byte(`{}`))
	if err != nil {
		t.Fatalf("small Ingest: %v", err)
	}
	if offset != 0 {
		t.Fatalf("oversized inputs consumed offsets; small record got %d", offset)
	}

	wireCfg := testConfig()
	wireCfg.MaxPayloadBytes = len([]byte(`{}`))
	wireCS := newCoreForTest(testParams(), wireCfg, newFakeOpener(newFakeRPC()), nil)
	t.Cleanup(func() { wireCS.Close() })
	if _, err := wireCS.Ingest(context.Background(), []byte(`{}`)); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("want encoded wire-size rejection, got %v", err)
	}
	if items, bytes := wireCS.buf.usage(); items != 0 || bytes != 0 {
		t.Fatalf("buffer usage after rejection = (%d, %d), want (0, 0)", items, bytes)
	}
}

func TestCoreStreamPreservesExplicitBufferedByteLimit(t *testing.T) {
	cfg := testConfig()
	cfg.MaxPayloadBytes = 64
	cfg.MaxBufferedPayloadBytes = 1
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(newFakeRPC()), nil)
	t.Cleanup(func() { cs.Close() })

	if cs.cfg.MaxBufferedPayloadBytes != 1 {
		t.Fatalf("buffered byte limit = %d, want 1", cs.cfg.MaxBufferedPayloadBytes)
	}
	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("Ingest error = %v, want ErrPayloadTooLarge", err)
	}
}

func TestCoreStreamEncoderErrorReleasesCapacity(t *testing.T) {
	rpc := newFakeRPC()
	cfg := testConfig()
	cfg.MaxInflight = 1
	cs := NewCoreStream[encodedMsg, ephemeralResp](
		context.Background(),
		testParams(),
		cfg,
		newFakeOpener(rpc),
		failingEncoder{err: errors.New("encode failed")},
		offsetAckModel{},
		nil,
	)
	t.Cleanup(func() { cs.Close() })

	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err == nil {
		t.Fatal("Ingest succeeded with failing encoder")
	}
	if items, bytes := cs.buf.usage(); items != 0 || bytes != 0 {
		t.Fatalf("usage after encode error = (%d, %d), want (0, 0)", items, bytes)
	}
	// Capacity stays available even after repeated encode failures.
	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err == nil {
		t.Fatal("second Ingest unexpectedly succeeded with failing encoder")
	}
}

func TestCoreStreamAcceptsPayloadAndBatchAtLimits(t *testing.T) {
	t.Run("encoded payload", func(t *testing.T) {
		record := []byte(`{"at":"limit"}`)
		enc := jsonEncoder{}
		msg, err := enc.encode(record)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}

		rpc := newFakeRPC()
		cfg := testConfig()
		cfg.MaxPayloadBytes = enc.maxWireSize(msg)
		cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
		t.Cleanup(func() { cs.Close() })

		offset, err := cs.Ingest(context.Background(), record)
		if err != nil {
			t.Fatalf("Ingest at MaxPayloadBytes: %v", err)
		}
		waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
		<-rpc.sends
		rpc.ack(offset)
	})

	t.Run("batch count", func(t *testing.T) {
		rpc := newFakeRPC()
		cfg := testConfig()
		cfg.MaxBatchRecords = 2
		cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
		t.Cleanup(func() { cs.Close() })

		if _, err := cs.IngestBatch(
			context.Background(),
			[][]byte{[]byte(`{"first":1}`), []byte(`{"second":2}`)},
		); err != nil {
			t.Fatalf("IngestBatch at MaxBatchRecords: %v", err)
		}
	})
}

func TestCoreStreamLogicalOffsetExhaustion(t *testing.T) {
	rpc := newFakeRPC()
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), nil)
	t.Cleanup(func() { cs.Close() })

	cs.offsetMu.Lock()
	cs.nextOffset = math.MaxInt64
	cs.offsetMu.Unlock()

	offset, err := cs.Ingest(context.Background(), []byte(`{"last":true}`))
	if err != nil {
		t.Fatalf("last Ingest: %v", err)
	}
	if offset != math.MaxInt64 {
		t.Fatalf("last offset = %d, want MaxInt64", offset)
	}
	if _, err := cs.Ingest(context.Background(), []byte(`{"overflow":true}`)); !errors.Is(err, ErrOffsetExhausted) {
		t.Fatalf("post-exhaustion Ingest error = %v, want ErrOffsetExhausted", err)
	}
	if got := cs.lastEnqueued.Load(); got != math.MaxInt64 {
		t.Fatalf("lastEnqueued = %d, want MaxInt64", got)
	}

	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	<-rpc.sends
	rpc.ack(0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cs.Flush(ctx); err != nil {
		t.Fatalf("Flush at MaxInt64: %v", err)
	}
}

func TestCallbackDispatcherDoesNotCoalescePastMaxOffset(t *testing.T) {
	cb := &recordingCallback{}
	dispatcher := newCallbackDispatcher(cb, slog.New(slog.DiscardHandler), "test-stream")
	dispatcher.enqueueAcks(math.MaxInt64, math.MaxInt64)
	dispatcher.enqueueAcks(math.MinInt64, math.MinInt64)
	dispatcher.close()
	dispatcher.wait(time.Second)

	if got := cb.ackOffsets(); !slices.Equal(got, []int64{math.MaxInt64, math.MinInt64}) {
		t.Fatalf("callback offsets = %v", got)
	}
}

// failFirstOpen fails the first Open and then delegates to the wrapped opener.
type failFirstOpen struct {
	*fakeOpener
	failed bool
}

func (f *failFirstOpen) Open(ctx context.Context, p transport.StreamParams) (wireStream[encodedMsg, ephemeralResp], error) {
	if !f.failed {
		f.failed = true
		f.fakeOpener.mu.Lock()
		f.fakeOpener.attempts++
		f.fakeOpener.mu.Unlock()
		return nil, errors.New("open failed")
	}
	return f.fakeOpener.Open(ctx, p)
}

// A failed open before an established stream must not spend the budget of the
// stream lost afterwards: that run gets RecoveryRetries+1 reconnects, as in PureC.
func TestCoreStreamLostStreamAfterFailedOpenGetsFreshBudget(t *testing.T) {
	rpc := newFakeRPC()
	rpc.close()
	opener := &failFirstOpen{fakeOpener: newFakeOpener(rpc)}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, cs.IsClosed, 2*time.Second)
	// One failed open, one open that establishes and is lost, then RecoveryRetries+1
	// reconnects.
	if got, want := opener.openCount(), 1+1+cfg.RecoveryRetries+1; got != want {
		t.Fatalf("want %d Open attempts, got %d", want, got)
	}
}

// timedOpener records when each Open happens, for timing a reconnect.
type timedOpener struct {
	*fakeOpener
	mu    sync.Mutex
	opens []time.Time
}

func (t *timedOpener) Open(ctx context.Context, p transport.StreamParams) (wireStream[encodedMsg, ephemeralResp], error) {
	t.mu.Lock()
	t.opens = append(t.opens, time.Now())
	t.mu.Unlock()
	return t.fakeOpener.Open(ctx, p)
}

// Pins a documented divergence from Rust. After a clean end of stream with no
// close signal, the Rust gRPC supervisor reconnects at once, but PureGo waits
// the retry delay first. Only the reconnect after the clean EOF is timed.
func TestCoreStreamCleanEOFWaitsBeforeReconnectUnlikeRust(t *testing.T) {
	const base = 100 * time.Millisecond
	ended := newFakeRPC()
	ended.close()
	open := newFakeRPC()
	opener := &timedOpener{fakeOpener: newFakeOpener(ended, open)}
	cfg := testConfig()
	cfg.RecoveryRetries = 2
	cfg.RecoveryBackoff = base
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	waitCondition(t, func() bool {
		opener.mu.Lock()
		defer opener.mu.Unlock()
		return len(opener.opens) >= 2
	}, 5*time.Second)
	opener.mu.Lock()
	gap := opener.opens[1].Sub(opener.opens[0])
	opener.mu.Unlock()
	if gap < base {
		t.Fatalf("reconnect after a clean EOF came %v after the stream ended, want at least %v", gap, base)
	}
}

// A server RetryInfo delay applies to one wait only. Here an open is rejected
// with a long delay, the next open succeeds, and the server then pauses the
// stream before any progress. The reconnect after the pause must not wait the
// first failure's delay a second time.
func TestCoreStreamRetryInfoDelayIsNotReusedAfterPause(t *testing.T) {
	const hint = time.Second
	rpc := newFakeRPC()
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{err: errWithRetryInfo(t, codes.ResourceExhausted, hint)},
			{rpc: rpc},
			{rpc: newFakeRPC()},
		},
	}
	cfg := testConfig()
	cfg.RecoveryRetries = 3
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	t.Cleanup(func() { cs.Close() })

	// The second open comes after the hint (1s to 2s) has been waited out.
	waitCondition(t, func() bool { return opener.openCount() == 2 }, 5*time.Second)
	paused := time.Now()
	rpc.closeSignal() // no duration: the pause itself adds no wait
	waitCondition(t, func() bool { return opener.openCount() == 3 }, 5*time.Second)
	if waited := time.Since(paused); waited >= hint/2 {
		t.Fatalf("reconnect after the pause took %v, so the %v RetryInfo delay was applied again", waited, hint)
	}
}

// Stream, unary and token mint logs share one reason name per error class.
func TestLogReasonSharesFailureClasses(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"gRPC code", status.Error(codes.Unavailable, "down"), "Unavailable"},
		{"server closed", errServerClosedStream, "server_closed"},
		{"closed", errClosed, "closed"},
		{"canceled", fmt.Errorf("open: %w", context.Canceled), "canceled"},
		{"deadline", fmt.Errorf("open: %w", context.DeadlineExceeded), "timeout"},
		{"header budget", fmt.Errorf("open: %w", authctx.ErrHeadersBudgetExceeded), "timeout"},
		{"network", &net.OpError{Op: "dial", Err: errors.New("refused")}, "network"},
		{"other", errors.New("boom"), "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := logReason(tc.err); got != tc.want {
				t.Fatalf("logReason = %q, want %q", got, tc.want)
			}
			if _, ok := status.FromError(tc.err); ok || tc.want == "server_closed" || tc.want == "closed" {
				return
			}
			if got := logutil.FailureReason(tc.err); got != tc.want {
				t.Fatalf("logutil.FailureReason = %q, logReason = %q", got, tc.want)
			}
		})
	}
}

func TestCoreStreamLogsRecoveryAndExhaustion(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	cfg.RecoveryRetries = 1
	cfg.RecoveryBackoff = 10 * time.Millisecond
	// One closed RPC per open, so every run ends with a clean server EOF.
	var rpcs []*fakeRPC
	for range 3 {
		rpc := newFakeRPC()
		rpc.close()
		rpcs = append(rpcs, rpc)
	}
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpcs...), nil)
	defer cs.Close()
	waitCondition(t, cs.IsClosed, time.Second)
	decoder := json.NewDecoder(&logs)
	var retries, exhausted int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event["stream_id"] != cs.ID() || event["table"] != "c.s.t" {
			t.Fatalf("event = %v", event)
		}
		switch event["msg"] {
		case "reconnecting stream":
			// The loss itself is not an attempt: the first reconnect follows
			// 0 failed reconnects of 2 allowed, the same count the exhausted
			// event uses.
			if event["attempt"] != float64(retries) || event["max_attempts"] != float64(2) ||
				event["level"] != "WARN" {
				t.Fatalf("retry event %d = %v", retries, event)
			}
			retries++
			ms, ok := event["backoff_ms"].(float64)
			if !ok || ms < 10 || ms >= 20 {
				t.Fatalf("invalid drawn delay: %v", event)
			}
			// The reason names the class (a clean server EOF), never the
			// error text, and the delay appears once, in milliseconds.
			if event["reason"] != "server_closed" || event["retryable"] != true {
				t.Fatalf("retry event = %v", event)
			}
			if _, ok := event["backoff"]; ok {
				t.Fatalf("retry event logs the delay twice: %v", event)
			}
		case "stream lost":
			t.Fatalf("a clean server close logged a loss: %v", event)
		case "stream recovery exhausted":
			exhausted++
			// After a lost stream: 2 reconnects made, 2 allowed. The event
			// names the failure class of the last attempt, a clean server EOF.
			if event["attempt"] != float64(2) || event["max_attempts"] != float64(2) {
				t.Fatalf("exhausted event = %v", event)
			}
			if event["reason"] != "server_closed" || event["retryable"] != true ||
				event["level"] != "ERROR" {
				t.Fatalf("exhausted event = %v", event)
			}
		}
	}
	if retries != 2 || exhausted != 1 {
		t.Fatalf("retries = %d, exhausted = %d", retries, exhausted)
	}
}

// The loss of an established stream logs one Error, as in the Rust core,
// before the recovery logs.
func TestCoreStreamLogsLostStreamOnceAtError(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	cfg.RecoveryBackoff = 10 * time.Millisecond
	opener := &terminalRecvCountingOpener{rpc: newTerminalRecvRPC()}
	opener.rpc.recvErr <- status.Error(codes.Unavailable, "server restarting")
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	waitCondition(t, func() bool { return opener.attempts.Load() == 2 }, time.Second)
	_ = cs.Close()
	decoder := json.NewDecoder(&logs)
	var lost int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event["msg"] == "stream lost" {
			lost++
			if event["level"] != "ERROR" || event["reason"] != "Unavailable" || event["stream_id"] != cs.ID() {
				t.Fatalf("lost event = %v", event)
			}
		}
	}
	if lost != 1 {
		t.Fatalf("lost events = %d, want 1", lost)
	}
}

// A terminal failure that no budget warning reports — here a non-retryable
// status on the first open — still logs one warning that names the reason.
func TestCoreStreamLogsTerminalFailureWithoutRetry(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	opener := newFakeOpener()
	opener.openErr = status.Error(codes.InvalidArgument, "bad table")
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	defer cs.Close()
	waitCondition(t, cs.IsClosed, time.Second)
	decoder := json.NewDecoder(&logs)
	var failed int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		switch event["msg"] {
		case "stream failed":
			failed++
			// The stream never opened, so this is a Warn.
			if event["reason"] != "InvalidArgument" || event["retryable"] != false ||
				event["level"] != "WARN" {
				t.Fatalf("stream failed event = %v", event)
			}
		case "stream recovery is disabled", "stream first open failed", "stream recovery exhausted":
			t.Fatalf("unexpected budget warning: %v", event)
		}
	}
	if failed != 1 {
		t.Fatalf("stream failed events = %d, want 1", failed)
	}
}

// A pause spends no retry: with no earlier failure, every failed reopen after
// the pause is an attempt, so with RecoveryRetries=1 two failed reopens log
// "2 of 2", not the lost-stream accounting "1 of 1".
func TestCoreStreamLogsExhaustionAfterPause(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	cfg.RecoveryRetries = 1
	cfg.RecoveryBackoff = 10 * time.Millisecond
	first := newFakeRPC()
	openErr := errors.New("fakeOpener: open failed after the pause")
	opener := &scriptedOpenOpener{
		steps: []openStep{
			{rpc: first},
			{err: openErr},
			{err: openErr},
		},
	}
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	defer cs.Close()
	if err := cs.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	first.closeSignal() // no duration: the pause itself adds no wait
	waitCondition(t, cs.IsClosed, time.Second)
	decoder := json.NewDecoder(&logs)
	var pauses, exhausted int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		switch event["msg"] {
		case "server requested stream reconnect":
			pauses++
		case "stream recovery exhausted":
			exhausted++
			// Two failed reopens made, two allowed.
			if event["attempt"] != float64(2) || event["max_attempts"] != float64(2) {
				t.Fatalf("exhausted event = %v", event)
			}
		}
	}
	if pauses != 1 || exhausted != 1 {
		t.Fatalf("pauses = %d, exhausted = %d", pauses, exhausted)
	}
}

// A stream that opened and then fails with a non-retryable status logs
// "stream failed" at Error, as the Rust core does.
func TestCoreStreamLogsFailureAfterOpenAtError(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	rpc := newTerminalRecvRPC()
	cs := newCoreForTest(testParams(), cfg, &terminalRecvOpener{rpc: rpc}, nil)
	defer cs.Close()
	waitCondition(t, func() bool { return !cs.IsClosed() }, time.Second)
	if err := cs.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	rpc.recvErr <- status.Error(codes.InvalidArgument, "bad record")
	waitCondition(t, cs.IsClosed, time.Second)
	decoder := json.NewDecoder(&logs)
	var failed int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event["msg"] == "stream failed" {
			failed++
			if event["level"] != "ERROR" || event["reason"] != "InvalidArgument" {
				t.Fatalf("stream failed event = %v", event)
			}
		}
	}
	if failed != 1 {
		t.Fatalf("stream failed events = %d, want 1", failed)
	}
}

// First-open retries log their own message, not "reconnecting stream", and an
// exhausted first-open budget logs its own case with the real attempt counts.
func TestCoreStreamLogsFirstOpenRetryAndFailure(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	cfg.RecoveryRetries = 1
	cfg.RecoveryBackoff = 10 * time.Millisecond
	createRetries := 1
	cfg.CreateRetries = &createRetries
	opener := newFakeOpener()
	opener.openErr = fmt.Errorf("fakeOpener: no more RPCs")
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	defer cs.Close()
	waitCondition(t, cs.IsClosed, time.Second)
	decoder := json.NewDecoder(&logs)
	var firstRetries, firstFailures, reconnects int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		switch event["msg"] {
		case "retrying first open":
			firstRetries++
			if event["attempt"] != float64(1) || event["max_attempts"] != float64(2) ||
				event["retryable"] != true || event["level"] != "WARN" {
				t.Fatalf("first-open retry event = %v", event)
			}
			if _, ok := event["reason"]; !ok {
				t.Fatalf("first-open retry event has no reason: %v", event)
			}
		case "stream first open failed":
			firstFailures++
			// One retry plus the first attempt: 2 made of 2 allowed. The
			// failure class is a generic error, still treated as transient.
			if event["attempt"] != float64(2) || event["max_attempts"] != float64(2) {
				t.Fatalf("first-open failure event = %v", event)
			}
			if event["reason"] != "error" || event["retryable"] != true ||
				event["level"] != "WARN" {
				t.Fatalf("first-open failure event = %v", event)
			}
		case "reconnecting stream":
			reconnects++
		}
	}
	if firstRetries != 1 || firstFailures != 1 || reconnects != 0 {
		t.Fatalf("firstRetries = %d, firstFailures = %d, reconnects = %d",
			firstRetries, firstFailures, reconnects)
	}
}

// With recovery disabled, the single failure logs the disabled case, with the
// one attempt made and one allowed.
func TestCoreStreamLogsDisabledRecovery(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	cfg.Recovery = RecoveryDisabled
	rpc := newFakeRPC()
	rpc.close()
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	defer cs.Close()
	waitCondition(t, cs.IsClosed, time.Second)
	decoder := json.NewDecoder(&logs)
	var disabled int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event["msg"] == "stream recovery is disabled" {
			disabled++
			// The stream opened before it failed, so the event is an Error.
			if event["attempt"] != float64(1) || event["max_attempts"] != float64(1) ||
				event["level"] != "ERROR" {
				t.Fatalf("disabled event = %v", event)
			}
			// The failure was a clean server EOF on the one attempt.
			if event["reason"] != "server_closed" || event["retryable"] != true {
				t.Fatalf("disabled event = %v", event)
			}
		}
	}
	if disabled != 1 {
		t.Fatalf("disabled events = %d, want 1", disabled)
	}
}

// A successful reconnect logs the outcome.
func TestCoreStreamLogsSuccessfulReconnect(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	rpc := newFakeRPC()
	opener := newFakeOpener(rpc, newFakeRPC())
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	defer cs.Close()
	if err := cs.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	rpc.closeSignal() // clean server EOF: no wait beyond the drawn backoff
	waitCondition(t, func() bool { return cs.Counters().Reconnects == 1 }, time.Second)
	if err := cs.Close(); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&logs)
	var reconnected int
	for decoder.More() {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event["msg"] == "reconnected stream" {
			reconnected++
			if event["reconnects"] != float64(1) || event["stream_id"] != cs.ID() {
				t.Fatalf("reconnected event = %v", event)
			}
		}
	}
	if reconnected != 1 {
		t.Fatalf("reconnected events = %d, want 1", reconnected)
	}
}

func TestCoreStreamLogsServerReconnect(t *testing.T) {
	var logs bytes.Buffer
	cfg := testConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	cfg.StreamPausedMaxWait = durationPtr(0)
	rpc := newFakeRPC()
	opener := newFakeOpener(rpc, newFakeRPC())
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	defer cs.Close()
	if err := cs.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	rpc.closeSignalWithDuration(time.Hour)
	waitCondition(t, func() bool { return opener.openCount() == 2 }, time.Second)
	if err := cs.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "server requested stream reconnect") {
		t.Fatalf("logs = %q", logs.String())
	}
}

func TestCallbackDispatcherLogsPanics(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	var errorsDelivered int
	cb := &callbackFuncs{
		onAck:   func(int64) { panic("ack panic") },
		onError: func(int64, error) { errorsDelivered++; panic("error panic") },
	}
	dispatcher := newCallbackDispatcher(cb, logger, "test-stream")
	dispatcher.enqueueAcks(3, 3)
	dispatcher.enqueueErrors(4, 4, errors.New("failure"))
	dispatcher.close()
	dispatcher.wait(time.Second)
	if got := dispatcher.panics.Load(); got != 2 {
		t.Fatalf("panics = %d, want 2", got)
	}
	if errorsDelivered != 1 {
		t.Fatalf("OnError calls = %d, want 1", errorsDelivered)
	}
	decoder := json.NewDecoder(&logs)
	for _, want := range []struct {
		kind   string
		offset float64
	}{{"OnAck", 3}, {"OnError", 4}} {
		var event map[string]any
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event["msg"] != "stream callback panicked" || event["stream_id"] != "test-stream" ||
			event["callback"] != want.kind || event["offset"] != want.offset {
			t.Fatalf("event = %v", event)
		}
	}
	if decoder.More() {
		t.Fatal("unexpected additional log event")
	}
}

// A panic on every OnError of one range logs the first panic and suppresses
// the rest, so a large failed range does not log per offset.
func TestCallbackDispatcherLogsFirstPanicPerRange(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	dispatcher := newCallbackDispatcher(&callbackFuncs{
		onError: func(int64, error) { panic("error panic") },
	}, logger, "test-stream")
	dispatcher.enqueueErrors(5, 8, errors.New("failure"))
	dispatcher.close()
	dispatcher.wait(time.Second)
	if got := dispatcher.panics.Load(); got != 4 {
		t.Fatalf("panics = %d, want 4", got)
	}
	decoder := json.NewDecoder(&logs)
	var first map[string]any
	if err := decoder.Decode(&first); err != nil {
		t.Fatal(err)
	}
	if first["msg"] != "stream callback panicked" || first["callback"] != "OnError" ||
		first["offset"] != float64(5) {
		t.Fatalf("first event = %v", first)
	}
	var summary map[string]any
	if err := decoder.Decode(&summary); err != nil {
		t.Fatal(err)
	}
	if summary["msg"] != "stream callback panics suppressed" ||
		summary["suppressed"] != float64(3) {
		t.Fatalf("summary event = %v", summary)
	}
	if decoder.More() {
		t.Fatal("unexpected additional log event")
	}
}

// panickingHandler panics in Handle, like a user's broken slog handler.
type panickingHandler struct{ slog.Handler }

func (panickingHandler) Handle(context.Context, slog.Record) error { panic("handler panic") }

// A panic inside the user's slog handler must not crash the callback worker.
func TestCallbackDispatcherSurvivesPanickingLogger(t *testing.T) {
	dispatcher := newCallbackDispatcher(&callbackFuncs{
		onAck: func(int64) { panic("ack panic") },
	}, slog.New(panickingHandler{}), "test-stream")
	dispatcher.enqueueAcks(0, 1)
	dispatcher.close()
	dispatcher.wait(time.Second)
	if got := dispatcher.panics.Load(); got != 2 {
		t.Fatalf("panics = %d, want 2", got)
	}
}

// goroutineID parses the runtime's stack header. A parse failure returning 0
// for every goroutine would silently disable the callback wait, so the IDs
// must be real and distinct per goroutine.
func TestGoroutineIDIsUniquePerGoroutine(t *testing.T) {
	main := goroutineID()
	if main == 0 {
		t.Fatal("goroutineID() = 0 on the test goroutine, want its real ID")
	}
	other := make(chan uint64, 1)
	go func() { other <- goroutineID() }()
	if got := <-other; got == 0 || got == main {
		t.Fatalf("goroutineID() = %d on a second goroutine, main = %d; want distinct non-zero IDs",
			got, main)
	}
}

func TestCoreStreamCountersTrackRecordsAndAcks(t *testing.T) {
	ctx := context.Background()
	rpc := newFakeRPC()
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), nil)
	defer cs.Close()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cs.Counters(); got.LastAckedOffset != -1 || got.RecordsInFlight != 0 {
		t.Fatalf("fresh counters = %+v", got)
	}
	if _, err := cs.Ingest(ctx, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.IngestBatch(ctx, [][]byte{[]byte(`{}`), []byte(`{}`), []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if got := cs.Counters().RecordsInFlight; got != 4 {
		t.Fatalf("RecordsInFlight before acks = %d, want 4 (one record plus a three-record batch)", got)
	}
	// An ack for an offset the sender has not written is a protocol error, so
	// wait until both requests are on the wire.
	waitCondition(t, func() bool { return len(rpc.sends) == 2 }, time.Second)
	rpc.ack(0)
	if err := cs.WaitForOffset(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if got := cs.Counters(); got.RecordsInFlight != 3 || got.LastAckedOffset != 0 {
		t.Fatalf("counters after first ack = %+v, want 3 in flight and offset 0", got)
	}
	rpc.ack(1)
	if err := cs.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := cs.Counters(); got.RecordsInFlight != 0 || got.LastAckedOffset != 1 {
		t.Fatalf("counters after flush = %+v, want 0 in flight and offset 1", got)
	}
}

// A bare server EOF — a close without a close signal — is recorded as the
// last error, as a retryable server close with a gRPC OK status.
func TestCoreStreamCountersRecordBareServerEOF(t *testing.T) {
	first, second := newFakeRPC(), newFakeRPC()
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(first, second), nil)
	defer cs.Close()
	if err := cs.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := cs.Counters().Reconnects; got != 0 {
		t.Fatalf("Reconnects after first open = %d, want 0", got)
	}
	first.close()
	waitCondition(t, func() bool { return cs.Counters().Reconnects == 1 }, time.Second)
	got := cs.Counters().LastError
	if got == nil || !errors.Is(got, errServerClosedStream) {
		t.Fatalf("LastError after a bare server EOF = %v, want the server-closed error", got)
	}
	if got.Error() != "stream: server closed the stream" {
		t.Fatalf("LastError text = %q, want %q", got.Error(), "stream: server closed the stream")
	}
	if code, ok := StatusCode(got); !ok || code != uint32(codes.OK) {
		t.Fatalf("StatusCode(LastError) = %d, %v; want OK, true", code, ok)
	}
}

// A server pause — a close signal, then EOF — is routine, so it is not
// recorded: LastError stays nil while Reconnects advances.
func TestCoreStreamCountersSkipServerPause(t *testing.T) {
	first, second := newFakeRPC(), newFakeRPC()
	cfg := testConfig()
	cfg.StreamPausedMaxWait = durationPtr(0)
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(first, second), nil)
	defer cs.Close()
	if err := cs.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	first.closeSignalWithDuration(time.Hour)
	waitCondition(t, func() bool { return cs.Counters().Reconnects == 1 }, time.Second)
	if got := cs.Counters().LastError; got != nil {
		t.Fatalf("LastError after a server pause = %v, want nil", got)
	}
}

// A failed open that a later attempt fixes is not recorded: Stats().LastError
// stays nil. The terminal path still records its cause.
func TestCoreStreamCountersSkipRecoveredOpenFailure(t *testing.T) {
	rpc := newFakeRPC()
	opener := &failFirstOpen{fakeOpener: newFakeOpener(rpc)}
	cfg := testConfig()
	cfg.RecoveryBackoff = time.Millisecond
	cs := newCoreForTest(testParams(), cfg, opener, nil)
	defer cs.Close()
	if err := cs.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := opener.openCount(); got != 2 {
		t.Fatalf("Open attempts = %d, want 2 (one failed, one fixed it)", got)
	}
	if got := cs.Counters().LastError; got != nil {
		t.Fatalf("LastError after a recovered failed open = %v, want nil", got)
	}
}

func TestCoreStreamCountersRecordTerminalError(t *testing.T) {
	rpc := newScriptedRPC()
	cs := newCoreForTest(testParams(), testConfig(), &scriptedOpener{rpc: rpc}, nil)
	defer cs.Close()
	if err := cs.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	rpc.fail(status.Error(codes.InvalidArgument, "bad record"))
	waitCondition(t, cs.IsClosed, time.Second)
	got := cs.Counters()
	if got.LastError == nil || got.LastErrorAt.IsZero() {
		t.Fatalf("LastError = %v at %v, want the terminal cause", got.LastError, got.LastErrorAt)
	}
	if !strings.Contains(got.LastError.Error(), "bad record") {
		t.Fatalf("LastError = %v, want the server message", got.LastError)
	}
	if code, ok := statusCodeOf(got.LastError); !ok || code != codes.InvalidArgument {
		t.Fatalf("LastError status = %v, %v; want InvalidArgument", code, ok)
	}
}

func TestCoreStreamCountersRecordExhaustionAsTerminal(t *testing.T) {
	cfg := testConfig()
	cfg.RecoveryRetries = 1
	rpc := newFakeRPC()
	rpc.close()
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), nil)
	defer cs.Close()
	waitCondition(t, cs.IsClosed, time.Second)
	got := cs.Counters().LastError
	if got == nil || !strings.Contains(got.Error(), "recovery exhausted") {
		t.Fatalf("LastError = %v, want recovery exhausted", got)
	}
}

func TestCoreStreamCountersReportCallbackPanics(t *testing.T) {
	cb := &callbackFuncs{onAck: func(int64) { panic("ack panic") }}
	rpc := newFakeRPC()
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), cb)
	defer cs.Close()
	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	rpc.ack(0)
	waitCondition(t, func() bool { return cs.Counters().CallbackPanics == 1 }, time.Second)
}

// statusCodeOf reports the gRPC code carried by err, for test assertions.
func statusCodeOf(err error) (codes.Code, bool) {
	st, ok := status.FromError(err)
	return st.Code(), ok
}

func TestCoreStreamConfigCallbackMaxWaitDefaults(t *testing.T) {
	if got := DefaultConfig().CallbackMaxWait; got == nil || *got != 5*time.Second {
		t.Fatalf("default CallbackMaxWait = %v, want 5s", got)
	}
	if got := sanitizeConfig(Config{}).CallbackMaxWait; got == nil || *got != 5*time.Second {
		t.Fatalf("sanitized nil CallbackMaxWait = %v, want 5s", got)
	}
	negative := -time.Second
	if got := sanitizeConfig(Config{CallbackMaxWait: &negative}).CallbackMaxWait; got == nil || *got != 5*time.Second {
		t.Fatalf("sanitized negative CallbackMaxWait = %v, want 5s", got)
	}
	zero := time.Duration(0)
	if got := sanitizeConfig(Config{CallbackMaxWait: &zero}).CallbackMaxWait; got == nil || *got != 0 {
		t.Fatalf("sanitized zero CallbackMaxWait = %v, want 0 (no wait)", got)
	}
}

func TestCoreStreamCloseWaitsForPendingCallbacks(t *testing.T) {
	ctx := context.Background()
	var delivered atomic.Int64
	cb := &callbackFuncs{onAck: func(int64) { delivered.Add(1) }}
	rpc := newFakeRPC()
	cs := newCoreForTest(testParams(), testConfig(), newFakeOpener(rpc), cb)
	for range 3 {
		if _, err := cs.Ingest(ctx, []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 3 }, time.Second)
	rpc.ack(2)
	if err := cs.Close(); err != nil {
		t.Fatal(err)
	}
	cs.WaitCallbacks()
	if got := delivered.Load(); got != 3 {
		t.Fatalf("callbacks delivered before Close returned = %d, want 3", got)
	}
}

// blockingAckCallback blocks in OnAck until release is closed, and reports
// when it has returned.
type blockingAckCallback struct {
	entered  chan struct{}
	release  chan struct{}
	returned atomic.Bool
	once     sync.Once
}

func (c *blockingAckCallback) OnAck(int64) {
	c.once.Do(func() { close(c.entered) })
	<-c.release
	c.returned.Store(true)
}

func (c *blockingAckCallback) OnError(int64, error) {}

func newBlockingAckCallback() *blockingAckCallback {
	return &blockingAckCallback{entered: make(chan struct{}), release: make(chan struct{})}
}

// startBlockedCallbackStream returns a stream whose single ack callback is
// blocked, with Close still pending on the caller's side.
func startBlockedCallbackStream(t *testing.T, maxWait time.Duration) (*testStream, *blockingAckCallback) {
	t.Helper()
	cfg := testConfig()
	cfg.CallbackMaxWait = &maxWait
	cb := newBlockingAckCallback()
	rpc := newFakeRPC()
	cs := newCoreForTest(testParams(), cfg, newFakeOpener(rpc), cb)
	if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
	rpc.ack(0)
	<-cb.entered
	return cs, cb
}

func TestCoreStreamCloseDoesNotWaitForBlockedCallbackWhenWaitIsBounded(t *testing.T) {
	for _, maxWait := range []time.Duration{0, 20 * time.Millisecond} {
		t.Run(maxWait.String(), func(t *testing.T) {
			cs, cb := startBlockedCallbackStream(t, maxWait)
			start := time.Now()
			done := make(chan struct{})
			go func() {
				cs.Close()
				cs.WaitCallbacks()
				close(done)
			}()
			select {
			case <-done:
				// A positive wait must hold while the callback stays blocked:
				// with the wait skipped, this returns in milliseconds.
				if maxWait > 0 && time.Since(start) < maxWait {
					t.Fatal("Close returned before the bounded callback wait ended")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Close waited for a blocked callback past its bounded wait")
			}
			if cb.returned.Load() {
				t.Fatal("callback returned before it was released")
			}
			close(cb.release)
		})
	}
}

func TestCoreStreamCloseWaitsWithoutLimitWhenUnbounded(t *testing.T) {
	cs, cb := startBlockedCallbackStream(t, CallbackWaitUnbounded)
	done := make(chan error, 1)
	go func() {
		err := cs.Close()
		cs.WaitCallbacks()
		done <- err
	}()
	// The unbounded wait must hold while the callback stays blocked.
	select {
	case <-done:
		t.Fatal("unbounded wait returned while the callback was blocked")
	case <-time.After(200 * time.Millisecond):
	}
	close(cb.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the callback was released")
	}
	if !cb.returned.Load() {
		t.Fatal("Close returned before the unbounded wait for the callback ended")
	}
}

// A second Close must not wait for callbacks again: both waits share the
// deadline recorded at the first Close, so an explicit Close plus a deferred
// Close never block twice. The wait is 1 s and the second guard is 500 ms, so
// a fresh full wait for the still-blocked callback would fail the guard.
func TestCoreStreamSecondCloseSharesCallbackWaitDeadline(t *testing.T) {
	cs, cb := startBlockedCallbackStream(t, time.Second)
	first := make(chan struct{})
	go func() {
		cs.Close()
		cs.WaitCallbacks()
		close(first)
	}()
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		t.Fatal("first Close did not return within its bounded wait")
	}
	if cb.returned.Load() {
		t.Fatal("callback returned before it was released")
	}
	second := make(chan struct{})
	go func() {
		cs.WaitCallbacks()
		close(second)
	}()
	select {
	case <-second:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("second Close waited for callbacks again past the shared deadline")
	}
	close(cb.release)
}

func TestCoreStreamCloseFromCallbackDoesNotDeadlock(t *testing.T) {
	// The bounded wait is short so the 1 s guards prove the skip: a broken
	// skip would block for the whole 2 s wait and fail them.
	for _, maxWait := range []time.Duration{2 * time.Second, CallbackWaitUnbounded} {
		t.Run(maxWait.String(), func(t *testing.T) {
			cfg := testConfig()
			cfg.CallbackMaxWait = &maxWait
			rpc := newFakeRPC()
			var cs *testStream
			var callbackClose sync.Once
			closeFromCallback := make(chan error, 2)
			cb := &callbackFuncs{onAck: func(int64) {
				callbackClose.Do(func() {
					// The Close from inside the callback returns at once: the
					// callback wait skips itself.
					closeFromCallback <- cs.Close()
					cs.WaitCallbacks()
					closeFromCallback <- nil
				})
			}}
			cs = newCoreForTest(testParams(), cfg, newFakeOpener(rpc), cb)
			if _, err := cs.Ingest(context.Background(), []byte(`{}`)); err != nil {
				t.Fatal(err)
			}
			waitCondition(t, func() bool { return len(rpc.sends) == 1 }, time.Second)
			rpc.ack(0)
			mainClose := make(chan error, 2)
			go func() {
				mainClose <- cs.Close()
				cs.WaitCallbacks()
				mainClose <- nil
			}()
			for _, ch := range []chan error{closeFromCallback, mainClose} {
				for range 2 {
					select {
					case err := <-ch:
						if err != nil {
							t.Fatalf("Close: %v", err)
						}
					case <-time.After(time.Second):
						t.Fatal("Close deadlocked with a callback that also calls Close")
					}
				}
			}
		})
	}
}

// RecordsInFlight keeps the never-acknowledged records of a terminal failure,
// before and after Close.
func TestCoreStreamCountersKeepInFlightAfterTerminalFailure(t *testing.T) {
	ctx := context.Background()
	rpc := newScriptedRPC()
	cs := newCoreForTest(testParams(), testConfig(), &scriptedOpener{rpc: rpc}, nil)
	defer cs.Close()
	if err := cs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := cs.Ingest(ctx, []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	waitCondition(t, func() bool { return len(rpc.sends) == 3 }, time.Second)
	rpc.ack(0)
	waitCondition(t, func() bool { return cs.Counters().RecordsInFlight == 2 }, time.Second)
	rpc.fail(status.Error(codes.InvalidArgument, "bad record"))
	waitCondition(t, cs.IsClosed, time.Second)
	if got := cs.Counters().RecordsInFlight; got != 2 {
		t.Fatalf("RecordsInFlight after terminal failure = %d, want 2", got)
	}
	// Close returns the terminal failure here; only the counter matters.
	_ = cs.Close()
	if got := cs.Counters().RecordsInFlight; got != 2 {
		t.Fatalf("RecordsInFlight after Close = %d, want 2", got)
	}
}
