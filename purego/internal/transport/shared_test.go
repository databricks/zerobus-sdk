package transport

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

// sharedTestDial returns a dial for lazy connections that never connect, and
// fails the dials whose number is in fail.
func sharedTestDial(t *testing.T, fail ...int64) (func() (*Conn, error), *atomic.Int64) {
	t.Helper()
	var dials atomic.Int64
	return func() (*Conn, error) {
		n := dials.Add(1)
		for _, f := range fail {
			if n == f {
				return nil, errors.New("dial failed")
			}
		}
		conn, err := Dial("passthrough:///shared-test",
			WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())))
		if err == nil {
			t.Cleanup(func() { _ = conn.Close() })
		}
		return conn, err
	}, &dials
}

func isShutdown(c *Conn) bool { return c.cc.GetState() == connectivity.Shutdown }

func acquire(t *testing.T, s *Shared) *Lease {
	t.Helper()
	lease, err := s.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	return lease
}

func TestSharedReplacesStaleConnAfterLastLease(t *testing.T) {
	dial, dials := sharedTestDial(t)
	var stale atomic.Bool
	s := NewShared(nil, dial, stale.Load)
	first := acquire(t, s)
	again := acquire(t, s)
	if again.Conn != first.Conn || dials.Load() != 1 {
		t.Fatalf("second lease got a new connection; dials = %d", dials.Load())
	}
	again.Release()

	stale.Store(true)
	second := acquire(t, s)
	stale.Store(false)
	if second.Conn == first.Conn {
		t.Fatal("lease after a stale check reused the old connection")
	}
	if isShutdown(first.Conn) {
		t.Fatal("replaced connection closed while a lease still holds it")
	}
	first.Release()
	first.Release() // a second Release does nothing
	s.closing.Wait()
	if !isShutdown(first.Conn) {
		t.Fatal("replaced connection still open after its last lease ended")
	}
	if isShutdown(second.Conn) {
		t.Fatal("current connection closed")
	}
	second.Release()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !isShutdown(second.Conn) {
		t.Fatal("Close left the current connection open")
	}
	if _, err := s.Acquire(); err == nil {
		t.Fatal("Acquire succeeded after Close")
	}
}

func TestSharedKeepsConnWhenRedialFails(t *testing.T) {
	dial, _ := sharedTestDial(t, 2)
	s := NewShared(nil, dial, func() bool { return true })
	defer s.Close()
	first := acquire(t, s)
	first.Release()
	if second := acquire(t, s); second.Conn != first.Conn {
		t.Fatal("failed redial dropped the current connection")
	}
}

func TestSharedCloseClosesHeldReplacedConn(t *testing.T) {
	dial, _ := sharedTestDial(t)
	s := NewShared(nil, dial, nil)
	held := acquire(t, s)
	s.Discard(held.Conn)
	current := acquire(t, s)
	if current.Conn == held.Conn {
		t.Fatal("lease after Discard reused the discarded connection")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !isShutdown(held.Conn) || !isShutdown(current.Conn) {
		t.Fatal("Close left a held connection open")
	}
	held.Release()
	current.Release()
}

// TestSharedDialRunsWithoutLock pins that a slow redial, which can read TLS
// files, does not block a Release or Close on the same Shared.
func TestSharedDialRunsWithoutLock(t *testing.T) {
	dial, _ := sharedTestDial(t)
	unblock := make(chan struct{})
	entered := make(chan struct{})
	var slow atomic.Bool
	s := NewShared(nil, func() (*Conn, error) {
		if slow.Load() {
			close(entered)
			<-unblock
		}
		return dial()
	}, slow.Load)
	held := acquire(t, s)
	slow.Store(true)
	redialed := make(chan error, 1)
	go func() {
		lease, err := s.Acquire()
		if err == nil {
			lease.Release()
		}
		redialed <- err
	}()
	<-entered

	done := make(chan struct{})
	go func() {
		held.Release()
		_ = s.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		close(unblock)
		t.Fatal("Release and Close waited for a redial")
	}
	close(unblock)
	if err := <-redialed; !errors.Is(err, errSharedClosed) {
		t.Fatalf("Acquire during Close = %v, want errSharedClosed", err)
	}
}
