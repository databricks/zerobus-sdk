package stream

import (
	"bytes"
	"log/slog"
	"math"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type callbackEvent struct {
	offset int64
	err    error
}

type callbackRange struct {
	first int64
	last  int64
	err   error
}

// callbackDispatcher runs callbacks outside stream workers.
// Adjacent offsets share one queue entry.
type callbackDispatcher struct {
	callback AckCallback
	logger   *slog.Logger
	streamID string
	// workerID is the goroutine that runs callbacks, set when run starts.
	workerID atomic.Uint64
	mu       sync.Mutex
	cond     *sync.Cond
	queue    []callbackRange
	closed   bool
	done     chan struct{}

	closeOnce sync.Once
}

func newCallbackDispatcher(callback AckCallback, logger *slog.Logger, streamID string) *callbackDispatcher {
	if callback == nil {
		return nil
	}
	d := &callbackDispatcher{
		callback: callback,
		logger:   logger,
		streamID: streamID,
		done:     make(chan struct{}),
	}
	d.cond = sync.NewCond(&d.mu)
	go d.run()
	return d
}

func (d *callbackDispatcher) run() {
	defer close(d.done)
	d.workerID.Store(goroutineID())
	for {
		d.mu.Lock()
		for len(d.queue) == 0 && !d.closed {
			d.cond.Wait()
		}
		if len(d.queue) == 0 {
			d.mu.Unlock()
			return
		}
		next := d.queue[0]
		d.queue[0] = callbackRange{}
		d.queue = d.queue[1:]
		d.mu.Unlock()

		for offset := next.first; ; offset++ {
			d.invoke(callbackEvent{offset: offset, err: next.err})
			if offset == next.last {
				break
			}
		}
	}
}

// invoke prevents callback panics from stopping later callback delivery.
// Recovered values are intentionally discarded until the public SDK exposes a
// logger or callback-error sink; this internal package must not write to the
// process-global standard logger.
func (d *callbackDispatcher) invoke(event callbackEvent) {
	defer func() { _ = recover() }()
	if event.err == nil {
		d.callback.OnAck(event.offset)
		return
	}
	d.callback.OnError(event.offset, event.err)
}

// enqueueAcks queues and coalesces acknowledged offsets. Coalescing a range into
// its predecessor assumes dense offsets: run dispatches every offset in
// [first, last], so a gap would fabricate callbacks for offsets never ingested.
func (d *callbackDispatcher) enqueueAcks(first, last int64) {
	if d == nil || first > last {
		return
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	if n := len(d.queue); n > 0 &&
		d.queue[n-1].err == nil &&
		d.queue[n-1].last < math.MaxInt64 &&
		d.queue[n-1].last+1 == first {
		d.queue[n-1].last = last
	} else {
		d.queue = append(d.queue, callbackRange{first: first, last: last})
	}
	d.mu.Unlock()
	d.cond.Signal()
}

// enqueueErrors queues one unacknowledged offset range.
func (d *callbackDispatcher) enqueueErrors(first, last int64, err error) {
	if d == nil || first > last {
		return
	}
	d.mu.Lock()
	if !d.closed {
		d.queue = append(d.queue, callbackRange{first: first, last: last, err: err})
	}
	d.mu.Unlock()
	d.cond.Signal()
}

// close stops accepting callbacks. The worker delivers what is already queued
// and then exits. The stream must publish done before calling close.
func (d *callbackDispatcher) close() {
	if d == nil {
		return
	}
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		d.cond.Broadcast()
	})
}

// wait blocks until the worker exits or timeout elapses. Zero returns at once,
// and CallbackWaitUnbounded waits without a limit. A call made from a callback
// returns at once, because the worker cannot finish while it waits on itself.
func (d *callbackDispatcher) wait(timeout time.Duration) {
	if d == nil || timeout <= 0 || d.workerID.Load() == goroutineID() {
		return
	}
	if timeout == CallbackWaitUnbounded {
		<-d.done
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-d.done:
	case <-timer.C:
	}
}

// goroutineID returns the calling goroutine's ID from its stack header. It runs
// only on Close and on worker start, never on a per-record path.
func goroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	header := bytes.TrimPrefix(buf[:n], []byte("goroutine "))
	if i := bytes.IndexByte(header, ' '); i >= 0 {
		header = header[:i]
	}
	id, _ := strconv.ParseUint(string(header), 10, 64)
	return id
}
