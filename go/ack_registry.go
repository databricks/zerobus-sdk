package zerobus

import (
	"log"
	"sync"
	"sync/atomic"
	"unsafe"
)

// ackCallbackRegistry maps the integer key passed to the FFI as ack_user_data
// to the stream's AckCallback.
//
// The key, not a cgo.Handle, crosses the boundary: the ordinary-stream ack ABI
// has no free hook, so a callback may still arrive while or after the stream
// is freed. A lookup that misses (the key was removed at Close) just returns,
// where a deleted cgo.Handle would panic across C.
type ackCallbackRegistry struct {
	next      atomic.Uint64
	callbacks sync.Map // uint64 -> *ackEntry
}

var ackCallbacks ackCallbackRegistry

// ackEntryClosed is set in ackEntry.state once close has started. The bits
// below it count the dispatches that are running, or about to be checked.
const ackEntryClosed int64 = 1 << 62

// ackEntry is one registered callback and the dispatches running on it.
type ackEntry struct {
	cb AckCallback
	// state is ackEntryClosed | the number of dispatches in progress. A
	// dispatch adds one before it reads the closed bit, so once close sets the
	// bit, no dispatch starts user code, and the count only goes down.
	state atomic.Int64
	// drained is closed once the entry is closed and no dispatch runs.
	drained   chan struct{}
	drainOnce sync.Once
}

// enter starts a dispatch. It returns false, with nothing to undo, once the
// entry is closed; then the callback must not run. A true result must be
// followed by leave.
func (e *ackEntry) enter() bool {
	if e.state.Add(1)&ackEntryClosed != 0 {
		e.leave()
		return false
	}
	return true
}

// leave ends a dispatch started by enter. The last one after close signals
// drained.
func (e *ackEntry) leave() {
	if e.state.Add(-1) == ackEntryClosed {
		e.drainOnce.Do(func() { close(e.drained) })
	}
}

// close stops new dispatches. It returns a channel that is closed when the
// dispatches already running finish, or nil if none runs. Calling it again
// returns nil.
func (e *ackEntry) close() <-chan struct{} {
	for {
		s := e.state.Load()
		if s&ackEntryClosed != 0 {
			return nil
		}
		if e.state.CompareAndSwap(s, s|ackEntryClosed) {
			if s == 0 {
				e.drainOnce.Do(func() { close(e.drained) })
				return nil
			}
			return e.drained
		}
	}
}

// register stores cb and returns its key, or 0 (no callback) for a nil cb.
func (r *ackCallbackRegistry) register(cb AckCallback) uint64 {
	if cb == nil {
		return 0
	}
	key := r.next.Add(1)
	r.callbacks.Store(key, &ackEntry{cb: cb, drained: make(chan struct{})})
	return key
}

// lookup returns the callback for key, if it is still registered.
func (r *ackCallbackRegistry) lookup(key uint64) (AckCallback, bool) {
	entry, ok := r.lookupEntry(key)
	if !ok {
		return nil, false
	}
	return entry.cb, true
}

func (r *ackCallbackRegistry) lookupEntry(key uint64) (*ackEntry, bool) {
	value, ok := r.callbacks.Load(key)
	if !ok {
		return nil, false
	}
	return value.(*ackEntry), true
}

// remove drops key; later callbacks for it are ignored. Key 0 is a no-op.
func (r *ackCallbackRegistry) remove(key uint64) {
	if key != 0 {
		r.callbacks.Delete(key)
	}
}

// closeKey drops key and closes its entry, so no callback of it starts after
// this returns. It returns the channel that closes when the running callbacks
// finish, or nil if none runs. Key 0 returns nil.
func (r *ackCallbackRegistry) closeKey(key uint64) <-chan struct{} {
	if key == 0 {
		return nil
	}
	value, ok := r.callbacks.LoadAndDelete(key)
	if !ok {
		return nil
	}
	return value.(*ackEntry).close()
}

// releaseNative frees a native stream after the FFI has closed it. It first
// closes the callbacks of key, so no user callback starts after it returns.
// If a callback still runs, free runs in a goroutine once it returns, so the
// caller (Close) does not wait for it again. A callback that never returns
// keeps the native stream alive for the life of the process.
func releaseNative(key uint64, ptr unsafe.Pointer, free func(unsafe.Pointer)) {
	drained := ackCallbacks.closeKey(key)
	if drained == nil {
		free(ptr)
		return
	}
	go func() {
		<-drained
		free(ptr)
	}()
}

// dispatchAck delivers an ack to the callback registered under key. The cgo
// trampoline goAckOnAck only converts its arguments and calls this.
func dispatchAck(key uint64, offset int64) {
	entry, ok := ackCallbacks.lookupEntry(key)
	if !ok || !entry.enter() {
		return // The stream was closed; drop the late callback.
	}
	defer entry.leave()
	defer recoverAckCallbackPanic("OnAck", offset)
	entry.cb.OnAck(offset)
}

// dispatchError delivers an error to the callback registered under key, as a
// *ZerobusError carrying the SDK's message.
func dispatchError(key uint64, offset int64, message string) {
	entry, ok := ackCallbacks.lookupEntry(key)
	if !ok || !entry.enter() {
		return // The stream was closed; drop the late callback.
	}
	defer entry.leave()
	defer recoverAckCallbackPanic("OnError", offset)
	entry.cb.OnError(offset, &ZerobusError{Message: message, IsRetryable: false})
}

// recoverAckCallbackPanic stops a panic in user callback code from unwinding
// into the Rust caller, which would abort the process.
func recoverAckCallbackPanic(method string, offset int64) {
	if r := recover(); r != nil {
		log.Printf("zerobus: AckCallback.%s(offset %d) panicked: %v", method, offset, r)
	}
}

// ackCallbackFromOptions returns the options' callback, or nil.
func ackCallbackFromOptions(options *StreamConfigurationOptions) AckCallback {
	if options == nil {
		return nil
	}
	return options.AckCallback
}
