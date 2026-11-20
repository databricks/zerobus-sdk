package zerobus

import (
	"log"
	"sync"
	"sync/atomic"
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
	callbacks sync.Map // uint64 -> AckCallback
}

var ackCallbacks ackCallbackRegistry

// register stores cb and returns its key, or 0 (no callback) for a nil cb.
func (r *ackCallbackRegistry) register(cb AckCallback) uint64 {
	if cb == nil {
		return 0
	}
	key := r.next.Add(1)
	r.callbacks.Store(key, cb)
	return key
}

// lookup returns the callback for key, if it is still registered.
func (r *ackCallbackRegistry) lookup(key uint64) (AckCallback, bool) {
	value, ok := r.callbacks.Load(key)
	if !ok {
		return nil, false
	}
	return value.(AckCallback), true
}

// remove drops key; later callbacks for it are ignored. Key 0 is a no-op.
func (r *ackCallbackRegistry) remove(key uint64) {
	if key != 0 {
		r.callbacks.Delete(key)
	}
}

// dispatchAck delivers an ack to the callback registered under key. The cgo
// trampoline goAckOnAck only converts its arguments and calls this.
func dispatchAck(key uint64, offset int64) {
	cb, ok := ackCallbacks.lookup(key)
	if !ok {
		return // The stream was closed; drop the late callback.
	}
	defer recoverAckCallbackPanic("OnAck", offset)
	cb.OnAck(offset)
}

// dispatchError delivers an error to the callback registered under key, as a
// *ZerobusError carrying the SDK's message.
func dispatchError(key uint64, offset int64, message string) {
	cb, ok := ackCallbacks.lookup(key)
	if !ok {
		return // The stream was closed; drop the late callback.
	}
	defer recoverAckCallbackPanic("OnError", offset)
	cb.OnError(offset, &ZerobusError{Message: message, IsRetryable: false})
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
