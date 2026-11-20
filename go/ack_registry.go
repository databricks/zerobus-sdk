package zerobus

import (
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
	cb, ok := value.(AckCallback)
	return cb, ok
}

// remove drops key; later callbacks for it are ignored. Key 0 is a no-op.
func (r *ackCallbackRegistry) remove(key uint64) {
	if key != 0 {
		r.callbacks.Delete(key)
	}
}

// ackCallbackFromOptions returns the options' callback, or nil.
func ackCallbackFromOptions(options *StreamConfigurationOptions) AckCallback {
	if options == nil {
		return nil
	}
	return options.AckCallback
}
