package zerobus

import (
	"testing"
	"unsafe"
)

// WaitForOffset answers a negative offset before the native call, so these
// streams' handles are never dereferenced.
func TestWaitForOffsetNegativeOffsets(t *testing.T) {
	ptr := unsafe.Pointer(&struct{ b byte }{}) // never dereferenced
	const want = "WaitForOffset called with a negative offset"

	waits := map[string]func(int64) error{
		"ZerobusStream":           (&ZerobusStream{ptr: ptr}).WaitForOffset,
		"ZerobusPersistentStream": (&ZerobusPersistentStream{ptr: ptr}).WaitForOffset,
	}
	for name, wait := range waits {
		t.Run(name, func(t *testing.T) {
			if err := wait(emptyBatchOffset); err != nil {
				t.Errorf("WaitForOffset(-1) = %v, want nil for the empty-batch offset", err)
			}
			assertPermanent(t, "WaitForOffset(-2)", wait(-2), want)
		})
	}

	t.Run("ZerobusArrowStream", func(t *testing.T) {
		stream := &ZerobusArrowStream{ptr: ptr}
		for _, offset := range []int64{-1, -2} {
			assertPermanent(t, "WaitForOffset", stream.WaitForOffset(offset), want)
		}
	})
}

// The documented empty-batch result is the offset WaitForOffset skips.
func TestEmptyBatchReturnsEmptyBatchOffset(t *testing.T) {
	ptr := unsafe.Pointer(&struct{ b byte }{}) // never dereferenced
	ingests := map[string]func([]interface{}) (int64, error){
		"ZerobusStream":           (&ZerobusStream{ptr: ptr}).IngestRecordsOffset,
		"ZerobusPersistentStream": (&ZerobusPersistentStream{ptr: ptr}).IngestRecordsOffset,
	}
	for name, ingest := range ingests {
		t.Run(name, func(t *testing.T) {
			offset, err := ingest(nil)
			if offset != emptyBatchOffset || err != nil {
				t.Errorf("IngestRecordsOffset(nil) = (%d, %v), want (%d, nil)", offset, err, emptyBatchOffset)
			}
		})
	}
}
