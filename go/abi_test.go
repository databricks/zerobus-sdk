package zerobus

import "testing"

// TestFfiStructSizesMatchGoMirrors compares the size the native library
// reports for each mirrored public struct with the compile-time size of the
// cgo mirror declared in ffi.go and arrow_ffi.go, so a layout drift fails
// here instead of corrupting the native call.
func TestFfiStructSizesMatchGoMirrors(t *testing.T) {
	mirrors := ffiMirrorStructSizes()
	for kind, size := range ffiArrowMirrorStructSizes() {
		mirrors[kind] = size
	}
	if len(mirrors) == 0 {
		t.Fatal("no mirror struct sizes were collected")
	}
	for kind, mirrorSize := range mirrors {
		nativeSize := ffiStructSize(kind)
		if nativeSize != mirrorSize {
			t.Errorf("struct kind %d: native reports size %d, cgo mirror is %d",
				kind, nativeSize, mirrorSize)
		}
	}
}

// TestFfiStructSizeUnknownKindsReturnZero pins the documented out-of-range
// behavior: unknown, zero and negative kinds report no size.
func TestFfiStructSizeUnknownKindsReturnZero(t *testing.T) {
	for _, kind := range []int32{0, -1, 9999} {
		if got := ffiStructSize(kind); got != 0 {
			t.Errorf("struct kind %d: expected 0, got %d", kind, got)
		}
	}
}
