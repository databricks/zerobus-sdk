package zerobus

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"unsafe"
)

// TestFfiStructSizesMatchGoMirrors compares the size the native library
// reports for each mirrored public struct with the compile-time size of the
// cgo mirror declared in ffi.go and arrow_ffi.go, so a layout drift fails
// here instead of corrupting the native call.
func TestFfiStructSizesMatchGoMirrors(t *testing.T) {
	for name, mirrors := range map[string]map[int32]uintptr{
		"ffi.go":       ffiMirrorStructSizes(),
		"arrow_ffi.go": ffiArrowMirrorStructSizes(),
	} {
		t.Run(name, func(t *testing.T) {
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
		})
	}
}

// TestCheckFfiAbiVersionRejectsMismatchedVersion pins the load-time check: a
// library that reports another ABI version gives a non-retryable error that
// names both versions; the expected version passes.
func TestCheckFfiAbiVersionRejectsMismatchedVersion(t *testing.T) {
	if err := checkFfiAbiVersion(expectedFfiAbiVersion); err != nil {
		t.Fatalf("expected ABI version %d to pass, got %v", expectedFfiAbiVersion, err)
	}

	err := checkFfiAbiVersion(expectedFfiAbiVersion + 1)
	var zerr *ZerobusError
	if !errors.As(err, &zerr) {
		t.Fatalf("expected a *ZerobusError, got %T: %v", err, err)
	}
	if zerr.IsRetryable {
		t.Error("expected an ABI mismatch to be non-retryable")
	}
	want := fmt.Sprintf("expected ABI version %d, found %d",
		expectedFfiAbiVersion, expectedFfiAbiVersion+1)
	if !strings.Contains(zerr.Message, want) {
		t.Errorf("expected the message to contain %q, got %q", want, zerr.Message)
	}
}

// TestNewProtoSchemaFromUCJSONChecksAbi pins the ABI check on the schema
// entry point, which can be a program's first FFI call: a cached mismatch is
// returned before the native call and no schema is created.
func TestNewProtoSchemaFromUCJSONChecksAbi(t *testing.T) {
	if err := checkFfiAbi(); err != nil {
		t.Fatalf("expected the linked library to pass the ABI check, got %v", err)
	}
	mismatch := checkFfiAbiVersion(expectedFfiAbiVersion + 1)
	ffiAbiCheckErr = mismatch
	t.Cleanup(func() { ffiAbiCheckErr = nil })

	schema, err := NewProtoSchemaFromUCJSON(testUCTableJSON)
	if schema != nil {
		schema.Free()
		t.Fatal("NewProtoSchemaFromUCJSON returned a schema, want nil")
	}
	if err != mismatch {
		t.Fatalf("expected the cached ABI mismatch error, got %v", err)
	}
}

// TestConvertConfigToCSetsStructSize checks that both conversion paths set
// struct_size to the mirror's size, and that the nil path reads the native
// defaults through the out-param call.
func TestConvertConfigToCSetsStructSize(t *testing.T) {
	defaults := DefaultStreamConfigurationOptions()
	for name, opts := range map[string]*StreamConfigurationOptions{"nil": nil, "custom": defaults} {
		c := convertConfigToC(opts, 0)
		if got, want := uintptr(c.struct_size), unsafe.Sizeof(c); got != want {
			t.Errorf("%s: struct_size = %d, want %d", name, got, want)
		}
		if got := uint64(c.max_inflight_requests); got != defaults.MaxInflightRequests {
			t.Errorf("%s: max_inflight_requests = %d, want %d", name, got, defaults.MaxInflightRequests)
		}
		if got := RecordType(c.record_type); got != RecordTypeProto {
			t.Errorf("%s: record_type = %d, want %d", name, got, RecordTypeProto)
		}
	}
}
