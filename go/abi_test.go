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

// headerFieldOffsets lists the expected 64-bit field offsets of each mirrored
// struct. The Rust test ffi_field_offsets_match_go_mirrors (rust/ffi/src/tests.rs)
// pins the same numbers, so a native reorder fails Rust CI and a Go mirror
// drift fails here. Change both tables together; a new mirrored field goes in
// both and in the zb_ffi_field_offsets or zb_arrow_field_offsets preamble table.
var headerFieldOffsets = map[string]map[string]uintptr{
	"CResult": {
		"struct_size": 0, "success": 8, "error_message": 16,
		"is_retryable": 24, "error_code": 28, "grpc_code": 32,
	},
	"CStreamConfigurationOptions": {
		"struct_size":                        0,
		"max_inflight_requests":              8,
		"recovery":                           16,
		"recovery_timeout_ms":                24,
		"recovery_backoff_ms":                32,
		"recovery_retries":                   40,
		"server_lack_of_ack_timeout_ms":      48,
		"flush_timeout_ms":                   56,
		"record_type":                        64,
		"stream_paused_max_wait_time_ms":     72,
		"has_stream_paused_max_wait_time_ms": 80,
		"callback_max_wait_time_ms":          88,
		"has_callback_max_wait_time_ms":      96,
		"ack_on_ack":                         104,
		"ack_on_error":                       112,
		"ack_user_data":                      120,
		"has_max_ingest_payload_bytes":       128,
		"max_ingest_payload_bytes":           136,
		"has_offset_id_seed":                 144,
		"offset_id_seed":                     152,
		"has_create_retries":                 160,
		"create_retries":                     164,
	},
	"CRecord":      {"is_json": 0, "data": 8, "data_len": 16},
	"CRecordArray": {"records": 0, "len": 8},
	"CHeader":      {"key": 0, "value": 8},
	"CHeaders": {
		"struct_size": 0, "headers": 8, "count": 16, "error_message": 24,
	},
	"CIdpToken": {
		"struct_size": 0, "token": 8, "error_message": 16,
		"is_retryable": 24, "reserved0": 25,
	},
	"CArrowStreamConfigurationOptions": {
		"struct_size":                        0,
		"max_inflight_batches":               8,
		"recovery":                           16,
		"recovery_timeout_ms":                24,
		"recovery_backoff_ms":                32,
		"recovery_retries":                   40,
		"server_lack_of_ack_timeout_ms":      48,
		"flush_timeout_ms":                   56,
		"connection_timeout_ms":              64,
		"ipc_compression":                    72,
		"has_stream_paused_max_wait_time_ms": 76,
		"stream_paused_max_wait_time_ms":     80,
		"dictionary_handling":                88,
		"reserved0":                          92,
		"has_create_retries":                 96,
		"create_retries":                     100,
		"stats_callback":                     104,
		"stats_user_data":                    112,
	},
	"CArrowBatchArray": {"batches": 0, "lengths": 8, "count": 16},
}

// TestFfiFieldOffsetsMatchPinned compares the field offsets of each mirror,
// as the C compiler lays out each preamble of ffi.go and arrow_ffi.go, with
// the offsets pinned in rust/ffi. The size test misses two swapped fields of
// the same size; this test catches them, also in only one preamble.
func TestFfiFieldOffsetsMatchPinned(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("the expected offsets are for 64-bit targets")
	}
	for name, tc := range map[string]struct {
		offsets map[string]map[string]uintptr
		structs int
	}{
		"ffi.go":       {ffiMirrorFieldOffsets(), len(ffiMirrorStructSizes())},
		"arrow_ffi.go": {ffiArrowMirrorFieldOffsets(), len(ffiArrowMirrorStructSizes())},
	} {
		t.Run(name, func(t *testing.T) {
			if len(tc.offsets) != tc.structs {
				t.Errorf("offsets cover %d structs, the size check covers %d",
					len(tc.offsets), tc.structs)
			}
			for structName, fields := range tc.offsets {
				want, ok := headerFieldOffsets[structName]
				if !ok {
					t.Errorf("%s: no expected offsets", structName)
					continue
				}
				if len(fields) != len(want) {
					t.Errorf("%s: preamble lists %d fields, rust/ffi pins %d",
						structName, len(fields), len(want))
				}
				for field, wantOffset := range want {
					got, ok := fields[field]
					if !ok {
						t.Errorf("%s.%s: missing from the preamble offsets", structName, field)
						continue
					}
					if got != wantOffset {
						t.Errorf("%s.%s: preamble offset %d, expected offset (pinned in rust/ffi) %d",
							structName, field, got, wantOffset)
					}
				}
			}
		})
	}
}

// TestFfiGoMirrorFieldsAreAllPinned walks every field of the Go type cgo made
// for each mirror, so a mirror field missing from headerFieldOffsets fails
// here. cgo's padding fields ("_") are skipped.
func TestFfiGoMirrorFieldsAreAllPinned(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("the expected offsets are for 64-bit targets")
	}
	types := ffiMirrorGoTypes()
	for name, typ := range ffiArrowMirrorGoTypes() {
		types[name] = typ
	}
	if len(types) != len(headerFieldOffsets) {
		t.Errorf("Go types cover %d structs, headerFieldOffsets has %d",
			len(types), len(headerFieldOffsets))
	}
	for structName, typ := range types {
		want, ok := headerFieldOffsets[structName]
		if !ok {
			t.Errorf("%s: no expected offsets", structName)
			continue
		}
		seen := 0
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			if field.Name == "_" {
				continue
			}
			seen++
			wantOffset, ok := want[field.Name]
			if !ok {
				t.Errorf("%s.%s: mirror field has no expected offset", structName, field.Name)
				continue
			}
			if field.Offset != wantOffset {
				t.Errorf("%s.%s: Go mirror offset %d, expected offset (pinned in rust/ffi) %d",
					structName, field.Name, field.Offset, wantOffset)
			}
		}
		if seen != len(want) {
			t.Errorf("%s: Go mirror has %d fields, rust/ffi pins %d", structName, seen, len(want))
		}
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
		c := convertConfigToC(opts)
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
