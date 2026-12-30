//go:build zerobus_pat

package zerobus

/*
#include <stdlib.h>
#include <stdint.h>

// The FFI exports this only when built with its pat-auth Cargo feature. cgo
// compiles a C wrapper for each C function a file calls, and every program that
// imports the package links those wrappers, so only zerobus_pat builds may call
// it. The SDK handle, options and result cross as void*: their types are
// declared in ffi.go's preamble, and a cgo preamble covers only its own file.
// Object pointers all pass the same way, so the call matches zerobus.h.
extern void* zerobus_sdk_create_stream_with_pat(void* sdk,
                                                const char* table_name,
                                                const uint8_t* descriptor_proto_bytes,
                                                uintptr_t descriptor_proto_len,
                                                const char* token,
                                                const void* options,
                                                void* result);
*/
import "C"
import (
	"runtime"
	"strings"
	"unicode/utf8"
	"unsafe"
)

// CreateStreamWithPersonalAccessToken creates a new JSON or Protocol Buffer stream
// authenticated with a Databricks personal access token (PAT).
//
// Private Preview: PAT authentication for Zerobus requires server-side
// enablement. This method is compiled only with the zerobus_pat build tag
// (go build -tags zerobus_pat), and a program built with the tag needs an FFI
// archive built with PAT support to link; see the README.
//
// Create the PAT with the `zerobus` API scope in the workspace that the Zerobus
// endpoint belongs to. The SDK sends it as given, as a bearer token, when it
// creates or recovers the stream, and never logs it. The SDK cannot refresh a
// PAT: once it expires or is revoked, creating or recovering the stream fails
// with a non-retryable error. NewZerobusSdk still takes a workspace URL
// argument; PAT authentication does not use it.
//
// PAT authentication works with JSON and Protocol Buffer streams only. Arrow
// Flight streams do not support it yet; use CreateArrowStream (OAuth),
// CreateArrowStreamWithFederatedToken, or CreateArrowStreamWithHeadersProvider
// for them.
//
// Parameters:
//   - tableProps: Table properties including name and optional protobuf descriptor
//   - token: Databricks personal access token
//   - options: Stream configuration options (nil for defaults)
//
// Returns an error if:
//   - The token is empty or whitespace-only, contains a NUL byte, or is not
//     valid UTF-8 (non-retryable)
//   - The token contains a control character other than tab, such as CR or LF,
//     or DEL: bytes that an HTTP header value cannot carry (non-retryable; the
//     token is not sent)
//   - Invalid table name format
//   - The token is rejected, expired, or revoked (non-retryable). The SDK does
//     not trim the token it sends.
//   - Insufficient permissions
//   - Network connectivity issues
//
// Example:
//
//	stream, err := sdk.CreateStreamWithPersonalAccessToken(
//	    TableProperties{
//	        TableName: "catalog.schema.table",
//	        DescriptorProto: descriptorBytes,
//	    },
//	    os.Getenv("DATABRICKS_TOKEN"),
//	    nil, // use default options
//	)
func (s *ZerobusSdk) CreateStreamWithPersonalAccessToken(
	tableProps TableProperties,
	token string,
	options *StreamConfigurationOptions,
) (*ZerobusStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}
	// C strings end at the first NUL, so the FFI would otherwise send a
	// truncated token.
	if strings.IndexByte(token, 0) >= 0 {
		return nil, &ZerobusError{
			Message:     "personal access token must not contain a NUL byte",
			IsRetryable: false,
		}
	}
	if !utf8.ValidString(token) {
		return nil, &ZerobusError{
			Message:     "personal access token must be valid UTF-8",
			IsRetryable: false,
		}
	}

	// Register before the native create, so no ack can arrive unregistered.
	ackKey := ackCallbacks.register(ackCallbackFromOptions(options))
	ptr, err := sdkCreateStreamWithPersonalAccessToken(
		s.ptr,
		tableProps.TableName,
		tableProps.DescriptorProto,
		token,
		options,
		ackKey,
	)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		ackCallbacks.remove(ackKey)
		return nil, err
	}

	stream := &ZerobusStream{ptr: ptr, ackKey: ackKey}

	// Set up finalizer for automatic cleanup
	runtime.SetFinalizer(stream, func(st *ZerobusStream) {
		st.Close()
	})

	return stream, nil
}

// sdkCreateStreamWithPersonalAccessToken creates a stream authenticated with a
// personal access token via FFI. It mirrors sdkCreateStream. The FFI copies the
// token before returning, so the C copy is freed here.
func sdkCreateStreamWithPersonalAccessToken(
	sdkPtr unsafe.Pointer,
	tableName string,
	descriptorProto []byte,
	token string,
	options *StreamConfigurationOptions,
	ackKey uint64,
) (unsafe.Pointer, error) {
	cTableName := C.CString(tableName)
	defer C.free(unsafe.Pointer(cTableName))

	cToken := C.CString(token)
	defer C.free(unsafe.Pointer(cToken))

	var cDescriptor *C.uint8_t
	var descriptorLen C.uintptr_t
	var pinner runtime.Pinner

	if len(descriptorProto) > 0 {
		defer pinner.Unpin()
		cDescriptor = (*C.uint8_t)(unsafe.SliceData(descriptorProto))
		pinner.Pin(cDescriptor)
		descriptorLen = C.uintptr_t(len(descriptorProto))
	}

	cOpts := convertConfigToC(options, ackKey)

	cres := newCResult()
	ptr := C.zerobus_sdk_create_stream_with_pat(
		sdkPtr,
		cTableName,
		cDescriptor,
		descriptorLen,
		cToken,
		unsafe.Pointer(&cOpts),
		unsafe.Pointer(&cres),
	)

	if ptr == nil {
		return nil, ffiResult(cres)
	}

	return ptr, nil
}
