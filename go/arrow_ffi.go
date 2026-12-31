package zerobus

/*
#cgo linux,amd64 LDFLAGS: ${SRCDIR}/lib/linux_amd64/libzerobus_ffi.a -ldl -lpthread -lm -lresolv -lgcc_s
#cgo linux,arm64 LDFLAGS: ${SRCDIR}/lib/linux_arm64/libzerobus_ffi.a -ldl -lpthread -lm -lresolv -lgcc_s
#cgo darwin,amd64 LDFLAGS: ${SRCDIR}/lib/darwin_amd64/libzerobus_ffi.a -framework CoreFoundation -framework Security -liconv
#cgo darwin,arm64 LDFLAGS: ${SRCDIR}/lib/darwin_arm64/libzerobus_ffi.a -framework CoreFoundation -framework Security -liconv
#cgo windows,amd64 LDFLAGS: ${SRCDIR}/lib/windows_amd64/libzerobus_ffi.a -lws2_32 -luserenv -lbcrypt -lntdll
#cgo CFLAGS: -I${SRCDIR}/../rust/ffi -Wno-implicit-function-declaration

#include <stdlib.h>
#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>
#include <string.h>

// Opaque SDK handle (forward declaration matches ffi.go's translation unit).
typedef struct CZerobusSdk { uint8_t _private[0]; } CZerobusSdk;

// Result type (identical layout to CResult in ffi.go).
typedef struct CResult {
    uintptr_t struct_size;
    bool success;
    char *error_message;
    bool is_retryable;
    int32_t error_code;
    int32_t grpc_code;
} CResult;

// Header types used by the headers-provider callback (same as ffi.go).
typedef struct CHeader {
    char *key;
    char *value;
} CHeader;

typedef struct CHeaders {
    uintptr_t struct_size;
    CHeader *headers;
    uintptr_t count;
    char *error_message;
} CHeaders;

typedef void (*HeadersProviderCallback)(void *user_data, CHeaders *out);
typedef void (*HeadersProviderFreeCallback)(void *user_data);

// Arrow stream opaque handle.
typedef struct CArrowStream { uint8_t _private[0]; } CArrowStream;

// Arrow stream configuration options.
#define ZEROBUS_ARROW_COMPRESSION_NONE -1
#define ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME 0
#define ZEROBUS_ARROW_COMPRESSION_ZSTD 1
#define ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD 2
#define ZEROBUS_ARROW_DICTIONARY_HYDRATE 0
#define ZEROBUS_ARROW_DICTIONARY_RESEND 1
#define ZEROBUS_ARROW_DICTIONARY_DELTA 2
typedef struct CArrowStreamConfigurationOptions {
    uintptr_t struct_size;
    uint64_t  max_inflight_batches;
    bool      recovery;
    uint64_t  recovery_timeout_ms;
    uint64_t  recovery_backoff_ms;
    uint32_t  recovery_retries;
    uint64_t  server_lack_of_ack_timeout_ms;
    uint64_t  flush_timeout_ms;
    uint64_t  connection_timeout_ms;
    int32_t   ipc_compression;
    bool      has_stream_paused_max_wait_time_ms;
    uint64_t  stream_paused_max_wait_time_ms;
    int32_t   dictionary_handling;
    uint32_t  reserved0;
    bool      has_create_retries;
    uint32_t  create_retries;
    void    (*stats_callback)(const void *, void *);
    void     *stats_user_data;
} CArrowStreamConfigurationOptions;

// Array of Arrow IPC-encoded batches returned by get_unacked_batches.
typedef struct CArrowBatchArray {
    uint8_t  **batches;
    uintptr_t *lengths;
    uintptr_t  count;
} CArrowBatchArray;

// Forward declare the Go-exported callbacks (defined in ffi.go).
// They take the cgo.Handle as an integer; see ffi.go.
extern void goGetHeaders(uintptr_t handle, CHeader **headers, uintptr_t *count, char **error);
extern void goFreeHeadersProvider(uintptr_t handle);

// C callback wrapper for arrow streams — calls the same Go function as the
// regular stream callback. We define it here as a static so it exists in this
// translation unit without conflicting with ffi.go's cHeadersCallback.
static void cArrowHeadersCallback(void *userData, CHeaders *out) {
    if (out == NULL) return;
    uintptr_t size = out->struct_size;
    if (size < sizeof(out->struct_size)) return;
    if (size > sizeof(CHeaders)) size = sizeof(CHeaders);
    out->struct_size = size;
    // The original fields are required; later fields may be absent.
    if (size < offsetof(CHeaders, error_message) + sizeof(out->error_message)) return;
    CHeader *headers = NULL;
    uintptr_t count = 0;
    char *error = NULL;
    goGetHeaders((uintptr_t)userData, &headers, &count, &error);
    out->headers = headers;
    out->count = count;
    out->error_message = error;
}

// Invoke the bridge with an integer handle for package tests.
static void testArrowHeadersCallback(uintptr_t handle, CHeaders *out) {
    cArrowHeadersCallback((void *)handle, out);
}

// Same as ffi.go's cFreeHeadersProvider; a distinct static keeps this
// translation unit self-contained.
static void cArrowFreeHeadersProvider(void *userData) {
    goFreeHeadersProvider((uintptr_t)userData);
}

// Arrow FFI function declarations.
extern CArrowStream *zerobus_sdk_create_arrow_stream(
    CZerobusSdk *sdk,
    const char *table_name,
    const uint8_t *schema_ipc_bytes,
    uintptr_t schema_ipc_len,
    const char *client_id,
    const char *client_secret,
    const CArrowStreamConfigurationOptions *options,
    CResult *result);

extern CArrowStream *zerobus_sdk_create_arrow_stream_with_headers_provider(
    CZerobusSdk *sdk,
    const char *table_name,
    const uint8_t *schema_ipc_bytes,
    uintptr_t schema_ipc_len,
    HeadersProviderCallback headers_callback,
    void *user_data,
    HeadersProviderFreeCallback free_user_data,
    const CArrowStreamConfigurationOptions *options,
    CResult *result);

// External-IdP token federation (see ffi.go for the callback contract).
typedef struct CIdpToken {
    uintptr_t struct_size;
    char *token;
    char *error_message;
    bool is_retryable;
    uint8_t reserved0[7];
} CIdpToken;

typedef void (*IdpTokenSupplierCallback)(void *user_data, CIdpToken *out);

// Struct kinds for the C structs mirrored in this preamble; values must match
// zerobus.h.
#define ZEROBUS_STRUCT_RESULT 1
#define ZEROBUS_STRUCT_HEADER 5
#define ZEROBUS_STRUCT_HEADERS 6
#define ZEROBUS_STRUCT_ARROW_STREAM_CONFIGURATION_OPTIONS 7
#define ZEROBUS_STRUCT_ARROW_BATCH_ARRAY 8
#define ZEROBUS_STRUCT_IDP_TOKEN 10
#define ZEROBUS_STRUCT_STREAM_AUTH 11
extern uintptr_t zerobus_ffi_struct_size(int32_t kind);

extern void goGetIdpToken(uintptr_t handle, char **token, char **error, bool *isRetryable);
extern void goFreeIdpTokenSupplier(uintptr_t handle);

// Distinct statics from ffi.go's so the two translation units do not conflict.
static void cArrowIdpTokenCallback(void *userData, CIdpToken *out) {
    if (out == NULL) return;
    uintptr_t size = out->struct_size;
    if (size < sizeof(out->struct_size)) return;
    if (size > sizeof(CIdpToken)) size = sizeof(CIdpToken);
    out->struct_size = size;
    if (size < offsetof(CIdpToken, is_retryable) + sizeof(out->is_retryable)) return;
    char *token = NULL, *error = NULL;
    bool retryable = false;
    goGetIdpToken((uintptr_t)userData, &token, &error, &retryable);
    out->token = token;
    out->error_message = error;
    out->is_retryable = retryable;
}

// Invoke the IdP token bridge with an integer handle for package tests.
static void testArrowIdpTokenCallback(uintptr_t handle, CIdpToken *out) {
    cArrowIdpTokenCallback((void *)handle, out);
}

static void cArrowFreeIdpTokenSupplier(void *userData) {
    goFreeIdpTokenSupplier((uintptr_t)userData);
}

extern CArrowStream *zerobus_sdk_create_arrow_stream_with_federated_token(
    CZerobusSdk *sdk,
    const char *table_name,
    const uint8_t *schema_ipc_bytes,
    uintptr_t schema_ipc_len,
    IdpTokenSupplierCallback idp_token_callback,
    void *user_data,
    HeadersProviderFreeCallback free_user_data,
    const char *client_id,
    const char *cache_identity,
    const CArrowStreamConfigurationOptions *options,
    CResult *result);

// Each wrapper takes the cgo.Handle as an integer and passes it as user_data.
static CArrowStream *createArrowStreamWithHeadersProvider(
    CZerobusSdk *sdk,
    const char *table_name,
    const uint8_t *schema_ipc_bytes,
    uintptr_t schema_ipc_len,
    uintptr_t handle,
    const CArrowStreamConfigurationOptions *options,
    CResult *result) {
    return zerobus_sdk_create_arrow_stream_with_headers_provider(
        sdk, table_name, schema_ipc_bytes, schema_ipc_len,
        cArrowHeadersCallback, (void *)handle, cArrowFreeHeadersProvider, options, result);
}

static CArrowStream *createArrowStreamWithFederatedToken(
    CZerobusSdk *sdk,
    const char *table_name,
    const uint8_t *schema_ipc_bytes,
    uintptr_t schema_ipc_len,
    uintptr_t handle,
    const char *client_id,
    const char *cache_identity,
    const CArrowStreamConfigurationOptions *options,
    CResult *result) {
    return zerobus_sdk_create_arrow_stream_with_federated_token(
        sdk, table_name, schema_ipc_bytes, schema_ipc_len,
        cArrowIdpTokenCallback, (void *)handle, cArrowFreeIdpTokenSupplier,
        client_id, cache_identity, options, result);
}

extern void    zerobus_arrow_stream_free(CArrowStream *stream);
extern int64_t zerobus_arrow_stream_ingest_batch(CArrowStream *stream, const uint8_t *ipc_bytes, uintptr_t ipc_len, CResult *result);
extern bool    zerobus_arrow_stream_wait_for_offset(CArrowStream *stream, int64_t offset, CResult *result);
extern bool    zerobus_arrow_stream_flush(CArrowStream *stream, CResult *result);
extern bool    zerobus_arrow_stream_close(CArrowStream *stream, CResult *result);
extern CArrowBatchArray zerobus_arrow_stream_get_unacked_batches(CArrowStream *stream, CResult *result);
extern void    zerobus_arrow_free_batch_array(CArrowBatchArray array);
extern bool    zerobus_arrow_stream_is_closed(CArrowStream *stream);

// Shared cleanup helper (from ffi.go's translation unit).
extern void zerobus_free_error_message(char *message);
// Field offsets of the mirrored structs as this preamble lays them out, for
// the ABI test. cgo merges a C type that both preambles declare into one Go
// type, so unsafe.Offsetof cannot see a field order that differs in ffi.go.
typedef struct { const char *type_name; const char *field; size_t offset; } zb_arrow_field_offset;
#define ZB_ARROW_OFFSET(t, f) { #t, #f, offsetof(t, f) }
static const zb_arrow_field_offset zb_arrow_field_offsets[] = {
    ZB_ARROW_OFFSET(CResult, struct_size),
    ZB_ARROW_OFFSET(CResult, success),
    ZB_ARROW_OFFSET(CResult, error_message),
    ZB_ARROW_OFFSET(CResult, is_retryable),
    ZB_ARROW_OFFSET(CResult, error_code),
    ZB_ARROW_OFFSET(CResult, grpc_code),
    ZB_ARROW_OFFSET(CHeader, key),
    ZB_ARROW_OFFSET(CHeader, value),
    ZB_ARROW_OFFSET(CHeaders, struct_size),
    ZB_ARROW_OFFSET(CHeaders, headers),
    ZB_ARROW_OFFSET(CHeaders, count),
    ZB_ARROW_OFFSET(CHeaders, error_message),
    ZB_ARROW_OFFSET(CIdpToken, struct_size),
    ZB_ARROW_OFFSET(CIdpToken, token),
    ZB_ARROW_OFFSET(CIdpToken, error_message),
    ZB_ARROW_OFFSET(CIdpToken, is_retryable),
    ZB_ARROW_OFFSET(CIdpToken, reserved0),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, struct_size),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, max_inflight_batches),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, recovery),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, recovery_timeout_ms),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, recovery_backoff_ms),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, recovery_retries),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, server_lack_of_ack_timeout_ms),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, flush_timeout_ms),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, connection_timeout_ms),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, ipc_compression),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, has_stream_paused_max_wait_time_ms),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, stream_paused_max_wait_time_ms),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, dictionary_handling),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, reserved0),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, has_create_retries),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, create_retries),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, stats_callback),
    ZB_ARROW_OFFSET(CArrowStreamConfigurationOptions, stats_user_data),
    ZB_ARROW_OFFSET(CArrowBatchArray, batches),
    ZB_ARROW_OFFSET(CArrowBatchArray, lengths),
    ZB_ARROW_OFFSET(CArrowBatchArray, count),
};
static size_t zb_arrow_field_offsets_count(void) {
    return sizeof(zb_arrow_field_offsets) / sizeof(zb_arrow_field_offsets[0]);
}
static zb_arrow_field_offset zb_arrow_field_offset_at(size_t i) { return zb_arrow_field_offsets[i]; }

*/
import "C"
import (
	"reflect"
	"runtime"
	"unsafe"
)

// These package-test helpers call the actual C bridges.
func ffiTestArrowHeadersCallback(handle uintptr, out unsafe.Pointer) {
	C.testArrowHeadersCallback(C.uintptr_t(handle), (*C.CHeaders)(out))
}

func ffiTestArrowIdpTokenCallback(handle uintptr, out unsafe.Pointer) {
	C.testArrowIdpTokenCallback(C.uintptr_t(handle), (*C.CIdpToken)(out))
}

// ffiArrowMirrorStructSizes returns the compile-time sizes of the C structs
// mirrored in arrow_ffi.go's cgo preamble, keyed by their
// ZEROBUS_STRUCT_* kind. The mirror-size test compares them with what the
// native library reports, so a preamble drift fails instead of corrupting the
// native call.
func ffiArrowMirrorStructSizes() map[int32]uintptr {
	return map[int32]uintptr{
		int32(C.ZEROBUS_STRUCT_RESULT):                             uintptr(C.sizeof_CResult),
		int32(C.ZEROBUS_STRUCT_HEADER):                             uintptr(C.sizeof_CHeader),
		int32(C.ZEROBUS_STRUCT_HEADERS):                            uintptr(C.sizeof_CHeaders),
		int32(C.ZEROBUS_STRUCT_IDP_TOKEN):                          uintptr(C.sizeof_CIdpToken),
		int32(C.ZEROBUS_STRUCT_ARROW_STREAM_CONFIGURATION_OPTIONS): uintptr(C.sizeof_CArrowStreamConfigurationOptions),
		int32(C.ZEROBUS_STRUCT_ARROW_BATCH_ARRAY):                  uintptr(C.sizeof_CArrowBatchArray),
	}
}

// ffiArrowMirrorFieldOffsets returns the field offsets of the C structs mirrored in
// arrow_ffi.go's cgo preamble, as its C compiler lays them out, keyed by struct
// name and then field name. The ABI test compares them with the expected
// offsets (pinned in rust/ffi), because a size check alone misses two swapped
// fields of the same size. A new mirrored field goes in the preamble's
// zb_arrow_field_offsets table and in headerFieldOffsets (abi_test.go).
func ffiArrowMirrorFieldOffsets() map[string]map[string]uintptr {
	out := map[string]map[string]uintptr{}
	for i := C.size_t(0); i < C.zb_arrow_field_offsets_count(); i++ {
		entry := C.zb_arrow_field_offset_at(i)
		typeName := C.GoString(entry.type_name)
		if out[typeName] == nil {
			out[typeName] = map[string]uintptr{}
		}
		out[typeName][C.GoString(entry.field)] = uintptr(entry.offset)
	}
	return out
}

// ffiArrowMirrorGoTypes returns the Go types cgo made for the structs mirrored in this
// file's preamble, so the ABI test can check that every field has an expected
// offset. The types both preambles declare are listed in ffi.go only: cgo merges them into one Go type.
func ffiArrowMirrorGoTypes() map[string]reflect.Type {
	return map[string]reflect.Type{
		"CArrowStreamConfigurationOptions": reflect.TypeOf(C.CArrowStreamConfigurationOptions{}),
		"CArrowBatchArray":                 reflect.TypeOf(C.CArrowBatchArray{}),
	}
}

// arrowFfiResult converts a C.CResult (from this translation unit) to a Go error.
func arrowFfiResult(cres C.CResult) error {
	if cres.success {
		return nil
	}
	var message string
	if cres.error_message != nil {
		message = C.GoString(cres.error_message)
		C.zerobus_free_error_message(cres.error_message)
	} else {
		message = "unknown error"
	}
	return &ZerobusError{
		Message:     message,
		IsRetryable: bool(cres.is_retryable),
	}
}

// convertArrowConfigToC converts Go arrow config to the C representation.
// Zero-valued fields fall back to defaults.
func convertArrowConfigToC(opts *ArrowStreamConfigurationOptions) C.CArrowStreamConfigurationOptions {
	// Go owns its defaults so they don't change when the bundled FFI library is rebuilt.
	if opts == nil {
		opts = DefaultArrowStreamConfigurationOptions()
	}
	d := DefaultArrowStreamConfigurationOptions()

	maxInflight := opts.MaxInflightBatches
	if maxInflight == 0 {
		maxInflight = d.MaxInflightBatches
	}
	recovery := true
	if opts.Recovery == RecoveryDisabled {
		recovery = false
	}
	recoveryTimeout := opts.RecoveryTimeoutMs
	if recoveryTimeout == 0 {
		recoveryTimeout = d.RecoveryTimeoutMs
	}
	recoveryBackoff := opts.RecoveryBackoffMs
	if recoveryBackoff == 0 {
		recoveryBackoff = d.RecoveryBackoffMs
	}
	recoveryRetries := opts.RecoveryRetries
	if recoveryRetries == 0 {
		recoveryRetries = d.RecoveryRetries
	}
	serverAckTimeout := opts.ServerLackOfAckTimeoutMs
	if serverAckTimeout == 0 {
		serverAckTimeout = d.ServerLackOfAckTimeoutMs
	}
	flushTimeout := opts.FlushTimeoutMs
	if flushTimeout == 0 {
		flushTimeout = d.FlushTimeoutMs
	}
	connTimeout := opts.ConnectionTimeoutMs
	if connTimeout == 0 {
		connTimeout = d.ConnectionTimeoutMs
	}
	// Map Go IPCCompressionType to the C wire values: -1=None, 0=LZ4, 1=Zstd.
	var ipcCompression C.int32_t
	switch opts.IPCCompression {
	case IPCCompressionNone:
		ipcCompression = C.ZEROBUS_ARROW_COMPRESSION_NONE
	case IPCCompressionLZ4Frame:
		ipcCompression = C.ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME
	default: // IPCCompressionDefault, IPCCompressionZstd
		ipcCompression = C.ZEROBUS_ARROW_COMPRESSION_ZSTD
	}

	var streamPausedMaxWait C.uint64_t
	var hasStreamPausedMaxWait C.bool
	if opts.StreamPausedMaxWaitTimeMs != nil {
		streamPausedMaxWait = C.uint64_t(*opts.StreamPausedMaxWaitTimeMs)
		hasStreamPausedMaxWait = true
	}

	config := C.CArrowStreamConfigurationOptions{
		struct_size:                        C.sizeof_CArrowStreamConfigurationOptions,
		max_inflight_batches:               C.uint64_t(maxInflight),
		recovery:                           C.bool(recovery),
		recovery_timeout_ms:                C.uint64_t(recoveryTimeout),
		recovery_backoff_ms:                C.uint64_t(recoveryBackoff),
		recovery_retries:                   C.uint32_t(recoveryRetries),
		server_lack_of_ack_timeout_ms:      C.uint64_t(serverAckTimeout),
		flush_timeout_ms:                   C.uint64_t(flushTimeout),
		connection_timeout_ms:              C.uint64_t(connTimeout),
		ipc_compression:                    ipcCompression,
		has_stream_paused_max_wait_time_ms: hasStreamPausedMaxWait,
		stream_paused_max_wait_time_ms:     streamPausedMaxWait,
		dictionary_handling:                C.ZEROBUS_ARROW_DICTIONARY_HYDRATE,
		reserved0:                          0,
	}
	if opts.CreateRetries != nil {
		config.has_create_retries = C.bool(true)
		config.create_retries = C.uint32_t(*opts.CreateRetries)
	}
	return config
}

// sdkCreateArrowStream creates an Arrow Flight stream with OAuth authentication.
func sdkCreateArrowStream(
	sdkPtr unsafe.Pointer,
	tableName string,
	schemaIpcBytes []byte,
	clientID string,
	clientSecret string,
	options *ArrowStreamConfigurationOptions,
) (unsafe.Pointer, error) {
	if err := checkNoNUL(noNUL{"table name", tableName}, noNUL{"client ID", clientID}, noNUL{"client secret", clientSecret}); err != nil {
		return nil, err
	}
	cTableName := C.CString(tableName)
	defer C.free(unsafe.Pointer(cTableName))
	cClientID := C.CString(clientID)
	defer C.free(unsafe.Pointer(cClientID))
	cClientSecret := C.CString(clientSecret)
	defer C.free(unsafe.Pointer(cClientSecret))

	var pinner runtime.Pinner
	defer pinner.Unpin()

	cSchema := (*C.uint8_t)(unsafe.SliceData(schemaIpcBytes))
	pinner.Pin(cSchema)

	cOpts := convertArrowConfigToC(options)
	cres := newCResult()
	ptr := C.zerobus_sdk_create_arrow_stream(
		(*C.CZerobusSdk)(sdkPtr),
		cTableName,
		cSchema,
		C.uintptr_t(len(schemaIpcBytes)),
		cClientID,
		cClientSecret,
		&cOpts,
		&cres,
	)
	if ptr == nil {
		return nil, arrowFfiResult(cres)
	}
	return unsafe.Pointer(ptr), nil
}

// sdkCreateArrowStreamWithHeadersProvider creates an Arrow Flight stream with a custom headers provider.
func sdkCreateArrowStreamWithHeadersProvider(
	sdkPtr unsafe.Pointer,
	tableName string,
	schemaIpcBytes []byte,
	headersProvider HeadersProvider,
	options *ArrowStreamConfigurationOptions,
) (unsafe.Pointer, error) {
	if err := checkNoNUL(noNUL{"table name", tableName}); err != nil {
		return nil, err
	}
	cTableName := C.CString(tableName)
	defer C.free(unsafe.Pointer(cTableName))

	var pinner runtime.Pinner
	defer pinner.Unpin()

	cSchema := (*C.uint8_t)(unsafe.SliceData(schemaIpcBytes))
	pinner.Pin(cSchema)

	// Hand the provider handle's ownership to the FFI; it is released via
	// goFreeHeadersProvider once the core is done with it (see ffi.go).
	handle := newHeadersProviderHandle(headersProvider)

	cOpts := convertArrowConfigToC(options)
	cres := newCResult()
	ptr := C.createArrowStreamWithHeadersProvider(
		(*C.CZerobusSdk)(sdkPtr),
		cTableName,
		cSchema,
		C.uintptr_t(len(schemaIpcBytes)),
		handle,
		&cOpts,
		&cres,
	)
	if ptr == nil {
		// The FFI owns the handle once create is called and releases it via
		// goFreeHeadersProvider on every path — including this failure — so we
		// must NOT delete it here (that would double-free the handle).
		return nil, arrowFfiResult(cres)
	}

	return unsafe.Pointer(ptr), nil
}

// sdkCreateArrowStreamWithFederatedToken creates an Arrow Flight stream
// authenticated by external-IdP token federation.
func sdkCreateArrowStreamWithFederatedToken(
	sdkPtr unsafe.Pointer,
	tableName string,
	schemaIpcBytes []byte,
	token *FederatedToken,
	options *ArrowStreamConfigurationOptions,
) (unsafe.Pointer, error) {
	if err := checkNoNUL(noNUL{"table name", tableName}); err != nil {
		return nil, err
	}
	cTableName := C.CString(tableName)
	defer C.free(unsafe.Pointer(cTableName))
	var cClientID *C.char
	if token.clientID != "" {
		cClientID = C.CString(token.clientID)
		defer C.free(unsafe.Pointer(cClientID))
	}
	cCacheIdentity := C.CString(token.cacheIdentity)
	defer C.free(unsafe.Pointer(cCacheIdentity))

	var pinner runtime.Pinner
	defer pinner.Unpin()

	cSchema := (*C.uint8_t)(unsafe.SliceData(schemaIpcBytes))
	pinner.Pin(cSchema)

	cOpts := convertArrowConfigToC(options)
	cres := newCResult()
	ptr := C.createArrowStreamWithFederatedToken(
		(*C.CZerobusSdk)(sdkPtr),
		cTableName,
		cSchema,
		C.uintptr_t(len(schemaIpcBytes)),
		newFederatedTokenHandle(token),
		cClientID,
		cCacheIdentity,
		&cOpts,
		&cres,
	)
	if ptr == nil {
		// The FFI released the handle on this failure path; do not delete it.
		return nil, arrowFfiResult(cres)
	}

	return unsafe.Pointer(ptr), nil
}

// arrowStreamFree frees an Arrow Flight stream. The provider handle (if any) is
// released by the FFI via goFreeHeadersProvider, not here.
func arrowStreamFree(ptr unsafe.Pointer) {
	if ptr == nil {
		return
	}
	C.zerobus_arrow_stream_free((*C.CArrowStream)(ptr))
}

// arrowStreamIngestBatch sends one Arrow IPC-encoded batch to the stream.
// Returns the logical offset assigned to this batch.
func arrowStreamIngestBatch(streamPtr unsafe.Pointer, ipcBytes []byte) (int64, error) {
	if len(ipcBytes) == 0 {
		return -1, &ZerobusError{Message: "empty IPC bytes", IsRetryable: false}
	}

	var pinner runtime.Pinner
	defer pinner.Unpin()
	cBytes := (*C.uint8_t)(unsafe.SliceData(ipcBytes))
	pinner.Pin(cBytes)

	cres := newCResult()
	offset := C.zerobus_arrow_stream_ingest_batch(
		(*C.CArrowStream)(streamPtr),
		cBytes,
		C.uintptr_t(len(ipcBytes)),
		&cres,
	)
	if !cres.success {
		return -1, arrowFfiResult(cres)
	}
	return int64(offset), nil
}

// arrowStreamWaitForOffset blocks until the server acknowledges the given offset.
func arrowStreamWaitForOffset(streamPtr unsafe.Pointer, offset int64) error {
	cres := newCResult()
	ok := C.zerobus_arrow_stream_wait_for_offset(
		(*C.CArrowStream)(streamPtr),
		C.int64_t(offset),
		&cres,
	)
	if !ok {
		return arrowFfiResult(cres)
	}
	return nil
}

// arrowStreamFlush flushes all pending batches and waits for acknowledgment.
func arrowStreamFlush(streamPtr unsafe.Pointer) error {
	cres := newCResult()
	ok := C.zerobus_arrow_stream_flush((*C.CArrowStream)(streamPtr), &cres)
	if !ok {
		return arrowFfiResult(cres)
	}
	return nil
}

// arrowStreamClose gracefully closes the stream.
func arrowStreamClose(streamPtr unsafe.Pointer) error {
	cres := newCResult()
	ok := C.zerobus_arrow_stream_close((*C.CArrowStream)(streamPtr), &cres)
	if !ok {
		return arrowFfiResult(cres)
	}
	return nil
}

// arrowStreamGetUnackedBatches retrieves unacknowledged batches as Arrow IPC bytes.
// Each []byte is a self-contained IPC stream (schema + one record batch).
func arrowStreamGetUnackedBatches(streamPtr unsafe.Pointer) ([][]byte, error) {
	cres := newCResult()
	cArray := C.zerobus_arrow_stream_get_unacked_batches((*C.CArrowStream)(streamPtr), &cres)

	if err := arrowFfiResult(cres); err != nil {
		return nil, err
	}
	if cArray.count == 0 {
		return [][]byte{}, nil
	}

	batchPtrs := unsafe.Slice(cArray.batches, cArray.count)
	batchLens := unsafe.Slice(cArray.lengths, cArray.count)

	result := make([][]byte, cArray.count)
	for i := range result {
		result[i] = C.GoBytes(unsafe.Pointer(batchPtrs[i]), C.int(batchLens[i]))
	}

	C.zerobus_arrow_free_batch_array(cArray)
	return result, nil
}

// arrowStreamIsClosed returns true if the stream has been closed or failed.
func arrowStreamIsClosed(streamPtr unsafe.Pointer) bool {
	return bool(C.zerobus_arrow_stream_is_closed((*C.CArrowStream)(streamPtr)))
}
