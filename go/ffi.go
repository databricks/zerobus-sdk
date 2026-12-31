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

// Forward declare opaque types
typedef struct CZerobusSdk CZerobusSdk;
typedef struct CZerobusSdkBuilder CZerobusSdkBuilder;
typedef struct CZerobusStream CZerobusStream;

// Define result type
typedef struct CResult {
    uintptr_t struct_size;
    bool success;
    char *error_message;
    bool is_retryable;
    int32_t error_code;
    int32_t grpc_code;
} CResult;

typedef struct CRecord {
    bool is_json;
    uint8_t *data;
    uintptr_t data_len;
} CRecord;

typedef struct CRecordArray {
    CRecord *records;
    uintptr_t len;
} CRecordArray;

// Define headers types for callback
typedef struct CHeader {
    char *key;
    char *value;
} CHeader;

typedef struct CHeaders {
    uintptr_t struct_size;
    struct CHeader *headers;
    uintptr_t count;
    char *error_message;
} CHeaders;

typedef void (*HeadersProviderCallback)(void *user_data, CHeaders *out);

// Ack callback function pointers, mirroring the C FFI struct. The Go SDK has no
// ack-callback API yet and leaves these null; they exist only to keep the struct
// layout byte-identical to the Rust CStreamConfigurationOptions.
typedef void (*AckOnAckCallback)(int64_t offset_id, void *user_data);
typedef void (*AckOnErrorCallback)(int64_t offset_id, const char *error_message, void *user_data);

// Define stream configuration options
typedef struct CStreamConfigurationOptions {
    uintptr_t struct_size;
    uint64_t max_inflight_requests;
    bool recovery;
    uint64_t recovery_timeout_ms;
    uint64_t recovery_backoff_ms;
    uint32_t recovery_retries;
    uint64_t server_lack_of_ack_timeout_ms;
    uint64_t flush_timeout_ms;
    int32_t record_type;
    uint64_t stream_paused_max_wait_time_ms;
    bool has_stream_paused_max_wait_time_ms;
    uint64_t callback_max_wait_time_ms;
    bool has_callback_max_wait_time_ms;
    AckOnAckCallback ack_on_ack;
    AckOnErrorCallback ack_on_error;
    void *ack_user_data;
    bool has_max_ingest_payload_bytes;
    uint64_t max_ingest_payload_bytes;
    bool has_offset_id_seed;
    int64_t offset_id_seed;
    bool has_create_retries;
    uint32_t create_retries;
} CStreamConfigurationOptions;

// Forward declare functions we need
extern CZerobusSdkBuilder* zerobus_sdk_builder_new(void);
extern void zerobus_sdk_builder_endpoint(CZerobusSdkBuilder* builder, const char* value);
extern void zerobus_sdk_builder_unity_catalog_url(CZerobusSdkBuilder* builder, const char* value);
extern void zerobus_sdk_builder_sdk_identifier(CZerobusSdkBuilder* builder, const char* value);
extern void zerobus_sdk_builder_application_name(CZerobusSdkBuilder* builder, const char* value);
extern void zerobus_sdk_builder_producer_id(CZerobusSdkBuilder* builder, const char* value);
extern void zerobus_sdk_builder_connection_per_stream(CZerobusSdkBuilder* builder, bool enabled);
extern CZerobusSdk* zerobus_sdk_builder_build(CZerobusSdkBuilder* builder, CResult* result);
extern void zerobus_sdk_builder_free(CZerobusSdkBuilder* builder);
extern void zerobus_sdk_free(CZerobusSdk* sdk);
extern CZerobusStream* zerobus_sdk_create_stream(CZerobusSdk* sdk,
                                                   const char* table_name,
                                                   const uint8_t* descriptor_proto_bytes,
                                                   uintptr_t descriptor_proto_len,
                                                   const char* client_id,
                                                   const char* client_secret,
                                                   const CStreamConfigurationOptions* options,
                                                   CResult* result);
// Releases the headers provider user_data. The FFI owns user_data and invokes
// this once, after any in-flight get_headers callback has returned.
typedef void (*HeadersProviderFreeCallback)(void* user_data);

extern CZerobusStream* zerobus_sdk_create_stream_with_headers_provider(
    CZerobusSdk* sdk,
    const char* table_name,
    const uint8_t* descriptor_proto_bytes,
    uintptr_t descriptor_proto_len,
    HeadersProviderCallback headers_callback,
    void* user_data,
    HeadersProviderFreeCallback free_user_data,
    const CStreamConfigurationOptions* options,
    CResult* result);

// External-IdP token federation. The callback returns the current IdP token or
// an error, each allocated with zerobus_alloc_cstring; the FFI takes ownership of
// both strings and frees them.
typedef struct CIdpToken {
    uintptr_t struct_size;
    char* token;
    char* error_message;
    bool is_retryable;
    uint8_t reserved0[7];
} CIdpToken;

typedef void (*IdpTokenSupplierCallback)(void* user_data, CIdpToken *out);

extern CZerobusStream* zerobus_sdk_create_stream_with_federated_token(
    CZerobusSdk* sdk,
    const char* table_name,
    const uint8_t* descriptor_proto_bytes,
    uintptr_t descriptor_proto_len,
    IdpTokenSupplierCallback idp_token_callback,
    void* user_data,
    HeadersProviderFreeCallback free_user_data,
    const char* client_id,
    const char* cache_identity,
    const CStreamConfigurationOptions* options,
    CResult* result);
extern void zerobus_stream_free(CZerobusStream* stream);
extern int64_t zerobus_stream_ingest_proto_record(CZerobusStream* stream,
                                                   const uint8_t* data,
                                                   uintptr_t data_len,
                                                   CResult* result);
extern int64_t zerobus_stream_ingest_json_record(CZerobusStream* stream,
                                                  const char* json_data,
                                                  CResult* result);
extern int64_t zerobus_stream_ingest_proto_records(CZerobusStream* stream,
                                                     const uint8_t** records,
                                                     const uintptr_t* record_lens,
                                                     uintptr_t num_records,
                                                     CResult* result);
extern int64_t zerobus_stream_ingest_json_records(CZerobusStream* stream,
                                                    const char** json_records,
                                                    uintptr_t num_records,
                                                    CResult* result);
extern void zerobus_stream_ingest_proto_record_nowait(CZerobusStream* stream,
                                                       const uint8_t* data,
                                                       uintptr_t data_len,
                                                       CResult* result);
extern void zerobus_stream_ingest_json_record_nowait(CZerobusStream* stream,
                                                      const char* json_data,
                                                      CResult* result);
extern void zerobus_stream_ingest_proto_records_nowait(CZerobusStream* stream,
                                                        const uint8_t** records,
                                                        const uintptr_t* record_lens,
                                                        uintptr_t num_records,
                                                        CResult* result);
extern void zerobus_stream_ingest_json_records_nowait(CZerobusStream* stream,
                                                       const char** json_records,
                                                       uintptr_t num_records,
                                                       CResult* result);
extern bool zerobus_stream_wait_for_offset(CZerobusStream* stream,
                                             int64_t offset,
                                             CResult* result);
extern CRecordArray zerobus_stream_get_unacked_records(CZerobusStream* stream, CResult* result);
extern void zerobus_free_record_array(CRecordArray array);
extern bool zerobus_stream_flush(CZerobusStream* stream, CResult* result);
extern bool zerobus_stream_close(CZerobusStream* stream, CResult* result);
extern void zerobus_free_error_message(char* error_message);
extern bool zerobus_get_default_config(CStreamConfigurationOptions* out);

extern char* zerobus_alloc_cstring(const uint8_t* data, uintptr_t len);
extern CHeader* zerobus_alloc_header_array(uintptr_t count);
extern void zerobus_free_headers(CHeaders *headers);

// Go functions exported to C. Each takes the cgo.Handle as an integer: Go must
// never hold a handle in a pointer-typed variable (see the runtime/cgo docs), so
// only C converts between the handle and the FFI's void* user_data.
extern void goGetHeaders(uintptr_t handle, CHeader** headers, uintptr_t* count, char** error);
extern void goFreeHeadersProvider(uintptr_t handle);

// C callback that matches the HeadersProviderCallback signature
static void cHeadersCallback(void *userData, CHeaders *out) {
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
static void testHeadersCallback(uintptr_t handle, CHeaders *out) {
    cHeadersCallback((void *)handle, out);
}

// C callback matching HeadersProviderFreeCallback; deletes the cgo.Handle so the
// Go provider is released once the Rust core is done with it.
static void cFreeHeadersProvider(void* userData) {
    goFreeHeadersProvider((uintptr_t)userData);
}

// Takes the provider's cgo.Handle as an integer and passes it as user_data.
static CZerobusStream* createStreamWithHeadersProvider(
    CZerobusSdk* sdk,
    const char* table_name,
    const uint8_t* descriptor_proto_bytes,
    uintptr_t descriptor_proto_len,
    uintptr_t handle,
    const CStreamConfigurationOptions* options,
    CResult* result) {
    return zerobus_sdk_create_stream_with_headers_provider(
        sdk, table_name, descriptor_proto_bytes, descriptor_proto_len,
        cHeadersCallback, (void*)handle, cFreeHeadersProvider, options, result);
}

extern void goGetIdpToken(uintptr_t handle, char** token, char** error, bool* isRetryable);
extern void goFreeIdpTokenSupplier(uintptr_t handle);

// C callback matching IdpTokenSupplierCallback.
static void cIdpTokenCallback(void *userData, CIdpToken *out) {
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
static void testIdpTokenCallback(uintptr_t handle, CIdpToken *out) {
    cIdpTokenCallback((void *)handle, out);
}

// Deletes the cgo.Handle once the Rust core is done with the supplier.
static void cFreeIdpTokenSupplier(void* userData) {
    goFreeIdpTokenSupplier((uintptr_t)userData);
}

// Takes the FederatedToken's cgo.Handle as an integer and passes it as user_data.
static CZerobusStream* createStreamWithFederatedToken(
    CZerobusSdk* sdk,
    const char* table_name,
    const uint8_t* descriptor_proto_bytes,
    uintptr_t descriptor_proto_len,
    uintptr_t handle,
    const char* client_id,
    const char* cache_identity,
    const CStreamConfigurationOptions* options,
    CResult* result) {
    return zerobus_sdk_create_stream_with_federated_token(
        sdk, table_name, descriptor_proto_bytes, descriptor_proto_len,
        cIdpTokenCallback, (void*)handle, cFreeIdpTokenSupplier,
        client_id, cache_identity, options, result);
}
// Persistent (Eos) streams. A persistent stream is a separate handle from a
// ZerobusStream. A NULL resume_stream_id creates a stream; a non-NULL one resumes it.
typedef struct CZerobusPersistentStream CZerobusPersistentStream;

extern CZerobusPersistentStream* zerobus_sdk_create_persistent_stream(CZerobusSdk* sdk,
                                                                        const char* table_name,
                                                                        const uint8_t* descriptor_proto_bytes,
                                                                        uintptr_t descriptor_proto_len,
                                                                        const char* client_id,
                                                                        const char* client_secret,
                                                                        const char* resume_stream_id,
                                                                        const CStreamConfigurationOptions* options,
                                                                        CResult* result);

extern CZerobusPersistentStream* zerobus_sdk_create_persistent_stream_with_headers_provider(
    CZerobusSdk* sdk,
    const char* table_name,
    const uint8_t* descriptor_proto_bytes,
    uintptr_t descriptor_proto_len,
    HeadersProviderCallback headers_callback,
    void* user_data,
    HeadersProviderFreeCallback free_user_data,
    const char* resume_stream_id,
    const CStreamConfigurationOptions* options,
    CResult* result);

// Takes the provider's cgo.Handle as an integer and passes it as user_data.
static CZerobusPersistentStream* createPersistentStreamWithHeadersProvider(
    CZerobusSdk* sdk,
    const char* table_name,
    const uint8_t* descriptor_proto_bytes,
    uintptr_t descriptor_proto_len,
    uintptr_t handle,
    const char* resume_stream_id,
    const CStreamConfigurationOptions* options,
    CResult* result) {
    return zerobus_sdk_create_persistent_stream_with_headers_provider(
        sdk, table_name, descriptor_proto_bytes, descriptor_proto_len,
        cHeadersCallback, (void*)handle, cFreeHeadersProvider, resume_stream_id, options, result);
}

extern int64_t zerobus_persistent_stream_ingest_proto_record(CZerobusPersistentStream* stream,
                                                             const uint8_t* data,
                                                             uintptr_t data_len,
                                                             CResult* result);
extern int64_t zerobus_persistent_stream_ingest_json_record(CZerobusPersistentStream* stream,
                                                            const char* json_data,
                                                            CResult* result);
extern int64_t zerobus_persistent_stream_ingest_proto_records(CZerobusPersistentStream* stream,
                                                               const uint8_t** records,
                                                               const uintptr_t* record_lens,
                                                               uintptr_t num_records,
                                                               CResult* result);
extern int64_t zerobus_persistent_stream_ingest_json_records(CZerobusPersistentStream* stream,
                                                              const char** json_records,
                                                              uintptr_t num_records,
                                                              CResult* result);
extern bool zerobus_persistent_stream_wait_for_offset(CZerobusPersistentStream* stream,
                                                       int64_t offset,
                                                       CResult* result);
extern bool zerobus_persistent_stream_flush(CZerobusPersistentStream* stream, CResult* result);
extern bool zerobus_persistent_stream_close(CZerobusPersistentStream* stream, CResult* result);
extern bool zerobus_persistent_stream_is_closed(CZerobusPersistentStream* stream);
extern const char* zerobus_persistent_stream_id(CZerobusPersistentStream* stream);
extern bool zerobus_persistent_stream_resume_watermark(CZerobusPersistentStream* stream, int64_t* out);
extern void zerobus_persistent_stream_free(CZerobusPersistentStream* stream);

// Protobuf schema built from Unity Catalog table metadata.
typedef struct CZerobusProtoSchema CZerobusProtoSchema;

extern CZerobusProtoSchema* zerobus_proto_schema_from_uc_json(const char* uc_table_json, CResult* result);
extern const uint8_t* zerobus_proto_schema_descriptor_bytes(const CZerobusProtoSchema* schema, uintptr_t* out_len);
extern bool zerobus_proto_schema_encode_json(const CZerobusProtoSchema* schema,
                                             const char* record_json,
                                             uint8_t** out_data,
                                             uintptr_t* out_len,
                                             CResult* result);
extern void zerobus_free_proto_bytes(uint8_t* data, uintptr_t len);
extern void zerobus_proto_schema_free(CZerobusProtoSchema* schema);

// Version and ABI queries. The struct kind values must match the
// ZEROBUS_STRUCT_* defines in zerobus.h.
extern uint32_t zerobus_ffi_abi_version(void);
extern uintptr_t zerobus_ffi_struct_size(int32_t kind);

#define ZEROBUS_STRUCT_RESULT 1
#define ZEROBUS_STRUCT_STREAM_CONFIGURATION_OPTIONS 2
#define ZEROBUS_STRUCT_RECORD 3
#define ZEROBUS_STRUCT_RECORD_ARRAY 4
#define ZEROBUS_STRUCT_HEADER 5
#define ZEROBUS_STRUCT_HEADERS 6
#define ZEROBUS_STRUCT_IDP_TOKEN 10
#define ZEROBUS_STRUCT_STREAM_AUTH 11
#define ZEROBUS_STRUCT_LOG_RECORD 12
#define ZEROBUS_STRUCT_SCHEMA_FETCH_OPTIONS 13
#define ZEROBUS_STRUCT_STREAM_STAT 14
#define ZEROBUS_STRUCT_STREAM_STATS 15

// Field offsets of the mirrored structs as this preamble lays them out, for
// the ABI test. cgo merges a C type that both preambles declare into one Go
// type, so unsafe.Offsetof cannot see a field order that differs in arrow_ffi.go.
typedef struct { const char *type_name; const char *field; size_t offset; } zb_ffi_field_offset;
#define ZB_FFI_OFFSET(t, f) { #t, #f, offsetof(t, f) }
static const zb_ffi_field_offset zb_ffi_field_offsets[] = {
    ZB_FFI_OFFSET(CResult, struct_size),
    ZB_FFI_OFFSET(CResult, success),
    ZB_FFI_OFFSET(CResult, error_message),
    ZB_FFI_OFFSET(CResult, is_retryable),
    ZB_FFI_OFFSET(CResult, error_code),
    ZB_FFI_OFFSET(CResult, grpc_code),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, struct_size),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, max_inflight_requests),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, recovery),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, recovery_timeout_ms),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, recovery_backoff_ms),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, recovery_retries),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, server_lack_of_ack_timeout_ms),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, flush_timeout_ms),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, record_type),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, stream_paused_max_wait_time_ms),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, has_stream_paused_max_wait_time_ms),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, callback_max_wait_time_ms),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, has_callback_max_wait_time_ms),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, ack_on_ack),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, ack_on_error),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, ack_user_data),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, has_max_ingest_payload_bytes),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, max_ingest_payload_bytes),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, has_offset_id_seed),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, offset_id_seed),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, has_create_retries),
    ZB_FFI_OFFSET(CStreamConfigurationOptions, create_retries),
    ZB_FFI_OFFSET(CRecord, is_json),
    ZB_FFI_OFFSET(CRecord, data),
    ZB_FFI_OFFSET(CRecord, data_len),
    ZB_FFI_OFFSET(CRecordArray, records),
    ZB_FFI_OFFSET(CRecordArray, len),
    ZB_FFI_OFFSET(CHeader, key),
    ZB_FFI_OFFSET(CHeader, value),
    ZB_FFI_OFFSET(CHeaders, struct_size),
    ZB_FFI_OFFSET(CHeaders, headers),
    ZB_FFI_OFFSET(CHeaders, count),
    ZB_FFI_OFFSET(CHeaders, error_message),
    ZB_FFI_OFFSET(CIdpToken, struct_size),
    ZB_FFI_OFFSET(CIdpToken, token),
    ZB_FFI_OFFSET(CIdpToken, error_message),
    ZB_FFI_OFFSET(CIdpToken, is_retryable),
    ZB_FFI_OFFSET(CIdpToken, reserved0),
};
static size_t zb_ffi_field_offsets_count(void) {
    return sizeof(zb_ffi_field_offsets) / sizeof(zb_ffi_field_offsets[0]);
}
static zb_ffi_field_offset zb_ffi_field_offset_at(size_t i) { return zb_ffi_field_offsets[i]; }

*/
import "C"
import (
	"fmt"
	"reflect"
	"runtime"
	"runtime/cgo"
	"strings"
	"sync"
	"unsafe"
)

// expectedFfiAbiVersion is the ABI version this SDK is built against; it must
// match the ZEROBUS_FFI_ABI_VERSION define in zerobus.h.
const expectedFfiAbiVersion = uint32(5)

var (
	ffiAbiCheckOnce sync.Once
	ffiAbiCheckErr  error
)

// checkFfiAbi verifies the linked native library's ABI version once per
// process. The library is statically linked, so a mismatch means a stale
// libzerobus_ffi.a.
func checkFfiAbi() error {
	ffiAbiCheckOnce.Do(func() {
		ffiAbiCheckErr = checkFfiAbiVersion(uint32(C.zerobus_ffi_abi_version()))
	})
	return ffiAbiCheckErr
}

// checkFfiAbiVersion returns a non-retryable error naming both versions when
// actual differs from the ABI version this SDK was built against.
func checkFfiAbiVersion(actual uint32) error {
	if actual == expectedFfiAbiVersion {
		return nil
	}
	return &ZerobusError{
		Message: fmt.Sprintf(
			"incompatible native library: expected ABI version %d, found %d; rebuild or update libzerobus_ffi to match this SDK",
			expectedFfiAbiVersion, actual),
		IsRetryable: false,
	}
}

// ffiStructSize returns the size in bytes the native library reports for the
// public struct selected by a ZEROBUS_STRUCT_* kind, or 0 for an unknown kind.
func ffiStructSize(kind int32) uintptr {
	return uintptr(C.zerobus_ffi_struct_size(C.int32_t(kind)))
}

// These package-test helpers call the actual C bridges.
func ffiTestHeadersCallback(handle uintptr, out unsafe.Pointer) {
	C.testHeadersCallback(C.uintptr_t(handle), (*C.CHeaders)(out))
}

func ffiTestIdpTokenCallback(handle uintptr, out unsafe.Pointer) {
	C.testIdpTokenCallback(C.uintptr_t(handle), (*C.CIdpToken)(out))
}

func ffiTestTakeIdpToken(out unsafe.Pointer) (string, string, bool) {
	value := (*C.CIdpToken)(out)
	token, message := "", ""
	if value.token != nil {
		token = C.GoString(value.token)
		C.zerobus_free_error_message(value.token)
		value.token = nil
	}
	if value.error_message != nil {
		message = C.GoString(value.error_message)
		C.zerobus_free_error_message(value.error_message)
		value.error_message = nil
	}
	return token, message, bool(value.is_retryable)
}

// ffiMirrorStructSizes returns the compile-time sizes of the C structs this
// package mirrors in ffi.go's cgo preamble, keyed by their ZEROBUS_STRUCT_*
// kind. The mirror-size test compares them with what the native library
// reports, so a preamble drift fails instead of corrupting the native call.
func ffiMirrorStructSizes() map[int32]uintptr {
	return map[int32]uintptr{
		int32(C.ZEROBUS_STRUCT_RESULT):                       uintptr(C.sizeof_CResult),
		int32(C.ZEROBUS_STRUCT_STREAM_CONFIGURATION_OPTIONS): uintptr(C.sizeof_CStreamConfigurationOptions),
		int32(C.ZEROBUS_STRUCT_RECORD):                       uintptr(C.sizeof_CRecord),
		int32(C.ZEROBUS_STRUCT_RECORD_ARRAY):                 uintptr(C.sizeof_CRecordArray),
		int32(C.ZEROBUS_STRUCT_HEADER):                       uintptr(C.sizeof_CHeader),
		int32(C.ZEROBUS_STRUCT_HEADERS):                      uintptr(C.sizeof_CHeaders),
		int32(C.ZEROBUS_STRUCT_IDP_TOKEN):                    uintptr(C.sizeof_CIdpToken),
	}
}

// ffiMirrorFieldOffsets returns the field offsets of the C structs mirrored in
// ffi.go's cgo preamble, as its C compiler lays them out, keyed by struct
// name and then field name. The ABI test compares them with the expected
// offsets (pinned in rust/ffi), because a size check alone misses two swapped
// fields of the same size. A new mirrored field goes in the preamble's
// zb_ffi_field_offsets table and in headerFieldOffsets (abi_test.go).
func ffiMirrorFieldOffsets() map[string]map[string]uintptr {
	out := map[string]map[string]uintptr{}
	for i := C.size_t(0); i < C.zb_ffi_field_offsets_count(); i++ {
		entry := C.zb_ffi_field_offset_at(i)
		typeName := C.GoString(entry.type_name)
		if out[typeName] == nil {
			out[typeName] = map[string]uintptr{}
		}
		out[typeName][C.GoString(entry.field)] = uintptr(entry.offset)
	}
	return out
}

// ffiMirrorGoTypes returns the Go types cgo made for the structs mirrored in this
// file's preamble, so the ABI test can check that every field has an expected
// offset.
func ffiMirrorGoTypes() map[string]reflect.Type {
	return map[string]reflect.Type{
		"CResult":                     reflect.TypeOf(C.CResult{}),
		"CStreamConfigurationOptions": reflect.TypeOf(C.CStreamConfigurationOptions{}),
		"CRecord":                     reflect.TypeOf(C.CRecord{}),
		"CRecordArray":                reflect.TypeOf(C.CRecordArray{}),
		"CHeader":                     reflect.TypeOf(C.CHeader{}),
		"CHeaders":                    reflect.TypeOf(C.CHeaders{}),
		"CIdpToken":                   reflect.TypeOf(C.CIdpToken{}),
	}
}

func newCResult() C.CResult {
	return C.CResult{struct_size: C.uintptr_t(C.sizeof_CResult)}
}

// ffiResult converts a C.CResult to a Go error
func ffiResult(cres C.CResult) error {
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

// convertConfigToC converts Go config to C config
// Applies defaults for any zero-valued fields
func convertConfigToC(opts *StreamConfigurationOptions) C.CStreamConfigurationOptions {
	if opts == nil {
		c := C.CStreamConfigurationOptions{struct_size: C.sizeof_CStreamConfigurationOptions}
		// Cannot fail: struct_size is this mirror's size, which the ABI check and
		// the mirror-size test pin to the library's. A failure leaves record_type
		// 0, which stream creation rejects.
		C.zerobus_get_default_config(&c)
		return c
	}

	// Start with defaults and override with provided values
	defaults := DefaultStreamConfigurationOptions()

	maxInflight := opts.MaxInflightRequests
	if maxInflight == 0 {
		maxInflight = defaults.MaxInflightRequests
	}

	recovery := opts.Recovery
	// BUG: Recovery = false is indistinguishable from the zero value, so if all
	// timeout fields are also zero we fall back to the default (true). This heuristic
	// works when callers start from DefaultStreamConfigurationOptions(), but silently
	// ignores Recovery = false on a zero-value struct. Fixing this properly would
	// require a breaking API change (e.g. a RecoverySetting enum like ArrowStream uses).
	// Callers must use DefaultStreamConfigurationOptions() as a starting point.
	if opts.RecoveryTimeoutMs == 0 && opts.RecoveryBackoffMs == 0 && opts.RecoveryRetries == 0 {
		recovery = defaults.Recovery
	}

	recoveryTimeout := opts.RecoveryTimeoutMs
	if recoveryTimeout == 0 {
		recoveryTimeout = defaults.RecoveryTimeoutMs
	}

	recoveryBackoff := opts.RecoveryBackoffMs
	if recoveryBackoff == 0 {
		recoveryBackoff = defaults.RecoveryBackoffMs
	}

	recoveryRetries := opts.RecoveryRetries
	if recoveryRetries == 0 {
		recoveryRetries = defaults.RecoveryRetries
	}

	serverAckTimeout := opts.ServerLackOfAckTimeoutMs
	if serverAckTimeout == 0 {
		serverAckTimeout = defaults.ServerLackOfAckTimeoutMs
	}

	flushTimeout := opts.FlushTimeoutMs
	if flushTimeout == 0 {
		flushTimeout = defaults.FlushTimeoutMs
	}

	recordType := opts.RecordType
	if recordType == RecordTypeUnspecified {
		recordType = defaults.RecordType
	}

	// Handle optional OffsetIDSeed
	var offsetIDSeed C.int64_t
	hasOffsetIDSeed := C.bool(false)
	if opts.OffsetIDSeed != nil {
		offsetIDSeed = C.int64_t(*opts.OffsetIDSeed)
		hasOffsetIDSeed = C.bool(true)
	}

	// Handle optional StreamPausedMaxWaitTimeMs
	var streamPausedMaxWaitMs C.uint64_t
	hasStreamPausedMaxWait := C.bool(false)
	if opts.StreamPausedMaxWaitTimeMs != nil {
		streamPausedMaxWaitMs = C.uint64_t(*opts.StreamPausedMaxWaitTimeMs)
		hasStreamPausedMaxWait = C.bool(true)
	}

	config := C.CStreamConfigurationOptions{
		struct_size:                        C.sizeof_CStreamConfigurationOptions,
		max_inflight_requests:              C.uint64_t(maxInflight),
		recovery:                           C.bool(recovery),
		recovery_timeout_ms:                C.uint64_t(recoveryTimeout),
		recovery_backoff_ms:                C.uint64_t(recoveryBackoff),
		recovery_retries:                   C.uint32_t(recoveryRetries),
		server_lack_of_ack_timeout_ms:      C.uint64_t(serverAckTimeout),
		flush_timeout_ms:                   C.uint64_t(flushTimeout),
		record_type:                        C.int(recordType),
		stream_paused_max_wait_time_ms:     streamPausedMaxWaitMs,
		has_stream_paused_max_wait_time_ms: hasStreamPausedMaxWait,
		callback_max_wait_time_ms:          0,
		has_callback_max_wait_time_ms:      C.bool(false),
		// No ack-callback API in the Go SDK yet; leave these null.
		ack_on_ack:    nil,
		ack_on_error:  nil,
		ack_user_data: nil,
		// No payload-limit option in the Go SDK yet; the core default applies.
		has_max_ingest_payload_bytes: C.bool(false),
		max_ingest_payload_bytes:     0,
		has_offset_id_seed:           hasOffsetIDSeed,
		offset_id_seed:               offsetIDSeed,
	}
	if opts.CreateRetries != nil {
		config.has_create_retries = C.bool(true)
		config.create_retries = C.uint32_t(*opts.CreateRetries)
	}
	return config
}

// setBuilderString wraps the cgo allocate/set/free boilerplate used by the C
// SDK builder's string-valued setters.
func setBuilderString(
	builder *C.CZerobusSdkBuilder,
	value string,
	setter func(*C.CZerobusSdkBuilder, *C.char),
) {
	cValue := C.CString(value)
	defer C.free(unsafe.Pointer(cValue))
	setter(builder, cValue)
}

// sdkNew creates a new SDK instance via the C SDK builder.
func sdkNew(zerobusEndpoint, unityCatalogURL string, opts sdkOptions) (unsafe.Pointer, error) {
	if err := checkFfiAbi(); err != nil {
		return nil, err
	}
	if err := checkNoNUL(noNUL{"endpoint", zerobusEndpoint}, noNUL{"Unity Catalog URL", unityCatalogURL}); err != nil {
		return nil, err
	}
	builder := C.zerobus_sdk_builder_new()
	if builder == nil {
		return nil, &ZerobusError{
			Message:     "failed to allocate SDK builder",
			IsRetryable: false,
		}
	}

	// zerobus_sdk_builder_build consumes the builder on both success and
	// failure. Free it only if this function exits before that call.
	consumed := false
	defer func() {
		if !consumed {
			C.zerobus_sdk_builder_free(builder)
		}
	}()

	setBuilderString(builder, zerobusEndpoint, func(b *C.CZerobusSdkBuilder, value *C.char) {
		C.zerobus_sdk_builder_endpoint(b, value)
	})
	setBuilderString(builder, unityCatalogURL, func(b *C.CZerobusSdkBuilder, value *C.char) {
		C.zerobus_sdk_builder_unity_catalog_url(b, value)
	})
	setBuilderString(builder, sdkIdentifier(), func(b *C.CZerobusSdkBuilder, value *C.char) {
		C.zerobus_sdk_builder_sdk_identifier(b, value)
	})
	if opts.applicationName != "" {
		setBuilderString(builder, opts.applicationName, func(b *C.CZerobusSdkBuilder, value *C.char) {
			C.zerobus_sdk_builder_application_name(b, value)
		})
	}
	if opts.producerID != "" {
		setBuilderString(builder, opts.producerID, func(b *C.CZerobusSdkBuilder, value *C.char) {
			C.zerobus_sdk_builder_producer_id(b, value)
		})
	}
	if opts.connectionPerStream != nil {
		C.zerobus_sdk_builder_connection_per_stream(builder, C.bool(*opts.connectionPerStream))
	}

	cres := newCResult()
	ptr := C.zerobus_sdk_builder_build(builder, &cres)
	consumed = true

	if ptr == nil {
		return nil, ffiResult(cres)
	}
	return unsafe.Pointer(ptr), nil
}

// sdkFree frees an SDK instance
func sdkFree(ptr unsafe.Pointer) {
	if ptr != nil {
		C.zerobus_sdk_free((*C.CZerobusSdk)(ptr))
	}
}

// sdkCreateStream creates a stream via FFI
func sdkCreateStream(
	sdkPtr unsafe.Pointer,
	tableName string,
	descriptorProto []byte,
	clientID string,
	clientSecret string,
	options *StreamConfigurationOptions,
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

	var cDescriptor *C.uint8_t
	var descriptorLen C.size_t
	var pinner runtime.Pinner

	if len(descriptorProto) > 0 {
		defer pinner.Unpin()
		cDescriptor = (*C.uint8_t)(unsafe.SliceData(descriptorProto))
		pinner.Pin(cDescriptor)
		descriptorLen = C.size_t(len(descriptorProto))
	}

	cOpts := convertConfigToC(options)

	cres := newCResult()
	ptr := C.zerobus_sdk_create_stream(
		(*C.CZerobusSdk)(sdkPtr),
		cTableName,
		cDescriptor,
		descriptorLen,
		cClientID,
		cClientSecret,
		&cOpts,
		&cres,
	)

	if ptr == nil {
		return nil, ffiResult(cres)
	}

	return unsafe.Pointer(ptr), nil
}

//export goGetHeaders
func goGetHeaders(handle C.uintptr_t, headers **C.CHeader, count *C.uintptr_t, errorMsg **C.char) {
	// The FFI frees every string and the array with its own allocator, so all of
	// them come from it (see ffiCString). A non-nil errorMsg marks a failure: a
	// nil one with no headers reads as success.
	*headers, *count, *errorMsg = nil, 0, nil

	provider, ok := cgo.Handle(handle).Value().(HeadersProvider)
	if !ok {
		*errorMsg = ffiErrorCString("Invalid headers provider handle")
		return
	}
	headersMap, failure := callHeadersProvider(provider)
	if failure != "" {
		*errorMsg = ffiErrorCString(failure)
		return
	}
	if len(headersMap) == 0 {
		return
	}

	n := len(headersMap)
	cHeaders := C.zerobus_alloc_header_array(C.uintptr_t(n))
	if cHeaders == nil {
		*errorMsg = ffiErrorCString("out of memory allocating headers")
		return
	}
	entries := unsafe.Slice(cHeaders, n)
	idx := 0
	for key, value := range headersMap {
		entries[idx].key = ffiCString(key)
		entries[idx].value = ffiCString(value)
		idx++
		if entries[idx-1].key == nil || entries[idx-1].value == nil {
			// The array is zeroed, so freeing the first idx entries frees all
			// that were set. C.CString would have cut the string at the NUL and
			// sent the rest, so reject it. The message names only the key: the
			// value may be a credential.
			partial := C.CHeaders{struct_size: C.sizeof_CHeaders, headers: cHeaders, count: C.uintptr_t(idx)}
			C.zerobus_free_headers(&partial)
			*errorMsg = ffiErrorCString(fmt.Sprintf("HeadersProvider returned header %q with a NUL byte in its name or value", key))
			return
		}
	}

	*headers = cHeaders
	*count = C.uintptr_t(n)
}

// callHeadersProvider runs provider.GetHeaders and returns its headers, or a
// non-empty failure message. A panic becomes a failure, so none unwinds into
// the FFI.
func callHeadersProvider(provider HeadersProvider) (headers map[string]string, failure string) {
	defer func() {
		if r := recover(); r != nil {
			headers, failure = nil, fmt.Sprintf("HeadersProvider panicked: %v", r)
		}
	}()
	headers, err := provider.GetHeaders()
	if err != nil {
		if failure = err.Error(); failure == "" {
			failure = "HeadersProvider returned an error"
		}
		return nil, failure
	}
	return headers, ""
}

//export goFreeHeadersProvider
func goFreeHeadersProvider(handle C.uintptr_t) {
	// The FFI owns the provider handle and calls this once, after any in-flight
	// get_headers has returned. Delete the cgo.Handle to release the Go object.
	//
	// A zero handle can't occur on the ownership-transfer path (cgo.NewHandle
	// never returns 0, and we only pass real handles to the FFI), but guard
	// anyway: Delete() panics on a zero/invalid handle, which would unwind
	// across the C boundary.
	if handle == 0 {
		return
	}
	cgo.Handle(handle).Delete()
}

// newHeadersProviderHandle wraps provider in a cgo.Handle whose ownership passes
// to the FFI, which releases it via goFreeHeadersProvider on every path. The
// handle stays an integer on the Go side.
func newHeadersProviderHandle(provider HeadersProvider) C.uintptr_t {
	return C.uintptr_t(cgo.NewHandle(provider))
}

// sdkCreateStreamWithHeadersProvider creates a stream with custom headers provider via FFI
func sdkCreateStreamWithHeadersProvider(
	sdkPtr unsafe.Pointer,
	tableName string,
	descriptorProto []byte,
	headersProvider HeadersProvider,
	options *StreamConfigurationOptions,
) (unsafe.Pointer, error) {
	if err := checkNoNUL(noNUL{"table name", tableName}); err != nil {
		return nil, err
	}
	cTableName := C.CString(tableName)
	defer C.free(unsafe.Pointer(cTableName))

	var cDescriptor *C.uint8_t
	var descriptorLen C.size_t
	var pinner runtime.Pinner

	if len(descriptorProto) > 0 {
		defer pinner.Unpin()
		cDescriptor = (*C.uint8_t)(unsafe.SliceData(descriptorProto))
		pinner.Pin(cDescriptor)
		descriptorLen = C.size_t(len(descriptorProto))
	}

	// Create a cgo.Handle for the provider and hand its ownership to the FFI.
	// The FFI releases it via goFreeHeadersProvider once the Rust core is done
	// with the provider — after any in-flight get_headers callback returns —
	// which closes the recovery-vs-teardown use-after-free window.
	handle := newHeadersProviderHandle(headersProvider)

	cOpts := convertConfigToC(options)

	cres := newCResult()
	ptr := C.createStreamWithHeadersProvider(
		(*C.CZerobusSdk)(sdkPtr),
		cTableName,
		cDescriptor,
		descriptorLen,
		handle,
		&cOpts,
		&cres,
	)

	if ptr == nil {
		// The FFI owns the handle once create is called and releases it via
		// goFreeHeadersProvider on every path — including this failure — so we
		// must NOT delete it here (that would double-free the handle).
		return nil, ffiResult(cres)
	}

	return unsafe.Pointer(ptr), nil
}

//export goGetIdpToken
func goGetIdpToken(handle C.uintptr_t, token **C.char, errorMsg **C.char, isRetryable *C.bool) {
	var res idpTokenResult
	if federated, ok := cgo.Handle(handle).Value().(*FederatedToken); ok {
		res = callIdpTokenSupplier(federated.supplier)
	} else {
		res = idpTokenResult{errorMessage: "invalid IdP token supplier handle"}
	}
	if res.errorMessage == "" {
		// The FFI rejects an empty token with a clear error.
		if *token = ffiCString(res.token); *token != nil {
			return
		}
		res = idpTokenResult{errorMessage: "IdpTokenSupplier returned a token containing a NUL byte"}
	}
	*errorMsg = ffiErrorCString(res.errorMessage)
	*isRetryable = C.bool(res.retryable)
}

//export goFreeIdpTokenSupplier
func goFreeIdpTokenSupplier(handle C.uintptr_t) {
	// The FFI owns the handle and calls this once, after any in-flight token
	// callback has returned. Guard a zero handle: Delete() would panic across C.
	if handle == 0 {
		return
	}
	cgo.Handle(handle).Delete()
}

// ffiCString copies s into a C string allocated by the FFI library, which frees
// it with the matching allocator. C.CString (malloc) can't be used for strings
// the FFI frees: on Windows the two can use different heaps. Returns nil if s
// contains a NUL byte.
func ffiCString(s string) *C.char {
	return C.zerobus_alloc_cstring((*C.uint8_t)(unsafe.Pointer(unsafe.StringData(s))), C.uintptr_t(len(s)))
}

// ffiErrorCString is ffiCString for an error message the FFI frees. A NUL byte
// is escaped, so the rest of the message survives. It never returns nil, which
// the FFI would read as success: if the copy fails, it returns an empty string.
func ffiErrorCString(message string) *C.char {
	if p := ffiCString(strings.ReplaceAll(message, "\x00", `\x00`)); p != nil {
		return p
	}
	return C.zerobus_alloc_cstring(nil, 0)
}

// newFederatedTokenHandle wraps token in a cgo.Handle whose ownership passes to
// the FFI, which releases it via goFreeIdpTokenSupplier on every path. The Go
// side must never delete it, not even when create fails. The handle stays an
// integer on the Go side.
func newFederatedTokenHandle(token *FederatedToken) C.uintptr_t {
	return C.uintptr_t(cgo.NewHandle(token))
}

// federatedTokenCStrings returns the C client ID (nil for account-level
// federation) and cache identity. The caller frees both with freeCStrings.
func federatedTokenCStrings(token *FederatedToken) (clientID *C.char, cacheIdentity *C.char) {
	if token.clientID != "" {
		clientID = C.CString(token.clientID)
	}
	return clientID, C.CString(token.cacheIdentity)
}

func freeCStrings(values ...*C.char) {
	for _, v := range values {
		if v != nil {
			C.free(unsafe.Pointer(v))
		}
	}
}

// sdkCreateStreamWithFederatedToken creates a stream authenticated by
// external-IdP token federation via FFI.
func sdkCreateStreamWithFederatedToken(
	sdkPtr unsafe.Pointer,
	tableName string,
	descriptorProto []byte,
	token *FederatedToken,
	options *StreamConfigurationOptions,
) (unsafe.Pointer, error) {
	if err := checkNoNUL(noNUL{"table name", tableName}); err != nil {
		return nil, err
	}
	cTableName := C.CString(tableName)
	cClientID, cCacheIdentity := federatedTokenCStrings(token)
	defer freeCStrings(cTableName, cClientID, cCacheIdentity)

	var cDescriptor *C.uint8_t
	var descriptorLen C.size_t
	var pinner runtime.Pinner

	if len(descriptorProto) > 0 {
		defer pinner.Unpin()
		cDescriptor = (*C.uint8_t)(unsafe.SliceData(descriptorProto))
		pinner.Pin(cDescriptor)
		descriptorLen = C.size_t(len(descriptorProto))
	}

	cOpts := convertConfigToC(options)

	cres := newCResult()
	ptr := C.createStreamWithFederatedToken(
		(*C.CZerobusSdk)(sdkPtr),
		cTableName,
		cDescriptor,
		descriptorLen,
		newFederatedTokenHandle(token),
		cClientID,
		cCacheIdentity,
		&cOpts,
		&cres,
	)

	if ptr == nil {
		// The FFI released the handle on this failure path; do not delete it.
		return nil, ffiResult(cres)
	}

	return unsafe.Pointer(ptr), nil
}

// streamFree frees a stream instance. The provider handle (if any) is released
// by the FFI via goFreeHeadersProvider, not here, so there is no registry to
// clean up.
func streamFree(ptr unsafe.Pointer) {
	if ptr != nil {
		C.zerobus_stream_free((*C.CZerobusStream)(ptr))
	}
}

// emptyProtoRecord gives a zero-length protobuf record an address. A message
// with every field unset encodes to zero bytes, and the single-record FFI calls
// take a nil data pointer as an error.
var emptyProtoRecord byte

// pinnedProtoRecord returns the pointer and length of one protobuf record for a
// single-record FFI call, and pins the record in pinner.
func pinnedProtoRecord(data []byte, pinner *runtime.Pinner) (*C.uint8_t, C.size_t) {
	if len(data) == 0 {
		return (*C.uint8_t)(unsafe.Pointer(&emptyProtoRecord)), 0
	}
	cData := (*C.uint8_t)(unsafe.SliceData(data))
	pinner.Pin(cData)
	return cData, C.size_t(len(data))
}

// streamIngestProtoRecord ingests a protobuf record
// Returns the offset directly
func streamIngestProtoRecord(streamPtr unsafe.Pointer, data []byte) (int64, error) {
	// Pin the data to prevent GC from moving it while Rust reads it
	var pinner runtime.Pinner
	defer pinner.Unpin()
	cData, cLen := pinnedProtoRecord(data, &pinner)

	cres := newCResult()
	offset := C.zerobus_stream_ingest_proto_record(
		(*C.CZerobusStream)(streamPtr),
		cData,
		cLen,
		&cres,
	)

	if offset < 0 {
		return -1, ffiResult(cres)
	}

	return int64(offset), nil
}

// streamIngestJSONRecord ingests a JSON record
// Returns the offset directly
func streamIngestJSONRecord(streamPtr unsafe.Pointer, jsonData string) (int64, error) {
	cJSON, err := cStringNoNUL(jsonData, "JSON record")
	if err != nil {
		return -1, err
	}
	defer C.free(unsafe.Pointer(cJSON))

	cres := newCResult()
	offset := C.zerobus_stream_ingest_json_record(
		(*C.CZerobusStream)(streamPtr),
		cJSON,
		&cres,
	)

	if offset < 0 {
		return -1, ffiResult(cres)
	}

	return int64(offset), nil
}

// streamIngestProtoRecordNowait ingests a protobuf record without waiting (fire-and-forget).
// Returns immediately; ingestion errors are silently ignored by the background task.
func streamIngestProtoRecordNowait(streamPtr unsafe.Pointer, data []byte) error {
	var pinner runtime.Pinner
	defer pinner.Unpin()
	cData, cLen := pinnedProtoRecord(data, &pinner)

	cres := newCResult()
	C.zerobus_stream_ingest_proto_record_nowait(
		(*C.CZerobusStream)(streamPtr),
		cData,
		cLen,
		&cres,
	)

	return ffiResult(cres)
}

// streamIngestJSONRecordNowait ingests a JSON record without waiting (fire-and-forget).
// Returns immediately; ingestion errors are silently ignored by the background task.
func streamIngestJSONRecordNowait(streamPtr unsafe.Pointer, jsonData string) error {
	cJSON, err := cStringNoNUL(jsonData, "JSON record")
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(cJSON))

	cres := newCResult()
	C.zerobus_stream_ingest_json_record_nowait(
		(*C.CZerobusStream)(streamPtr),
		cJSON,
		&cres,
	)

	return ffiResult(cres)
}

// streamIngestProtoRecordsNowait ingests a batch of protobuf records without waiting (fire-and-forget).
// The Rust side copies all record data before spawning, so Go memory is safe to release on return.
func streamIngestProtoRecordsNowait(streamPtr unsafe.Pointer, records [][]byte) error {
	if len(records) == 0 {
		return nil
	}

	ptrSize := C.size_t(unsafe.Sizeof((*C.uint8_t)(nil)))
	lenSize := C.size_t(unsafe.Sizeof(C.size_t(0)))
	n := C.size_t(len(records))

	cPtrArray := C.calloc(n, ptrSize)
	if cPtrArray == nil {
		return &ZerobusError{Message: "out of memory allocating record pointer array", IsRetryable: false}
	}
	defer C.free(cPtrArray)

	cLenArray := C.calloc(n, lenSize)
	if cLenArray == nil {
		return &ZerobusError{Message: "out of memory allocating record length array", IsRetryable: false}
	}
	defer C.free(cLenArray)

	recordPtrs := (*[1 << 30]*C.uint8_t)(cPtrArray)[:len(records):len(records)]
	recordLens := (*[1 << 30]C.size_t)(cLenArray)[:len(records):len(records)]

	// Pin Go memory so it isn't moved while Rust copies it (before returning).
	var pinner runtime.Pinner
	defer pinner.Unpin()

	for i, record := range records {
		if len(record) > 0 {
			ptr := (*C.uint8_t)(unsafe.SliceData(records[i]))
			pinner.Pin(ptr)
			recordPtrs[i] = ptr
			recordLens[i] = C.size_t(len(record))
		}
	}

	cres := newCResult()
	C.zerobus_stream_ingest_proto_records_nowait(
		(*C.CZerobusStream)(streamPtr),
		(**C.uint8_t)(cPtrArray),
		(*C.size_t)(cLenArray),
		n,
		&cres,
	)

	return ffiResult(cres)
}

// streamIngestJSONRecordsNowait ingests a batch of JSON records without waiting (fire-and-forget).
// The Rust side copies all strings before spawning, so C strings are safe to free on return.
func streamIngestJSONRecordsNowait(streamPtr unsafe.Pointer, records []string) error {
	if len(records) == 0 {
		return nil
	}

	if err := checkJSONRecordsNoNUL(records); err != nil {
		return err
	}

	ptrSize := C.size_t(unsafe.Sizeof((*C.char)(nil)))
	cPtrArray := C.malloc(C.size_t(len(records)) * ptrSize)
	if cPtrArray == nil {
		return &ZerobusError{Message: "out of memory allocating C string array", IsRetryable: false}
	}
	defer C.free(cPtrArray)

	cStrings := (*[1 << 30]*C.char)(cPtrArray)[:len(records):len(records)]
	for i, record := range records {
		cStrings[i] = C.CString(record)
	}
	defer func() {
		for _, cStr := range cStrings {
			if cStr != nil {
				C.free(unsafe.Pointer(cStr))
			}
		}
	}()

	cres := newCResult()
	C.zerobus_stream_ingest_json_records_nowait(
		(*C.CZerobusStream)(streamPtr),
		(**C.char)(cPtrArray),
		C.size_t(len(records)),
		&cres,
	)

	return ffiResult(cres)
}

// streamIngestProtoRecords ingests a batch of protobuf records
func streamIngestProtoRecords(streamPtr unsafe.Pointer, records [][]byte) (int64, error) {
	if len(records) == 0 {
		return -1, nil // Return special value for empty batch
	}

	// Allocate pointer and length arrays in C memory so they are invisible to
	// the Go GC: no pinning needed for the arrays themselves, and no Go heap
	// allocation pressure per call (issue #271).
	ptrSize := C.size_t(unsafe.Sizeof((*C.uint8_t)(nil)))
	lenSize := C.size_t(unsafe.Sizeof(C.size_t(0)))
	n := C.size_t(len(records))

	cPtrArray := C.calloc(n, ptrSize)
	if cPtrArray == nil {
		return -1, &ZerobusError{Message: "out of memory allocating record pointer array", IsRetryable: false}
	}
	defer C.free(cPtrArray)

	cLenArray := C.calloc(n, lenSize)
	if cLenArray == nil {
		return -1, &ZerobusError{Message: "out of memory allocating record length array", IsRetryable: false}
	}
	defer C.free(cLenArray)

	recordPtrs := (*[1 << 30]*C.uint8_t)(cPtrArray)[:len(records):len(records)]
	recordLens := (*[1 << 30]C.size_t)(cLenArray)[:len(records):len(records)]

	// The record data itself lives in caller-owned Go []byte slices and must
	// be pinned so the GC does not move it while Rust reads it.
	var pinner runtime.Pinner
	defer pinner.Unpin()

	for i, record := range records {
		if len(record) > 0 {
			ptr := (*C.uint8_t)(unsafe.SliceData(records[i]))
			pinner.Pin(ptr)
			recordPtrs[i] = ptr
			recordLens[i] = C.size_t(len(record))
		}
	}

	cres := newCResult()
	offset := C.zerobus_stream_ingest_proto_records(
		(*C.CZerobusStream)(streamPtr),
		(**C.uint8_t)(cPtrArray),
		(*C.size_t)(cLenArray),
		n,
		&cres,
	)

	if offset == -2 {
		return -1, nil // Empty batch
	}
	if offset < 0 {
		return -1, ffiResult(cres)
	}

	return int64(offset), nil
}

// streamIngestJSONRecords ingests a batch of JSON records
func streamIngestJSONRecords(streamPtr unsafe.Pointer, records []string) (int64, error) {
	if len(records) == 0 {
		return -1, nil // Return special value for empty batch
	}

	if err := checkJSONRecordsNoNUL(records); err != nil {
		return -1, err
	}

	// Allocate the pointer array in C memory so it is invisible to the Go GC:
	// no pinning needed, and no Go heap allocation pressure per call.
	ptrSize := C.size_t(unsafe.Sizeof((*C.char)(nil)))
	cPtrArray := C.malloc(C.size_t(len(records)) * ptrSize)
	if cPtrArray == nil {
		return -1, &ZerobusError{Message: "out of memory allocating C string array", IsRetryable: false}
	}
	defer C.free(cPtrArray)

	// View the C allocation as a slice for convenient indexing.
	cStrings := (*[1 << 30]*C.char)(cPtrArray)[:len(records):len(records)]

	// Convert each Go string to a C string. Free them all in a single deferred
	// closure — one defer record regardless of batch size, avoiding the
	// per-element defer accumulation that caused GC pressure (issue #271).
	for i, record := range records {
		cStrings[i] = C.CString(record)
	}
	defer func() {
		for _, cStr := range cStrings {
			if cStr != nil {
				C.free(unsafe.Pointer(cStr))
			}
		}
	}()

	cres := newCResult()
	offset := C.zerobus_stream_ingest_json_records(
		(*C.CZerobusStream)(streamPtr),
		(**C.char)(cPtrArray),
		C.size_t(len(records)),
		&cres,
	)

	if offset == -2 {
		return -1, nil // Empty batch
	}
	if offset < 0 {
		return -1, ffiResult(cres)
	}

	return int64(offset), nil
}

// streamWaitForOffset waits for a specific offset to be acknowledged
func streamWaitForOffset(streamPtr unsafe.Pointer, offset int64) error {
	cres := newCResult()
	success := C.zerobus_stream_wait_for_offset(
		(*C.CZerobusStream)(streamPtr),
		C.int64_t(offset),
		&cres,
	)

	if !success {
		return ffiResult(cres)
	}
	return nil
}

// streamFlush flushes pending records
func streamFlush(streamPtr unsafe.Pointer) error {
	cres := newCResult()
	success := C.zerobus_stream_flush((*C.CZerobusStream)(streamPtr), &cres)

	if !success {
		return ffiResult(cres)
	}

	return nil
}

// streamGetUnackedRecords retrieves all unacknowledged records
func streamGetUnackedRecords(streamPtr unsafe.Pointer) ([]interface{}, error) {
	cres := newCResult()
	cArray := C.zerobus_stream_get_unacked_records(
		(*C.CZerobusStream)(streamPtr),
		&cres,
	)

	// Check if there was an error (null pointer indicates error)
	if cArray.records == nil {
		if cArray.len == 0 {
			// Could be an error or empty - check result
			err := ffiResult(cres)
			if err != nil {
				return nil, err
			}
			// Empty result, no error
			return []interface{}{}, nil
		}
		return nil, ffiResult(cres)
	}

	// Convert C array to Go slice
	if cArray.len == 0 {
		return []interface{}{}, nil
	}

	records := make([]interface{}, cArray.len)
	cRecords := unsafe.Slice(cArray.records, cArray.len)

	for i, cRecord := range cRecords {
		if cRecord.is_json {
			// Convert C data to Go string for JSON
			data := C.GoBytes(unsafe.Pointer(cRecord.data), C.int(cRecord.data_len))
			records[i] = string(data)
		} else {
			// Convert C data to Go []byte for protobuf
			data := C.GoBytes(unsafe.Pointer(cRecord.data), C.int(cRecord.data_len))
			records[i] = data
		}
	}

	// Free the C array memory
	C.zerobus_free_record_array(cArray)

	return records, nil
}

// streamClose closes the stream
func streamClose(streamPtr unsafe.Pointer) error {
	cres := newCResult()
	success := C.zerobus_stream_close((*C.CZerobusStream)(streamPtr), &cres)

	if !success {
		return ffiResult(cres)
	}

	return nil
}

// persistentIngestProtoRecord ingests a protobuf record
// Returns the offset directly
func persistentIngestProtoRecord(streamPtr unsafe.Pointer, data []byte) (int64, error) {
	// Pin the data to prevent GC from moving it while Rust reads it
	var pinner runtime.Pinner
	defer pinner.Unpin()
	cData, cLen := pinnedProtoRecord(data, &pinner)

	cres := newCResult()
	offset := C.zerobus_persistent_stream_ingest_proto_record(
		(*C.CZerobusPersistentStream)(streamPtr),
		cData,
		cLen,
		&cres,
	)

	if offset < 0 {
		return -1, ffiResult(cres)
	}

	return int64(offset), nil
}

// persistentIngestJSONRecord ingests a JSON record
// Returns the offset directly
func persistentIngestJSONRecord(streamPtr unsafe.Pointer, jsonData string) (int64, error) {
	cJSON, err := cStringNoNUL(jsonData, "JSON record")
	if err != nil {
		return -1, err
	}
	defer C.free(unsafe.Pointer(cJSON))

	cres := newCResult()
	offset := C.zerobus_persistent_stream_ingest_json_record(
		(*C.CZerobusPersistentStream)(streamPtr),
		cJSON,
		&cres,
	)

	if offset < 0 {
		return -1, ffiResult(cres)
	}

	return int64(offset), nil
}

// persistentIngestProtoRecords ingests a batch of protobuf records
func persistentIngestProtoRecords(streamPtr unsafe.Pointer, records [][]byte) (int64, error) {
	if len(records) == 0 {
		return -1, nil // Return special value for empty batch
	}

	// Allocate pointer and length arrays in C memory so they are invisible to
	// the Go GC: no pinning needed for the arrays themselves, and no Go heap
	// allocation pressure per call (issue #271).
	ptrSize := C.size_t(unsafe.Sizeof((*C.uint8_t)(nil)))
	lenSize := C.size_t(unsafe.Sizeof(C.size_t(0)))
	n := C.size_t(len(records))

	cPtrArray := C.calloc(n, ptrSize)
	if cPtrArray == nil {
		return -1, &ZerobusError{Message: "out of memory allocating record pointer array", IsRetryable: false}
	}
	defer C.free(cPtrArray)

	cLenArray := C.calloc(n, lenSize)
	if cLenArray == nil {
		return -1, &ZerobusError{Message: "out of memory allocating record length array", IsRetryable: false}
	}
	defer C.free(cLenArray)

	recordPtrs := (*[1 << 30]*C.uint8_t)(cPtrArray)[:len(records):len(records)]
	recordLens := (*[1 << 30]C.size_t)(cLenArray)[:len(records):len(records)]

	// The record data itself lives in caller-owned Go []byte slices and must
	// be pinned so the GC does not move it while Rust reads it.
	var pinner runtime.Pinner
	defer pinner.Unpin()

	for i, record := range records {
		if len(record) > 0 {
			ptr := (*C.uint8_t)(unsafe.SliceData(records[i]))
			pinner.Pin(ptr)
			recordPtrs[i] = ptr
			recordLens[i] = C.size_t(len(record))
		}
	}

	cres := newCResult()
	offset := C.zerobus_persistent_stream_ingest_proto_records(
		(*C.CZerobusPersistentStream)(streamPtr),
		(**C.uint8_t)(cPtrArray),
		(*C.size_t)(cLenArray),
		n,
		&cres,
	)

	if offset == -2 {
		return -1, nil // Empty batch
	}
	if offset < 0 {
		return -1, ffiResult(cres)
	}

	return int64(offset), nil
}

// persistentIngestJSONRecords ingests a batch of JSON records
func persistentIngestJSONRecords(streamPtr unsafe.Pointer, records []string) (int64, error) {
	if len(records) == 0 {
		return -1, nil // Return special value for empty batch
	}

	if err := checkJSONRecordsNoNUL(records); err != nil {
		return -1, err
	}

	// Allocate the pointer array in C memory so it is invisible to the Go GC:
	// no pinning needed, and no Go heap allocation pressure per call.
	ptrSize := C.size_t(unsafe.Sizeof((*C.char)(nil)))
	cPtrArray := C.malloc(C.size_t(len(records)) * ptrSize)
	if cPtrArray == nil {
		return -1, &ZerobusError{Message: "out of memory allocating C string array", IsRetryable: false}
	}
	defer C.free(cPtrArray)

	// View the C allocation as a slice for convenient indexing.
	cStrings := (*[1 << 30]*C.char)(cPtrArray)[:len(records):len(records)]

	// Convert each Go string to a C string. Free them all in a single deferred
	// closure — one defer record regardless of batch size, avoiding the
	// per-element defer accumulation that caused GC pressure (issue #271).
	for i, record := range records {
		cStrings[i] = C.CString(record)
	}
	defer func() {
		for _, cStr := range cStrings {
			if cStr != nil {
				C.free(unsafe.Pointer(cStr))
			}
		}
	}()

	cres := newCResult()
	offset := C.zerobus_persistent_stream_ingest_json_records(
		(*C.CZerobusPersistentStream)(streamPtr),
		(**C.char)(cPtrArray),
		C.size_t(len(records)),
		&cres,
	)

	if offset == -2 {
		return -1, nil // Empty batch
	}
	if offset < 0 {
		return -1, ffiResult(cres)
	}

	return int64(offset), nil
}

// sdkCreatePersistentStream opens a persistent stream with OAuth credentials.
// A nil resumeStreamID creates a new stream. A non-nil one resumes that stream,
// and the FFI rejects an empty value.
func sdkCreatePersistentStream(
	sdkPtr unsafe.Pointer,
	tableName string,
	descriptorProto []byte,
	clientID string,
	clientSecret string,
	resumeStreamID *string,
	options *StreamConfigurationOptions,
) (unsafe.Pointer, error) {
	if err := checkNoNUL(noNUL{"table name", tableName}, noNUL{"client ID", clientID}, noNUL{"client secret", clientSecret}, noNUL{"resume stream ID", derefOrEmpty(resumeStreamID)}); err != nil {
		return nil, err
	}
	cTableName := C.CString(tableName)
	cClientID := C.CString(clientID)
	cClientSecret := C.CString(clientSecret)
	cResume := optionalCString(resumeStreamID)
	defer freeCStrings(cTableName, cClientID, cClientSecret, cResume)

	var cDescriptor *C.uint8_t
	var descriptorLen C.size_t
	var pinner runtime.Pinner

	if len(descriptorProto) > 0 {
		defer pinner.Unpin()
		cDescriptor = (*C.uint8_t)(unsafe.SliceData(descriptorProto))
		pinner.Pin(cDescriptor)
		descriptorLen = C.size_t(len(descriptorProto))
	}

	cOpts := convertConfigToC(options)

	cres := newCResult()
	ptr := C.zerobus_sdk_create_persistent_stream(
		(*C.CZerobusSdk)(sdkPtr),
		cTableName,
		cDescriptor,
		descriptorLen,
		cClientID,
		cClientSecret,
		cResume,
		&cOpts,
		&cres,
	)

	if ptr == nil {
		return nil, ffiResult(cres)
	}
	return unsafe.Pointer(ptr), nil
}

// sdkCreatePersistentStreamWithHeadersProvider opens a persistent stream with a
// custom headers provider. A nil resumeStreamID creates a new stream.
func sdkCreatePersistentStreamWithHeadersProvider(
	sdkPtr unsafe.Pointer,
	tableName string,
	descriptorProto []byte,
	headersProvider HeadersProvider,
	resumeStreamID *string,
	options *StreamConfigurationOptions,
) (unsafe.Pointer, error) {
	if err := checkNoNUL(noNUL{"table name", tableName}, noNUL{"resume stream ID", derefOrEmpty(resumeStreamID)}); err != nil {
		return nil, err
	}
	cTableName := C.CString(tableName)
	cResume := optionalCString(resumeStreamID)
	defer freeCStrings(cTableName, cResume)

	var cDescriptor *C.uint8_t
	var descriptorLen C.size_t
	var pinner runtime.Pinner

	if len(descriptorProto) > 0 {
		defer pinner.Unpin()
		cDescriptor = (*C.uint8_t)(unsafe.SliceData(descriptorProto))
		pinner.Pin(cDescriptor)
		descriptorLen = C.size_t(len(descriptorProto))
	}

	// The FFI owns the handle from this call on and releases it on every path,
	// including failure. Do not delete it here.
	handle := newHeadersProviderHandle(headersProvider)

	cOpts := convertConfigToC(options)

	cres := newCResult()
	ptr := C.createPersistentStreamWithHeadersProvider(
		(*C.CZerobusSdk)(sdkPtr),
		cTableName,
		cDescriptor,
		descriptorLen,
		handle,
		cResume,
		&cOpts,
		&cres,
	)

	if ptr == nil {
		return nil, ffiResult(cres)
	}
	return unsafe.Pointer(ptr), nil
}

// optionalCString copies s into a new C string that the caller frees with
// freeCStrings. It returns nil for a nil s, which the FFI reads as "no resume".
func optionalCString(s *string) *C.char {
	if s == nil {
		return nil
	}
	return C.CString(*s)
}

// persistentStreamID returns the durable stream ID. The FFI owns the string,
// so the Go side copies it.
func persistentStreamID(streamPtr unsafe.Pointer) string {
	id := C.zerobus_persistent_stream_id((*C.CZerobusPersistentStream)(streamPtr))
	if id == nil {
		return ""
	}
	return C.GoString(id)
}

// persistentResumeWatermark returns the committed offset captured at open, and
// whether one exists.
func persistentResumeWatermark(streamPtr unsafe.Pointer) (int64, bool) {
	var out C.int64_t
	if !C.zerobus_persistent_stream_resume_watermark((*C.CZerobusPersistentStream)(streamPtr), &out) {
		return 0, false
	}
	return int64(out), true
}

// persistentWaitForOffset waits for the server to acknowledge offset.
func persistentWaitForOffset(streamPtr unsafe.Pointer, offset int64) error {
	cres := newCResult()
	success := C.zerobus_persistent_stream_wait_for_offset(
		(*C.CZerobusPersistentStream)(streamPtr),
		C.int64_t(offset),
		&cres,
	)
	if !success {
		return ffiResult(cres)
	}
	return nil
}

// persistentFlush waits until every pending record is acknowledged.
func persistentFlush(streamPtr unsafe.Pointer) error {
	cres := newCResult()
	if !C.zerobus_persistent_stream_flush((*C.CZerobusPersistentStream)(streamPtr), &cres) {
		return ffiResult(cres)
	}
	return nil
}

// persistentIsClosed reports whether close has started or finished.
func persistentIsClosed(streamPtr unsafe.Pointer) bool {
	return bool(C.zerobus_persistent_stream_is_closed((*C.CZerobusPersistentStream)(streamPtr)))
}

// persistentClose flushes and closes the stream. The handle stays valid until
// persistentFree.
func persistentClose(streamPtr unsafe.Pointer) error {
	cres := newCResult()
	if !C.zerobus_persistent_stream_close((*C.CZerobusPersistentStream)(streamPtr), &cres) {
		return ffiResult(cres)
	}
	return nil
}

// persistentFree releases the native handle.
func persistentFree(streamPtr unsafe.Pointer) {
	if streamPtr != nil {
		C.zerobus_persistent_stream_free((*C.CZerobusPersistentStream)(streamPtr))
	}
}

// protoSchemaFromUCJSON builds a native protobuf schema from Unity Catalog
// table metadata JSON. Free the handle with protoSchemaFree.
func protoSchemaFromUCJSON(ucTableJSON string) (unsafe.Pointer, error) {
	// May be the program's first FFI call, before any SDK is created.
	if err := checkFfiAbi(); err != nil {
		return nil, err
	}
	cJSON, err := cStringNoNUL(ucTableJSON, "Unity Catalog table JSON")
	if err != nil {
		return nil, err
	}
	defer C.free(unsafe.Pointer(cJSON))

	cres := newCResult()
	ptr := C.zerobus_proto_schema_from_uc_json(cJSON, &cres)
	if ptr == nil {
		if err := ffiResult(cres); err != nil {
			return nil, err
		}
		return nil, &ZerobusError{Message: "failed to build proto schema from Unity Catalog JSON", IsRetryable: false}
	}
	return unsafe.Pointer(ptr), nil
}

// protoSchemaDescriptorBytes copies the serialized DescriptorProto out of the
// native schema, which owns the original.
func protoSchemaDescriptorBytes(schemaPtr unsafe.Pointer) []byte {
	var n C.uintptr_t
	data := C.zerobus_proto_schema_descriptor_bytes((*C.CZerobusProtoSchema)(schemaPtr), &n)
	if data == nil || n == 0 {
		return nil
	}
	return C.GoBytes(unsafe.Pointer(data), C.int(n))
}

// protoSchemaEncodeJSON encodes one JSON record to protobuf bytes, copied into
// Go memory. The FFI buffer is freed before returning.
func protoSchemaEncodeJSON(schemaPtr unsafe.Pointer, recordJSON string) ([]byte, error) {
	cJSON, err := cStringNoNUL(recordJSON, "JSON record")
	if err != nil {
		return nil, err
	}
	defer C.free(unsafe.Pointer(cJSON))

	var data *C.uint8_t
	var n C.uintptr_t
	cres := newCResult()
	ok := C.zerobus_proto_schema_encode_json((*C.CZerobusProtoSchema)(schemaPtr), cJSON, &data, &n, &cres)
	if !ok {
		if err := ffiResult(cres); err != nil {
			return nil, err
		}
		return nil, &ZerobusError{Message: "failed to encode JSON record", IsRetryable: false}
	}
	// An all-default record encodes to zero bytes, and its buffer must still be freed.
	defer C.zerobus_free_proto_bytes(data, n)
	return C.GoBytes(unsafe.Pointer(data), C.int(n)), nil
}

// protoSchemaFree releases a native protobuf schema.
func protoSchemaFree(schemaPtr unsafe.Pointer) {
	if schemaPtr != nil {
		C.zerobus_proto_schema_free((*C.CZerobusProtoSchema)(schemaPtr))
	}
}

// cStringNoNUL is C.CString for input that must reach the FFI whole. C.CString
// would end the string at a NUL byte and pass on only its prefix.
func cStringNoNUL(s, what string) (*C.char, error) {
	if strings.IndexByte(s, 0) >= 0 {
		return nil, &ZerobusError{Message: what + " contains a NUL byte", IsRetryable: false}
	}
	return C.CString(s), nil
}

// noNUL names a string that must reach the FFI whole.
type noNUL struct{ what, value string }

// checkNoNUL fails if any value has a NUL byte. C.CString would pass on only the
// part before it: a cut table name or endpoint opens the wrong target, and a cut
// credential fails late with a misleading error. Call it before any copy or
// handle is made, so a rejected create has nothing to free.
func checkNoNUL(values ...noNUL) error {
	for _, v := range values {
		if strings.IndexByte(v.value, 0) >= 0 {
			return &ZerobusError{Message: v.what + " must not contain a NUL byte", IsRetryable: false}
		}
	}
	return nil
}

func derefOrEmpty(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// checkJSONRecordsNoNUL runs the cStringNoNUL check on every record of a batch
// before any is copied, so a rejected batch sends nothing.
func checkJSONRecordsNoNUL(records []string) error {
	for i, record := range records {
		if strings.IndexByte(record, 0) >= 0 {
			return &ZerobusError{Message: fmt.Sprintf("JSON record %d contains a NUL byte", i), IsRetryable: false}
		}
	}
	return nil
}
