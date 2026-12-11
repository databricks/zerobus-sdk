// Checks the ABI queries and struct sizes the SDK relies on: the FFI must
// report the ABI version and the struct sizes the committed zerobus.h
// declares, so a stale header or a mismatched library fails here instead of
// in the field.

#include <zerobus.h>

#include <cstddef>
#include <cstdio>
#include <cstring>

// zerobus.h declares its C API inside namespace zerobus for C++ consumers.
using namespace zerobus;

namespace {

int g_failures = 0;

void fail(const char* msg) {
  std::fprintf(stderr, "FAIL: %s\n", msg);
  ++g_failures;
}

void expect_size(int kind, std::size_t expected, const char* name) {
  if (zerobus_ffi_struct_size(kind) != expected) {
    fail(name);
  }
}

}  // namespace

int main() {
  if (zerobus_ffi_abi_version() != ZEROBUS_FFI_ABI_VERSION) {
    fail("zerobus_ffi_abi_version() does not match ZEROBUS_FFI_ABI_VERSION");
  }

  expect_size(ZEROBUS_STRUCT_RESULT, sizeof(CResult), "CResult");
  expect_size(ZEROBUS_STRUCT_STREAM_CONFIGURATION_OPTIONS,
              sizeof(CStreamConfigurationOptions),
              "CStreamConfigurationOptions");
  expect_size(ZEROBUS_STRUCT_RECORD, sizeof(CRecord), "CRecord");
  expect_size(ZEROBUS_STRUCT_RECORD_ARRAY, sizeof(CRecordArray),
              "CRecordArray");
  expect_size(ZEROBUS_STRUCT_HEADER, sizeof(CHeader), "CHeader");
  expect_size(ZEROBUS_STRUCT_HEADERS, sizeof(CHeaders), "CHeaders");
  expect_size(ZEROBUS_STRUCT_ARROW_STREAM_CONFIGURATION_OPTIONS,
              sizeof(CArrowStreamConfigurationOptions),
              "CArrowStreamConfigurationOptions");
  expect_size(ZEROBUS_STRUCT_ARROW_BATCH_ARRAY, sizeof(CArrowBatchArray),
              "CArrowBatchArray");
  expect_size(ZEROBUS_STRUCT_TOKEN, sizeof(CZerobusToken), "CZerobusToken");
  expect_size(ZEROBUS_STRUCT_IDP_TOKEN, sizeof(CIdpToken), "CIdpToken");

  // Unknown kinds report no size: zero, negative, and out of range.
  if (zerobus_ffi_struct_size(0) != 0 || zerobus_ffi_struct_size(-1) != 0 ||
      zerobus_ffi_struct_size(9999) != 0) {
    fail("unknown struct kinds must report size 0");
  }

  if (g_failures != 0) {
    std::fprintf(stderr, "%d check(s) failed.\n", g_failures);
    return 1;
  }
  return 0;
}
