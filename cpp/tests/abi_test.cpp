// Checks the ABI queries and struct sizes the SDK relies on: the FFI must
// report the ABI version and the struct sizes the committed zerobus.h
// declares, so a stale header or a mismatched library fails here instead of
// in the field.

#include <zerobus.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string>

#include "detail/ffi_util.hpp"
#include "zerobus/error.hpp"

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
  expect_size(ZEROBUS_STRUCT_STREAM_AUTH, sizeof(CStreamAuth), "CStreamAuth");
  expect_size(ZEROBUS_STRUCT_LOG_RECORD, sizeof(CLogRecord), "CLogRecord");
  expect_size(ZEROBUS_STRUCT_SCHEMA_FETCH_OPTIONS, sizeof(CSchemaFetchOptions),
              "CSchemaFetchOptions");
  expect_size(ZEROBUS_STRUCT_STREAM_STAT, sizeof(CStreamStat), "CStreamStat");
  expect_size(ZEROBUS_STRUCT_STREAM_STATS, sizeof(CStreamStats),
              "CStreamStats");

  // The SDK builder's load-time check: the expected version passes; another
  // version throws a non-retryable exception that names both versions.
  {
    bool threw = false;
    try {
      detail::check_ffi_abi_version(detail::kExpectedFfiAbiVersion);
    } catch (const ZerobusException&) {
      threw = true;
    }
    if (threw) {
      fail("check_ffi_abi_version rejected the expected ABI version");
    }
  }
  {
    bool threw = false;
    try {
      detail::check_ffi_abi_version(
          static_cast<std::uint32_t>(detail::kExpectedFfiAbiVersion + 1));
    } catch (const ZerobusException& e) {
      threw = true;
      if (e.is_retryable()) {
        fail("ABI mismatch exception must be non-retryable");
      }
      const std::string want =
          "expected ABI version " +
          std::to_string(detail::kExpectedFfiAbiVersion) + ", found " +
          std::to_string(detail::kExpectedFfiAbiVersion + 1);
      if (std::string(e.what()).find(want) == std::string::npos) {
        fail("ABI mismatch message must name both versions");
      }
    }
    if (!threw) {
      fail("check_ffi_abi_version accepted a mismatched ABI version");
    }
  }

  // The entry-point guard (SdkBuilder, get_token, from_uc_json) passes with
  // the linked library, also on a second call after the one-time query.
  for (int i = 0; i < 2; ++i) {
    try {
      detail::ensure_ffi_abi();
    } catch (const ZerobusException&) {
      fail("ensure_ffi_abi rejected the linked library");
    }
  }

  if (g_failures != 0) {
    std::fprintf(stderr, "%d check(s) failed.\n", g_failures);
    return 1;
  }
  return 0;
}
