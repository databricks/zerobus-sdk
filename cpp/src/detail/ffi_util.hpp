#ifndef ZEROBUS_DETAIL_FFI_UTIL_HPP
#define ZEROBUS_DETAIL_FFI_UTIL_HPP

// The cbindgen-generated C header. It declares everything inside
// `namespace zerobus { extern "C" { ... } }`, so the C symbols are referenced
// from this SDK's `zerobus` namespace unqualified.
#include <cstdint>
#include <string>
#include <utility>

#include "zerobus.h"
#include "zerobus/error.hpp"

namespace zerobus {
namespace detail {

/// Returns `s.c_str()`, but throws if `s` holds an embedded NUL — which Rust's
/// `CStr::from_ptr` would silently truncate at. `what` names the argument in
/// the error. Same guard the headers trampoline applies to header keys/values.
inline const char* checked_c_str(const std::string& s, const char* what) {
  if (s.find('\0') != std::string::npos) {
    throw ZerobusException(std::string(what) +
                               " contains an embedded NUL byte, which cannot "
                               "cross the C FFI boundary",
                           false);
  }
  return s.c_str();
}

// The wrapper and header must be updated together on ABI breaks.
constexpr std::uint32_t kExpectedFfiAbiVersion = 4;
static_assert(kExpectedFfiAbiVersion == ZEROBUS_FFI_ABI_VERSION,
              "C++ wrapper and FFI header ABI versions differ");

/// Throws a non-retryable `ZerobusException` naming both versions when
/// `actual` (the linked library's `zerobus_ffi_abi_version()`) differs from the
/// pinned version this SDK was built against.
inline void check_ffi_abi_version(std::uint32_t actual) {
  if (actual != kExpectedFfiAbiVersion) {
    throw ZerobusException(
        "incompatible native library: expected ABI version " +
            std::to_string(kExpectedFfiAbiVersion) + ", found " +
            std::to_string(actual) +
            "; use the libzerobus_ffi that matches this SDK version",
        false);
  }
}

/// Runs the ABI check before the first FFI call of each public entry point
/// that can be called without an `Sdk` (`SdkBuilder()`, `get_token`,
/// `ProtoSchema::from_uc_json`). The library is queried once per process;
/// every call compares again, so a mismatch throws on each entry, not only
/// the first.
inline void ensure_ffi_abi() {
  static const std::uint32_t actual = zerobus_ffi_abi_version();
  check_ffi_abi_version(actual);
}

/// Owns a `CResult` for the duration of one FFI call and converts failure into
/// a `ZerobusException`. The error string allocated by the Rust core is always
/// freed (via `zerobus_free_error_message`) before throwing.
class ResultGuard {
 public:
  ResultGuard() : result_{} { result_.struct_size = sizeof(result_); }

  ~ResultGuard() {
    // Defensive: if the message was set but never consumed (e.g. the caller
    // chose not to call throw_if_error after an FFI call that wrote one),
    // still free it to avoid a leak.
    if (result_.error_message != nullptr) {
      zerobus_free_error_message(result_.error_message);
      result_.error_message = nullptr;
    }
  }

  ResultGuard(const ResultGuard&) = delete;
  ResultGuard& operator=(const ResultGuard&) = delete;

  CResult* ptr() { return &result_; }

  /// Throw a ZerobusException if the FFI reported failure. Frees the C error
  /// string either way. Safe to call multiple times.
  void throw_if_error() {
    if (!result_.success) {
      std::string message = result_.error_message != nullptr
                                ? std::string(result_.error_message)
                                : std::string("unknown Zerobus error");
      bool retryable = result_.is_retryable;
      if (result_.error_message != nullptr) {
        zerobus_free_error_message(result_.error_message);
        result_.error_message = nullptr;
      }
      throw ZerobusException(std::move(message), retryable);
    }
    // Success: there should be no message, but free defensively.
    if (result_.error_message != nullptr) {
      zerobus_free_error_message(result_.error_message);
      result_.error_message = nullptr;
    }
  }

 private:
  CResult result_;
};

}  // namespace detail
}  // namespace zerobus

#endif  // ZEROBUS_DETAIL_FFI_UTIL_HPP
