// The extern "C" trampoline that lets the Rust core call back into a C++
// HeadersProvider (declared in detail/headers_callback.hpp).
//
// The core invokes get_headers() through this function and the result is
// marshalled into a CHeaders. Its buffers are allocated through the Rust core
// (zerobus_alloc_header_array for the array, zerobus_alloc_cstring for each
// key/value/error string, zerobus_alloc_retryable_error_message for a retryable
// error) rather than the C++ allocator, so the allocate and the matching
// zerobus_free_headers happen in the same library. This avoids a
// cross-allocator free: on Windows this statically linked library and the C++
// translation units can resolve to different CRT heaps, and freeing a
// C++-malloc'd pointer through Rust's allocator would corrupt the heap.
// Exceptions never cross the boundary — they are caught and reported as
// CHeaders.error_message.
#include "detail/headers_callback.hpp"

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>

#include "zerobus/error.hpp"
#include "zerobus/headers_provider.hpp"

namespace zerobus {
namespace detail {

namespace {

// Allocate a Rust-owned C string copy of `s` via the FFI, so
// zerobus_free_headers frees it with the matching allocator. Returns null on
// OOM or interior NUL.
char* alloc_cstring(const std::string& s) {
  return zerobus_alloc_cstring(reinterpret_cast<const std::uint8_t*>(s.data()),
                               s.size());
}

CHeaders make_error(const std::string& message) {
  CHeaders headers{};
  headers.headers = nullptr;
  headers.count = 0;
  headers.error_message = alloc_cstring(message);
  if (headers.error_message == nullptr) {
    // Allocating the message failed (OOM) or it held an interior NUL. Fall back
    // to a non-null empty marker: the Rust core treats a null error_message as
    // "success with no headers", so without this the original error would be
    // swallowed and the request would proceed unauthenticated. The text is
    // lost, but the error is still signalled. (free'd by zerobus_free_headers.)
    headers.error_message = zerobus_alloc_cstring(nullptr, 0);
  }
  return headers;
}

// Like make_error, but the message marks a temporary failure that the Rust
// core retries when recovery is enabled. The helper never returns null.
CHeaders make_retryable_error(const std::string& message) {
  CHeaders headers{};
  headers.headers = nullptr;
  headers.count = 0;
  headers.error_message = zerobus_alloc_retryable_error_message(
      reinterpret_cast<const std::uint8_t*>(message.data()), message.size());
  return headers;
}

// Free a partially populated header array via the Rust core, matching how it
// was allocated. The array is zero-initialised, so any key/value not yet filled
// in is null and skipped; `count` need only cover the entries touched so far.
void free_partial_headers(CHeader* headers, std::size_t count) {
  CHeaders wrapper{};
  wrapper.struct_size = sizeof(wrapper);
  wrapper.headers = headers;
  wrapper.count = count;
  wrapper.error_message = nullptr;
  zerobus_free_headers(&wrapper);
}

}  // namespace

static CHeaders make_headers(void* user_data) {
  if (user_data == nullptr) {
    return make_error("null headers provider");
  }
  // user_data is a heap-owned shared_ptr<HeadersProvider> (see
  // zerobus_cpp_headers_free); deref it to reach the provider.
  auto& provider_sp =
      *static_cast<std::shared_ptr<HeadersProvider>*>(user_data);
  HeadersProvider* provider = provider_sp.get();
  if (provider == nullptr) {
    return make_error("null headers provider");
  }

  std::map<std::string, std::string> headers;
  try {
    headers = provider->get_headers();
  } catch (const ZerobusException& e) {
    if (e.is_retryable()) {
      return make_retryable_error(e.what());
    }
    return make_error(e.what());
  } catch (const std::exception& e) {
    return make_error(e.what());
  } catch (...) {
    return make_error("headers provider threw a non-std::exception");
  }

  CHeaders result{};
  result.error_message = nullptr;
  result.count = 0;
  result.headers = nullptr;

  if (headers.empty()) {
    return result;
  }

  CHeader* arr = zerobus_alloc_header_array(headers.size());
  if (arr == nullptr) {
    return make_error("out of memory marshalling headers");
  }

  std::size_t i = 0;
  for (const auto& kv : headers) {
    // Header keys/values cross the FFI as NUL-terminated C strings. A string
    // containing an embedded NUL would be silently truncated at the first NUL
    // on the Rust side, so reject it explicitly rather than send corrupt
    // metadata. (arr[0..i) are already populated; free those.)
    if (kv.first.find('\0') != std::string::npos ||
        kv.second.find('\0') != std::string::npos) {
      free_partial_headers(arr, i);
      return make_error("header key or value contains an embedded NUL byte");
    }
    arr[i].key = alloc_cstring(kv.first);
    arr[i].value = alloc_cstring(kv.second);
    if (arr[i].key == nullptr || arr[i].value == nullptr) {
      free_partial_headers(arr, i + 1);
      return make_error("out of memory marshalling headers");
    }
    ++i;
  }

  result.headers = arr;
  result.count = headers.size();
  return result;
}

extern "C" void zerobus_cpp_headers_trampoline(void* user_data, CHeaders* out) {
  if (out == nullptr || out->struct_size < sizeof(out->struct_size)) return;
  const std::size_t size =
      out->struct_size < sizeof(CHeaders) ? out->struct_size : sizeof(CHeaders);
  out->struct_size = size;
  // The original fields are required; later fields may be absent.
  if (size < offsetof(CHeaders, error_message) + sizeof(out->error_message))
    return;
  CHeaders result = make_headers(user_data);
  out->headers = result.headers;
  out->count = result.count;
  out->error_message = result.error_message;
}

extern "C" void zerobus_cpp_headers_free(void* user_data) noexcept {
  // Frees the heap shared_ptr that Sdk::create_* allocated with new; the
  // trampoline dereferences the same pointer. The FFI calls this once, after
  // any in-flight get_headers has returned, so deleting here cannot race a
  // callback. delete on a null pointer is a no-op, and ~shared_ptr / provider
  // destructors are assumed not to throw (noexcept contains it if they do).
  delete static_cast<std::shared_ptr<HeadersProvider>*>(user_data);
}

}  // namespace detail
}  // namespace zerobus
