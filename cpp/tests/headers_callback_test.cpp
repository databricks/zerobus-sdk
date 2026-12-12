// Headers-provider trampoline (detail::zerobus_cpp_headers_trampoline):
// marshals a provider's map into CHeaders; empty/throwing/embedded-NUL/null
// cases become CHeaders.error_message instead of crossing the boundary. A
// retryable ZerobusException is marked through
// zerobus_alloc_retryable_error_message. Each result is freed via
// zerobus_free_headers, so a sanitizer run also checks the alloc/free pairing.

#include "detail/headers_callback.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>

#include "zerobus/error.hpp"
#include "zerobus/headers_provider.hpp"

namespace {

int g_failures = 0;

void fail(const char* msg) {
  std::fprintf(stderr, "FAIL: %s\n", msg);
  ++g_failures;
}

using zerobus::HeadersProvider;

// The trampoline's user_data is a heap std::shared_ptr<HeadersProvider>*, owned
// by the FFI (see Sdk::create_*). Mirror that here: run the trampoline against
// a provider wrapped that way, then release it via the FFI's free trampoline.
zerobus::CHeaders run_trampoline(std::shared_ptr<HeadersProvider> provider) {
  auto* owned = new std::shared_ptr<HeadersProvider>(std::move(provider));
  zerobus::CHeaders out{};
  out.struct_size = sizeof(out);
  zerobus::detail::zerobus_cpp_headers_trampoline(owned, &out);
  zerobus::detail::zerobus_cpp_headers_free(owned);
  return out;
}

// Same as run_trampoline, but the caller owns `out`, so it can set any
// struct_size.
void run_trampoline_into(std::shared_ptr<HeadersProvider> provider,
                         zerobus::CHeaders* out) {
  auto* owned = new std::shared_ptr<HeadersProvider>(std::move(provider));
  zerobus::detail::zerobus_cpp_headers_trampoline(owned, out);
  zerobus::detail::zerobus_cpp_headers_free(owned);
}

// Returns a caller-set map.
class MapProvider : public HeadersProvider {
 public:
  std::map<std::string, std::string> headers;
  std::map<std::string, std::string> get_headers() override { return headers; }
};

// Throws, to exercise the exception -> error_message path.
class ThrowingProvider : public HeadersProvider {
 public:
  std::map<std::string, std::string> get_headers() override {
    throw std::runtime_error("provider boom");
  }
};

// Throws a ZerobusException, to exercise the retryable vs plain error paths.
class ThrowingZerobusProvider : public HeadersProvider {
 public:
  ThrowingZerobusProvider(std::string message, bool is_retryable)
      : message_(std::move(message)), is_retryable_(is_retryable) {}

  std::map<std::string, std::string> get_headers() override {
    throw zerobus::ZerobusException(message_, is_retryable_);
  }

 private:
  std::string message_;
  bool is_retryable_;
};

}  // namespace

int main() {
  using zerobus::CHeaders;
  using zerobus::zerobus_alloc_retryable_error_message;
  using zerobus::zerobus_free_error_message;
  using zerobus::zerobus_free_headers;
  using zerobus::detail::zerobus_cpp_headers_trampoline;

  // Populated map: key/value pairs round-trip, no error.
  {
    auto provider = std::make_shared<MapProvider>();
    provider->headers = {{"Authorization", "Bearer abc"}, {"X-Custom", "v1"}};

    CHeaders out = run_trampoline(provider);
    if (out.error_message != nullptr) {
      fail("marshalling valid headers set an error_message");
    }
    if (out.count != 2 || out.headers == nullptr) {
      fail("marshalled header count/array is wrong");
    } else {
      std::map<std::string, std::string> got;
      for (std::size_t i = 0; i < out.count; ++i) {
        if (out.headers[i].key == nullptr || out.headers[i].value == nullptr) {
          fail("marshalled header had a null key or value");
        } else {
          got[out.headers[i].key] = out.headers[i].value;
        }
      }
      if (got["Authorization"] != "Bearer abc" || got["X-Custom"] != "v1") {
        fail("marshalled header values did not round-trip");
      }
    }
    // Freed by the Rust core's allocator, exactly as in production.
    zerobus_free_headers(&out);
  }

  // Empty map: null array, zero count, no error.
  {
    CHeaders out =
        run_trampoline(std::make_shared<MapProvider>());  // no headers
    if (out.count != 0 || out.headers != nullptr ||
        out.error_message != nullptr) {
      fail("empty provider did not yield an empty, error-free CHeaders");
    }
    zerobus_free_headers(&out);
  }

  // Retryable ZerobusException: the message goes through
  // zerobus_alloc_retryable_error_message, so the core sees a temporary error
  // and recovery retries it. Compare against the helper's own output for the
  // same bytes (freed via zerobus_free_error_message).
  {
    CHeaders out = run_trampoline(std::make_shared<ThrowingZerobusProvider>(
        "boom", /*is_retryable=*/true));
    const char* plain = "boom";
    char* marked = zerobus_alloc_retryable_error_message(
        reinterpret_cast<const std::uint8_t*>(plain), std::strlen(plain));
    if (out.error_message == nullptr) {
      fail("retryable provider did not set an error_message");
    } else {
      const std::string got(out.error_message);
      if (got != std::string(marked)) {
        fail("retryable error_message did not match the marked helper output");
      }
      if (got.length() < std::strlen(plain) ||
          got.compare(got.length() - std::strlen(plain), std::strlen(plain),
                      plain) != 0) {
        fail("retryable error_message did not keep the exception text");
      }
      if (got == plain) {
        fail("retryable error_message was not marked as temporary");
      }
    }
    if (out.headers != nullptr) {
      fail("retryable provider still returned a header array");
    }
    zerobus_free_error_message(marked);
    zerobus_free_headers(&out);
  }

  // Non-retryable ZerobusException: the message passes through unchanged, so
  // the core treats it as a permanent error.
  {
    CHeaders out = run_trampoline(std::make_shared<ThrowingZerobusProvider>(
        "boom", /*is_retryable=*/false));
    if (out.error_message == nullptr) {
      fail("non-retryable provider did not set an error_message");
    } else if (std::string(out.error_message) != "boom") {
      fail("non-retryable error_message was not the plain exception text");
    }
    if (out.headers != nullptr) {
      fail("non-retryable provider still returned a header array");
    }
    zerobus_free_headers(&out);
  }

  // Throwing provider: message surfaces via error_message, no exception
  // escapes.
  {
    CHeaders out = run_trampoline(std::make_shared<ThrowingProvider>());
    if (out.error_message == nullptr) {
      fail("throwing provider did not set an error_message");
    } else if (std::string(out.error_message) != "provider boom") {
      fail("error_message did not carry the exception text");
    }
    if (out.headers != nullptr) {
      fail("throwing provider still returned a header array");
    }
    zerobus_free_headers(&out);
  }

  // Embedded-NUL header value is rejected, not truncated.
  {
    auto provider = std::make_shared<MapProvider>();
    provider->headers = {{"X-Bad", std::string("a\0b", 3)}};
    CHeaders out = run_trampoline(provider);
    if (out.error_message == nullptr) {
      fail("embedded-NUL header value was not rejected");
    }
    if (out.headers != nullptr) {
      fail("embedded-NUL header still returned a header array");
    }
    zerobus_free_headers(&out);
  }

  // Null user_data: error, not a crash.
  {
    CHeaders out{};
    out.struct_size = sizeof(out);
    zerobus_cpp_headers_trampoline(nullptr, &out);
    if (out.error_message == nullptr) {
      fail("null user_data did not set an error_message");
    }
    zerobus_free_headers(&out);
  }

  // Larger struct_size (a newer core): the wrapper clamps it to sizeof, fills
  // its own fields, and leaves the extra bytes zero.
  {
    struct Oversized {
      CHeaders headers;
      unsigned char tail[16];
    };
    static_assert(offsetof(Oversized, tail) == sizeof(CHeaders),
                  "tail must follow CHeaders");
    Oversized buf{};
    buf.headers.struct_size = sizeof(CHeaders) + sizeof(buf.tail);
    auto provider = std::make_shared<MapProvider>();
    provider->headers = {{"X-Custom", "v1"}};
    run_trampoline_into(provider, &buf.headers);
    if (buf.headers.struct_size != sizeof(CHeaders)) {
      fail("oversized struct_size was not clamped to sizeof(CHeaders)");
    }
    if (buf.headers.count != 1 || buf.headers.headers == nullptr ||
        buf.headers.error_message != nullptr) {
      fail("oversized struct_size did not fill the known fields");
    }
    for (unsigned char b : buf.tail) {
      if (b != 0) {
        fail("trampoline wrote past sizeof(CHeaders)");
        break;
      }
    }
    zerobus_free_headers(&buf.headers);
  }

  // Smaller struct_size, ending before error_message: the wrapper reports that
  // size back and leaves the fields untouched.
  {
    CHeaders out{};
    out.struct_size = offsetof(CHeaders, error_message);
    auto provider = std::make_shared<MapProvider>();
    provider->headers = {{"X-Custom", "v1"}};
    run_trampoline_into(provider, &out);
    if (out.struct_size != offsetof(CHeaders, error_message)) {
      fail("undersized struct_size was not reported back unchanged");
    }
    if (out.headers != nullptr || out.count != 0 ||
        out.error_message != nullptr) {
      fail("undersized struct_size still wrote fields");
    }
  }

  if (g_failures != 0) {
    std::fprintf(stderr, "%d check(s) failed.\n", g_failures);
    return 1;
  }
  std::printf("headers trampoline marshals, guards, and reports errors\n");
  return 0;
}
