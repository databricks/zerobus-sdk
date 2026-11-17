// The token request itself is covered by the Rust FFI tests.

#include "zerobus/token.hpp"

#include <chrono>
#include <cstdio>

#include "detail/token_convert.hpp"
#include "zerobus/error.hpp"

int main() {
  int failures = 0;
  auto fail = [&failures](const char* msg) {
    std::fprintf(stderr, "FAIL: %s\n", msg);
    ++failures;
  };

  char access_token[] = "secret-token-value";
  zerobus::OAuthToken token =
      zerobus::detail::to_oauth_token({access_token, 1700000000123});
  if (token.access_token != "secret-token-value") {
    fail("access_token was not copied");
  }
  if (token.expires_at != std::chrono::system_clock::time_point(
                              std::chrono::milliseconds(1700000000123))) {
    fail("expires_at does not match expires_at_unix_ms");
  }

  try {
    zerobus::get_token("https://workspace.example.com", "not-a-table", "id",
                       "secret", "ws");
    fail("an invalid table name should throw");
  } catch (const zerobus::ZerobusException& e) {
    if (e.is_retryable()) fail("an invalid table name should be non-retryable");
  }

  if (failures != 0) {
    std::fprintf(stderr, "%d failure(s)\n", failures);
    return 1;
  }
  std::printf("token_test: OK\n");
  return 0;
}
