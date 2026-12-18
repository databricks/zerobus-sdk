#ifndef ZEROBUS_TOKEN_HPP
#define ZEROBUS_TOKEN_HPP

#include <chrono>
#include <optional>
#include <string>

namespace zerobus {

/// Returned by `get_token()`.
struct OAuthToken {
  std::string access_token;
  /// Measured from when the request was sent; empty if the server reported no
  /// lifetime.
  std::optional<std::chrono::system_clock::time_point> expires_at;
};

/// Fetch the table-scoped OAuth token the SDK uses for its streams, e.g. for a
/// Kafka client's SASL/OAUTHBEARER. Every call mints a new token. Blocks for at
/// most 30 seconds.
///
/// Throws `ZerobusException`, non-retryable for invalid input, a rejected
/// request, or a linked libzerobus_ffi with a different ABI version than this
/// SDK was built against.
OAuthToken get_token(const std::string& workspace_url,
                     const std::string& table_name,
                     const std::string& client_id,
                     const std::string& client_secret,
                     const std::string& workspace_id);

}  // namespace zerobus

#endif  // ZEROBUS_TOKEN_HPP
