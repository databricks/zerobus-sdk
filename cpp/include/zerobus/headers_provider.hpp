#ifndef ZEROBUS_HEADERS_PROVIDER_HPP
#define ZEROBUS_HEADERS_PROVIDER_HPP

#include <map>
#include <string>

namespace zerobus {

/// Supplies authentication headers for a stream on demand.
/// A `user-agent` value returned by a `HeadersProvider` is sent before the SDK
/// value in the same header. A `user-agent` from a headers provider must be
/// ASCII: the SDK does not check it, and the server drops a non-ASCII
/// `user-agent`. If it holds a `producer/` token, the server uses that token,
/// not the one set with `producer_id(...)`.
///
/// Implement this interface to provide custom authentication (e.g. a rotating
/// bearer token) instead of static OAuth client credentials. The Rust core
/// invokes `get_headers()` whenever it needs fresh headers, possibly from an
/// internal worker thread. A synchronous stream create or blocking
/// multiplexed call from `get_headers()` fails at once.
///
/// Thread safety: `get_headers()` runs on an internal blocking thread. For one
/// stream, the SDK runs one call at a time: a later call waits for the earlier
/// one. The SDK cannot interrupt a call, so put a timeout inside it. A provider
/// shared by multiple streams can receive concurrent calls, so implementations
/// must protect their shared state. A call from a failed create can still be
/// running when a later create calls the same provider, so calls can overlap;
/// make the provider safe for concurrent calls.
///
/// Lifetime: you pass the provider as a `shared_ptr` and its ownership is
/// handed to the SDK, which keeps it alive until the Rust core is done with it
/// — after any in-flight `get_headers()` call (including one running during
/// connection recovery) has returned. You therefore do not need to keep your
/// own reference alive past `create_stream`, and a slow `get_headers()` racing
/// stream teardown can no longer be invoked on a freed provider. A
/// `get_headers()` call can still be running after `create_stream` throws;
/// state it uses must stay valid until it returns.
///
/// Because the SDK owns the provider, its **destructor may run on an internal
/// SDK worker thread** (whichever thread drops the last reference), not the
/// thread that called `create_stream` / destroyed the `Stream`. Keep
/// `~YourProvider()` non-blocking and free of thread-affine work, and do not
/// let it throw (it runs across the C FFI boundary, where an escaping exception
/// terminates the process).
class HeadersProvider {
 public:
  virtual ~HeadersProvider() = default;

  /// Return the headers to attach to stream requests.
  ///
  /// To report a temporary failure, throw `ZerobusException` with
  /// `is_retryable` set to true. First-open retries use `create_retries` (or
  /// `recovery_retries` when unset and recovery is enabled); reconnect retries
  /// follow recovery and `recovery_retries`. Other exceptions are permanent.
  virtual std::map<std::string, std::string> get_headers() = 0;
};

}  // namespace zerobus

#endif  // ZEROBUS_HEADERS_PROVIDER_HPP
