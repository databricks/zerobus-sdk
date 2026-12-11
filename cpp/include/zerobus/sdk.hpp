#ifndef ZEROBUS_SDK_HPP
#define ZEROBUS_SDK_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "zerobus/arrow_stream.hpp"
#include "zerobus/config.hpp"
#include "zerobus/headers_provider.hpp"
#include "zerobus/multiplexed_stream.hpp"
#include "zerobus/stream.hpp"

namespace zerobus {

struct CZerobusSdk;         // opaque FFI handle (defined in zerobus.h)
struct CZerobusSdkBuilder;  // opaque FFI handle (defined in zerobus.h)

/// Identifies the target table and (for proto streams) its schema.
struct TableProperties {
  /// Fully-qualified table name: `catalog.schema.table`.
  std::string table_name;
  /// Serialized protobuf `DescriptorProto`. Leave empty for a JSON stream.
  std::vector<std::uint8_t> descriptor_proto;
};

class Sdk;

/// Fluent builder for `Sdk`. Obtain one from `Sdk::builder()`.
///
/// At minimum, set `endpoint()`. The workspace URL is required for the
/// OAuth client-credentials path but optional when a custom `HeadersProvider`
/// supplies authentication. For the endpoint and workspace URL formats on each
/// cloud, see
/// https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id
class SdkBuilder {
 public:
  SdkBuilder();
  ~SdkBuilder();

  SdkBuilder(SdkBuilder&& other) noexcept;
  SdkBuilder& operator=(SdkBuilder&& other) noexcept;
  SdkBuilder(const SdkBuilder&) = delete;
  SdkBuilder& operator=(const SdkBuilder&) = delete;

  /// Zerobus gRPC endpoint URL (required).
  SdkBuilder& endpoint(const std::string& value);
  /// Databricks workspace URL, used for Unity Catalog and OAuth. Optional
  /// when using a custom headers provider.
  SdkBuilder& unity_catalog_url(const std::string& value);
  /// Override the SDK prefix of the `user-agent` header. Defaults to
  /// `zerobus-sdk-cpp/<version>`.
  SdkBuilder& sdk_identifier(const std::string& value);
  /// Append an application identifier to the `user-agent` header.
  SdkBuilder& application_name(const std::string& value);
  /// Give each JSON/protobuf stream a dedicated gRPC connection (default:
  /// true). Pass false to share one connection across streams.
  SdkBuilder& connection_per_stream(bool enabled);
  /// Select a plaintext (non-TLS) gRPC channel. TLS is on by default.
  SdkBuilder& disable_tls();

  /// Consume the builder and construct the `Sdk`. Throws `ZerobusException` on
  /// failure. The builder must not be used afterwards.
  Sdk build();

 private:
  CZerobusSdkBuilder* builder_;  // opaque FFI handle
};

/// Entry point to the Zerobus SDK: an authenticated connection factory that
/// creates ingestion streams.
///
/// Move-only; the destructor frees the underlying FFI resources. A single `Sdk`
/// may create many streams.
class Sdk {
 public:
  /// Start building an `Sdk`. Preferred over `create()`.
  static SdkBuilder builder();

  /// Convenience constructor mirroring the simpler `zerobus_sdk_new` path: TLS
  /// on, default user agent. Prefer `builder()` for full control.
  static Sdk create(const std::string& endpoint,
                    const std::string& unity_catalog_url);

  ~Sdk();

  Sdk(Sdk&& other) noexcept;
  Sdk& operator=(Sdk&& other) noexcept;
  Sdk(const Sdk&) = delete;
  Sdk& operator=(const Sdk&) = delete;

  /// Create a proto/JSON stream authenticated with OAuth client credentials.
  Stream create_stream(const TableProperties& table,
                       const std::string& client_id,
                       const std::string& client_secret,
                       const StreamOptions& options = {});

  /// Create a proto/JSON stream authenticated with a custom headers provider.
  Stream create_stream(const TableProperties& table,
                       std::shared_ptr<HeadersProvider> headers_provider,
                       const StreamOptions& options = {});

  /// Create a multiplexed proto/JSON stream (Beta): @p stream_count
  /// sub-streams (1 to 64) to one table behind one handle. See
  /// `MultiplexedStream`.
  ///
  /// `options.options` applies to every sub-stream, as for `create_stream`,
  /// except that its `ack_callback` must be null: set `options.ack_callback`
  /// instead. `max_inflight_requests` is a budget for the whole stream: each
  /// sub-stream gets `max_inflight_requests / stream_count`, so it must be at
  /// least @p stream_count.
  ///
  /// @throws ZerobusException (non-retryable) before any native call if
  ///         @p stream_count is not 1 to 64, `max_inflight_requests` is less
  ///         than @p stream_count, `options.options.ack_callback` is set, the
  ///         headers provider is null, or @p auth holds no value. Also throws
  ///         if a sub-stream cannot be opened; check `is_retryable()` for
  ///         that.
  MultiplexedStream create_multiplexed_stream(
      const TableProperties& table, MultiplexedAuth auth,
      std::size_t stream_count, const MultiplexedStreamOptions& options = {});

  /// Create an Arrow Flight stream authenticated with OAuth client
  /// credentials. `schema_ipc_bytes` is an Arrow IPC stream encoding only the
  /// schema (an empty IPC stream with just the schema message).
  ArrowStream create_arrow_stream(
      const std::string& table_name,
      const std::vector<std::uint8_t>& schema_ipc_bytes,
      const std::string& client_id, const std::string& client_secret,
      const ArrowStreamOptions& options = {});

  /// Create an Arrow Flight stream authenticated with a custom headers
  /// provider.
  ArrowStream create_arrow_stream(
      const std::string& table_name,
      const std::vector<std::uint8_t>& schema_ipc_bytes,
      std::shared_ptr<HeadersProvider> headers_provider,
      const ArrowStreamOptions& options = {});

 private:
  friend class SdkBuilder;
  explicit Sdk(CZerobusSdk* handle) : handle_(handle) {}

  CZerobusSdk* handle_;
};

}  // namespace zerobus

#endif  // ZEROBUS_SDK_HPP
