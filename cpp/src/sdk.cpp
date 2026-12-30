// Implementation of Sdk and SdkBuilder (declared in zerobus/sdk.hpp).
//
// Each method forwards to the C FFI (zerobus.h): the builder accumulates
// configuration on an opaque CZerobusSdkBuilder and build() consumes it into a
// CZerobusSdk, while create_stream / create_arrow_stream hand the configured
// options across the boundary. Every fallible call routes its CResult through
// detail::ResultGuard, which converts failure into a ZerobusException and frees
// the C error string. Public API documentation lives on the declarations in the
// header; comments here cover only implementation details.
#include "zerobus/sdk.hpp"

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>

#include "detail/config_convert.hpp"
#include "detail/ffi_util.hpp"
#include "detail/headers_callback.hpp"
#include "detail/multiplexed_ack_callback.hpp"
#include "zerobus/version.hpp"

namespace zerobus {

namespace {

// Pointer to the descriptor bytes, or null for a JSON stream.
const std::uint8_t* descriptor_ptr(const std::vector<std::uint8_t>& d) {
  return d.empty() ? nullptr : d.data();
}

}  // namespace

// ---------------------------------------------------------------------------
// SdkBuilder
// ---------------------------------------------------------------------------

// Allocate a fresh FFI builder and stamp the default user-agent prefix.
// The ABI check runs before the first FFI call, so a library built against a
// different zerobus.h fails with a clear error instead of an undefined call.
SdkBuilder::SdkBuilder() {
  detail::ensure_ffi_abi();
  builder_ = zerobus_sdk_builder_new();
  std::string id = std::string("zerobus-sdk-cpp/") + ZEROBUS_CPP_VERSION;
  zerobus_sdk_builder_sdk_identifier(builder_, id.c_str());
}

// Free the builder unless it was already consumed by build() (which nulls it).
SdkBuilder::~SdkBuilder() {
  if (builder_ != nullptr) {
    zerobus_sdk_builder_free(builder_);
    builder_ = nullptr;
  }
}

// Move steals the opaque pointer and nulls the source, so the FFI handle is
// owned — and ultimately freed — by exactly one SdkBuilder.
SdkBuilder::SdkBuilder(SdkBuilder&& other) noexcept : builder_(other.builder_) {
  other.builder_ = nullptr;
}

SdkBuilder& SdkBuilder::operator=(SdkBuilder&& other) noexcept {
  if (this != &other) {
    // Free any builder we already hold before taking over other's.
    if (builder_ != nullptr) {
      zerobus_sdk_builder_free(builder_);
    }
    builder_ = other.builder_;
    other.builder_ = nullptr;
  }
  return *this;
}

// The configuration setters below each forward their value to the matching
// zerobus_sdk_builder_* FFI call and return *this so calls can be chained. They
// are infallible at this layer; an invalid value (e.g. a malformed endpoint)
// surfaces later, when build() is called.
SdkBuilder& SdkBuilder::endpoint(const std::string& value) {
  zerobus_sdk_builder_endpoint(builder_,
                               detail::checked_c_str(value, "endpoint"));
  return *this;
}

SdkBuilder& SdkBuilder::unity_catalog_url(const std::string& value) {
  zerobus_sdk_builder_unity_catalog_url(
      builder_, detail::checked_c_str(value, "unity_catalog_url"));
  return *this;
}

SdkBuilder& SdkBuilder::sdk_identifier(const std::string& value) {
  zerobus_sdk_builder_sdk_identifier(
      builder_, detail::checked_c_str(value, "sdk_identifier"));
  return *this;
}

SdkBuilder& SdkBuilder::application_name(const std::string& value) {
  zerobus_sdk_builder_application_name(
      builder_, detail::checked_c_str(value, "application_name"));
  return *this;
}

SdkBuilder& SdkBuilder::producer_id(const std::string& value) {
  zerobus_sdk_builder_producer_id(builder_,
                                  detail::checked_c_str(value, "producer_id"));
  return *this;
}

SdkBuilder& SdkBuilder::connection_per_stream(bool enabled) {
  zerobus_sdk_builder_connection_per_stream(builder_, enabled);
  return *this;
}

SdkBuilder& SdkBuilder::disable_tls() {
  zerobus_sdk_builder_disable_tls(builder_);
  return *this;
}

// Consume the builder into an Sdk. The FFI takes ownership of the builder and
// frees it on both the success and failure paths, so we null builder_ up front
// to keep the destructor from double-freeing it.
Sdk SdkBuilder::build() {
  detail::ResultGuard guard;
  CZerobusSdk* sdk = zerobus_sdk_builder_build(builder_, guard.ptr());
  builder_ = nullptr;
  if (sdk == nullptr) {
    // A null handle means failure: throw the FFI's error if it set one.
    guard.throw_if_error();
    // Fallback if the FFI returned null without an error message.
    throw ZerobusException("failed to build Zerobus SDK", false);
  }
  return Sdk(sdk);
}

// ---------------------------------------------------------------------------
// Sdk
// ---------------------------------------------------------------------------

SdkBuilder Sdk::builder() { return SdkBuilder(); }

// Convenience path equivalent to building with only endpoint + UC URL set.
// Routes through the builder (rather than zerobus_sdk_new) so the user-agent
// carries the C++ SDK identifier; zerobus_sdk_new would leave the Rust default
// (zerobus-sdk-rs/<version>), mis-attributing C++ traffic as Rust.
Sdk Sdk::create(const std::string& endpoint,
                const std::string& unity_catalog_url) {
  return builder()
      .endpoint(endpoint)
      .unity_catalog_url(unity_catalog_url)
      .build();
}

// Release the Rust-owned SDK handle. Streams hold their own handles, so an Sdk
// may be destroyed independently of the streams it created.
Sdk::~Sdk() {
  if (handle_ != nullptr) {
    zerobus_sdk_free(handle_);
    handle_ = nullptr;
  }
}

// Same handle-stealing move contract as SdkBuilder: the source is nulled so the
// handle is freed exactly once.
Sdk::Sdk(Sdk&& other) noexcept : handle_(other.handle_) {
  other.handle_ = nullptr;
}

Sdk& Sdk::operator=(Sdk&& other) noexcept {
  if (this != &other) {
    if (handle_ != nullptr) {
      zerobus_sdk_free(handle_);
    }
    handle_ = other.handle_;
    other.handle_ = nullptr;
  }
  return *this;
}

// Create an OAuth-authenticated proto/JSON stream. The descriptor pointer is
// null for a JSON stream (descriptor_ptr() maps an empty vector to null). No
// headers provider (null second arg); the third arg keeps the ack callback (if
// any) alive for the raw user_data the core holds.
Stream Sdk::create_stream(const TableProperties& table,
                          const std::string& client_id,
                          const std::string& client_secret,
                          const StreamOptions& options) {
  detail::ResultGuard guard;
  CStreamConfigurationOptions copts = detail::to_c(options);
  CZerobusStream* stream = zerobus_sdk_create_stream(
      handle_, detail::checked_c_str(table.table_name, "table_name"),
      descriptor_ptr(table.descriptor_proto), table.descriptor_proto.size(),
      detail::checked_c_str(client_id, "client_id"),
      detail::checked_c_str(client_secret, "client_secret"), &copts,
      guard.ptr());
  if (stream == nullptr) {
    guard.throw_if_error();
    throw ZerobusException("failed to create stream", false);
  }
  // No headers provider; keep the ack callback (if any) alive on the Stream.
  return Stream(stream, nullptr, options.ack_callback);
}

// Same as above but authenticated by a custom headers provider. Ownership of
// the provider is handed to the FFI: it is passed as a heap-allocated
// shared_ptr (the trampoline's user_data) which the FFI releases via
// zerobus_cpp_headers_free only after any in-flight get_headers has returned.
// This closes the recovery-vs-teardown use-after-free, so the Stream no longer
// keeps its own provider shared_ptr.
Stream Sdk::create_stream(const TableProperties& table,
                          std::shared_ptr<HeadersProvider> headers_provider,
                          const StreamOptions& options) {
  if (headers_provider == nullptr) {
    throw ZerobusException("headers_provider must not be null", false);
  }
  detail::ResultGuard guard;
  CStreamConfigurationOptions copts = detail::to_c(options);
  // Validate the table name before allocating `owned` so a throw here can't
  // leak it (argument evaluation order vs. the `new` is unspecified).
  const char* c_table = detail::checked_c_str(table.table_name, "table_name");
  // Heap-allocate the owning shared_ptr; the FFI takes ownership and frees it
  // via zerobus_cpp_headers_free on every path (success or failure).
  auto* owned =
      new std::shared_ptr<HeadersProvider>(std::move(headers_provider));
  CZerobusStream* stream = zerobus_sdk_create_stream_with_headers_provider(
      handle_, c_table, descriptor_ptr(table.descriptor_proto),
      table.descriptor_proto.size(), detail::zerobus_cpp_headers_trampoline,
      owned, detail::zerobus_cpp_headers_free, &copts, guard.ptr());
  if (stream == nullptr) {
    // The FFI owns and frees `owned` via zerobus_cpp_headers_free, possibly
    // after this call returns, so we must not delete it here.
    guard.throw_if_error();
    throw ZerobusException("failed to create stream", false);
  }
  // Provider ownership now lives in the FFI; keep only the ack callback alive.
  return Stream(stream, nullptr, options.ack_callback);
}

#if defined(ZEROBUS_PAT_AUTH)
// Same shape as the OAuth path with a single token argument. An empty token is
// not checked here: the core already rejects it as a non-retryable invalid
// argument, which throw_if_error surfaces as a ZerobusException.
Stream Sdk::create_stream(const TableProperties& table,
                          const PersonalAccessToken& pat,
                          const StreamOptions& options) {
  detail::ResultGuard guard;
  CStreamConfigurationOptions copts = detail::to_c(options);
  CZerobusStream* stream = zerobus_sdk_create_stream_with_pat(
      handle_, detail::checked_c_str(table.table_name, "table_name"),
      descriptor_ptr(table.descriptor_proto), table.descriptor_proto.size(),
      detail::checked_c_str(pat.token, "token"), &copts, guard.ptr());
  if (stream == nullptr) {
    guard.throw_if_error();
    throw ZerobusException("failed to create stream", false);
  }
  return Stream(stream, nullptr, options.ack_callback);
}
#else
// Without ZEROBUS_PAT_AUTH the FFI may lack zerobus_sdk_create_stream_with_pat
// (it is behind an off-by-default Cargo feature), so this build must not
// reference it. The overload stays so that code using it compiles either way.
Stream Sdk::create_stream(const TableProperties& /*table*/,
                          const PersonalAccessToken& /*pat*/,
                          const StreamOptions& /*options*/) {
  throw ZerobusException(
      "personal access token authentication (Private Preview) is not enabled "
      "in this build of the Zerobus C++ SDK; configure it with "
      "-DZEROBUS_PAT_AUTH=ON",
      false);
}
#endif

namespace {

// Thrown before the native call: the FFI would reject the ordinary ack
// trampolines only with a generic error.
constexpr const char* kMuxOrdinaryAckCallback =
    "MultiplexedStreamOptions::options.ack_callback must be null: a "
    "multiplexed stream reports message IDs to "
    "MultiplexedStreamOptions::ack_callback";

// The core's sub-stream limit (MAX_STREAMS in
// rust/sdk/src/multiplexed_stream.rs).
constexpr std::size_t kMaxMultiplexedStreams = 64;

std::string mux_stream_count_error(std::size_t stream_count) {
  return "stream_count must be between 1 and " +
         std::to_string(kMaxMultiplexedStreams) + ", got " +
         std::to_string(stream_count);
}

// Joined with the budget and the stream count by mux_inflight_error.
constexpr const char* kMuxInflightBudgetPrefix =
    "MultiplexedStreamOptions::options.max_inflight_requests (";
constexpr const char* kMuxInflightBudgetMiddle =
    ") must be at least stream_count (";
constexpr const char* kMuxInflightBudgetSuffix =
    "): each sub-stream gets max_inflight_requests / stream_count";

std::string mux_inflight_error(std::size_t budget, std::size_t stream_count) {
  return kMuxInflightBudgetPrefix + std::to_string(budget) +
         kMuxInflightBudgetMiddle + std::to_string(stream_count) +
         kMuxInflightBudgetSuffix;
}

// Owns the heap shared_ptr handed to the FFI as the mux ack user_data until the
// native create takes it. The FFI then frees it via zerobus_cpp_mux_ack_free
// exactly once on every path, success or failure.
struct MuxAckBridge {
  std::unique_ptr<std::shared_ptr<MultiplexedAckCallback>> owned;

  explicit MuxAckBridge(std::shared_ptr<MultiplexedAckCallback> callback) {
    if (callback != nullptr) {
      owned = std::make_unique<std::shared_ptr<MultiplexedAckCallback>>(
          std::move(callback));
    }
  }
  bool set() const { return owned != nullptr; }
};

// Makes a new MultiplexedAuth alternative a compile error in the create.
template <typename>
constexpr bool kUnhandledMultiplexedAuth = false;

}  // namespace

// Create a multiplexed stream. Until the native call, unique_ptrs own the ack
// user_data and the provider, so a throw cannot leak them; once called, the
// FFI frees each exactly once.
MultiplexedStream Sdk::create_multiplexed_stream(
    const TableProperties& table, MultiplexedAuth auth,
    std::size_t stream_count, const MultiplexedStreamOptions& options) {
  // The core checks the same, but names its own fields.
  if (stream_count < 1 || stream_count > kMaxMultiplexedStreams) {
    throw ZerobusException(mux_stream_count_error(stream_count), false);
  }
  if (options.options.max_inflight_requests < stream_count) {
    throw ZerobusException(
        mux_inflight_error(options.options.max_inflight_requests, stream_count),
        false);
  }
  if (options.options.ack_callback != nullptr) {
    throw ZerobusException(kMuxOrdinaryAckCallback, false);
  }
  if (auth.valueless_by_exception()) {
    throw ZerobusException("invalid MultiplexedAuth", false);
  }
  const auto* provider = std::get_if<std::shared_ptr<HeadersProvider>>(&auth);
  if (provider != nullptr && *provider == nullptr) {
    throw ZerobusException("MultiplexedAuth headers provider must not be null",
                           false);
  }
  detail::ResultGuard guard;
  // The ordinary ack_callback is null, so the ordinary ack fields stay null.
  CStreamConfigurationOptions copts = detail::to_c(options.options);
  const char* c_table = detail::checked_c_str(table.table_name, "table_name");
  MuxAckBridge ack(options.ack_callback);
  const bool has_ack = ack.set();
  const auto on_ack =
      has_ack ? detail::zerobus_cpp_mux_ack_on_ack_trampoline : nullptr;
  const auto on_error =
      has_ack ? detail::zerobus_cpp_mux_ack_on_error_trampoline : nullptr;
  const auto free_ack = has_ack ? detail::zerobus_cpp_mux_ack_free : nullptr;
  // Zero padding too, as required by the versioned FFI auth structure.
  CStreamAuth c_auth;
  std::memset(&c_auth, 0, sizeof(c_auth));
  c_auth.struct_size = sizeof(c_auth);
  std::unique_ptr<std::shared_ptr<HeadersProvider>> owned_provider;
  std::visit(
      [&](auto& credentials) {
        using Auth = std::decay_t<decltype(credentials)>;
        if constexpr (std::is_same_v<Auth, OAuthCredentials>) {
          c_auth.kind = CStreamAuthKind_OAUTH;
          c_auth.client_id =
              detail::checked_c_str(credentials.client_id, "client_id");
          c_auth.client_secret =
              detail::checked_c_str(credentials.client_secret, "client_secret");
        } else if constexpr (std::is_same_v<Auth,
                                            std::shared_ptr<HeadersProvider>>) {
          owned_provider = std::make_unique<std::shared_ptr<HeadersProvider>>(
              std::move(credentials));
          c_auth.kind = CStreamAuthKind_HEADERS_PROVIDER;
          c_auth.headers_callback = detail::zerobus_cpp_headers_trampoline;
          c_auth.free_user_data = detail::zerobus_cpp_headers_free;
        } else {
          static_assert(kUnhandledMultiplexedAuth<Auth>,
                        "create_multiplexed_stream must handle every "
                        "MultiplexedAuth alternative");
        }
      },
      auth);
  // The FFI takes both bridges even when it rejects the create. It may free
  // them during the call or later, so never free them here after transfer.
  c_auth.user_data = owned_provider.release();
  CZerobusMultiplexedStream* mux = zerobus_sdk_create_multiplexed_stream(
      handle_, c_table, descriptor_ptr(table.descriptor_proto),
      table.descriptor_proto.size(), &c_auth, stream_count, &copts, on_ack,
      on_error, ack.owned.release(), free_ack, guard.ptr());
  if (mux == nullptr) {
    // The FFI owns the ack user_data and provider, including on failure.
    guard.throw_if_error();
    throw ZerobusException("failed to create multiplexed stream", false);
  }
  return MultiplexedStream(mux);
}

// Create an OAuth-authenticated Arrow Flight stream. The schema IPC
// bytes are required (an Arrow stream has no JSON fallback), so reject an empty
// schema before crossing the FFI rather than letting the core fail less
// clearly.
ArrowStream Sdk::create_arrow_stream(
    const std::string& table_name,
    const std::vector<std::uint8_t>& schema_ipc_bytes,
    const std::string& client_id, const std::string& client_secret,
    const ArrowStreamOptions& options) {
  if (schema_ipc_bytes.empty()) {
    throw ZerobusException("schema_ipc_bytes must not be empty", false);
  }
  detail::ResultGuard guard;
  CArrowStreamConfigurationOptions copts = detail::to_c(options);
  // Non-empty checked above, so data() is non-null.
  CArrowStream* stream = zerobus_sdk_create_arrow_stream(
      handle_, detail::checked_c_str(table_name, "table_name"),
      schema_ipc_bytes.data(), schema_ipc_bytes.size(),
      detail::checked_c_str(client_id, "client_id"),
      detail::checked_c_str(client_secret, "client_secret"), &copts,
      guard.ptr());
  if (stream == nullptr) {
    guard.throw_if_error();
    throw ZerobusException("failed to create Arrow stream", false);
  }
  return ArrowStream(stream, nullptr);
}

// Arrow Flight stream authenticated by a custom headers provider. As
// with the proto path, provider ownership is handed to the FFI (a heap
// shared_ptr freed via zerobus_cpp_headers_free after any in-flight
// get_headers returns), so the ArrowStream no longer keeps its own shared_ptr.
ArrowStream Sdk::create_arrow_stream(
    const std::string& table_name,
    const std::vector<std::uint8_t>& schema_ipc_bytes,
    std::shared_ptr<HeadersProvider> headers_provider,
    const ArrowStreamOptions& options) {
  if (headers_provider == nullptr) {
    throw ZerobusException("headers_provider must not be null", false);
  }
  if (schema_ipc_bytes.empty()) {
    throw ZerobusException("schema_ipc_bytes must not be empty", false);
  }
  detail::ResultGuard guard;
  CArrowStreamConfigurationOptions copts = detail::to_c(options);
  // Validate the table name before allocating `owned` (see the proto path).
  const char* c_table = detail::checked_c_str(table_name, "table_name");
  auto* owned =
      new std::shared_ptr<HeadersProvider>(std::move(headers_provider));
  // Non-empty checked above, so data() is non-null.
  CArrowStream* stream = zerobus_sdk_create_arrow_stream_with_headers_provider(
      handle_, c_table, schema_ipc_bytes.data(), schema_ipc_bytes.size(),
      detail::zerobus_cpp_headers_trampoline, owned,
      detail::zerobus_cpp_headers_free, &copts, guard.ptr());
  if (stream == nullptr) {
    // The FFI owns and frees `owned`, possibly after this call returns; do not
    // delete it here.
    guard.throw_if_error();
    throw ZerobusException("failed to create Arrow stream", false);
  }
  return ArrowStream(stream, nullptr);
}

}  // namespace zerobus
