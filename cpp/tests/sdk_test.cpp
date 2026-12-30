// Sdk / SdkBuilder. build() only stores the endpoint (the channel is lazy), so
// construction does no network I/O; the null-provider and empty-schema create_*
// cases hit the wrapper's argument guards before any FFI call.
//
// The personal access token cases depend on the ZEROBUS_PAT_AUTH CMake option,
// which tests/CMakeLists.txt passes in as ZEROBUS_TEST_PAT_AUTH. With it on, a
// token with an embedded NUL is caught by the wrapper's string guard before the
// FFI; an empty token and one that is not a valid HTTP header value are
// rejected by the core without any I/O. Only the valid-token case dials, and it
// dials the closed port 127.0.0.1:1 directly (main() exempts it from any proxy
// in the environment); it is skipped under ThreadSanitizer (see
// kThreadSanitizer). With it off, the overload is a stub that must throw a
// non-retryable error naming the option. The compile-time overload checks run
// in both settings.
// construction does no network I/O; the create_* cases hit the wrapper's
// argument guards (null provider, empty schema) before any FFI call; a failed
// multiplexed create must free its native bridges.
//
// Runtime ingest/ack paths need a live endpoint and are out of scope (cf.
// #469).

#if !defined(ZEROBUS_TEST_PAT_AUTH)
#error "ZEROBUS_TEST_PAT_AUTH must be 0 or 1 (set by tests/CMakeLists.txt)"
#endif

#include "zerobus/sdk.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "zerobus/ack_callback.hpp"
#include "zerobus/config.hpp"
#include "zerobus/error.hpp"
#include "zerobus/headers_provider.hpp"
#include "zerobus/multiplexed_stream.hpp"
#include "zerobus/stream.hpp"

namespace {

int g_failures = 0;

#if ZEROBUS_TEST_PAT_AUTH
// tokio orders a socket's registration before its readiness events through
// epoll, which ThreadSanitizer cannot see, so any test that dials makes it
// report a race inside tokio's I/O driver.
#if defined(__SANITIZE_THREAD__)
constexpr bool kThreadSanitizer = true;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
constexpr bool kThreadSanitizer = true;
#else
constexpr bool kThreadSanitizer = false;
#endif
#else
constexpr bool kThreadSanitizer = false;
#endif

// The core routes connections through grpc_proxy/https_proxy/http_proxy
// unless the host is in no_grpc_proxy (checked first), so a proxy configured
// in the environment would otherwise intercept the loopback dial.
void bypass_proxy_for_loopback() {
#if defined(_WIN32)
  _putenv_s("no_grpc_proxy", "127.0.0.1");
#else
  setenv("no_grpc_proxy", "127.0.0.1", 1);
#endif
}
#endif  // ZEROBUS_TEST_PAT_AUTH

void fail(const char* msg) {
  std::fprintf(stderr, "FAIL: %s\n", msg);
  ++g_failures;
}

zerobus::Sdk build_local_sdk() {
  return zerobus::Sdk::builder()
      .endpoint("http://localhost:50051")
      .unity_catalog_url("http://localhost:8080")
      .disable_tls()
      .build();
}

// Points at a closed port, so a create that gets past local validation fails
// with a retryable connection error. No workspace URL: PAT auth must not need
// one.
zerobus::Sdk build_unreachable_pat_sdk() {
  return zerobus::Sdk::builder()
      .endpoint("http://127.0.0.1:1")
      .disable_tls()
      .build();
}

zerobus::TableProperties json_table() {
  zerobus::TableProperties table;
  table.table_name = "main.analytics.events";
  return table;
}

// JSON keeps the core's descriptor check out of the way, so the token is what
// gets validated. Recovery off makes the connection failure a single attempt
// instead of retries with backoff.
zerobus::StreamOptions json_options_without_recovery() {
  zerobus::StreamOptions options;
  options.record_type = zerobus::RecordType::Json;
  options.recovery = false;
  return options;
}

bool contains(const char* haystack, const std::string& needle) {
  return std::string(haystack).find(needle) != std::string::npos;
}

// The PAT overload must neither capture nor be captured by the OAuth (two
// strings) or headers-provider overloads; these fail to compile on ambiguity.
template <typename... Args>
using CreateStreamResult = decltype(std::declval<zerobus::Sdk&>().create_stream(
    std::declval<const zerobus::TableProperties&>(), std::declval<Args>()...));

static_assert(
    !std::is_convertible<std::string, zerobus::PersonalAccessToken>::value,
    "a bare string must not select the PAT overload");
static_assert(std::is_same<CreateStreamResult<zerobus::PersonalAccessToken>,
                           zerobus::Stream>::value,
              "create_stream(table, PersonalAccessToken{...}) must resolve");
static_assert(std::is_same<CreateStreamResult<const char*, const char*>,
                           zerobus::Stream>::value,
              "create_stream(table, \"id\", \"secret\") must still resolve");
static_assert(
    std::is_same<CreateStreamResult<std::shared_ptr<zerobus::HeadersProvider>>,
                 zerobus::Stream>::value,
    "create_stream(table, provider) must still resolve");
static_assert(
    !std::is_convertible<const char*, zerobus::PersonalAccessToken>::value,
    "a string literal must not select the PAT overload");

// `{}` cannot form a PersonalAccessToken (no default constructor), so it
// value-initializes the HeadersProvider argument, as before the PAT overload
// existed, instead of becoming ambiguous.
static_assert(
    std::is_same<decltype(std::declval<zerobus::Sdk&>().create_stream(
                     std::declval<const zerobus::TableProperties&>(), {})),
                 zerobus::Stream>::value,
    "create_stream(table, {}) must resolve to the headers-provider overload");

// A braced `{token}` argument must not reach the PAT overload either: the
// explicit constructor makes that copy-list-initialization ill-formed.
template <typename Token, typename = void>
struct AcceptsBracedToken : std::false_type {};
template <typename Token>
struct AcceptsBracedToken<
    Token, std::void_t<decltype(std::declval<zerobus::Sdk&>().create_stream(
               std::declval<const zerobus::TableProperties&>(),
               {std::declval<Token>()}))>> : std::true_type {};

static_assert(!AcceptsBracedToken<std::string>::value,
              "create_stream(table, {token}) must not compile");
static_assert(AcceptsBracedToken<zerobus::PersonalAccessToken>::value,
              "detection control: a braced PersonalAccessToken must compile");
class NoHeaders : public zerobus::HeadersProvider {
 public:
  std::map<std::string, std::string> get_headers() override { return {}; }
};

}  // namespace

int main() {
#if ZEROBUS_TEST_PAT_AUTH
  bypass_proxy_for_loopback();
#endif
  using zerobus::HeadersProvider;
  using zerobus::PersonalAccessToken;
  using zerobus::Sdk;
  using zerobus::TableProperties;
  using zerobus::ZerobusException;

  // Build succeeds with no network.
  {
    try {
      Sdk sdk = build_local_sdk();
      (void)sdk;
    } catch (const ZerobusException& e) {
      fail("building an SDK against a local endpoint threw");
      std::fprintf(stderr, "  what(): %s\n", e.what());
    }
  }

  // Shared-connection mode is an explicit, chainable opt-out.
  {
    try {
      Sdk sdk = Sdk::builder()
                    .endpoint("http://localhost:50051")
                    .unity_catalog_url("http://localhost:8080")
                    .connection_per_stream(false)
                    .disable_tls()
                    .build();
      (void)sdk;
    } catch (const ZerobusException& e) {
      fail("building an SDK in shared-connection mode threw");
      std::fprintf(stderr, "  what(): %s\n", e.what());
    }
  }

  // A valid producer id builds.
  {
    try {
      Sdk sdk = Sdk::builder()
                    .endpoint("http://localhost:50051")
                    .unity_catalog_url("http://localhost:8080")
                    .producer_id("team/app-1")
                    .disable_tls()
                    .build();
      (void)sdk;
    } catch (const ZerobusException& e) {
      fail("building an SDK with a valid producer id threw");
      std::fprintf(stderr, "  what(): %s\n", e.what());
    }
  }

  // build() surfaces the core error for an invalid producer id.
  {
    auto builder = Sdk::builder();
    builder.endpoint("http://localhost:50051")
        .unity_catalog_url("http://localhost:8080")
        .producer_id("team a")
        .disable_tls();
    bool threw = false;
    try {
      (void)builder.build();
    } catch (const ZerobusException& e) {
      threw = true;
      if (e.is_retryable()) {
        fail("invalid producer id error is retryable");
      }
      if (std::string(e.what()).find("producer_id") == std::string::npos) {
        fail("invalid producer id error does not name producer_id");
      }
    }
    if (!threw) {
      fail("build() did not reject an invalid producer id");
    }
  }

  // producer_id() rejects an embedded NUL before the FFI call.
  {
    bool threw = false;
    try {
      (void)Sdk::builder().producer_id(std::string("team\0x", 6));
    } catch (const ZerobusException&) {
      threw = true;
    }
    if (!threw) {
      fail("producer_id() did not reject an embedded NUL");
    }
  }

  // Move nulls the source handle, so both destruct safely (no double-free).
  {
    try {
      Sdk sdk = build_local_sdk();
      Sdk moved = std::move(sdk);
      (void)moved;
    } catch (const ZerobusException&) {
      fail("move of a built SDK threw");
    }
  }

  // create_stream rejects a null headers provider.
  {
    Sdk sdk = build_local_sdk();
    TableProperties table;
    table.table_name = "main.analytics.events";
    std::shared_ptr<HeadersProvider> provider;  // null
    bool threw = false;
    try {
      (void)sdk.create_stream(table, provider);
    } catch (const ZerobusException&) {
      threw = true;
    }
    if (!threw) {
      fail("create_stream did not reject a null headers provider");
    }
  }

  // create_arrow_stream rejects an empty schema (no JSON fallback).
  {
    Sdk sdk = build_local_sdk();
    std::vector<std::uint8_t> empty_schema;
    bool threw = false;
    try {
      (void)sdk.create_arrow_stream("main.analytics.events", empty_schema,
                                    "client-id", "client-secret");
    } catch (const ZerobusException&) {
      threw = true;
    }
    if (!threw) {
      fail("create_arrow_stream did not reject an empty schema");
    }
  }

  // create_arrow_stream rejects a null headers provider (schema non-empty).
  {
    Sdk sdk = build_local_sdk();
    std::vector<std::uint8_t> schema = {1};
    std::shared_ptr<HeadersProvider> provider;  // null
    bool threw = false;
    try {
      (void)sdk.create_arrow_stream("main.analytics.events", schema, provider);
    } catch (const ZerobusException&) {
      threw = true;
    }
    if (!threw) {
      fail("create_arrow_stream did not reject a null headers provider");
    }
  }

#if ZEROBUS_TEST_PAT_AUTH
  // An empty PAT is a caller error: the core rejects it before any network
  // I/O as non-retryable, and wrappers surface its message verbatim.
  {
    Sdk sdk = build_unreachable_pat_sdk();
    bool threw = false;
    try {
      (void)sdk.create_stream(json_table(), PersonalAccessToken{""},
                              json_options_without_recovery());
    } catch (const ZerobusException& e) {
      threw = true;
      bool mismatch = false;
      if (e.is_retryable()) {
        fail("an empty personal access token was reported as retryable");
        mismatch = true;
      }
      if (!contains(e.what(), "personal access token must not be empty")) {
        fail("empty-token error did not carry the core's message");
        mismatch = true;
      }
      if (mismatch) {
        std::fprintf(stderr, "  what(): %s\n", e.what());
      }
    }
    if (!threw) {
      fail("create_stream did not reject an empty personal access token");
    }
  }

  // A token with an embedded NUL is rejected before the FFI, like every other
  // string argument, instead of being truncated by the core.
  {
    Sdk sdk = build_unreachable_pat_sdk();
    bool threw = false;
    try {
      (void)sdk.create_stream(json_table(),
                              PersonalAccessToken{std::string("dapi\0tail", 9)},
                              json_options_without_recovery());
    } catch (const ZerobusException& e) {
      threw = true;
      bool mismatch = false;
      if (e.is_retryable()) {
        fail("a token with an embedded NUL was reported as retryable");
        mismatch = true;
      }
      if (!contains(e.what(), "token contains an embedded NUL")) {
        fail("embedded-NUL error did not name the token argument");
        mismatch = true;
      }
      if (mismatch) {
        std::fprintf(stderr, "  what(): %s\n", e.what());
      }
    }
    if (!threw) {
      fail("create_stream did not reject a token with an embedded NUL");
    }
  }

  // A token that cannot be sent as an HTTP header value (here, a newline) is a
  // caller error: the core rejects it as non-retryable before opening the RPC,
  // and the message must not echo any part of the token.
  {
    Sdk sdk = build_unreachable_pat_sdk();
    const std::string token = "dapi-secret\nx";
    bool threw = false;
    try {
      (void)sdk.create_stream(json_table(), PersonalAccessToken{token},
                              json_options_without_recovery());
    } catch (const ZerobusException& e) {
      threw = true;
      bool mismatch = false;
      if (e.is_retryable()) {
        fail("a token that is not a valid header value was reported retryable");
        mismatch = true;
      }
      if (!contains(e.what(), "not a valid HTTP header value")) {
        fail("invalid-header-value error did not carry the core's message");
        mismatch = true;
      }
      bool leaked = false;
      if (contains(e.what(), "dapi-secret") || contains(e.what(), token)) {
        fail("invalid-header-value error message contains the token");
        leaked = true;
      }
      if (mismatch && !leaked) {
        std::fprintf(stderr, "  what(): %s\n", e.what());
      }
    }
    if (!threw) {
      fail("create_stream did not reject a token that is not a header value");
    }
  }

  // A non-empty PAT passes validation and reaches the closed port, so the
  // failure is the retryable connection error rather than a local validation
  // error; that shows the call reaches the connection attempt. The message
  // must not echo the token. The plain and AddressSanitizer runs cover it.
  if (!kThreadSanitizer) {
    Sdk sdk = build_unreachable_pat_sdk();
    const std::string token = "dapi-cpp-sdk-test-token-7f3c";
    bool threw = false;
    try {
      (void)sdk.create_stream(json_table(), PersonalAccessToken{token},
                              json_options_without_recovery());
    } catch (const ZerobusException& e) {
      threw = true;
      if (contains(e.what(), token)) {
        fail("create_stream error message contains the personal access token");
      } else if (!e.is_retryable() ||
                 !contains(e.what(), "Failed to create stream")) {
        fail(
            "PAT stream creation against a closed port did not surface a "
            "retryable create-stream error");
        std::fprintf(stderr, "  what(): %s\n", e.what());
      }
    }
    if (!threw) {
      fail("PAT create_stream against a closed port did not throw");
    }
  }
#else
  // Without the option the FFI may lack the PAT entry point, so the overload
  // must fail as a configuration error that tells the caller how to enable it,
  // even for a token the core would accept.
  {
    Sdk sdk = build_unreachable_pat_sdk();
    bool threw = false;
    try {
      (void)sdk.create_stream(json_table(),
                              PersonalAccessToken{"dapi-cpp-sdk-test-token"},
                              json_options_without_recovery());
    } catch (const ZerobusException& e) {
      threw = true;
      bool mismatch = false;
      if (e.is_retryable()) {
        fail("the PAT overload without ZEROBUS_PAT_AUTH was retryable");
        mismatch = true;
      }
      if (!contains(e.what(), "-DZEROBUS_PAT_AUTH=ON")) {
        fail("the PAT overload without ZEROBUS_PAT_AUTH did not name it");
        mismatch = true;
      }
      if (mismatch) {
        std::fprintf(stderr, "  what(): %s\n", e.what());
      }
    }
    if (!threw) {
      fail("the PAT overload without ZEROBUS_PAT_AUTH did not throw");
    }
  }
#endif  // ZEROBUS_TEST_PAT_AUTH

  // create_multiplexed_stream rejects bad input with a non-retryable error,
  // and a failed native create frees the provider and the ack bridge.
  {
    using zerobus::MultiplexedStreamOptions;
    using zerobus::OAuthCredentials;
    Sdk sdk = build_local_sdk();
    TableProperties table;
    table.table_name = "main.analytics.events";
    auto rejects = [&](const char* what, zerobus::MultiplexedAuth auth,
                       const MultiplexedStreamOptions& options,
                       const char* message, std::size_t count = 2) {
      try {
        (void)sdk.create_multiplexed_stream(table, std::move(auth), count,
                                            options);
        fail(what);
      } catch (const ZerobusException& e) {
        if (e.is_retryable() ||
            (message != nullptr &&
             std::string(e.what()).rfind(message, 0) != 0)) {
          fail(what);
        }
      }
    };
    MultiplexedStreamOptions ordinary_ack;
    ordinary_ack.options.ack_callback =
        zerobus::AckCallback::from([](std::int64_t) {});
    rejects("mux create did not reject an ordinary ack_callback",
            OAuthCredentials{"client-id", "client-secret"}, ordinary_ack,
            "MultiplexedStreamOptions::options.ack_callback must be null: a "
            "multiplexed stream reports message IDs to "
            "MultiplexedStreamOptions::ack_callback");
    rejects("mux create did not reject a null headers provider",
            std::shared_ptr<HeadersProvider>(), {},
            "MultiplexedAuth headers provider must not be null");
    // Checked in C++ before any native call, with the C++ field names.
    MultiplexedStreamOptions json;
    json.options.record_type = zerobus::RecordType::Json;
    const OAuthCredentials oauth{"client-id", "client-secret"};
    rejects("mux create accepted stream_count 0", oauth, json,
            "stream_count must be between 1 and 64, got 0", 0);
    rejects("mux create accepted stream_count 65", oauth, json,
            "stream_count must be between 1 and 64, got 65", 65);
    MultiplexedStreamOptions small_budget = json;
    small_budget.options.max_inflight_requests = 1;
    rejects("mux create accepted max_inflight_requests below stream_count",
            oauth, small_budget,
            "MultiplexedStreamOptions::options.max_inflight_requests (1) must "
            "be at least stream_count (2): each sub-stream gets "
            "max_inflight_requests / stream_count");

    auto provider = std::make_shared<NoHeaders>();
    MultiplexedStreamOptions with_ack;
    with_ack.ack_callback =
        zerobus::MultiplexedAckCallback::from([](zerobus::MessageId) {});
    // A pre-call error must leave no C++-owned bridges behind.
    rejects("mux create accepted an embedded NUL in the client ID",
            OAuthCredentials{std::string("id\0bad", 6), "client-secret"},
            with_ack, "client_id contains an embedded NUL byte");
    if (with_ack.ack_callback.use_count() != 1) {
      fail("pre-call OAuth validation leaked the ack bridge");
    }
    table.table_name = std::string("table\0bad", 9);
    rejects("mux create accepted an embedded NUL in the table name", provider,
            with_ack, "table_name contains an embedded NUL byte");
    table.table_name = "main.analytics.events";
    table.descriptor_proto = {0xff};  // not a valid DescriptorProto
    // The FFI owns both bridges on rejection and may free them later.
    auto freed = [&] {
      return provider.use_count() == 1 &&
             with_ack.ack_callback.use_count() == 1;
    };
    auto check_freed = [&] {
      for (int i = 0; i < 500 && !freed(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
      if (!freed()) {
        fail("a failed mux create did not free the provider or the ack bridge");
      }
    };
    // The native create's decode error proves that no pre-check threw first.
    const char* kDecodeFailed =
        "Invalid argument: failed to decode Protobuf message";
    for (int round = 0; round < 2; ++round) {
      rejects("OAuth mux create accepted a malformed descriptor",
              OAuthCredentials{"client-id", "client-secret"}, with_ack,
              kDecodeFailed);
      check_freed();
      rejects("headers mux create accepted a malformed descriptor", provider,
              with_ack, kDecodeFailed);
      check_freed();
    }
    // The boundaries pass the pre-checks and reach the native decode.
    rejects("mux create accepted a malformed descriptor (64 lanes)", oauth, {},
            kDecodeFailed, 64);
    MultiplexedStreamOptions exact_budget;
    exact_budget.options.max_inflight_requests = 2;
    rejects("mux create accepted a malformed descriptor (budget == lanes)",
            oauth, exact_budget, kDecodeFailed);
  }

  if (g_failures != 0) {
    std::fprintf(stderr, "%d check(s) failed.\n", g_failures);
    return 1;
  }
  std::printf("Sdk builds without network and validates create_* arguments\n");
  return 0;
}
