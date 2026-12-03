// Sdk / SdkBuilder. build() only stores the endpoint (the channel is lazy), so
// construction does no network I/O; the create_* cases hit the wrapper's
// argument guards (null provider, empty schema) before any FFI call; a failed
// multiplexed create must free its native bridges.
//
// Runtime ingest/ack paths need a live endpoint and are out of scope (cf.
// #469).

#include "zerobus/sdk.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "zerobus/ack_callback.hpp"
#include "zerobus/error.hpp"
#include "zerobus/headers_provider.hpp"
#include "zerobus/multiplexed_stream.hpp"

namespace {

int g_failures = 0;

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

class NoHeaders : public zerobus::HeadersProvider {
 public:
  std::map<std::string, std::string> get_headers() override { return {}; }
};

}  // namespace

int main() {
  using zerobus::HeadersProvider;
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
