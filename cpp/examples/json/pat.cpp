// Simple example: personal access token authentication (Private Preview).
// Optimized for readability, not throughput.
//
// This example opens a JSON stream authenticated with a Databricks personal
// access token (PAT) instead of OAuth client credentials, queues a few records
// one at a time with ingest_json_record(), then flushes ONCE at the end. Create
// the PAT with the `zerobus` API scope in the workspace that the Zerobus
// endpoint belongs to. No client ID or secret and no workspace URL are needed:
// the SDK sends the token as given and does not refresh it, so creating or
// recovering the stream fails once the token expires or is revoked.
//
// PAT authentication requires server-side enablement, and the SDK must be
// configured with -DZEROBUS_PAT_AUTH=ON (`make build PAT_AUTH=ON` from cpp/).
// Without that option this example still builds, but create_stream() throws a
// non-retryable ZerobusException that names the option.
//
// Configuration — every setting is read from the environment. Export these
// before running (see ../README.md for what each one is):
//   ZEROBUS_SERVER_ENDPOINT, ZEROBUS_TABLE_NAME, DATABRICKS_TOKEN
//
//       ./build/examples/json_pat
//
// Target table (see ../README.md for the CREATE TABLE statement):
//   orders(id INT, customer_name STRING, product_name STRING, quantity INT,
//          price DOUBLE, status STRING, created_at TIMESTAMP, updated_at
//          TIMESTAMP)

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>

#include "zerobus/zerobus.hpp"

namespace {

constexpr int kNumRecords = 5;

// Read a required environment variable or exit with a clear message. Exiting
// (rather than throwing) keeps a misconfigured environment distinct from a
// genuine SDK ZerobusException below.
std::string require_env(const char* name) {
  const char* value = std::getenv(name);
  if (value == nullptr || *value == '\0') {
    std::cerr << "error: environment variable " << name << " is not set.\n"
              << "See the header of this file for the required variables.\n";
    std::exit(2);
  }
  return value;
}

// Delta TIMESTAMP is an int64 count of microseconds since the Unix epoch (UTC).
std::int64_t now_micros() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// Build one order record as a JSON string matching the table columns.
std::string make_order_json(int id, std::int64_t ts) {
  return "{\"id\": " + std::to_string(id) + ", \"customer_name\": \"Customer " +
         std::to_string(id) + "\", \"product_name\": \"Product " +
         std::to_string(id) +
         "\", \"quantity\": " + std::to_string(1 + id % 3) +
         ", \"price\": " + std::to_string(10.0 + id) +
         ", \"status\": \"pending\", \"created_at\": " + std::to_string(ts) +
         ", \"updated_at\": " + std::to_string(ts) + "}";
}

}  // namespace

int main() {
  const std::string server_endpoint = require_env("ZEROBUS_SERVER_ENDPOINT");
  const std::string table_name = require_env("ZEROBUS_TABLE_NAME");
  const std::string token = require_env("DATABRICKS_TOKEN");

  try {
    // 1. Build the SDK. No unity_catalog_url(): the PAT is sent as is, so the
    //    workspace URL is not used.
    zerobus::Sdk sdk = zerobus::Sdk::builder()
                           .endpoint(server_endpoint)
                           .application_name("json-pat")
                           .build();

    // 2. Open a JSON stream with the PAT. PersonalAccessToken has an explicit
    //    constructor, so the token can't be mistaken for an OAuth client ID.
    zerobus::TableProperties props;
    props.table_name = table_name;
    zerobus::StreamOptions options;
    options.record_type = zerobus::RecordType::Json;
    zerobus::Stream stream =
        sdk.create_stream(props, zerobus::PersonalAccessToken{token}, options);

    // 3. Queue records one at a time. Each call returns as soon as the record
    //    is queued — there is NO per-record wait here.
    const std::int64_t now = now_micros();
    for (int id = 1; id <= kNumRecords; ++id) {
      const std::int64_t offset =
          stream.ingest_json_record(make_order_json(id, now));
      std::cout << "Record " << id << " queued with offset ID: " << offset
                << "\n";
    }

    // 4. Flush once to wait for every acknowledgement, then close. close()
    //    surfaces any final error by throwing; ~Stream() would swallow it.
    stream.flush();
    stream.close();
    std::cout << "All records acknowledged. Stream closed successfully.\n";
  } catch (const zerobus::ZerobusException& e) {
    std::cerr << "Zerobus error: " << e.what()
              << " (retryable=" << (e.is_retryable() ? "true" : "false")
              << ")\n";
    return 1;
  }

  return 0;
}
