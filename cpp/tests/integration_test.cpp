// Live integration test: create-stream -> ingest -> flush -> close against a
// real endpoint, mirroring the Java/TypeScript suites. Gated on env vars;
// SKIPS (exits 0) when unset, so `make test` and CI stay hermetic.
//
// Required: ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL,
// ZEROBUS_TABLE_NAME, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET.
// Optional: ZEROBUS_TEST_RECORD_JSON — a record matching the table schema
// (the default almost certainly won't match; set it for a real run).
// Optional: ZEROBUS_UC_TABLE_JSON — the table's Unity Catalog JSON, for the
// proto multiplexed stream (see examples/proto/README.md).

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "zerobus/error.hpp"
#include "zerobus/proto_schema.hpp"
#include "zerobus/sdk.hpp"

namespace {

int g_failures = 0;

void fail(const char* msg) {
  std::fprintf(stderr, "FAIL: %s\n", msg);
  ++g_failures;
}

// Returns the env var value, or an empty string if unset/empty.
std::string env(const char* name) {
  const char* v = std::getenv(name);
  return (v != nullptr) ? std::string(v) : std::string();
}

void check(const char* msg, bool ok) {
  if (!ok) {
    fail(msg);
  }
}

// Runs @p call; checks it throws a non-retryable ZerobusException whose
// message contains @p message.
template <typename F>
void check_throws(const char* what, F call, const std::string& message) {
  try {
    call();
    fail(what);
  } catch (const zerobus::ZerobusException& e) {
    if (e.is_retryable() ||
        std::string(e.what()).find(message) == std::string::npos) {
      fail(what);
      std::fprintf(stderr, "  what(): %s (retryable=%s)\n", e.what(),
                   e.is_retryable() ? "true" : "false");
    }
  }
}

// Polls @p done for up to @p timeout.
template <typename F>
bool eventually(F done,
                std::chrono::seconds timeout = std::chrono::seconds(5)) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (!done() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return done();
}

// Counts every message ID its mux acks, and keeps each error. On the first
// ack after `probe` is set, calls flush() on it from the callback.
class IdRecorder : public zerobus::MultiplexedAckCallback {
 public:
  void on_ack(zerobus::MessageId id) noexcept override {
    if (zerobus::MultiplexedStream* mux = probe.exchange(nullptr)) {
      const auto start = std::chrono::steady_clock::now();
      try {
        mux->flush();
      } catch (const zerobus::ZerobusException& e) {
        std::lock_guard<std::mutex> lock(mu_);
        probe_fast_ =
            std::chrono::steady_clock::now() - start < std::chrono::seconds(1);
        probe_error_.emplace(e);
      }
    }
    std::lock_guard<std::mutex> lock(mu_);
    ++acked_[id];
  }
  void on_error(zerobus::MessageId id,
                const std::string& message) noexcept override {
    std::lock_guard<std::mutex> lock(mu_);
    errors_.emplace_back(id, message);
  }
  // Every ID in @p ids was acked exactly once, nothing else was, and no
  // error was reported.
  bool saw_each_once(const std::vector<zerobus::MessageId>& ids) {
    std::lock_guard<std::mutex> lock(mu_);
    if (!errors_.empty() || acked_.size() != ids.size()) {
      return false;
    }
    for (zerobus::MessageId id : ids) {
      auto it = acked_.find(id);
      if (it == acked_.end() || it->second != 1) {
        return false;
      }
    }
    return true;
  }
  // The probe's flush() failed at once with the FFI's non-retryable error.
  bool probe_failed_fast() {
    std::lock_guard<std::mutex> lock(mu_);
    return probe_error_ && probe_fast_ && !probe_error_->is_retryable() &&
           std::string(probe_error_->what())
                   .rfind(
                       "Synchronous stream create calls and blocking "
                       "multiplexed stream calls",
                       0) == 0;
  }
  std::vector<std::pair<zerobus::MessageId, std::string>> errors() {
    std::lock_guard<std::mutex> lock(mu_);
    return errors_;
  }

  std::atomic<zerobus::MultiplexedStream*> probe{nullptr};

 private:
  std::mutex mu_;
  std::unordered_map<zerobus::MessageId, int> acked_;
  std::vector<std::pair<zerobus::MessageId, std::string>> errors_;
  std::optional<zerobus::ZerobusException> probe_error_;
  bool probe_fast_ = false;
};

struct LiveEnv {
  zerobus::Sdk& sdk;
  std::string table_name, client_id, client_secret, record_json, uc_table_json;
};

zerobus::MultiplexedStream create_mux(
    const LiveEnv& live, std::size_t lanes,
    std::shared_ptr<zerobus::MultiplexedAckCallback> callback = nullptr,
    std::vector<std::uint8_t> descriptor = {}) {
  zerobus::MultiplexedStreamOptions options;
  if (descriptor.empty()) {
    options.options.record_type = zerobus::RecordType::Json;
  }
  options.ack_callback = std::move(callback);
  return live.sdk.create_multiplexed_stream(
      zerobus::TableProperties{live.table_name, std::move(descriptor)},
      zerobus::OAuthCredentials{live.client_id, live.client_secret}, lanes,
      options);
}

// The multiplexed stream: 33 lanes, so the lane-32 IDs are negative. Ingest
// in a loop, flush once.
void run_multiplexed(const LiveEnv& live) {
  constexpr std::size_t kLanes = 33;
  const std::string& record_json = live.record_json;
  const std::vector<std::uint8_t> proto = {0x08, 0x01};
  auto recorder = std::make_shared<IdRecorder>();
  std::weak_ptr<IdRecorder> recorder_alive = recorder;
  std::vector<zerobus::MessageId> ids;
  {
    zerobus::MultiplexedStream mux = create_mux(live, kLanes, recorder);
    recorder->probe = &mux;
    recorder.reset();
    check("the callback outlives the options and the caller's reference",
          !recorder_alive.expired());

    for (std::size_t i = 0; i + 1 < kLanes; ++i) {
      ids.push_back(mux.ingest_json_record(record_json));
    }
    // Round-robin: the 33rd ingest, a JSON batch, lands on lane 32.
    std::optional<zerobus::MessageId> batch =
        mux.ingest_json_records({record_json, record_json});
    check("a JSON batch returns an ID", batch.has_value());
    if (batch) {
      ids.push_back(*batch);
    }
    check("an empty batch returns nullopt",
          !mux.ingest_json_records({}).has_value());
    const zerobus::MessageId lane_32 = batch.value_or(zerobus::MessageId(0));
    check("the lane-32 batch ID is negative", lane_32.raw() < 0);
    mux.wait_for_message_id(lane_32);
    // A lane this mux doesn't have: the core rejects the wait.
    check_throws(
        "a wait on lane 40 of a 33-lane mux must throw",
        [&] {
          mux.wait_for_message_id(zerobus::MessageId(
              static_cast<std::int64_t>(std::uint64_t{40} << 58)));
        },
        "Invalid stream index 40 in message id");
    // On this JSON mux the core rejects a proto record: the call reached it.
    check_throws(
        "proto record on a JSON mux must throw",
        [&] { mux.ingest_proto_record(proto); }, "Record type does not match");
    mux.flush();
    check("is_closed() is false before close()", !mux.is_closed());
    mux.close();
    check("is_closed() is true after close()", mux.is_closed());
    try {
      mux.close();
    } catch (const zerobus::ZerobusException&) {
      fail("a second close() must not throw");
    }
    // close() keeps the handle, so recovery still works on the closed mux.
    check("nothing is unacked after close()",
          mux.get_unacked_records().empty());
    // close() drained the callbacks; the FFI still holds the callback.
    auto alive = recorder_alive.lock();
    check("the callback is alive until the stream is destroyed",
          alive != nullptr);
    check("the callback saw every returned ID once, incl. negative ones",
          alive != nullptr && alive->saw_each_once(ids));
    check("flush() from on_ack fails at once, non-retryable",
          alive != nullptr && alive->probe_failed_fast());
    alive.reset();
    const std::string kClosed = "MultiplexedStream is closed";
    for (const auto& [what, call, message] : std::vector<
             std::tuple<const char*, std::function<void()>, std::string>>{
             {"ingest after close() must throw",
              [&] { mux.ingest_json_record(record_json); }, kClosed},
             {"an empty batch after close() must throw",
              [&] { mux.ingest_json_records({}); }, kClosed},
             {"flush after close() must throw", [&] { mux.flush(); }, kClosed},
             {"a proto record after close() must throw",
              [&] { mux.ingest_proto_record(proto); }, kClosed},
             {"a proto batch after close() must throw",
              [&] { mux.ingest_proto_records({proto}); }, kClosed},
             {"an empty proto batch after close() must throw",
              [&] { mux.ingest_proto_records({}); }, kClosed},
         }) {
      check_throws(what, call, message);
    }
    // lane_32 is durable, so a wait on it still returns after close().
    try {
      mux.wait_for_message_id(lane_32);
    } catch (const zerobus::ZerobusException& e) {
      fail("a wait on an acked ID after close() must return");
      std::fprintf(stderr, "  what(): %s\n", e.what());
    }
  }
  // The stream is destroyed; the FFI frees the callback (maybe a bit later).
  check("the callback is freed after the stream is destroyed",
        eventually([&] { return recorder_alive.expired(); }));

  // A proto mux, with the table's descriptor from ProtoSchema.
  if (!live.uc_table_json.empty()) {
    const zerobus::ProtoSchema schema =
        zerobus::ProtoSchema::from_uc_json(live.uc_table_json);
    const std::vector<std::uint8_t> record = schema.encode_json(record_json);
    zerobus::MultiplexedStream proto_mux =
        create_mux(live, 2, nullptr, schema.descriptor_bytes());
    proto_mux.ingest_proto_record(record);
    check("a proto batch returns an ID",
          proto_mux.ingest_proto_records({record, record}).has_value());
    check("an empty proto batch returns nullopt",
          !proto_mux.ingest_proto_records({}).has_value());
    proto_mux.flush();
    proto_mux.close();
  }

  // Move-assigning over a live mux releases it and takes the other one.
  auto overwritten = std::make_shared<IdRecorder>();
  std::weak_ptr<IdRecorder> overwritten_alive = overwritten;
  zerobus::MultiplexedStream json_mux =
      create_mux(live, 2, std::move(overwritten));
  zerobus::MultiplexedStream other = create_mux(live, 2);
  json_mux = std::move(other);
  check("move assignment releases the overwritten mux",
        eventually([&] { return overwritten_alive.expired(); }));
  check_throws(
      "the moved-from source must throw", [&] { other.flush(); },
      "MultiplexedStream has been moved from");

  // Threads ingest at once while another closes the mux: a call that starts
  // after close() returned must throw.
  using Clock = std::chrono::steady_clock;
  std::mutex mu;
  std::unordered_set<zerobus::MessageId> concurrent_ids;
  std::vector<std::pair<Clock::time_point, bool>> calls;  // start, threw
  std::atomic<bool> closed{false};
  Clock::time_point closed_at;
  std::size_t succeeded = 0;
  std::size_t failed = 0;
  std::optional<std::string> close_error;  // set by the closer thread
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&] {
      for (bool last = false; !last;) {
        last = closed.load();
        const Clock::time_point start = Clock::now();
        std::optional<zerobus::MessageId> id;
        try {
          id = json_mux.ingest_json_record(record_json);
        } catch (const zerobus::ZerobusException&) {
        }
        std::lock_guard<std::mutex> lock(mu);
        calls.emplace_back(start, !id);
        if (id) {
          ++succeeded;
          concurrent_ids.insert(*id);
        } else {
          ++failed;
        }
      }
    });
  }
  threads.emplace_back([&] {
    // Long enough for a slow endpoint; the check below still needs 40. A
    // failure before close() ends the wait, so failing threads stop soon.
    eventually(
        [&] {
          std::lock_guard<std::mutex> lock(mu);
          return succeeded >= 40 || failed > 0;
        },
        std::chrono::seconds(60));
    try {
      json_mux.close();
    } catch (const zerobus::ZerobusException& e) {
      close_error = e.what();
    }
    closed_at = Clock::now();
    closed.store(true);
  });
  for (std::thread& thread : threads) {
    thread.join();
  }
  if (close_error) {
    fail("close() during concurrent ingests must not throw");
    std::fprintf(stderr, "  what(): %s\n", close_error->c_str());
  }
  std::size_t after_close = 0;
  for (const auto& [start, threw] : calls) {
    if (start >= closed_at) {
      ++after_close;
      check("a call that starts after close() returned must throw", threw);
    }
  }
  check("every thread calls after close() returned", after_close >= 4);
  check("at least 40 concurrent ingests succeed", succeeded >= 40);
  check("concurrent ingests get distinct IDs",
        concurrent_ids.size() == succeeded);
}

// The server rejects a record with a column the table doesn't have: on_error
// gets its ID, flush() throws, and the record stays recoverable.
void run_multiplexed_rejection(const LiveEnv& live) {
  auto recorder = std::make_shared<IdRecorder>();
  zerobus::MultiplexedStream mux = create_mux(live, 2, recorder);
  const std::string bad = "{\"zerobus_cpp_no_such_column\": 1}";
  const zerobus::MessageId id = mux.ingest_json_record(bad);
  // flush() returns the lane's terminal cause: the server's rejection.
  check_throws(
      "flush() must throw after a rejection", [&] { mux.flush(); },
      "unrecognized field name 'zerobus_cpp_no_such_column'");
  check("is_closed() is true after the rejection", mux.is_closed());
  check("on_error got the rejected record's ID", eventually([&] {
          const auto errors = recorder->errors();
          return errors.size() == 1 && errors[0].first == id;
        }));
  // Pin only the stable part of the server text.
  for (const auto& error : recorder->errors()) {
    check(
        "on_error names the unknown column",
        error.second.find("unrecognized field name "
                          "'zerobus_cpp_no_such_column'") != std::string::npos);
  }
  const auto unacked = mux.get_unacked_records();
  check("the rejected record is unacked",
        unacked.size() == 1 && unacked[0].as_string() == bad);
}
}  // namespace

int main() {
  const std::string endpoint = env("ZEROBUS_SERVER_ENDPOINT");
  const std::string workspace_url = env("DATABRICKS_WORKSPACE_URL");
  const std::string table_name = env("ZEROBUS_TABLE_NAME");
  const std::string client_id = env("DATABRICKS_CLIENT_ID");
  const std::string client_secret = env("DATABRICKS_CLIENT_SECRET");
  // Required too: without a record matching the table, flush() would fail with
  // a schema mismatch, so a half-configured env should skip rather than go red.
  const std::string record_json = env("ZEROBUS_TEST_RECORD_JSON");

  // Skip (not fail) when any required variable is missing.
  if (endpoint.empty() || workspace_url.empty() || table_name.empty() ||
      client_id.empty() || client_secret.empty() || record_json.empty()) {
    std::printf(
        "SKIP integration_test: set ZEROBUS_SERVER_ENDPOINT, "
        "DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME, DATABRICKS_CLIENT_ID, "
        "DATABRICKS_CLIENT_SECRET, and ZEROBUS_TEST_RECORD_JSON (a record "
        "matching ZEROBUS_TABLE_NAME) to run it.\n");
    return 0;
  }

  try {
    zerobus::Sdk sdk = zerobus::Sdk::builder()
                           .endpoint(endpoint)
                           .unity_catalog_url(workspace_url)
                           .build();

    // A JSON stream: no descriptor, and the record type set to JSON (the
    // StreamOptions default is Proto, which needs a descriptor).
    zerobus::TableProperties table;
    table.table_name = table_name;
    zerobus::StreamOptions options;
    options.record_type = zerobus::RecordType::Json;

    zerobus::Stream stream =
        sdk.create_stream(table, client_id, client_secret, options);

    // Queue in a loop, flush once — never wait per record.
    constexpr int kRecordCount = 10;
    std::int64_t last_offset = -1;
    for (int i = 0; i < kRecordCount; ++i) {
      last_offset = stream.ingest_json_record(record_json);
    }
    if (last_offset < 0) {
      fail("ingest returned a negative offset for a non-empty record");
    }

    // One flush covers every offset (acks are monotonic), so a single flush()
    // confirms all 10 records are durable. close() flushes again internally,
    // but calling flush() explicitly first surfaces an ack failure here rather
    // than folded into close()'s teardown.
    stream.flush();
    stream.close();

    std::printf("integration_test: ingested %d records, flushed, closed\n",
                kRecordCount);

    const LiveEnv live{sdk,         table_name,
                       client_id,   client_secret,
                       record_json, env("ZEROBUS_UC_TABLE_JSON")};
    run_multiplexed(live);
    run_multiplexed_rejection(live);
    std::printf("integration_test: multiplexed stream OK\n");
  } catch (const zerobus::ZerobusException& e) {
    fail("live ingestion path threw ZerobusException");
    std::fprintf(stderr, "  what(): %s (retryable=%s)\n", e.what(),
                 e.is_retryable() ? "true" : "false");
  }

  if (g_failures != 0) {
    std::fprintf(stderr, "%d check(s) failed.\n", g_failures);
    return 1;
  }
  return 0;
}
