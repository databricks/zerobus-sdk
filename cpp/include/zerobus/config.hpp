#ifndef ZEROBUS_CONFIG_HPP
#define ZEROBUS_CONFIG_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <variant>

#include "zerobus/ack_callback.hpp"

namespace zerobus {

/// Wire format of a record. Matches `CStreamConfigurationOptions.record_type`.
enum class RecordType : std::int32_t {
  Unspecified = 0,
  Proto = 1,
  Json = 2,
};

/// How long `close()` waits for the async ack-callback task to drain before
/// giving up. At the budget, the rest of the queued callbacks are dropped (see
/// `AckCallback` for the lifetime contract). Exactly one of
/// three states holds, so the finite budget and the "wait forever" flag can
/// never contradict:
///
/// - `use_default()` (the default): the finite budget baked into the FFI.
/// - `duration(ms)`: an explicit finite budget; the task is aborted after `ms`.
/// - `forever()`: no deadline — `close()` blocks until every queued callback
///   is delivered. The only policy that delivers them all; with the others,
///   the rest are dropped at the budget.
///
/// With any policy, a successful `close()` (and the destructor) waits for a
/// running callback with no time limit, so no callback runs after it returns
/// and a wedged callback blocks it.
class CallbackWaitPolicy {
 public:
  /// Use the finite budget baked into the FFI default.
  CallbackWaitPolicy() = default;

  /// Use the FFI default finite budget (same as the default constructor).
  static CallbackWaitPolicy use_default() { return CallbackWaitPolicy{}; }

  /// Wait up to @p ms milliseconds, then abort the callback task.
  static CallbackWaitPolicy duration(std::uint64_t ms) {
    return CallbackWaitPolicy{Duration{ms}};
  }

  /// Drain with no deadline; `close()` blocks until callbacks finish.
  static CallbackWaitPolicy forever() { return CallbackWaitPolicy{Forever{}}; }

  bool is_default() const { return std::holds_alternative<Default>(state_); }
  bool is_forever() const { return std::holds_alternative<Forever>(state_); }

  /// The finite budget in milliseconds, or `nullopt` unless this is a
  /// `duration(ms)` policy.
  std::optional<std::uint64_t> duration_ms() const {
    if (const auto* d = std::get_if<Duration>(&state_)) {
      return d->ms;
    }
    return std::nullopt;
  }

 private:
  struct Default {};
  struct Forever {};
  struct Duration {
    std::uint64_t ms;
  };
  using State = std::variant<Default, Forever, Duration>;

  explicit CallbackWaitPolicy(State state) : state_(std::move(state)) {}

  State state_{Default{}};
};

/// Configuration for a JSON or Protocol Buffer ingestion stream.
///
/// The scalar defaults below are hand-kept in sync with the Rust core and sent
/// to the FFI verbatim (see `to_c()`). `config_defaults_test` fails the build
/// if they drift from `zerobus_get_default_config()`.
struct StreamOptions {
  /// Maximum number of in-flight (unacknowledged) requests. Minimum 1: 0 makes
  /// stream creation throw a non-retryable `ZerobusException`. Maximum
  /// 576,460,752,303,423,487 on 64-bit targets and lower on 32-bit targets (a
  /// larger value makes stream creation throw a non-retryable
  /// `ZerobusException`, and so does a value below the maximum whose memory
  /// cannot be reserved; on Linux, the OS can still kill the process later if
  /// it overcommits memory).
  std::size_t max_inflight_requests = 1'000'000;
  /// Whether reconnects are enabled. When create_retries is unset, disabling
  /// recovery also disables retries on the first open. An explicit
  /// create_retries still applies to the first open when recovery is disabled.
  bool recovery = true;
  /// Total time budget for a recovery attempt. It also bounds each first-open
  /// attempt, so it applies even with recovery disabled. A headers callback
  /// still running at the timeout keeps running; the next attempt waits for it.
  std::uint64_t recovery_timeout_ms = 15'000;
  /// Base delay between stream creation and recovery retries. Each wait is this
  /// value plus random jitter of up to the same amount, so it lies between this
  /// value and twice this value. A longer server RetryInfo delay, or a token
  /// endpoint's `Retry-After` after a 408 or 429 (honored up to 60 s), takes
  /// the place of this value in both, so a 60 s delay waits 60 to 120 s. A
  /// value of 0 retries immediately unless the server sends such a delay.
  std::uint64_t recovery_backoff_ms = 2'000;
  /// Reconnect retry count; also used for first open when create_retries is
  /// unset and recovery is enabled. Default: 4.
  std::uint32_t recovery_retries = 4;
  /// How long to wait for a server ack before considering the stream stalled.
  /// Minimum 1: 0 makes stream creation throw a non-retryable
  /// `ZerobusException`.
  std::uint64_t server_lack_of_ack_timeout_ms = 60'000;
  /// Time budget for `flush()`.
  std::uint64_t flush_timeout_ms = 300'000;
  /// Record wire format. Must match the stream's table (proto vs JSON).
  RecordType record_type = RecordType::Proto;
  /// Max time to wait during a server-initiated pause before recovering.
  /// `nullopt` = wait the full server-specified duration; `0` = recover
  /// immediately; `>0` = wait up to min(this, server duration).
  std::optional<std::uint64_t> stream_paused_max_wait_time_ms;
  /// How long `close()` waits for the ack-callback task to drain. See
  /// `CallbackWaitPolicy`; defaults to the finite FFI budget.
  CallbackWaitPolicy callback_wait_policy;
  /// Optional async ack/error callback (`nullptr` = none). The `Stream` keeps a
  /// `shared_ptr` for its lifetime; see `AckCallback` for the full contract,
  /// including the lifetime and no-throw rules.
  std::shared_ptr<AckCallback> ack_callback;
  /// Up to this many first-open retries, independent of recovery. Default
  /// nullopt uses recovery_retries with recovery enabled, otherwise no retries.
  /// Zero fails fast, including on auth rejection without credential refresh.
  /// Reconnects still use recovery_retries when recovery is enabled. Each
  /// first-open attempt is bounded by recovery_timeout_ms, also while a
  /// headers callback runs: a callback still running at the timeout keeps
  /// running, and the next attempt waits for it. Each retry waits as
  /// recovery_backoff_ms sets; both apply even with recovery disabled.
  std::optional<std::uint32_t> create_retries;
};

/// Arrow IPC compression codec. Matches the numeric values accepted by the
/// `ipc_compression` field in `CArrowStreamConfigurationOptions`.
///
/// Named `NoCompression`, not `None`, to avoid X11's `#define None 0L`, which
/// the preprocessor expands even inside an `enum class`.
enum class IpcCompression : std::int32_t {
  NoCompression = -1,
  Lz4Frame = 0,
  Zstd = 1,
};

/// Configuration for an Arrow Flight ingestion stream.
///
/// The scalar defaults below are hand-kept in sync with the Rust core and sent
/// to the FFI verbatim (see `to_c()`). `arrow_config_defaults_test` fails the
/// build if they drift from `zerobus_arrow_get_default_config()`.
struct ArrowStreamOptions {
  /// Maximum number of in-flight (unacknowledged) batches. Maximum
  /// 2,305,843,009,213,693,951 on 64-bit targets and lower on 32-bit targets
  /// (a larger value makes stream creation throw a non-retryable
  /// `ZerobusException`).
  std::size_t max_inflight_batches = 1'000;
  /// Whether reconnects are enabled. When create_retries is unset, disabling
  /// recovery also disables retries on the first open. An explicit
  /// create_retries still applies to the first open when recovery is disabled.
  bool recovery = true;
  /// Total time budget for a recovery attempt. It also bounds each first-open
  /// attempt, so it applies even with recovery disabled. A headers callback
  /// still running at the timeout keeps running; the next attempt waits for it.
  std::uint64_t recovery_timeout_ms = 15'000;
  /// Base delay between stream creation and recovery retries. Each wait is this
  /// value plus random jitter of up to the same amount, so it lies between this
  /// value and twice this value. A longer server RetryInfo delay, or a token
  /// endpoint's `Retry-After` after a 408 or 429 (honored up to 60 s), takes
  /// the place of this value in both, so a 60 s delay waits 60 to 120 s. A
  /// value of 0 retries immediately unless the server sends such a delay. A
  /// server-initiated stream rotation is not a failure: its reconnect waits
  /// only a random 0 to 250 ms, at most this value.
  std::uint64_t recovery_backoff_ms = 2'000;
  /// Reconnect retry count; also used for first open when create_retries is
  /// unset and recovery is enabled. Default: 4.
  std::uint32_t recovery_retries = 4;
  /// How long to wait for a server ack before considering the stream stalled.
  /// Minimum 1: 0 makes stream creation throw a non-retryable
  /// `ZerobusException`.
  std::uint64_t server_lack_of_ack_timeout_ms = 60'000;
  /// Time budget for `flush()`.
  std::uint64_t flush_timeout_ms = 300'000;
  /// Connection establishment timeout.
  std::uint64_t connection_timeout_ms = 30'000;
  /// Arrow IPC compression codec. Use `NoCompression` to send uncompressed
  /// payloads.
  IpcCompression ipc_compression = IpcCompression::Zstd;
  /// Max wait during a server-initiated pause before recovering. `nullopt` =
  /// full server duration; `0` = recover immediately; `x` = min(x, server).
  std::optional<std::uint64_t> stream_paused_max_wait_time_ms;
  /// Up to this many first-open retries, independent of recovery. Default
  /// nullopt uses recovery_retries with recovery enabled, otherwise no retries.
  /// Zero fails fast, including on auth rejection without credential refresh.
  /// Reconnects still use recovery_retries when recovery is enabled. Each
  /// first-open attempt is bounded by recovery_timeout_ms, also while a
  /// headers callback runs: a callback still running at the timeout keeps
  /// running, and the next attempt waits for it. Each retry waits as
  /// recovery_backoff_ms sets; both apply even with recovery disabled.
  std::optional<std::uint32_t> create_retries;
};

}  // namespace zerobus

#endif  // ZEROBUS_CONFIG_HPP
