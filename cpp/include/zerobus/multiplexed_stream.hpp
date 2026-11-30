#ifndef ZEROBUS_MULTIPLEXED_STREAM_HPP
#define ZEROBUS_MULTIPLEXED_STREAM_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "zerobus/config.hpp"
#include "zerobus/headers_provider.hpp"
#include "zerobus/message_id.hpp"
#include "zerobus/multiplexed_ack_callback.hpp"
#include "zerobus/record.hpp"

namespace zerobus {

struct CZerobusMultiplexedStream;  // opaque FFI handle (defined in zerobus.h)
class Sdk;

/// OAuth client credentials for `Sdk::create_multiplexed_stream` (Beta).
struct OAuthCredentials {
  /// The OAuth client ID (for example, a service principal's application ID).
  std::string client_id;
  /// The OAuth client secret.
  std::string client_secret;
};

/// How the sub-streams of a multiplexed stream authenticate (Beta): OAuth
/// client credentials, or a headers provider (must not be null). One provider
/// serves every sub-stream and is called one at a time, and the time spent in
/// `get_headers()` counts against every sub-stream's `recovery_timeout_ms`
/// open deadline, so keep it fast (for example, return a cached token). It
/// must not call `MultiplexedStream` methods. Later releases may add
/// alternatives.
using MultiplexedAuth =
    std::variant<OAuthCredentials, std::shared_ptr<HeadersProvider>>;

/// Options for `Sdk::create_multiplexed_stream` (Beta).
struct MultiplexedStreamOptions {
  /// Options for every sub-stream. `options.ack_callback` must be null: it
  /// carries ordered offsets of an ordinary stream.
  StreamOptions options;
  /// Receives the message ID of every acknowledged or failed record or batch.
  /// May be null. See `MultiplexedAckCallback`.
  std::shared_ptr<MultiplexedAckCallback> ack_callback;
};

/// A multiplexed stream (Beta): several sub-streams to one table behind one
/// handle, to raise throughput when a single stream is the bottleneck.
///
/// Created with `Sdk::create_multiplexed_stream`. Each ingest call goes to the
/// next sub-stream, round-robin, and returns a `MessageId`. Records keep their
/// order within a sub-stream, but not across sub-streams.
/// As with `Stream`, ingest in a loop and call `flush()` once; do not wait on
/// every ID.
///
/// If a sub-stream fails, the stream stops accepting records once a call
/// observes the failure (`is_closed()` becomes true). Recover what was not
/// acknowledged with `get_unacked_records()` and send it on a new stream.
///
/// Thread safety: every method may be called concurrently from any thread.
/// Moving or destroying the stream must not overlap any other call on it.
///
/// Move-only. The destructor and the move assignment (for the stream it
/// replaces) close the stream (best effort, errors are swallowed) and free
/// it. Prefer calling `close()` at a controlled point: it surfaces errors by
/// throwing, and closing can block for a long time. It
/// first waits for calls in progress (an ingest waiting for room can take up
/// to 30 seconds), then flushes, which can take up to `flush_timeout_ms`
/// (default 5 minutes), then drains the ack callbacks per
/// `StreamOptions::callback_wait_policy`. With `CallbackWaitPolicy::forever()`
/// that drain has no deadline, so a blocked callback can hang `close()` and
/// the destructor, including during exception unwinding. When `close()`
/// returns, all ack callbacks have run, unless close waited longer than
/// `callback_wait_policy` allows (default 5 s).
class MultiplexedStream {
 public:
  ~MultiplexedStream();

  MultiplexedStream(MultiplexedStream&& other) noexcept;
  MultiplexedStream& operator=(MultiplexedStream&& other) noexcept;
  MultiplexedStream(const MultiplexedStream&) = delete;
  MultiplexedStream& operator=(const MultiplexedStream&) = delete;

  /// Ingest a protobuf-encoded record into the next sub-stream. Returns once
  /// the record is queued; waits for room (up to 30 seconds) when that
  /// sub-stream is at capacity.
  ///
  /// A failed call queued nothing, and the record is not returned by
  /// `get_unacked_records()`. If `is_closed()` is then true, send it with the
  /// unacknowledged records on a new stream; otherwise retry it only when the
  /// exception `is_retryable()`.
  ///
  /// @throws ZerobusException if the stream is closed or ingestion fails.
  MessageId ingest_proto_record(const std::uint8_t* data, std::size_t len);

  /// @overload
  MessageId ingest_proto_record(const std::vector<std::uint8_t>& data);

  /// Ingest a JSON record into the next sub-stream. Same contract as
  /// `ingest_proto_record()`.
  MessageId ingest_json_record(const std::string& json);

  /// Ingest a batch of protobuf records into one sub-stream. The returned ID
  /// covers the whole batch; `std::nullopt` for an empty batch, which queues
  /// nothing (it still throws on a closed stream or from an ack callback or
  /// headers provider). To spread load, send at least `stream_count` batches
  /// rather than one large one.
  ///
  /// @throws ZerobusException if the stream is closed or ingestion fails; a
  ///         failed call queued none of the batch.
  std::optional<MessageId> ingest_proto_records(
      const std::vector<std::vector<std::uint8_t>>& records);

  /// Ingest a batch of JSON records into one sub-stream. Same contract as
  /// `ingest_proto_records()`.
  std::optional<MessageId> ingest_json_records(
      const std::vector<std::string>& records);

  /// Block until the record or batch behind @p id is acknowledged. A failure
  /// of another sub-stream does not fail this wait. Pass only IDs returned by
  /// this stream. Prefer one `flush()` after an ingest loop.
  ///
  /// @throws ZerobusException if the owning sub-stream fails or the wait
  ///         exceeds `flush_timeout_ms`.
  void wait_for_message_id(MessageId id);

  /// Block until every queued record on every sub-stream is acknowledged.
  ///
  /// @throws ZerobusException if the flush fails. After a sub-stream failure,
  ///         recover records with `get_unacked_records()`.
  void flush();

  /// Flush and close every sub-stream. Waits for in-progress calls first, then
  /// flushes and drains the ack callbacks; see the class docs for how long
  /// that can block. When it returns, all ack callbacks have run, unless close
  /// waited longer than `callback_wait_policy` allows (default 5 s). May be
  /// called more than once; a later call returns the same result as the
  /// first. Does nothing on a moved-from stream. The handle stays valid
  /// until the stream is destroyed, so `get_unacked_records()` and
  /// `is_closed()` still work; ingest calls after a close throw the SDK's
  /// closed error.
  ///
  /// @throws ZerobusException if the flush or close fails; then call
  ///         `get_unacked_records()`.
  void close();

  /// Whether the stream is closed: by `close()`, or because a call observed a
  /// sub-stream failure. Also true while a close is in progress and for a
  /// moved-from stream.
  bool is_closed() const noexcept;

  /// Close the stream if it is still open and return every record that was
  /// not acknowledged, for sending on a new stream. Errors from the implicit
  /// close are ignored, so recoverable records are still returned. That close
  /// can block as long as `close()` (see the class docs). Every call returns
  /// the same records, so send them again once, from one caller.
  ///
  /// @throws ZerobusException if the records cannot be retrieved.
  std::vector<UnackedRecord> get_unacked_records();

 private:
  friend class Sdk;
  explicit MultiplexedStream(CZerobusMultiplexedStream* handle)
      : handle_(handle) {}

  // Not changed by any method other than move and destruction, which is what
  // makes concurrent calls safe: the native handle is thread-safe.
  CZerobusMultiplexedStream* handle_;
};

}  // namespace zerobus

#endif  // ZEROBUS_MULTIPLEXED_STREAM_HPP
