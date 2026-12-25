# Arrow Flight SDK Architecture

This document describes the internal architecture and correctness invariants of the
Rust Arrow Flight ingestion stream. For public API usage, see the
[Rust SDK README](https://github.com/databricks/zerobus-sdk/blob/main/rust/README.md)
and the
[Arrow example](https://github.com/databricks/zerobus-sdk/blob/main/rust/examples/arrow/README.md).

Arrow Flight support is currently behind the `arrow-flight` Cargo feature.

## Data flow

```text
RecordBatch
    |
    v
ZerobusArrowStream::ingest_batch
    |
    +-- logical offset + pending record range
    +-- backpressure permit
    |
    v
FlightDataEncoder
    |
    +-- schema message
    +-- dictionary messages (`ArrowDictionaryHandling::Resend` and `Delta` only)
    +-- one or more physical RecordBatch messages
    |
    v
Arrow Flight DoPut request
    |
    v
PutResult acknowledgments
    |
    +-- cumulative durable record count
    +-- optional server-rotation signal
    |
    v
pending-range removal / recovery suffix
```

The caller task queues each batch onto the active request channel, and tonic
drives the encoded request body. The supervisor owns acknowledgment processing,
rotation, recovery, and terminal finalization.

## Module responsibilities

- [`mod.rs`](mod.rs) owns the public stream API, admission checks, logical offsets,
  shared state, and stream construction.
- [`connection.rs`](connection.rs) creates Flight clients and DoPut exchanges,
  encodes request bodies, observes request EOF, and tracks request-body ownership.
- [`acks.rs`](acks.rs) validates and applies acknowledgments, enforces pending
  deadlines, and runs active/rotation/close transport states.
- [`supervisor.rs`](supervisor.rs) owns the background lifecycle, retry policy,
  reconnect, replay, sender publication, and terminal error selection.
- [`close.rs`](close.rs) publishes the close request/result and performs the
  idempotent terminal pending-to-failed transition.
- [`batch.rs`](batch.rs) owns pending batch ranges, unacknowledged suffixes, replay
  rebuilding, and IPC materialization.
- [`metadata.rs`](metadata.rs) defines request and acknowledgment metadata.
- [`options.rs`](options.rs) defines Arrow-specific configuration and contracts.
- [`stats_size.rs`](stats_size.rs) reads row counts and uncompressed buffer sizes
  from encoded IPC frames for the optional telemetry exporter.
- `c_data.rs`, when enabled internally, imports canonical Arrow C Data into a
  Rust-owned `RecordBatch`.

## Multiplexed Arrow streams

`MultiplexedArrowStream` wraps homogeneous Arrow lanes through the private
`MuxCore<S>` and MSRV-compatible `MuxLane` contract in `multiplexed_stream/`.
The builder divides `max_inflight_batches` by the lane count using integer
division, opens all lanes concurrently, and returns a mux only after every open
succeeds. Construction cancellation drops completed lanes and pending opens.

The core selects a lane round-robin and acquires an owned capacity reservation
before taking that lane's `ingest_mutex`. Arrow's admitted-enqueue hook checks
the mux under this mutex before assigning an offset or retaining the batch.
Dropping an unused reservation returns its permit. Admission rejects closure
without waiting for finalization, preserving ordinary Arrow ingest behavior. The
core recognizes terminal admission and awaits the finalized typed cause through
`terminal_error` before returning an error and poisoning ingestion. Retryable
recovery does not close admission and remains entirely lane-local.

Arrow close skips the gRPC pre-flush barrier. Each lane's supervisor owns its
original close target/deadline, recovery interruption, and suffix retention.
The shared core closes lanes concurrently and preserves an existing mux failure
or records the first observed close error before callback draining. Cancellation
retains that error; additional close errors are logged. Recovery snapshots are
aggregated in lane order.
Stats exporters are shared without remapping lane-local offsets to `MessageId`.

## Logical offsets and wire offsets

The SDK has two intentionally different offset domains.

### Logical SDK offsets

`ingest_batch()` assigns one logical `OffsetId` to each input `RecordBatch`. This
is the offset returned to callers and used by `wait_for_offset()` and `flush()`.
The corresponding `PendingBatch` also stores a cumulative record range:
`[start_record, end_record)`.

Logical offsets are monotonic for the stream lifetime. Record ranges,
`submitted_records`, and `last_acked_records` are connection-relative and are
renumbered from zero when pending work is rebuilt for replay.

### Physical Flight offsets

`FlightDataEncoder` may split a large input batch into multiple physical
`FlightData` record-batch messages. Each physical message receives a sequential,
connection-local wire offset in `FlightBatchMetadata`.

The first Flight message is the schema and carries no batch offset. With the
default `ArrowDictionaryHandling::Hydrate`, dictionary arrays are expanded to
their value type, so no dictionary messages are sent. With
`ArrowDictionaryHandling::Resend`, the encoder sends a dictionary message before
the first record batch that uses a dictionary on each connection and again
whenever its values change. `ArrowDictionaryHandling::Delta` uses the same
encoder handling and sets `arrow_ipc::writer::DictionaryHandling::Delta` in the
IPC write options, which the encoder passes to arrow-ipc: when a batch's
dictionary starts with the previous batch's values, the dictionary message is a
delta (`isDelta`) with only the new values; otherwise it carries the full
dictionary.
The server numbers only record-batch messages, so dictionary messages carry no
wire offset.

Zerobus does not support Arrow dictionaries yet, so callers keep `Hydrate`.
Until it does, `Resend` or `Delta` with dictionary-encoded columns makes stream
creation fail with `ZerobusError::InvalidSchema`.

The server's `ack_up_to_offset` describes the physical Flight sequence. The SDK
does not use that value to complete caller offsets. Completion is derived from
`ack_up_to_records` and local pending ranges, which preserves correct behavior
when one logical batch is split into several wire messages.

## Ingestion and backpressure

`max_inflight_batches` is represented by a semaphore. A `PendingBatch` owns one
permit until it is acknowledged, removed during replay rebuilding, or moved into
the terminal failed set.

Native async ingests first take their submit-order turn and hold it through enqueue.

The ingestion sequence is:

1. Acquire an inflight permit before `ingest_mutex`.
2. Under `ingest_mutex`, re-check terminal admission.
3. Assign the logical offset and cumulative record range.
4. Insert the `PendingBatch`.
5. If paused, return the logical offset and leave the batch buffered.
6. Otherwise reserve a request-channel slot, publish `submitted_records`, and send.

The semaphore and request channel use the same capacity. A task that owns an
inflight permit therefore has a request-channel slot available while the active
sender is attached.

If reservation fails with recovery enabled, the batch remains pending and the
send-failure notification starts recovery. With recovery disabled, ingestion
withdraws the pending batch, rolls back its logical offset and record range,
claims terminal admission, wakes the supervisor, and waits for the shared
terminal result.

`flush()` snapshots the latest logical offset under `ingest_mutex`, so it cannot
observe an offset while a failed enqueue is rolling that offset back.

## Admission, pause, and closure

Four flags represent different lifecycle facts:

- `is_paused` is a reversible transport gate. New batches are accepted and
  buffered, but not sent. Successful reconnect clears it.
- `admission_closed` is a one-way API gate. New batches are permanently rejected
  once terminal finalization or an unrecoverable enqueue failure owns admission.
- `user_closed` is set when the caller starts closing the stream; new ingests
  return `InvalidStateError` from that point.
- `is_closed` indicates that terminal failed-batch retrieval is available.

`CloseState` separately publishes the explicit-close protocol:

```text
Open -> Requested(target, deadline) -> Finalized(result)
  \----------------------------------> Finalized(result)
```

The direct `Open -> Finalized` edge is used by background terminal failures that
occur without an explicit close request. The first request and final result are
sticky. Cancelling a caller's `close()` future does not cancel supervisor-owned
teardown; calling `close()` again waits for the same result.

## Acknowledgment processing

The authoritative durable watermark is `ack_up_to_records`.

Applying an acknowledgment:

1. Rejects a watermark beyond `submitted_records`.
2. Advances `last_acked_records` monotonically.
3. Removes fully acknowledged pending ranges.
4. Dispatches `BatchAcked` for each removed offset when telemetry is enabled.
5. Publishes the highest completed logical offset.
6. Records when an explicit close target became durable.

Partial acknowledgments leave a `PendingBatch` in place. Recovery or terminal
retrieval slices that batch to its unacknowledged suffix rather than replaying
the already-durable prefix.

The stream statistics count in-flight records with the same watermark. Each
advance of `last_acked_records` subtracts only the newly durable rows, so a
partially acknowledged batch is counted exactly. The watermark restarts at zero
on each connection, so a replayed suffix is counted from the replacement
connection's own watermark and is never subtracted twice.

During normal active operation, the oldest submitted pending batch has an
absolute ACK deadline. Responses and partial progress do not extend it. No ACK
timer runs while there are no submitted pending batches. A completed replay
refreshes pending deadlines before the replacement sender becomes active.

## Server-initiated rotation

A rotation signal pauses sends and snapshots the records submitted on the
current connection. Batches accepted after that snapshot remain pending for the
next connection and do not extend the old connection's target.

The ACK-wait period is capped by both the server-advertised grace and
`stream_paused_max_wait_time_ms`. The client reserves transport-cleanup time,
half-closes the request, and drains responses for a bounded interval. Setting
the option to `Some(0)` skips ACK waiting but does not skip transport cleanup.

When recovery is disabled, the same half-close/drain still runs, but the stream
then terminates instead of reconnecting.

Before reconnecting after a rotation whose drain ended without a transport
error, the supervisor waits a random 0 to 250 ms, capped at
`recovery_backoff_ms`, so streams rotated together don't all reconnect at once.
A rotation is not a failure, so it skips the backoff and does not grow with
retries; the client buffers everything while it waits.

## Recovery and replay

The first open, in `ZerobusArrowStream::new` (`build_arrow()`), is not recovery: it
runs before the supervisor starts. It retries up to `create_retries` times when that
is set, even with `recovery` off. Unset, it retries up to `recovery_retries` times
when `recovery` is on and not at all when it is off. Reconnects after that always
follow `recovery` and `recovery_retries`.

Only the supervisor reconnects or publishes a replacement sender.

On a retryable active failure:

1. Pause ingestion sends and detach the failed sender under `ingest_mutex`.
2. Wait the backoff unless explicit close interrupts it. It is
   `recovery_backoff_ms` plus random jitter of up to the same amount, and at least
   the server's `RetryInfo` delay when the failure was a `ResourceExhausted`
   rejection that carried one, or the token endpoint's `Retry-After` when the
   failure was a token 408 or 429 (`crate::backoff`). The first attempt after a clean
   server rotation instead waits a random 0 to 250 ms (at most
   `recovery_backoff_ms`); an attempt that fails is a transient failure, so the
   next attempt waits the full backoff.
3. Establish a replacement DoPut exchange and wait for READY.
4. Rebuild pending ranges from the durable record watermark.
5. Replay every unacknowledged suffix and any batches buffered during replay.
6. Under `ingest_mutex`, refresh ACK deadlines, publish the replacement sender,
   and clear `is_paused`.

The replacement sender is not visible until replay succeeds. A failed or
cancelled attempt drops its private sender. Explicit close during an uncommitted
recovery attempt cancels that attempt best-effort, retains pending suffixes, and
returns the trigger for the interrupted attempt.

Authentication rejection invalidates cached credentials under a bounded
deadline. Invalidation runs independently of explicit close so a rejected token
is not left cached merely because close won the recovery race.

## Telemetry

`PendingBatch` shares an attempt counter with each outbound copy across automatic
reconnects. The request body advances it on the first data frame. One accumulator
tracks the current batch because the encoder drains its frames before pulling
another batch. `BatchSent` is dispatched with the final frame; partial transmissions
and transmissions with unreadable IPC statistics have no send event.

The supervisor dispatches `BatchAcked` before publishing the acknowledged offset,
and `Reconnected` after replay handoff and sender publication. Replay send events
may precede `Reconnected`. Exporter calls can overlap across the request-body and
supervisor tasks. See the [public telemetry contract](../../../../README.md#telemetry-beta)
for delivery and aggregation limits.

## Transport and wrapper ownership

`FlightConnection` owns both halves of one DoPut exchange: the response stream,
the request-body control, and a sender for logical `RecordBatch` values. Normal
supervisor handoff drops the connection's redundant sender clone because the
stream's shared sender slot owns the active ingest path.

`RequestBodyControl` uses a cancellation token to stop the request at a
`FlightData` boundary and a watch channel to confirm that tonic polled the body
to EOF. Transport cleanup half-closes through that control before bounded
response draining; dropping only the response side would instead reset the
exchange and lose late acknowledgments.

Language wrappers never own Rust stream internals. IPC inputs are materialized
into Rust `RecordBatch` values before regular ingestion. The internal Arrow C
Data path imports an owner whose lifetime follows the resulting batch, including
pending, replay, and terminal-retention paths. Wrapper handles must remain valid
until their asynchronous operation completes and must use the matching
close/free operation.

## Explicit close and terminal finalization

The first `close()` call snapshots its target offset and deadline under
`ingest_mutex`, atomically with ingest admission and replacement-sender
publication.

On an active connection, ACK processing waits for the target or deadline, then
half-closes and drains the transport. A target whose durable watermark was
applied before the deadline succeeds even if timeout observation races with it.

Close during an existing server rotation or uncommitted recovery returns that
attempt's trigger, even when every record is already durable. Callers should
inspect `get_unacked_batches()` after an error; the returned set may be empty.

`CloseFinalizer`:

1. Closes admission and detaches the sender under `ingest_mutex`.
2. Publishes the selected terminal error for waiters. The first published
   outcome wins: later publications (for example a reaper racing a close) are
   ignored, so the outcome is sticky.
3. Moves unacknowledged pending suffixes into `failed_batches`.
4. Publishes the sticky `CloseState::Finalized` result.

The supervisor worker has a detached reaper that owns its `JoinHandle`. If the
worker panics or is aborted before finalization, the reaper performs terminal
finalization and wakes close waiters.

## Concurrency invariants

`ingest_mutex` serializes:

- logical offset and pending-range assignment or rollback;
- pause and sender detachment;
- replay rebuilding and replacement-sender publication;
- explicit-close target publication;
- terminal admission and finalization.

Important invariants:

- Native async ingest, flush, and close take the submit-order turn. Offset waits,
  the supervisor, and terminal finalization never take it.
- A batch is either ordered before close publication or rejected/buffered after
  the relevant lifecycle transition; it is never half-admitted.
- A replacement sender is published only after complete replay.
- A recovery-disabled failed enqueue claims terminal admission before releasing
  `ingest_mutex`, so concurrent close cannot replace its error with success.
- On the normal ingest path, `submitted_records` advances in the same pending-lock
  critical section as the infallible request-channel handoff. Replay advances it
  under `ingest_mutex`; no ACK processor observes the replacement until publication.
- `failed_batches` and `pending_batches` are always locked in that order during
  terminal retrieval, so concurrent drains are idempotent.
- `get_unacked_batches()` re-runs the pending-to-failed drain before returning,
  ensuring a complete snapshot even if it races terminal finalization.

Do not reorder `biased` `select!` arms, deadline reads, atomic stores, or lock
acquisitions without adding a deterministic race test for the intended change.

## Testing

Unit tests beside the modules validate range rebuilding, ACK deadlines, close
selection, and sender publication. Integration tests in
[`rust/tests/src/arrow_tests.rs`](https://github.com/databricks/zerobus-sdk/blob/main/rust/tests/src/arrow_tests.rs)
use a mock Flight server plus `test-hooks` barriers to reproduce recovery and
close interleavings without relying on sleeps.
