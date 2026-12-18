/**
 * Stream recovery pattern.
 *
 * `ingestWithRecovery()` is the complete, production-grade way to ingest a batch and recover
 * a failed stream. It is verified end-to-end against a mock gRPC server in
 * `test/recovery.test.ts` (a real server cannot be made to fail on demand, so recovery is
 * exercised there rather than by a runnable script). Copy it as a starting point.
 *
 * A terminal failure is thrown with `isRetryable` false (or undefined for a check the binding
 * makes before the core), so fix the cause rather than retry. A retryable throw means the
 * batch is unconfirmed: some or all of it may already be durable, so re-run it only if your
 * writes are idempotent.
 *
 * Recovery is best-effort and at-least-once: `recreateStream()` can duplicate records the
 * server acknowledged after a timeout. On success every record is durable; on a thrown error
 * the batch is unconfirmed — re-run it only if your writes are idempotent.
 */

import type { ZerobusSdk, ZerobusStream, ZerobusSdkError } from '../../wrapper';

/** How many times to recover a transient failure before giving up and reporting it. */
const MAX_RECOVERY_ATTEMPTS = 5;

/**
 * Ingests every record and returns once all of them are durable. Owns the stream's
 * lifecycle: it closes the stream it is given (and any replacement), so do not use or close
 * that stream afterwards.
 *
 * Throws when the failure is terminal (`isRetryable` false, or undefined for a check the
 * binding makes; fix the cause, do not retry), when recovery is exhausted, or when the
 * `close()` after a flush timeout rejects (the batch is unconfirmed; re-run it only if
 * idempotent). If that `close()` resolves, every record is durable and the helper returns.
 */
export async function ingestWithRecovery(
    sdk: ZerobusSdk,
    stream: ZerobusStream,
    records: ReadonlyArray<Buffer | string | object>,
): Promise<void> {
    let current = stream;
    let i = 0; // records[0..i) have been queued on some stream
    try {
        for (let attempt = 0; ; attempt++) {
            try {
                // Per-record ingest keeps the resume-at-i bookkeeping simple. A hot path
                // should batch with ingestRecordsOffset() (one FFI crossing per chunk).
                for (; i < records.length; i++) {
                    await current.ingestRecordOffset(records[i]);
                }
                await current.flush(); // resolves only once every record is durable
                return;
            } catch (error) {
                // On a failed stream a later ingest rejects with the stream's stored cause,
                // the same error flush() returns. flush() stays only as a fallback that
                // confirms a retryable ingest error; a terminal one must not go through
                // flush(), or a flush timeout would relabel it retryable.
                const cause =
                    (error as ZerobusSdkError).isRetryable && i < records.length
                        ? await current.flush().then(() => error, (flushError) => flushError)
                        : error;

                if (!(cause as ZerobusSdkError).isRetryable) throw cause; // terminal: fix it

                // getUnackedBatches() rejects only while the stream is still active (a flush
                // timeout). close() then flushes once more, so let its result decide: success
                // means the records are durable (return), a rejection means they are unconfirmed.
                // Check this before the attempt limit, so the limit only stops a recreation,
                // not a late confirmation on the last attempt.
                const active = await current.getUnackedBatches().then(() => false, () => true);
                if (active) {
                    await current.close();
                    return;
                }
                if (attempt >= MAX_RECOVERY_ATTEMPTS) throw cause; // unconfirmed after retries

                // recreateStream() replays the unacknowledged records on a fresh stream. A
                // refused reopen, or a terminal cause that fails the replay, throws its own
                // (possibly terminal) error rather than a generic retryable one. The loop then
                // resumes at i, sending the records it never reached.
                const next = await sdk.recreateStream(current);
                await current.close().catch(() => {}); // superseded: ignore its known failure
                current = next;
            }
        }
    } finally {
        await current.close().catch(() => {});
    }
}
