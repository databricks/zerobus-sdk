/*
 * Delay between stream creation and recovery attempts. Mirrors retry_delay in
 * rust/sdk/src/backoff.rs without a server hint.
 *
 * Streams that fail together, for example when the server rate-limits stream
 * creation, retry together if they all wait the same fixed interval. Adding a
 * random amount to each wait spreads those retries out.
 *
 * Not yet done: the Rust core also waits at least the server's
 * google.rpc.RetryInfo delay for ResourceExhausted. PureC's transport does not
 * surface gRPC trailer details yet, so that hint is ignored here.
 */
#ifndef ZB_STREAM_BACKOFF_H
#define ZB_STREAM_BACKOFF_H

#include <stdint.h>

/* How long to wait, in milliseconds, before the next attempt: base_ms plus a
 * random jitter of up to base_ms, so the result lies in [base_ms, 2 * base_ms).
 * A base_ms of 0 gives 0. Saturates at UINT64_MAX. */
uint64_t zb_retry_delay_ms(uint64_t base_ms);

#ifdef ZB_TESTING
/* zb_retry_delay_ms with the jitter taken from random modulo base_ms. */
uint64_t zb_retry_delay_with_random_ms(uint64_t base_ms, uint64_t random);
#endif

#endif /* ZB_STREAM_BACKOFF_H */
