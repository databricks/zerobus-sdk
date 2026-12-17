#include <stdlib.h>
#include <string.h>

#include "backoff.h"
#include "error.h"
#include "headers_provider.h"
#include "internal/common/utils.h"
#include "internal/platform/log.h"
#include "internal/proto/zerobus_service.h"
#include "sdk.h"
#include "workers.h"
#include "zerobus/error.h"

#define EPHEMERAL_STREAM_PATH "/databricks.zerobus.Zerobus/EphemeralStream"
#define TABLE_HEADER "x-databricks-zerobus-table-name"
/* After the half-close, how long the server may take to end the call. */
#define FINISH_DRAIN_MS 2000u
/* After the sender fails, how long the receiver may take to report why the
 * call ended: a call that ends closes the sender's queue first. */
#define END_REPORT_MS 1000u
/* While opening a call, how often to check whether the stream stops. */
#define OPEN_POLL_MS 100u
/* As in PureGo's RecoveryResetAfter: a connection that stays open this long
 * resets the retry budget, as durable progress does. */
#define RECOVERY_RESET_AFTER_MS 15000u

/* Whether free or close stopped the stream. */
static bool stopping(zerobus_stream_t *stream)
{
    (void)zb_mutex_lock(&stream->mutex);
    bool stop = stream->aborting || stream->finishing;
    (void)zb_mutex_unlock(&stream->mutex);
    return stop;
}

static void free_message(zb_message_t *message)
{
    if (message) {
        free(message->data);
        free(message);
    }
}

static void publish_open(zerobus_stream_t *stream, zerobus_status_t status,
                         const char *message)
{
    (void)zb_mutex_lock(&stream->mutex);
    if (stream->opened) {
        (void)zb_mutex_unlock(&stream->mutex);
        return;
    }
    stream->opened = true;
    stream->open_status = status;
    if (status != ZEROBUS_STATUS_OK && !stream->failure_message && message) {
        stream->failure_message = zb_strdup(message);
    }
    (void)zb_cond_broadcast(&stream->changed);
    (void)zb_mutex_unlock(&stream->mutex);
}

/* Fails the stream for good: later ingests and flushes report status, and
 * producers waiting for space are released. Takes message. */
static void fail_stream(zerobus_stream_t *stream, zerobus_status_t status,
                        char *message)
{
    /* Close admission first: once a caller sees the failure, no later
     * ingest is admitted. Refused ingests wait for the failure below. */
    (void)zb_landing_zone_close(stream->zone);
    (void)zb_mutex_lock(&stream->mutex);
    if (stream->failure == ZEROBUS_STATUS_OK) {
        stream->failure = status;
        free(stream->failure_message);
        stream->failure_message = message;
        message = NULL;
    }
    ZB_ERROR("stream to %s failed (status %u): %s", stream->table,
             (unsigned)stream->failure,
             stream->failure_message ? stream->failure_message : "");
    (void)zb_cond_broadcast(&stream->changed);
    (void)zb_cond_broadcast(&stream->acked_changed);
    (void)zb_mutex_unlock(&stream->mutex);
    free(message);
}

/* Adds the headers the SDK sets itself, which zerobus_headers_add keeps
 * providers from supplying: the table name and the user agent. Fails only with
 * OUT_OF_MEMORY. */
static zerobus_status_t add_sdk_headers(const zerobus_stream_t *stream,
                                        zerobus_headers_t *headers)
{
    if (zb_headers_add_internal(headers, zb_strdup(TABLE_HEADER),
                                zb_strdup(stream->table)) !=
            ZEROBUS_STATUS_OK ||
        zb_headers_add_internal(headers, zb_strdup("user-agent"),
                                zb_strdup(stream->sdk->user_agent)) !=
            ZEROBUS_STATUS_OK) {
        return ZEROBUS_STATUS_OUT_OF_MEMORY;
    }
    return ZEROBUS_STATUS_OK;
}

/* Waits for the server's answer to the create-stream request, or until the
 * stream stops. On failure sets *message. */
static zerobus_status_t await_created(zerobus_stream_t *stream,
                                      zb_transport_call_t *call,
                                      zb_deadline_t deadline, char **message)
{
    zb_message_t *received = NULL;
    zerobus_status_t status;
    for (;;) {
        zb_deadline_t poll = zb_deadline_after_ms(OPEN_POLL_MS);
        status = zb_channel_pop(zb_transport_rx(call),
                                poll < deadline ? poll : deadline, &received);
        if (status != ZEROBUS_STATUS_DEADLINE_EXCEEDED ||
            zb_deadline_expired(deadline)) {
            break;
        }
        if (stopping(stream)) {
            *message = zb_strdup("stream is stopping");
            return ZEROBUS_STATUS_CANCELLED;
        }
    }
    if (status != ZEROBUS_STATUS_OK) {
        *message =
            status == ZEROBUS_STATUS_DEADLINE_EXCEEDED
                ? zb_strdup_printf(
                      "stream creation timed out after %llu ms",
                      (unsigned long long)stream->config.recovery_timeout_ms)
                : zb_strdup_printf("stream creation failed (%u)",
                                   (unsigned)status);
        return status;
    }
    if (!received) {
        const zb_rpc_result_t *result = zb_transport_get_result(call);
        *message =
            result->has_grpc_status
                ? zb_strdup_printf("server refused to create the stream (gRPC "
                                   "status %u): %s",
                                   (unsigned)result->grpc_status,
                                   result->message ? result->message : "")
                : zb_strdup_printf("stream connection failed during creation "
                                   "(HTTP %u, HTTP/2 error %u)",
                                   (unsigned)result->http_status,
                                   (unsigned)result->http2_error);
        return result->status == ZEROBUS_STATUS_OK ? ZEROBUS_STATUS_INTERNAL
                                                   : result->status;
    }
    zb_response_t response;
    status = zb_proto_decode_response(received->data, received->len, &response);
    free_message(received);
    if (status == ZEROBUS_STATUS_OUT_OF_MEMORY) {
        *message = zb_strdup("decoding the stream creation ran out of memory");
        return status;
    }
    if (status != ZEROBUS_STATUS_OK ||
        response.kind != ZB_RESPONSE_CREATE_STREAM ||
        !response.payload.create_stream.stream_id) {
        if (status == ZEROBUS_STATUS_OK) {
            zb_response_clear(&response);
        }
        *message = zb_strdup("server answered stream creation unexpectedly");
        return ZEROBUS_STATUS_INTERNAL;
    }
    ZB_INFO("stream %s created for %s",
            response.payload.create_stream.stream_id, stream->table);
    zb_response_clear(&response);
    return ZEROBUS_STATUS_OK;
}

/* Opens a call on *transport, connecting first if needed, and runs the
 * create-stream handshake. On failure leaves no call, sets *message, and sets
 * *from_provider if the headers provider failed, so no request was sent.
 * Returns CANCELLED once the stream stops; the headers fetch and the connect
 * aren't interrupted, but each is bounded by the recovery timeout (the DNS
 * lookup is not). */
static zerobus_status_t open_call(zerobus_stream_t *stream,
                                  zb_transport_t **transport,
                                  zb_attempt_t *attempt, char **message,
                                  bool *from_provider)
{
    const zerobus_sdk_t *sdk = stream->sdk;
    zb_deadline_t deadline =
        zb_deadline_after_ms(stream->config.recovery_timeout_ms);
    zerobus_headers_t headers = {0};
    zerobus_error_t *error = NULL;
    zerobus_status_t status =
        zb_headers_provider_get(stream->headers_provider, &headers, &error);
    if (status != ZEROBUS_STATUS_OK) {
        zerobus_string_view_t reason = zerobus_error_message(error);
        *message = zb_strdup_printf("getting the headers failed (%u)%s%.*s",
                                    (unsigned)status, reason.len ? ": " : "",
                                    (int)reason.len, reason.data);
        zerobus_error_free(error);
        *from_provider = true;
        return status;
    }
    if (stopping(stream)) {
        *message = zb_strdup("stream is stopping");
        status = ZEROBUS_STATUS_CANCELLED;
        goto done;
    }
    status = add_sdk_headers(stream, &headers);
    if (status != ZEROBUS_STATUS_OK) {
        *message = zb_strdup("adding the stream's headers failed");
        goto done;
    }
    if (!*transport) {
        const zb_transport_config_t config = {
            .host = sdk->host,
            .port = sdk->port,
            .plaintext = sdk->plaintext,
            .tls_context = sdk->plaintext ? NULL : sdk->tls_context};
        status = zb_transport_open(&config, deadline, transport);
        if (status != ZEROBUS_STATUS_OK) {
            *message =
                zb_strdup_printf("connecting to %s:%u failed (%u)", sdk->host,
                                 (unsigned)sdk->port, (unsigned)status);
            goto done;
        }
        if (stopping(stream)) {
            *message = zb_strdup("stream is stopping");
            status = ZEROBUS_STATUS_CANCELLED;
            goto done;
        }
    }
    status = zb_transport_call_open(*transport,
                                    zerobus_string_view(EPHEMERAL_STREAM_PATH),
                                    &headers, deadline, &attempt->call);
    if (status != ZEROBUS_STATUS_OK) {
        *message = zb_strdup_printf("opening the stream call failed (%u)",
                                    (unsigned)status);
        goto done;
    }
    zb_message_t *request = calloc(1, sizeof(*request));
    status =
        request
            ? zb_proto_encode_create_stream(zerobus_string_view(stream->table),
                                            &request->data, &request->len)
            : ZEROBUS_STATUS_OUT_OF_MEMORY;
    if (status == ZEROBUS_STATUS_OK) {
        status =
            zb_channel_push(zb_transport_tx(attempt->call), request, deadline);
    }
    if (status != ZEROBUS_STATUS_OK) {
        free_message(request);
    }
    if (status == ZEROBUS_STATUS_OK ||
        status == ZEROBUS_STATUS_FAILED_PRECONDITION) {
        /* A send refused because the call already ended: its end says why. */
        status = await_created(stream, attempt->call, deadline, message);
    } else {
        *message = zb_strdup_printf("sending the stream creation failed (%u)",
                                    (unsigned)status);
    }
done:
    zb_headers_clear(&headers);
    if (status != ZEROBUS_STATUS_OK && attempt->call) {
        zb_transport_call_free(attempt->call);
        attempt->call = NULL;
    }
    return status;
}

/* Runs the attempt's sender and receiver until the call ends, a worker
 * fails, or the stream finishes or aborts, then stops and joins both and
 * frees the call. OK only for a clean finish. */
static zerobus_status_t run_attempt(zerobus_stream_t *stream,
                                    zb_attempt_t *attempt, char **message)
{
    zb_thread_t sender, receiver;
    attempt->stream = stream;
    (void)zb_landing_zone_reset_observe(stream->zone);
    zerobus_status_t status =
        zb_thread_create(&sender, zb_sender_main, attempt);
    if (status != ZEROBUS_STATUS_OK) {
        *message = zb_strdup("starting the sender failed");
        zb_transport_call_free(attempt->call);
        attempt->call = NULL;
        return status;
    }
    status = zb_thread_create(&receiver, zb_receiver_main, attempt);
    bool receiving = status == ZEROBUS_STATUS_OK;
    if (!receiving) {
        *message = zb_strdup("starting the receiver failed");
    }

    (void)zb_mutex_lock(&stream->mutex);
    zb_deadline_t finish_until = ZB_DEADLINE_INFINITE;
    zb_deadline_t report_until = ZB_DEADLINE_INFINITE;
    while (receiving && !attempt->receiver_done && !stream->aborting) {
        if (stream->finishing && !attempt->half_close) {
            attempt->half_close = true;
            finish_until = zb_deadline_after_ms(FINISH_DRAIN_MS);
            (void)zb_cond_broadcast(&stream->changed);
        }
        if (attempt->sender_done &&
            attempt->sender_status != ZEROBUS_STATUS_OK &&
            report_until == ZB_DEADLINE_INFINITE) {
            /* Any other failure leaves the call alive: nothing to wait for. */
            if (attempt->sender_status != ZEROBUS_STATUS_FAILED_PRECONDITION) {
                break;
            }
            report_until = zb_deadline_after_ms(END_REPORT_MS);
        }
        zb_deadline_t until =
            finish_until < report_until ? finish_until : report_until;
        if (zb_cond_wait_until(&stream->changed, &stream->mutex, until) ==
                ZEROBUS_STATUS_DEADLINE_EXCEEDED &&
            !attempt->receiver_done && zb_deadline_expired(until)) {
            break;
        }
    }
    bool clean = attempt->receiver_done && attempt->clean;
    if (!receiving) {
        /* status and message are set. */
    } else if (clean) {
        status = ZEROBUS_STATUS_OK;
    } else if (attempt->receiver_done &&
               attempt->receiver_status != ZEROBUS_STATUS_OK) {
        status = attempt->receiver_status;
        *message = attempt->receiver_message;
        attempt->receiver_message = NULL;
    } else if (attempt->sender_done &&
               attempt->sender_status != ZEROBUS_STATUS_OK) {
        status = attempt->sender_status;
        *message = zb_strdup_printf("sending failed (%u)", (unsigned)status);
    } else if (stream->aborting) {
        status = ZEROBUS_STATUS_CANCELLED;
        *message = zb_strdup("stream was aborted");
    } else {
        status = ZEROBUS_STATUS_DEADLINE_EXCEEDED;
        *message = zb_strdup("server did not end the stream after close");
    }
    atomic_store(&attempt->stop, true);
    (void)zb_cond_broadcast(&stream->changed);
    (void)zb_mutex_unlock(&stream->mutex);

    if (!clean) {
        /* Wakes a send or receive blocked on the call. */
        (void)zb_transport_cancel(attempt->call);
    }
    (void)zb_thread_join(&sender, NULL);
    if (receiving) {
        (void)zb_thread_join(&receiver, NULL);
    }
    free(attempt->receiver_message);
    attempt->receiver_message = NULL;
    zb_transport_call_free(attempt->call);
    attempt->call = NULL;
    return status;
}

static void drop_transport(zb_transport_t **transport)
{
    if (*transport) {
        (void)zb_transport_shutdown(*transport);
        zb_transport_free(*transport);
        *transport = NULL;
    }
}

/* Sleeps for delay_ms unless the stream stops first. Returns false once it
 * stops. */
static bool back_off(zerobus_stream_t *stream, uint64_t delay_ms)
{
    zb_deadline_t until = zb_deadline_after_ms(delay_ms);
    (void)zb_mutex_lock(&stream->mutex);
    while (!stream->aborting && !stream->finishing &&
           zb_cond_wait_until(&stream->changed, &stream->mutex, until) !=
               ZEROBUS_STATUS_DEADLINE_EXCEEDED) {
    }
    bool stop = stream->aborting || stream->finishing;
    (void)zb_mutex_unlock(&stream->mutex);
    return !stop;
}

void *zb_supervisor_main(void *arg)
{
    zerobus_stream_t *stream = arg;
    const zb_stream_config_t *config = &stream->config;
    zb_transport_t *transport = NULL;
    bool opened = false;
    bool auth_retry = zb_first_open_retries(config) > 0;
    uint32_t failures = 0;
    /* Whether an earlier open succeeded. Only the successful open that sets it
     * reads it, to discard the failures of the first opens. It is set right
     * after that check, so it equals opened everywhere else. The retry
     * decision below uses opened, not this. */
    bool after_lost_stream = false;
    for (;;) {
        if (stopping(stream)) {
            break;
        }
        zb_attempt_t attempt = {0};
        atomic_init(&attempt.stop, false);
        atomic_init(&attempt.paused, false);
        atomic_init(&attempt.sent, 0);
        char *message = NULL;
        bool from_provider = false;
        zerobus_status_t status =
            open_call(stream, &transport, &attempt, &message, &from_provider);
        if (status == ZEROBUS_STATUS_OK) {
            if (!opened) {
                opened = true;
                publish_open(stream, ZEROBUS_STATUS_OK, NULL);
            } else {
                ZB_INFO("stream to %s recovered", stream->table);
            }
            /* First-open failures don't count against reconnection retries,
             * as in PureGo. The first successful open discards them, so the
             * check reads after_lost_stream, which is still false only for
             * that open. Later opens must not reset the budget. */
            if (!after_lost_stream && failures > 0) {
                failures = 0;
            }
            after_lost_stream = true;
            /* Durable progress or a long enough connection resets the count,
             * as in PureGo (resetRecoveryBudget). Without it, a healthy stream
             * that the server rotates every so often would run out of retries.
             * A stream that keeps dying right after opening still uses up the
             * budget. */
            zerobus_offset_t acked_at_open = atomic_load(&stream->acked);
            zb_deadline_t reset_at =
                zb_deadline_after_ms(RECOVERY_RESET_AFTER_MS);
            status = run_attempt(stream, &attempt, &message);
            if (atomic_load(&stream->acked) > acked_at_open ||
                zb_deadline_expired(reset_at)) {
                failures = 0;
            }
            if (status == ZEROBUS_STATUS_OK) {
                break;
            }
        }
        /* A finishing stream is flushed: nothing is left to deliver. */
        if (stopping(stream)) {
            free(message);
            break;
        }
        drop_transport(&transport);
        /* Only the server can reject credentials. A provider failure is
         * the provider's own answer, as in the Rust SDK. */
        bool auth =
            !from_provider && (status == ZEROBUS_STATUS_UNAUTHENTICATED ||
                               status == ZEROBUS_STATUS_PERMISSION_DENIED);
        if (auth) {
            zb_headers_provider_invalidate(stream->headers_provider);
        }
        /* Before the stream is established, the first open's own count
         * applies, with or without recovery (zb_first_open_retries, which
         * mirrors effective_create_retries in
         * rust/sdk/src/stream_configuration.rs). The first open may spend one
         * retry on a stale credential. A reconnect after a lost stream follows
         * recovery; as in the Rust core
         * (rust/sdk/src/stream/grpc/supervisor.rs), losing an open stream
         * doesn't spend a retry, so recovery gets recovery_retries + 1
         * reconnects, hence <= below where the first open uses <. */
        bool retry;
        if (opened) {
            bool budget_left = failures <= config->recovery_retries;
            retry = config->recovery && budget_left &&
                    zb_status_is_retryable(status);
        } else {
            bool budget_left = failures < zb_first_open_retries(config);
            retry = budget_left &&
                    (zb_status_is_retryable(status) || (auth && auth_retry));
        }
        if (!opened && auth) {
            auth_retry = false;
        }
        if (!retry) {
            if (!opened) {
                publish_open(stream, status, message);
            }
            fail_stream(stream, status, message);
            break;
        }
        /* Base plus jitter, like the Rust core (rust/sdk/src/backoff.rs) and
         * PureGo, so streams that fail together don't retry together. The
         * first reconnect after a lost stream waits too. Unlike the Rust core,
         * a server close (a close signal or a clean end of the call) ends as
         * UNAVAILABLE here, so its reconnect also waits instead of starting at
         * once. The server's RetryInfo delay is not read yet (see backoff.h).
         */
        uint64_t delay_ms = zb_retry_delay_ms(config->recovery_backoff_ms);
        ZB_WARN("stream to %s: %s (status %u), retrying in %llu ms",
                stream->table, message ? message : "failed", (unsigned)status,
                (unsigned long long)delay_ms);
        free(message);
        ++failures;
        if (!back_off(stream, delay_ms)) {
            break;
        }
    }
    drop_transport(&transport);
    if (!opened) {
        publish_open(stream, ZEROBUS_STATUS_CANCELLED, "stream was aborted");
    }
    return NULL;
}
