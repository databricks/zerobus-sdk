/*
 * Zerobus Pure C SDK — OAuth tokens for other clients.
 */
#ifndef ZEROBUS_OAUTH_H
#define ZEROBUS_OAUTH_H

#include "zerobus/common.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Filled by zerobus_get_token; release it with zerobus_oauth_token_free. */
typedef struct zerobus_oauth_token {
    /* NUL-terminated. */
    char *access_token;
    /* Unix epoch milliseconds, measured from when the request was sent, or 0
     * if the server reported no lifetime. */
    uint64_t expires_at_unix_ms;
} zerobus_oauth_token_t;

/*
 * Fetches the table-scoped OAuth token the SDK uses for its streams, e.g. for
 * a Kafka client's SASL/OAUTHBEARER. Every call mints a new token. Thread-safe.
 * Blocks for at most 15 seconds, plus the DNS lookup, which has no limit.
 *
 * On success fills *out_token without freeing what it held. On failure leaves
 * it untouched; zerobus_error_is_retryable tells whether a retry may succeed.
 */
ZEROBUS_API zerobus_status_t ZEROBUS_CALL zerobus_get_token(
    zerobus_string_view_t workspace_url, zerobus_string_view_t table_name,
    zerobus_string_view_t client_id, zerobus_string_view_t client_secret,
    zerobus_string_view_t workspace_id, zerobus_oauth_token_t *out_token,
    zerobus_error_t **out_error);

/* Zeroes and frees the access token. Accepts NULL and a freed token. */
ZEROBUS_API void ZEROBUS_CALL
zerobus_oauth_token_free(zerobus_oauth_token_t *token);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* ZEROBUS_OAUTH_H */
