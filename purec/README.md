# Zerobus Pure C SDK

A C client for Zerobus that doesn't use the Rust core. It is under early development and not released yet: the API may change before 1.0.

## OAuth tokens for other clients

`zerobus_get_token` (in `zerobus/oauth.h`) mints the same table-scoped OAuth token the SDK uses for its streams, with its expiry in Unix epoch milliseconds (0 if the server reported none). Use it to authenticate clients of Zerobus' other [API protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols), such as REST, OpenTelemetry, MQTT, or Kafka. It doesn't cache: every call mints a new token, so call it from the client's refresh hook. It blocks for up to 15 seconds, plus the DNS lookup, which has no limit.

For example, a [librdkafka](https://github.com/confluentinc/librdkafka) producer writing to Zerobus' [Kafka-compatible endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-kafka) can authenticate with SASL/OAUTHBEARER:

```c
/* Register with rd_kafka_conf_set_oauthbearer_token_refresh_cb(conf, refresh_token),
 * and set sasl.mechanism=OAUTHBEARER. */
static void refresh_token(rd_kafka_t *rk, const char *config, void *opaque)
{
    zerobus_oauth_token_t token = {0};
    zerobus_error_t *error = NULL;
    zerobus_status_t status = zerobus_get_token(
        zerobus_string_view(workspace_url), zerobus_string_view(table_name),
        zerobus_string_view(client_id), zerobus_string_view(client_secret),
        zerobus_string_view(workspace_id), &token, &error);
    char errstr[512] = "Zerobus token request failed";
    /* librdkafka rejects a missing (0) expiry. */
    if (status != ZEROBUS_STATUS_OK ||
        rd_kafka_oauthbearer_set_token(rk, token.access_token, (int64_t)token.expires_at_unix_ms,
                                       client_id, NULL, 0, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR) {
        rd_kafka_oauthbearer_set_token_failure(rk, errstr);
    }
    zerobus_error_free(error);
    zerobus_oauth_token_free(&token);
}
```

See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id) for the workspace URL and workspace ID, and the Zerobus Kafka documentation linked above for the rest of the producer setup.
