/* Unit tests for the stream builder and stream handle (stream.c), against
 * an in-process Zerobus service. */
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "fake_zerobus.h"
#include "internal/common/utils.h"
#include "internal/platform/concurrency.h"
#include "stream.h"
#include "test_common.h"

/* ---- helpers ----------------------------------------------------------- */

/* The service with default options that most tests use, started by main. */
static fake_zerobus_t *server;

/* Build an SDK that connects to service. Caller frees it. */
static zerobus_sdk_t *make_sdk_for(const fake_zerobus_t *service)
{
    char endpoint[64], uc_endpoint[64];
    snprintf(endpoint, sizeof(endpoint), "http://127.0.0.1:%u",
             (unsigned)fake_zerobus_port(service));
    snprintf(uc_endpoint, sizeof(uc_endpoint), "http://127.0.0.1:%u",
             (unsigned)fake_zerobus_token_port(service));
    zerobus_sdk_builder_t *b = NULL;
    zerobus_sdk_builder_new(&b, NULL);
    zerobus_sdk_builder_set_endpoint(b, sv(endpoint), NULL);
    zerobus_sdk_builder_set_unity_catalog_endpoint(b, sv(uc_endpoint), NULL);
    zerobus_sdk_t *sdk = NULL;
    zerobus_sdk_builder_build(b, &sdk, NULL);
    zerobus_sdk_builder_free(b);
    return sdk;
}

/* Build a valid SDK for the stream tests. Caller frees it. */
static zerobus_sdk_t *make_sdk(void)
{
    return make_sdk_for(server);
}

/* Build a valid stream for the ingest/flush/close tests. Caller frees the
 * stream and the SDK passed in. */
static zerobus_stream_t *make_stream(zerobus_sdk_t *sdk)
{
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_builder_new(sdk, &stb, NULL);
    zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL);
    zerobus_stream_builder_set_oauth(stb, sv("client-id"), sv("client-secret"),
                                     NULL);
    zerobus_stream_t *stream = NULL;
    zerobus_stream_builder_build(stb, &stream, NULL);
    zerobus_stream_builder_free(stb);
    return stream;
}

static zerobus_status_t no_headers(void *user_data, zerobus_headers_t *headers)
{
    (void)user_data;
    (void)headers;
    return ZEROBUS_STATUS_OK;
}

static void count_destroy(void *user_data)
{
    ++*(int *)user_data;
}

/* Create a provider that counts its destroy calls in *destroys. */
static zerobus_headers_provider_t *make_provider(int *destroys)
{
    zerobus_headers_provider_t *provider = NULL;
    zerobus_headers_provider_new(no_headers, count_destroy, destroys, &provider,
                                 NULL);
    return provider;
}

/* Each build opens a connection, so the build loops run fewer times. */
enum { WORKERS = 5, ITERATIONS = 1000, BUILDS = 20 };

/* Hold workers until setup is complete or cleanup releases them. */
struct start_gate {
    zb_mutex_t mutex;
    zb_cond_t changed;
    bool mutex_initialized;
    bool changed_initialized;
    bool open;
};

/* Synchronization failure must not leave workers using freed test state. */
static void must_sync(zerobus_status_t status)
{
    if (status != ZEROBUS_STATUS_OK) {
        fprintf(stderr, "Worker synchronization failed (status %u).\n",
                (unsigned int)status);
        abort();
    }
}

/* Wait until the test opens the gate, allowing this worker to proceed. */
static void await_start(struct start_gate *gate)
{
    must_sync(zb_mutex_lock(&gate->mutex));
    while (!gate->open) {
        must_sync(zb_cond_wait(&gate->changed, &gate->mutex));
    }
    must_sync(zb_mutex_unlock(&gate->mutex));
}

/* Release and join all started workers, including partially completed setup. */
static void finish_workers(struct start_gate *gate, zb_thread_t *threads,
                           unsigned int created)
{
    if (gate->changed_initialized) {
        must_sync(zb_mutex_lock(&gate->mutex));
        gate->open = true;
        must_sync(zb_cond_broadcast(&gate->changed));
        must_sync(zb_mutex_unlock(&gate->mutex));
    }
    for (unsigned int i = 0; i < created; i++) {
        must_sync(zb_thread_join(&threads[i], NULL));
    }
    if (gate->changed_initialized) {
        CHECK_OK(zb_cond_destroy(&gate->changed));
    }
    if (gate->mutex_initialized) {
        CHECK_OK(zb_mutex_destroy(&gate->mutex));
    }
}

/* Each worker owns a separate builder retaining the same SDK. */
struct ownership_context {
    struct start_gate *gate;
    zerobus_stream_builder_t *builder;
    zerobus_status_t status;
    unsigned int completed;
};

/* Acquire and release stream references while other workers do the same. */
static void *build_and_free_streams(void *arg)
{
    struct ownership_context *context = (struct ownership_context *)arg;
    await_start(context->gate);
    for (unsigned int i = 0; i < BUILDS; i++) {
        zerobus_stream_t *stream = NULL;
        context->status =
            zerobus_stream_builder_build(context->builder, &stream, NULL);
        if (context->status != ZEROBUS_STATUS_OK) {
            break;
        }
        zerobus_stream_free(stream);
        context->completed++;
    }
    zerobus_stream_builder_free(context->builder);
    context->builder = NULL;
    return NULL;
}

/* Give concurrent stream callers independent output and result storage. */
struct stream_context {
    struct start_gate *gate;
    zerobus_stream_t *stream;
    enum { CALL_INGEST, CALL_FLUSH, CALL_CLOSE } operation;
    unsigned int completed;
    zerobus_status_t unexpected_status;
};

/* Accept either side of a racing close, and require every close to succeed. */
static void *call_stream(void *arg)
{
    struct stream_context *context = (struct stream_context *)arg;
    await_start(context->gate);
    for (unsigned int i = 0; i < ITERATIONS; i++) {
        zerobus_error_t *err = NULL;
        zerobus_offset_t offset = -1;
        zerobus_status_t status;
        if (context->operation == CALL_INGEST) {
            status = zerobus_stream_ingest_json_record(context->stream,
                                                       sv("{}"), &offset, &err);
        } else if (context->operation == CALL_FLUSH) {
            status = zerobus_stream_flush(context->stream, &err);
        } else {
            status = zerobus_stream_close(context->stream, &err);
        }
        zerobus_error_free(err);
        bool expected = context->operation == CALL_CLOSE
                            ? status == ZEROBUS_STATUS_OK
                            : status == ZEROBUS_STATUS_OK ||
                                  status == ZEROBUS_STATUS_FAILED_PRECONDITION;
        if (!expected) {
            context->unexpected_status = status;
            break;
        }
        context->completed++;
    }
    return NULL;
}

/* ---- tests ------------------------------------------------------------- */

/* Unit tests for zb_first_open_retries, the retry count before a stream is
 * established. These are pure configuration checks, without a server. */
static zb_stream_config_t make_config(bool recovery, uint32_t recovery_retries,
                                      bool has_create, uint32_t create)
{
    zb_stream_config_t config = zb_stream_config_default;
    config.recovery = recovery;
    config.recovery_retries = recovery_retries;
    config.has_create_retries = has_create;
    config.create_retries = create;
    return config;
}

/* The defaults: recovery on, 4 recovery retries, create retries unset. */
static void test_default_is_recovery_retries(void)
{
    CHECK_EQ_INT(zb_first_open_retries(&zb_stream_config_default), 4);
}

/* Unset create retries follow recovery, as before the option existed. */
static void test_unset_follows_recovery(void)
{
    zb_stream_config_t on = make_config(true, 4, false, 0);
    zb_stream_config_t on_zero = make_config(true, 0, false, 0);
    zb_stream_config_t off = make_config(false, 4, false, 0);
    CHECK_EQ_INT(zb_first_open_retries(&on), 4);
    CHECK_EQ_INT(zb_first_open_retries(&on_zero), 0);
    CHECK_EQ_INT(zb_first_open_retries(&off), 0);
}

/* A set create retries count applies whatever recovery and recovery_retries
 * are: 0 with recovery on and with recovery off, and 5 with recovery_retries
 * 0 and recovery on, which must not fall back to recovery_retries. */
static void test_set_overrides_recovery(void)
{
    zb_stream_config_t on_zero = make_config(true, 4, true, 0);
    zb_stream_config_t on_three = make_config(true, 1, true, 3);
    zb_stream_config_t on_five_zero_recovery = make_config(true, 0, true, 5);
    zb_stream_config_t off_two = make_config(false, 4, true, 2);
    zb_stream_config_t off_zero = make_config(false, 4, true, 0);
    CHECK_EQ_INT(zb_first_open_retries(&on_zero), 0);
    CHECK_EQ_INT(zb_first_open_retries(&on_three), 3);
    CHECK_EQ_INT(zb_first_open_retries(&on_five_zero_recovery), 5);
    CHECK_EQ_INT(zb_first_open_retries(&off_two), 2);
    CHECK_EQ_INT(zb_first_open_retries(&off_zero), 0);
}

static void test_stream_builder_validation(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    CHECK(sdk != NULL);

    zerobus_error_t *err = NULL;

    /* NULL sdk. */
    zerobus_stream_builder_t *stb = NULL;
    CHECK_EQ_INT(zerobus_stream_builder_new(NULL, &stb, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    CHECK_OK(zerobus_stream_builder_new(sdk, &stb, &err));
    CHECK(stb != NULL);

    /* Empty table. */
    CHECK_EQ_INT(zerobus_stream_builder_set_table(
                     stb, (zerobus_string_view_t){NULL, 0}, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    /* Not fully qualified (catalog.schema.table). */
    CHECK_EQ_INT(
        zerobus_stream_builder_set_table(stb, sv("schema.table"), &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    /* Not a header value: a control character, or a non-ASCII one. */
    static const char *const unsendable[] = {"cat.sch.t\nx",
                                             "cat.sch.t\xc3\xa9"};
    for (size_t i = 0; i < sizeof(unsendable) / sizeof(unsendable[0]); ++i) {
        CHECK_EQ_INT(
            zerobus_stream_builder_set_table(stb, sv(unsendable[i]), &err),
            ZEROBUS_STATUS_INVALID_ARGUMENT);
        CHECK(err != NULL && zb_view_equals(zerobus_error_message(err),
                                            "table name must be printable "
                                            "ASCII"));
        zerobus_error_free(err);
        err = NULL;
    }

    /* Empty credentials. */
    CHECK_EQ_INT(
        zerobus_stream_builder_set_oauth(stb, sv(""), sv("secret"), &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    /* Build without a table set: fails before any network work. */
    zerobus_stream_t *stream = NULL;
    CHECK_EQ_INT(zerobus_stream_builder_build(stb, &stream, &err),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);
    CHECK(stream == NULL);
    zerobus_error_free(err);
    err = NULL;

    /* Table set but no credentials: fails before any network work. */
    zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL);
    CHECK_EQ_INT(zerobus_stream_builder_build(stb, &stream, &err),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);
    CHECK(stream == NULL);
    zerobus_error_free(err);
    err = NULL;

    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
}

/* NULL-builder setters and NULL out_stream. */
static void test_stream_builder_edges(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_error_t *err = NULL;

    CHECK_EQ_INT(zerobus_stream_builder_set_table(NULL, sv("c.s.t"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(
        zerobus_stream_builder_set_oauth(NULL, sv("id"), sv("secret"), &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_builder_new(sdk, &stb, NULL);

    /* NULL out_stream. */
    zerobus_stream_builder_set_table(stb, sv("c.s.t"), NULL);
    CHECK_EQ_INT(zerobus_stream_builder_build(stb, NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);

    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
}

/* set_oauth is transactional: a second valid call replaces (and frees) the
 * previous credentials, and a rejected call leaves them in place. */
static void test_stream_oauth_transactional(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_builder_new(sdk, &stb, NULL);
    zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL);

    /* A second valid set_oauth replaces (and frees) the first. */
    CHECK_OK(
        zerobus_stream_builder_set_oauth(stb, sv("id1"), sv("sec1"), NULL));
    CHECK_OK(
        zerobus_stream_builder_set_oauth(stb, sv("id2"), sv("sec2"), NULL));

    /* A rejected set_oauth must not clobber the credentials already set. */
    CHECK_EQ_INT(
        zerobus_stream_builder_set_oauth(stb, sv(""), sv("sec3"), NULL),
        ZEROBUS_STATUS_INVALID_ARGUMENT);

    /* Build still succeeds using the credentials set before the failed call. */
    zerobus_stream_t *stream = NULL;
    CHECK_OK(zerobus_stream_builder_build(stb, &stream, NULL));
    CHECK(stream != NULL);

    zerobus_stream_free(stream);
    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
}

/* Every option setter accepts a value, max in-flight requests is bounded, and
 * the size limit carries over to the built stream. */
static void test_stream_options(void)
{
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;

    sdk = make_sdk();
    REQUIRE_OK(zerobus_stream_builder_new(sdk, &stb, NULL));
    REQUIRE_OK(zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL));
    REQUIRE_OK(
        zerobus_stream_builder_set_oauth(stb, sv("id"), sv("secret"), NULL));

    CHECK_OK(zerobus_stream_builder_set_max_inflight_requests(
        stb, (size_t)1 << 24, NULL));
    CHECK_OK(
        zerobus_stream_builder_set_max_inflight_requests(stb, 1000000, NULL));
    CHECK_OK(zerobus_stream_builder_set_max_inflight_requests(stb, 1, NULL));
    CHECK_OK(zerobus_stream_builder_set_recovery(stb, false, NULL));
    CHECK_OK(zerobus_stream_builder_set_recovery_timeout_ms(stb, 1, NULL));
    CHECK_OK(zerobus_stream_builder_set_recovery_backoff_ms(stb, 1, NULL));
    CHECK_OK(zerobus_stream_builder_set_recovery_retries(stb, 1, NULL));
    CHECK_OK(
        zerobus_stream_builder_set_server_lack_of_ack_timeout_ms(stb, 1, NULL));
    CHECK_OK(zerobus_stream_builder_set_flush_timeout_ms(stb, 1, NULL));
    CHECK_OK(zerobus_stream_builder_set_stream_paused_max_wait_time_ms(stb, 0,
                                                                       NULL));
    CHECK_OK(zerobus_stream_builder_set_max_ingest_payload_bytes(stb, 4, NULL));
    /* Room for the build to connect and the test to ingest. */
    CHECK_OK(zerobus_stream_builder_set_recovery_timeout_ms(stb, 10000, NULL));
    CHECK_OK(zerobus_stream_builder_set_flush_timeout_ms(stb, 10000, NULL));
    CHECK_OK(zerobus_stream_builder_set_server_lack_of_ack_timeout_ms(
        stb, 10000, NULL));

    /* Outside 1 to 2^24. */
    static const size_t bad_inflight[] = {0, ((size_t)1 << 24) + 1};
    for (size_t i = 0; i < sizeof(bad_inflight) / sizeof(bad_inflight[0]);
         ++i) {
        CHECK_EQ_INT(zerobus_stream_builder_set_max_inflight_requests(
                         stb, bad_inflight[i], &err),
                     ZEROBUS_STATUS_INVALID_ARGUMENT);
        CHECK(err != NULL);
        zerobus_error_free(err);
        err = NULL;
    }

    CHECK_EQ_INT(
        zerobus_stream_builder_set_max_ingest_payload_bytes(stb, 0, NULL),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_stream_builder_set_max_ingest_payload_bytes(
                     stb, SIZE_MAX, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(
        zerobus_stream_builder_set_server_lack_of_ack_timeout_ms(stb, 0, NULL),
        ZEROBUS_STATUS_INVALID_ARGUMENT);

    REQUIRE_OK(zerobus_stream_builder_build(stb, &stream, NULL));
    CHECK_OK(zerobus_stream_ingest_json_record(stream, sv("abcd"), NULL, &err));
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_record(stream, sv("abcde"), NULL, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    /* The argument checks every option setter shares. */
    CHECK_EQ_INT(
        zerobus_stream_builder_set_max_inflight_requests(NULL, 4, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    REQUIRE(err != NULL);
    const zerobus_error_t *seeded = err;
    CHECK_EQ_INT(
        zerobus_stream_builder_set_max_ingest_payload_bytes(stb, 1, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(
        zerobus_stream_builder_set_server_lack_of_ack_timeout_ms(stb, 1, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err == seeded);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_stream_free(stream);
    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
}
/* A headers provider replaces OAuth credentials, and set_oauth replaces it. */
static void test_stream_headers_provider(void)
{
    int destroys = 0;
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_headers_provider_t *provider = make_provider(&destroys);
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    REQUIRE(sdk != NULL && provider != NULL);
    REQUIRE_OK(zerobus_stream_builder_new(sdk, &stb, NULL));
    REQUIRE_OK(zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL));

    CHECK_EQ_INT(
        zerobus_stream_builder_set_headers_provider(NULL, provider, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);
    CHECK_EQ_INT(zerobus_stream_builder_set_headers_provider(stb, NULL, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);

    CHECK_OK(
        zerobus_stream_builder_set_oauth(stb, sv("id"), sv("secret"), NULL));
    CHECK_OK(zerobus_stream_builder_set_headers_provider(stb, provider, NULL));
    CHECK_OK(zerobus_stream_builder_build(stb, &stream, NULL));
    zerobus_stream_free(stream);
    stream = NULL;
    CHECK_OK(
        zerobus_stream_builder_set_oauth(stb, sv("id"), sv("secret"), NULL));
    CHECK_OK(zerobus_stream_builder_build(stb, &stream, NULL));

    /* set_oauth released the builder's reference. */
    zerobus_headers_provider_free(provider);
    provider = NULL;
    CHECK_EQ_INT(destroys, 1);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_stream_free(stream);
    zerobus_stream_builder_free(stb);
    zerobus_headers_provider_free(provider);
    zerobus_sdk_free(sdk);
}

/* The builder and each stream keep the provider alive until they are freed. */
static void test_stream_retains_headers_provider(void)
{
    int destroys = 0;
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_headers_provider_t *provider = make_provider(&destroys);
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_t *first = NULL;
    zerobus_stream_t *second = NULL;
    REQUIRE(sdk != NULL && provider != NULL);
    REQUIRE_OK(zerobus_stream_builder_new(sdk, &stb, NULL));
    REQUIRE_OK(zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL));
    /* Setting the same provider again keeps one builder reference. */
    REQUIRE_OK(
        zerobus_stream_builder_set_headers_provider(stb, provider, NULL));
    REQUIRE_OK(
        zerobus_stream_builder_set_headers_provider(stb, provider, NULL));
    zerobus_headers_provider_free(provider);
    provider = NULL;

    REQUIRE_OK(zerobus_stream_builder_build(stb, &first, NULL));
    REQUIRE_OK(zerobus_stream_builder_build(stb, &second, NULL));
    zerobus_stream_builder_free(stb);
    stb = NULL;
    zerobus_stream_free(first);
    first = NULL;
    CHECK_EQ_INT(destroys, 0);
    zerobus_stream_free(second);
    second = NULL;
    CHECK_EQ_INT(destroys, 1);

zb_cleanup:
    zerobus_stream_free(second);
    zerobus_stream_free(first);
    zerobus_stream_builder_free(stb);
    zerobus_headers_provider_free(provider);
    zerobus_sdk_free(sdk);
}

static void test_ingest_validation(void)
{
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    char *buf = NULL;

    sdk = make_sdk();
    stream = make_stream(sdk);
    REQUIRE(stream != NULL);

    /* NULL stream. */
    CHECK_EQ_INT(zerobus_stream_ingest_json_record(NULL, sv("{}"), NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    /* Empty record. */
    CHECK_EQ_INT(zerobus_stream_ingest_json_record(
                     stream, (zerobus_string_view_t){NULL, 0}, NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    CHECK_OK(
        zerobus_stream_ingest_json_record(stream, sv("record"), NULL, &err));
    CHECK(err == NULL);
    CHECK_OK(zerobus_stream_ingest_json_record(
        stream, sv("{\"id\":1,\"m\":\"hi\"}"), NULL, &err));
    CHECK(err == NULL);

    /* Valid multibyte UTF-8 and an escaped NUL pass text validation. */
    CHECK_OK(zerobus_stream_ingest_json_record(
        stream, sv("{\"k\":\"\xe2\x82\xac\"}"), NULL, &err));
    CHECK(err == NULL);
    CHECK_OK(zerobus_stream_ingest_json_record(
        stream, sv("{\"k\":\"\\u0000\"}"), NULL, &err));
    CHECK(err == NULL);

    static const char raw_nul[] = {'{', '\0', '}'};
    static const zerobus_string_view_t invalid[] = {
        {"{\"k\":\"\xff\"}", 9},
        {"\xe2\x82", 2},
        {raw_nul, sizeof(raw_nul)},
    };
    for (size_t i = 0; i < sizeof(invalid) / sizeof(invalid[0]); ++i) {
        CHECK_EQ_INT(
            zerobus_stream_ingest_json_record(stream, invalid[i], NULL, &err),
            ZEROBUS_STATUS_INVALID_ARGUMENT);
        zerobus_error_free(err);
        err = NULL;
    }

    /* A record past the size ceiling is refused by the size gate. */
    size_t big = 11u * 1024u * 1024u;
    buf = (char *)malloc(big);
    REQUIRE(buf != NULL);
    memset(buf, 'a', big);
    CHECK_EQ_INT(zerobus_stream_ingest_json_record(
                     stream, (zerobus_string_view_t){buf, big}, NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);

zb_cleanup:
    zerobus_error_free(err);
    free(buf);
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
}

static void test_flush_close_idempotent(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_stream_t *stream = make_stream(sdk);
    CHECK(stream != NULL);

    zerobus_error_t *err = NULL;

    /* NULL stream. */
    CHECK_EQ_INT(zerobus_stream_flush(NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(zerobus_stream_close(NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    CHECK_OK(zerobus_stream_flush(stream, &err));
    CHECK_OK(zerobus_stream_close(stream, &err));
    /* Idempotent: a second close still succeeds. */
    CHECK_OK(zerobus_stream_close(stream, &err));
    CHECK(err == NULL);

    /* After close, ingest is rejected with FAILED_PRECONDITION. */
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_record(stream, sv("{\"id\":2}"), NULL, &err),
        ZEROBUS_STATUS_FAILED_PRECONDITION);
    zerobus_error_free(err);
    err = NULL;

    /* Even a malformed record: the closed check precedes record validation. */
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_record(stream, sv("{not json"), NULL, &err),
        ZEROBUS_STATUS_FAILED_PRECONDITION);
    zerobus_error_free(err);

    /* Flush after close is rejected, like ingest. */
    CHECK_EQ_INT(zerobus_stream_flush(stream, NULL),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);

    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
}

/* Every stream-side *_free accepts NULL. */
static void test_stream_free_null_safe(void)
{
    zerobus_stream_builder_free(NULL);
    zerobus_stream_free(NULL);
    CHECK(1);
}

static void test_stream_builder_retains_sdk(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_stream_builder_t *builder = NULL;
    zerobus_stream_t *first = NULL;
    zerobus_stream_t *second = NULL;

    REQUIRE_OK(zerobus_stream_builder_new(sdk, &builder, NULL));
    zerobus_sdk_free(sdk);
    sdk = NULL;
    CHECK_EQ_INT(zerobus_stream_builder_build(builder, &first, NULL),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);
    CHECK(first == NULL);
    REQUIRE_OK(zerobus_stream_builder_set_table(builder, sv("c.s.t"), NULL));
    REQUIRE_OK(zerobus_stream_builder_set_oauth(builder, sv("id"), sv("secret"),
                                                NULL));
    REQUIRE_OK(zerobus_stream_builder_build(builder, &first, NULL));
    REQUIRE_OK(zerobus_stream_builder_build(builder, &second, NULL));

    zerobus_stream_free(first);
    first = NULL;
    zerobus_stream_builder_free(builder);
    builder = NULL;
    CHECK_OK(zerobus_stream_flush(second, NULL));
    CHECK_OK(zerobus_stream_close(second, NULL));

zb_cleanup:
    zerobus_stream_free(second);
    zerobus_stream_free(first);
    zerobus_stream_builder_free(builder);
    zerobus_sdk_free(sdk);
}

static void test_stream_retains_sdk(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_stream_t *stream = make_stream(sdk);
    CHECK(stream != NULL);

    zerobus_sdk_free(sdk);
    CHECK_OK(zerobus_stream_ingest_json_record(stream, sv("{}"), NULL, NULL));
    CHECK_OK(zerobus_stream_close(stream, NULL));
    zerobus_stream_free(stream);
}

static void test_concurrent_sdk_child_ownership(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    struct start_gate gate = {0};
    struct ownership_context contexts[WORKERS] = {0};
    zb_thread_t threads[WORKERS];
    unsigned int created = 0;

    REQUIRE_OK(zb_mutex_init(&gate.mutex));
    gate.mutex_initialized = true;
    REQUIRE_OK(zb_cond_init(&gate.changed));
    gate.changed_initialized = true;
    for (unsigned int i = 0; i < WORKERS; i++) {
        contexts[i].gate = &gate;
        REQUIRE_OK(zerobus_stream_builder_new(sdk, &contexts[i].builder, NULL));
        REQUIRE_OK(zerobus_stream_builder_set_table(contexts[i].builder,
                                                    sv("c.s.t"), NULL));
        REQUIRE_OK(zerobus_stream_builder_set_oauth(
            contexts[i].builder, sv("id"), sv("secret"), NULL));
        /* Each of the many builds allocates a landing zone: keep it small. */
        REQUIRE_OK(zerobus_stream_builder_set_max_inflight_requests(
            contexts[i].builder, 4, NULL));
        REQUIRE_OK(zb_thread_create(&threads[i], build_and_free_streams,
                                    &contexts[i]));
        created++;
    }
    zerobus_sdk_free(sdk);
    sdk = NULL;

zb_cleanup:
    finish_workers(&gate, threads, created);
    for (unsigned int i = 0; i < created; i++) {
        CHECK_OK(contexts[i].status);
        CHECK_EQ_INT(contexts[i].completed, BUILDS);
    }
    for (unsigned int i = 0; i < WORKERS; i++) {
        zerobus_stream_builder_free(contexts[i].builder);
    }
    zerobus_sdk_free(sdk);
}

static void test_concurrent_ingest_flush_close(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_stream_t *stream = make_stream(sdk);
    struct start_gate gate = {0};
    struct stream_context contexts[WORKERS] = {0};
    zb_thread_t threads[WORKERS];
    unsigned int created = 0;

    REQUIRE(stream != NULL);
    REQUIRE_OK(zb_mutex_init(&gate.mutex));
    gate.mutex_initialized = true;
    REQUIRE_OK(zb_cond_init(&gate.changed));
    gate.changed_initialized = true;
    for (unsigned int i = 0; i < WORKERS; i++) {
        contexts[i].gate = &gate;
        contexts[i].stream = stream;
        contexts[i].operation = i == 0   ? CALL_FLUSH
                                : i == 1 ? CALL_CLOSE
                                         : CALL_INGEST;
        REQUIRE_OK(zb_thread_create(&threads[i], call_stream, &contexts[i]));
        created++;
    }

zb_cleanup:
    finish_workers(&gate, threads, created);
    for (unsigned int i = 0; i < created; i++) {
        CHECK_OK(contexts[i].unexpected_status);
        CHECK_EQ_INT(contexts[i].completed, ITERATIONS);
    }
    if (created == WORKERS) {
        CHECK_EQ_INT(
            zerobus_stream_ingest_json_record(stream, sv("{}"), NULL, NULL),
            ZEROBUS_STATUS_FAILED_PRECONDITION);
        CHECK_EQ_INT(zerobus_stream_flush(stream, NULL),
                     ZEROBUS_STATUS_FAILED_PRECONDITION);
        CHECK_OK(zerobus_stream_close(stream, NULL));
    }
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
}

/* A non-NULL *out_error on entry is refused at every entry point, and the
 * existing error is left untouched (not overwritten, freed, or replaced). */
static void test_stream_out_error_must_be_null(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_stream_t *stream = make_stream(sdk);

    zerobus_error_t *err = NULL;
    /* Seed a live error through a genuine failure. */
    zerobus_stream_builder_t *stb = NULL;
    CHECK_EQ_INT(zerobus_stream_builder_new(NULL, &stb, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);
    const zerobus_error_t *seeded = err;

    /* The guard runs first, so the other arguments do not matter. */
    zerobus_stream_t *st = NULL;
    CHECK_EQ_INT(zerobus_stream_builder_new(sdk, &stb, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_stream_builder_set_table(stb, sv("c.s.t"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(
        zerobus_stream_builder_set_oauth(stb, sv("id"), sv("secret"), &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_stream_builder_set_headers_provider(stb, NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_stream_builder_build(stb, &st, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_record(stream, sv("{\"id\":1}"), NULL, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_records(stream, NULL, 0, NULL, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_stream_wait_for_offset(stream, 0, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_stream_flush(stream, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_stream_close(stream, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);

    CHECK(err == seeded); /* same object: untouched */
    CHECK(stb == NULL);
    CHECK(st == NULL);
    zerobus_error_free(err);

    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
}

/* The realloc-style out-handle contract: a failed call leaves the caller's
 * out-handle untouched — the handle is written only on success. */
static void test_stream_out_handle_untouched_on_failure(void)
{
    zerobus_sdk_t *sdk = make_sdk();

    /* A sentinel we never dereference: any non-NULL value distinct from a real
     * handle works, so point it at a local object. */
    int marker;
    zerobus_stream_builder_t *const builder_sentinel =
        (zerobus_stream_builder_t *)&marker;
    zerobus_stream_t *const stream_sentinel = (zerobus_stream_t *)&marker;

    /* builder_new rejected for a NULL sdk: out_builder is not touched. */
    zerobus_error_t *err = NULL;
    zerobus_stream_builder_t *stb = builder_sentinel;
    CHECK_EQ_INT(zerobus_stream_builder_new(NULL, &stb, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(stb == builder_sentinel);
    zerobus_error_free(err);
    err = NULL;

    /* A real builder with nothing set: build fails the precondition and must
     * not touch out_stream. */
    stb = NULL;
    REQUIRE_OK(zerobus_stream_builder_new(sdk, &stb, NULL));
    zerobus_stream_t *stream = stream_sentinel;
    CHECK_EQ_INT(zerobus_stream_builder_build(stb, &stream, &err),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);
    CHECK(stream == stream_sentinel);
    zerobus_error_free(err);
    err = NULL;

    /* build rejected for a NULL builder: out_stream still untouched. */
    stream = stream_sentinel;
    CHECK_EQ_INT(zerobus_stream_builder_build(NULL, &stream, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(stream == stream_sentinel);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
}

/* ---- delivery ---------------------------------------------------------- */

/* Authenticates stb with a provider that sends no headers, which the fake
 * service accepts. */
static zerobus_status_t set_empty_provider(zerobus_stream_builder_t *stb)
{
    zerobus_headers_provider_t *provider = NULL;
    zerobus_status_t status =
        zerobus_static_headers_provider_new(NULL, NULL, 0, &provider, NULL);
    if (status == ZEROBUS_STATUS_OK) {
        status =
            zerobus_stream_builder_set_headers_provider(stb, provider, NULL);
    }
    zerobus_headers_provider_free(provider);
    return status;
}

/* Builds a stream to cat.sch.tbl that retries quickly. With oauth it
 * authenticates with client credentials, otherwise with set_empty_provider. */
static zerobus_stream_t *make_fast_stream(zerobus_sdk_t *sdk, bool recovery,
                                          bool oauth,
                                          zerobus_status_t *out_status)
{
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_stream_builder_new(sdk, &stb, NULL);
    zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL);
    zerobus_stream_builder_set_recovery(stb, recovery, NULL);
    zerobus_stream_builder_set_recovery_backoff_ms(stb, 1, NULL);
    zerobus_stream_builder_set_recovery_retries(stb, 2, NULL);
    if (oauth) {
        zerobus_stream_builder_set_oauth(stb, sv("id"), sv("secret"), NULL);
    } else {
        set_empty_provider(stb);
    }
    zerobus_error_t *err = NULL;
    int marker;
    zerobus_stream_t *const sentinel = (zerobus_stream_t *)&marker;
    stream = sentinel;
    zerobus_status_t status = zerobus_stream_builder_build(stb, &stream, &err);
    /* A failed open says why, and leaves the handle untouched. */
    CHECK(status == ZEROBUS_STATUS_OK ? err == NULL && stream != sentinel
                                      : err != NULL && stream == sentinel);
    if (status != ZEROBUS_STATUS_OK) {
        stream = NULL;
    }
    zerobus_error_free(err);
    zerobus_stream_builder_free(stb);
    if (out_status != NULL) {
        *out_status = status;
    }
    return stream;
}

/* Ingests count records {"id":<first + i>}, checking each offset, and adds
 * them to *digest. Stops at the first failure and returns it. */
static zerobus_status_t ingest_ids(zerobus_stream_t *stream, unsigned first,
                                   unsigned count, uint64_t *digest)
{
    for (unsigned i = first; i < first + count; ++i) {
        char record[32];
        int len = snprintf(record, sizeof(record), "{\"id\":%u}", i);
        zerobus_offset_t offset = -1;
        zerobus_status_t status = zerobus_stream_ingest_json_record(
            stream, (zerobus_string_view_t){record, (size_t)len}, &offset,
            NULL);
        if (status != ZEROBUS_STATUS_OK) {
            return status;
        }
        CHECK_EQ_INT(offset, i);
        *digest = fake_zerobus_digest_add(*digest, record, (size_t)len);
    }
    return ZEROBUS_STATUS_OK;
}

/* Every record arrives once and in order, offsets count from 0, and flush
 * waits for cumulative acknowledgments that each cover several records. */
static void test_delivery(void)
{
    const fake_zerobus_options_t options = {.ack_every = 7};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    stream = make_fast_stream(sdk, true, false, NULL);
    REQUIRE(stream != NULL);

    CHECK_OK(zerobus_stream_flush(stream, NULL)); /* Nothing to wait for. */
    REQUIRE_OK(ingest_ids(stream, 0, 7 * 140, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_records(service), 7 * 140);
    CHECK(fake_zerobus_digest(service) == digest);
    REQUIRE_OK(ingest_ids(stream, 7 * 140, 7, &digest));
    CHECK_OK(zerobus_stream_close(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_records(service), 7 * 141);
    CHECK(fake_zerobus_digest(service) == digest);
    CHECK_EQ_INT(fake_zerobus_calls(service), 1);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A call that fails is replaced, and the records it left unacknowledged are
 * sent again on the new call. */
static void test_recovery(void)
{
    const fake_zerobus_options_t options = {.fail_after = 100, .fail_calls = 1};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    stream = make_fast_stream(sdk, true, false, NULL);
    REQUIRE(stream != NULL);

    REQUIRE_OK(ingest_ids(stream, 0, 1000, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_OK(zerobus_stream_close(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_calls(service), 2);
    /* At least once: the one record the first call left unacknowledged arrived
     * twice, and the durable ones are every record once, in order. */
    CHECK_EQ_INT(fake_zerobus_records(service), 1001);
    CHECK(fake_zerobus_digest(service) == digest);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A healthy stream that the server ends again and again, with progress in
 * between, keeps recovering: each loss is a new run with a fresh budget, so
 * five losses don't exhaust the two retries of make_fast_stream. */
static void test_recovery_budget_resets_on_progress(void)
{
    const fake_zerobus_options_t options = {.fail_after = 100, .fail_calls = 5};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    stream = make_fast_stream(sdk, true, false, NULL);
    REQUIRE(stream != NULL);

    REQUIRE_OK(ingest_ids(stream, 0, 1000, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_OK(zerobus_stream_close(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_calls(service), 6);
    CHECK(fake_zerobus_digest(service) == digest);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Ingests count records {"id":<first + i>} as one batch, which must get
 * offset expected, and adds them to *digest. */
static zerobus_status_t ingest_batch(zerobus_stream_t *stream, unsigned first,
                                     unsigned count, zerobus_offset_t expected,
                                     uint64_t *digest)
{
    char (*text)[32] = calloc(count ? count : 1, sizeof(*text));
    zerobus_string_view_t *records =
        calloc(count ? count : 1, sizeof(*records));
    zerobus_status_t status = ZEROBUS_STATUS_OUT_OF_MEMORY;
    if (text != NULL && records != NULL) {
        for (unsigned i = 0; i < count; ++i) {
            int len =
                snprintf(text[i], sizeof(text[i]), "{\"id\":%u}", first + i);
            records[i] = (zerobus_string_view_t){text[i], (size_t)len};
        }
        zerobus_offset_t offset = -2;
        status = zerobus_stream_ingest_json_records(stream, records, count,
                                                    &offset, NULL);
        if (status == ZEROBUS_STATUS_OK) {
            CHECK_EQ_INT(offset, expected);
            for (unsigned i = 0; i < count; ++i) {
                *digest = fake_zerobus_digest_add(*digest, records[i].data,
                                                  records[i].len);
            }
        }
    }
    free(records);
    free(text);
    return status;
}

/* A batch takes one offset, its records arrive in order among single ones,
 * an empty batch takes none, and a batch of one is sent as a single record. */
static void test_batch_delivery(void)
{
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(NULL, &service));
    sdk = make_sdk_for(service);
    stream = make_fast_stream(sdk, true, false, NULL);
    REQUIRE(stream != NULL);

    REQUIRE_OK(ingest_ids(stream, 0, 1, &digest));
    REQUIRE_OK(ingest_batch(stream, 1, 3, 1, &digest));
    REQUIRE_OK(ingest_batch(stream, 4, 0, -1, &digest));
    REQUIRE_OK(ingest_batch(stream, 4, 1, 2, &digest));
    REQUIRE_OK(ingest_batch(stream, 5, 1000, 3, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_records(service), 1005);
    CHECK(fake_zerobus_digest(service) == digest);
    CHECK_OK(zerobus_stream_ingest_json_records(stream, NULL, 0, NULL, NULL));
    CHECK_OK(zerobus_stream_close(stream, NULL));

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* wait_for_offset returns once the server acknowledges the offset an ingest
 * returned, returns at once for an empty batch's -1, and refuses an offset no
 * ingest returned and a closed stream. */
static void test_wait_for_offset(void)
{
    const fake_zerobus_options_t options = {.ack_every = 4};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_offset_t offset = -1;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    stream = make_fast_stream(sdk, true, false, NULL);
    REQUIRE(stream != NULL);

    CHECK_EQ_INT(zerobus_stream_wait_for_offset(stream, 0, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    for (int i = 0; i < 8; ++i) {
        CHECK_OK(zerobus_stream_ingest_json_record(stream, sv("{\"id\":1}"),
                                                   &offset, NULL));
    }
    CHECK_EQ_INT(offset, 7);
    /* The server acknowledges every fourth record. */
    CHECK_OK(zerobus_stream_wait_for_offset(stream, 3, NULL));
    CHECK_OK(zerobus_stream_wait_for_offset(stream, offset, NULL));
    CHECK_EQ_INT(fake_zerobus_records(service), 8);
    CHECK_EQ_INT(zerobus_stream_wait_for_offset(stream, offset + 1, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_OK(zerobus_stream_wait_for_offset(stream, -1, NULL));
    CHECK_EQ_INT(zerobus_stream_wait_for_offset(stream, -2, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_OK(zerobus_stream_close(stream, NULL));
    CHECK_EQ_INT(zerobus_stream_wait_for_offset(stream, 0, NULL),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);
    CHECK_EQ_INT(zerobus_stream_wait_for_offset(NULL, 0, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A batch with an invalid record, or over the payload limit counting each
 * record's framing, admits nothing. */
static void test_batch_validation(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    zerobus_offset_t offset = -2;
    REQUIRE(sdk != NULL);
    REQUIRE_OK(zerobus_stream_builder_new(sdk, &stb, NULL));
    REQUIRE_OK(zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL));
    REQUIRE_OK(set_empty_provider(stb));
    REQUIRE_OK(
        zerobus_stream_builder_set_max_ingest_payload_bytes(stb, 13, NULL));
    REQUIRE_OK(zerobus_stream_builder_build(stb, &stream, NULL));

    /* In a batch of several, each record takes two bytes of framing more. */
    const zerobus_string_view_t fits[] = {sv("{\"a\":1}"), sv("{}")};
    const zerobus_string_view_t too_big[] = {sv("{\"a\":1}"), sv("{\"b\":2}")};
    const zerobus_string_view_t framing[] = {sv("{}"), sv("{}"), sv("{}"),
                                             sv("{}"), sv("{}"), sv("{}")};
    const zerobus_string_view_t one[] = {sv("{\"a\":\"12345\"}")};
    const zerobus_string_view_t invalid[] = {sv("{}"), {"\xff", 1}};
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_records(NULL, fits, 2, &offset, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_records(stream, NULL, 2, &offset, NULL),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_records(stream, too_big, 2, &offset, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);
    zerobus_error_free(err);
    err = NULL;
    /* 12 bytes of records, but 24 with their framing. */
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_records(stream, framing, 6, &offset, &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL && zb_view_equals(zerobus_error_message(err),
                                        "batch exceeds the 13-byte limit, "
                                        "counting each record's framing"));
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_records(stream, invalid, 2, &offset, NULL),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(offset, -2);
    /* Nothing was admitted, so the first good batch takes offset 0. A batch of
     * one goes out as a single record, without the framing. */
    CHECK_OK(
        zerobus_stream_ingest_json_records(stream, fits, 2, &offset, NULL));
    CHECK_EQ_INT(offset, 0);
    CHECK_OK(zerobus_stream_ingest_json_records(stream, one, 1, &offset, NULL));
    CHECK_EQ_INT(offset, 1);
    CHECK_OK(zerobus_stream_close(stream, NULL));
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_records(stream, fits, 0, &offset, NULL),
        ZEROBUS_STATUS_FAILED_PRECONDITION);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_stream_free(stream);
    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
}

/* Recovery resends unacknowledged batches whole. */
static void test_batch_recovery(void)
{
    const fake_zerobus_options_t options = {.fail_after = 55, .fail_calls = 1};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    stream = make_fast_stream(sdk, true, false, NULL);
    REQUIRE(stream != NULL);

    for (unsigned i = 0; i < 20; ++i) {
        REQUIRE_OK(ingest_batch(stream, i * 10, 10, i, &digest));
    }
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_OK(zerobus_stream_close(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_calls(service), 2);
    /* The batch the first call left unacknowledged arrived twice. */
    CHECK_EQ_INT(fake_zerobus_records(service), 210);
    CHECK(fake_zerobus_digest(service) == digest);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Without recovery the first failed call fails the stream for good. */
static void test_failure_without_recovery(void)
{
    const fake_zerobus_options_t options = {.fail_after = 10, .fail_calls = 1};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    stream = make_fast_stream(sdk, false, false, NULL);
    REQUIRE(stream != NULL);

    zerobus_status_t status = ingest_ids(stream, 0, 100, &digest);
    CHECK(status == ZEROBUS_STATUS_OK || status == ZEROBUS_STATUS_UNAVAILABLE);
    CHECK_EQ_INT(zerobus_stream_flush(stream, &err),
                 ZEROBUS_STATUS_UNAVAILABLE);
    CHECK(err != NULL);
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_record(stream, sv("{}"), NULL, NULL),
        ZEROBUS_STATUS_UNAVAILABLE);
    CHECK_EQ_INT(
        zerobus_stream_ingest_json_records(stream, NULL, 0, NULL, NULL),
        ZEROBUS_STATUS_UNAVAILABLE);
    CHECK_EQ_INT(zerobus_stream_close(stream, NULL),
                 ZEROBUS_STATUS_UNAVAILABLE);
    /* A later close reports the first one's failure. */
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(zerobus_stream_close(stream, &err),
                 ZEROBUS_STATUS_UNAVAILABLE);
    CHECK(err != NULL && zerobus_error_message(err).len != 0);
    CHECK_EQ_INT(fake_zerobus_calls(service), 1);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A refused open fails the build after the retries recovery allows, and a
 * refused credential is retried once. */
static void test_open_refused(void)
{
    static const struct {
        uint32_t grpc_status;
        zerobus_status_t status;
        unsigned calls;
    } cases[] = {
        {14, ZEROBUS_STATUS_UNAVAILABLE, 3},
        {7, ZEROBUS_STATUS_PERMISSION_DENIED, 2},
        {5, ZEROBUS_STATUS_NOT_FOUND, 1},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        const fake_zerobus_options_t options = {.refuse_status =
                                                    cases[i].grpc_status};
        fake_zerobus_t *service = NULL;
        zerobus_sdk_t *sdk = NULL;
        zerobus_status_t status = ZEROBUS_STATUS_OK;
        REQUIRE_OK(fake_zerobus_start(&options, &service));
        sdk = make_sdk_for(service);
        CHECK(make_fast_stream(sdk, true, false, &status) == NULL);
        CHECK_EQ_INT(status, cases[i].status);
        CHECK_EQ_INT(fake_zerobus_calls(service), cases[i].calls);
        zerobus_sdk_free(sdk);
        fake_zerobus_stop(service);
    }
zb_cleanup:
    return;
}

/* OAuth credentials get a token from Unity Catalog, which every call sends,
 * and a stream without them is refused. */
static void test_oauth(void)
{
    const fake_zerobus_options_t options = {.authorization =
                                                "Bearer fake-token"};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_status_t status = ZEROBUS_STATUS_OK;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);

    CHECK(make_fast_stream(sdk, true, false, &status) == NULL);
    CHECK_EQ_INT(status, ZEROBUS_STATUS_UNAUTHENTICATED);
    stream = make_fast_stream(sdk, true, true, NULL);
    REQUIRE(stream != NULL);
    REQUIRE_OK(ingest_ids(stream, 0, 10, &digest));
    CHECK_OK(zerobus_stream_close(stream, NULL));
    CHECK(fake_zerobus_digest(service) == digest);
    CHECK_EQ_INT(fake_zerobus_tokens(service), 1);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Without acknowledgments, flush, wait_for_offset and close stop at the flush
 * timeout. */
static void test_flush_timeout(void)
{
    const fake_zerobus_options_t options = {.ack_every = 1000};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    REQUIRE_OK(zerobus_stream_builder_new(sdk, &stb, NULL));
    REQUIRE_OK(zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL));
    REQUIRE_OK(set_empty_provider(stb));
    REQUIRE_OK(zerobus_stream_builder_set_flush_timeout_ms(stb, 50, NULL));
    REQUIRE_OK(zerobus_stream_builder_build(stb, &stream, NULL));
    REQUIRE_OK(zerobus_stream_ingest_json_record(stream, sv("{}"), NULL, NULL));

    CHECK_EQ_INT(zerobus_stream_flush(stream, &err),
                 ZEROBUS_STATUS_DEADLINE_EXCEEDED);
    CHECK(err != NULL);
    CHECK_EQ_INT(zerobus_stream_wait_for_offset(stream, 0, NULL),
                 ZEROBUS_STATUS_DEADLINE_EXCEEDED);
    /* A close whose flush times out aborts the stream. */
    CHECK_EQ_INT(zerobus_stream_close(stream, NULL),
                 ZEROBUS_STATUS_DEADLINE_EXCEEDED);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_stream_free(stream);
    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Records the server leaves unacknowledged for too long fail the stream. */
static void test_lack_of_ack(void)
{
    const fake_zerobus_options_t options = {.ack_every = 1000};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_t *stream = NULL;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    REQUIRE_OK(zerobus_stream_builder_new(sdk, &stb, NULL));
    REQUIRE_OK(zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL));
    REQUIRE_OK(set_empty_provider(stb));
    REQUIRE_OK(zerobus_stream_builder_set_recovery(stb, false, NULL));
    REQUIRE_OK(zerobus_stream_builder_set_server_lack_of_ack_timeout_ms(stb, 50,
                                                                        NULL));
    REQUIRE_OK(zerobus_stream_builder_build(stb, &stream, NULL));
    REQUIRE_OK(zerobus_stream_ingest_json_record(stream, sv("{}"), NULL, NULL));
    CHECK_EQ_INT(zerobus_stream_flush(stream, NULL),
                 ZEROBUS_STATUS_DEADLINE_EXCEEDED);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* ---- recovery and lifecycle ------------------------------------------- */

/* Sleeps for ms, waiting on a condition that nothing signals. */
static void sleep_ms(uint64_t ms)
{
    zb_mutex_t mutex;
    zb_cond_t cond;
    must_sync(zb_mutex_init(&mutex));
    must_sync(zb_cond_init(&cond));
    zb_deadline_t until = zb_deadline_after_ms(ms);
    must_sync(zb_mutex_lock(&mutex));
    while (!zb_deadline_expired(until)) {
        (void)zb_cond_wait_until(&cond, &mutex, until);
    }
    must_sync(zb_mutex_unlock(&mutex));
    must_sync(zb_cond_destroy(&cond));
    must_sync(zb_mutex_destroy(&mutex));
}

/* Stream options for build_stream. Zero keeps the builder's default, and a
 * NULL provider authenticates with set_empty_provider. has_retries sets
 * retries, which may be 0, and has_create_retries sets create_retries, which
 * may be 0 too. */
typedef struct {
    bool recovery;
    uint64_t backoff_ms;
    uint32_t retries;
    bool has_retries;
    bool has_create_retries;
    uint32_t create_retries;
    uint64_t recovery_timeout_ms;
    uint64_t ack_timeout_ms;
    uint64_t flush_timeout_ms;
    size_t max_inflight_requests;
    zerobus_headers_provider_t *provider;
} stream_options_t;

static zerobus_status_t build_stream(zerobus_sdk_t *sdk,
                                     const stream_options_t *o,
                                     zerobus_stream_t **out_stream,
                                     zerobus_error_t **out_error)
{
    zerobus_stream_builder_t *stb = NULL;
    zerobus_status_t status = zerobus_stream_builder_new(sdk, &stb, NULL);
    if (status != ZEROBUS_STATUS_OK) {
        return status;
    }
    zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL);
    zerobus_stream_builder_set_recovery(stb, o->recovery, NULL);
    if (o->backoff_ms) {
        zerobus_stream_builder_set_recovery_backoff_ms(stb, o->backoff_ms,
                                                       NULL);
    }
    if (o->has_retries || o->retries) {
        zerobus_stream_builder_set_recovery_retries(stb, o->retries, NULL);
    }
    if (o->has_create_retries) {
        zerobus_stream_builder_set_create_retries(stb, o->create_retries, NULL);
    }
    if (o->recovery_timeout_ms) {
        zerobus_stream_builder_set_recovery_timeout_ms(
            stb, o->recovery_timeout_ms, NULL);
    }
    if (o->ack_timeout_ms) {
        zerobus_stream_builder_set_server_lack_of_ack_timeout_ms(
            stb, o->ack_timeout_ms, NULL);
    }
    if (o->flush_timeout_ms) {
        zerobus_stream_builder_set_flush_timeout_ms(stb, o->flush_timeout_ms,
                                                    NULL);
    }
    if (o->max_inflight_requests) {
        zerobus_stream_builder_set_max_inflight_requests(
            stb, o->max_inflight_requests, NULL);
    }
    if (o->provider) {
        zerobus_stream_builder_set_headers_provider(stb, o->provider, NULL);
    } else {
        set_empty_provider(stb);
    }
    status = zerobus_stream_builder_build(stb, out_stream, out_error);
    zerobus_stream_builder_free(stb);
    return status;
}

/* A provider that sends no headers and counts its calls. get_headers returns
 * status, explaining a failure. */
typedef struct {
    zerobus_status_t status;
    atomic_int gets;
    atomic_int invalidates;
} counting_t;

static zerobus_status_t ZEROBUS_CALL counting_get(void *user_data,
                                                  zerobus_headers_t *headers)
{
    counting_t *counting = user_data;
    atomic_fetch_add(&counting->gets, 1);
    if (counting->status != ZEROBUS_STATUS_OK) {
        (void)zerobus_headers_set_error_message(
            headers, sv("token endpoint said 401"), NULL);
    }
    return counting->status;
}

static void ZEROBUS_CALL counting_invalidate(void *user_data)
{
    atomic_fetch_add(&((counting_t *)user_data)->invalidates, 1);
}

static zerobus_headers_provider_t *new_counting(counting_t *counting)
{
    zerobus_headers_provider_t *provider = NULL;
    if (zerobus_headers_provider_new(counting_get, NULL, counting, &provider,
                                     NULL) == ZEROBUS_STATUS_OK) {
        (void)zerobus_headers_provider_set_invalidate(
            provider, counting_invalidate, NULL);
    }
    return provider;
}

/* Builds a stream that must be refused, against a service with options, and
 * returns the calls the service got. *status is the build's status. */
static unsigned refused_build_calls(const fake_zerobus_options_t *options,
                                    const stream_options_t *o,
                                    zerobus_status_t *status)
{
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    unsigned calls = 0;
    *status = ZEROBUS_STATUS_OK;
    if (fake_zerobus_start(options, &service) != ZEROBUS_STATUS_OK) {
        CHECK(service != NULL);
        return 0;
    }
    sdk = make_sdk_for(service);
    *status = build_stream(sdk, o, &stream, &err);
    CHECK(*status != ZEROBUS_STATUS_OK);
    CHECK(stream == NULL && err != NULL);
    calls = fake_zerobus_calls(service);
    zerobus_error_free(err);
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
    return calls;
}

/* Create retries 0 fails a refused first open after one attempt, where
 * recovery alone would retry it twice. */
static void test_create_retries_zero_fails_open_at_once(void)
{
    const fake_zerobus_options_t options = {.refuse_status = 14};
    const stream_options_t o = {.recovery = true,
                                .backoff_ms = 1,
                                .retries = 2,
                                .has_create_retries = true,
                                .create_retries = 0};
    zerobus_status_t status = ZEROBUS_STATUS_OK;
    CHECK_EQ_INT(refused_build_calls(&options, &o, &status), 1);
    CHECK_EQ_INT(status, ZEROBUS_STATUS_UNAVAILABLE);
}

/* Create retries 0 limits only the first open: a stream that opened and was
 * then lost still gets recovery_retries + 1 reconnects. */
static void test_create_retries_zero_keeps_reconnects(void)
{
    const fake_zerobus_options_t options = {.fail_after = 1,
                                            .fail_calls = 1,
                                            .refuse_status = 14,
                                            .refuse_from = 2};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    const stream_options_t o = {.recovery = true,
                                .backoff_ms = 1,
                                .retries = 2,
                                .has_create_retries = true,
                                .create_retries = 0};
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));

    REQUIRE_OK(ingest_ids(stream, 0, 1, &digest));
    CHECK_EQ_INT(zerobus_stream_flush(stream, NULL),
                 ZEROBUS_STATUS_UNAVAILABLE);
    /* The first call, then 2 + 1 refused reconnects. */
    CHECK_EQ_INT(fake_zerobus_calls(service), 4);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Create retries 3 override recovery_retries 1 for the first open: a refused
 * open makes 3 + 1 calls. */
static void test_create_retries_override_recovery_retries(void)
{
    const fake_zerobus_options_t options = {.refuse_status = 14};
    const stream_options_t o = {.recovery = true,
                                .backoff_ms = 1,
                                .retries = 1,
                                .has_create_retries = true,
                                .create_retries = 3};
    zerobus_status_t status = ZEROBUS_STATUS_OK;
    CHECK_EQ_INT(refused_build_calls(&options, &o, &status), 4);
    CHECK_EQ_INT(status, ZEROBUS_STATUS_UNAVAILABLE);
}

/* With recovery off, set create retries still retry a refused first open:
 * 2 retries make 3 calls. */
static void test_create_retries_without_recovery_retry_open(void)
{
    const fake_zerobus_options_t options = {.refuse_status = 14};
    const stream_options_t o = {.recovery = false,
                                .backoff_ms = 1,
                                .has_create_retries = true,
                                .create_retries = 2};
    zerobus_status_t status = ZEROBUS_STATUS_OK;
    CHECK_EQ_INT(refused_build_calls(&options, &o, &status), 3);
    CHECK_EQ_INT(status, ZEROBUS_STATUS_UNAVAILABLE);
}

/* With recovery off, set create retries cover only the first open: a stream
 * that opened and was then lost does not reconnect. */
static void test_create_retries_without_recovery_no_reconnect(void)
{
    const fake_zerobus_options_t options = {.fail_after = 1, .fail_calls = 1};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    zerobus_status_t status = ZEROBUS_STATUS_OK;
    const stream_options_t o = {.recovery = false,
                                .backoff_ms = 1,
                                .has_create_retries = true,
                                .create_retries = 2};
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));

    /* The ingest may already see the failure, which the call ends with. */
    status = ingest_ids(stream, 0, 1, &digest);
    CHECK(status == ZEROBUS_STATUS_OK || status == ZEROBUS_STATUS_UNAVAILABLE);
    CHECK_EQ_INT(zerobus_stream_flush(stream, NULL),
                 ZEROBUS_STATUS_UNAVAILABLE);
    CHECK_EQ_INT(fake_zerobus_calls(service), 1);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* With recovery off and no create retries count, a refused first open is not
 * retried, for a transient status or a rejected credential. */
static void test_recovery_off_refused_open_fails_at_once(void)
{
    static const struct {
        uint32_t grpc_status;
        zerobus_status_t status;
    } cases[] = {
        {14, ZEROBUS_STATUS_UNAVAILABLE},
        {7, ZEROBUS_STATUS_PERMISSION_DENIED},
    };
    const stream_options_t o = {
        .recovery = false, .backoff_ms = 1, .retries = 2};
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        const fake_zerobus_options_t options = {.refuse_status =
                                                    cases[i].grpc_status};
        zerobus_status_t status = ZEROBUS_STATUS_OK;
        CHECK_EQ_INT(refused_build_calls(&options, &o, &status), 1);
        CHECK_EQ_INT(status, cases[i].status);
    }
}

/* The one credential retry of a refused first open follows the first-open
 * count. With create retries 0 it is not made; with recovery off and create
 * retries 2 it is, so a rejected credential makes 2 calls. */
static void test_create_retries_credential_retry(void)
{
    const fake_zerobus_options_t options = {.refuse_status = 7};
    const stream_options_t no_retry = {.recovery = true,
                                       .backoff_ms = 1,
                                       .retries = 2,
                                       .has_create_retries = true,
                                       .create_retries = 0};
    const stream_options_t one_retry = {.recovery = false,
                                        .backoff_ms = 1,
                                        .has_create_retries = true,
                                        .create_retries = 2};
    zerobus_status_t status = ZEROBUS_STATUS_OK;
    CHECK_EQ_INT(refused_build_calls(&options, &no_retry, &status), 1);
    CHECK_EQ_INT(status, ZEROBUS_STATUS_PERMISSION_DENIED);
    CHECK_EQ_INT(refused_build_calls(&options, &one_retry, &status), 2);
    CHECK_EQ_INT(status, ZEROBUS_STATUS_PERMISSION_DENIED);
}

/* A provider whose credential goes stale. Until its invalidate it sends
 * "Bearer stale", and after it "Bearer fresh". A fake service that requires
 * "Bearer fresh" rejects the first call and accepts the call after the
 * invalidate. */
typedef struct {
    atomic_int invalidates;
} rotating_t;

static zerobus_status_t ZEROBUS_CALL rotating_get(void *user_data,
                                                  zerobus_headers_t *headers)
{
    rotating_t *rotating = user_data;
    const char *value = atomic_load(&rotating->invalidates) > 0
                            ? "Bearer fresh"
                            : "Bearer stale";
    return zerobus_headers_add(headers, sv("authorization"), sv(value), NULL);
}

static void ZEROBUS_CALL rotating_invalidate(void *user_data)
{
    atomic_fetch_add(&((rotating_t *)user_data)->invalidates, 1);
}

static zerobus_headers_provider_t *new_rotating(rotating_t *rotating)
{
    zerobus_headers_provider_t *provider = NULL;
    if (zerobus_headers_provider_new(rotating_get, NULL, rotating, &provider,
                                     NULL) == ZEROBUS_STATUS_OK) {
        (void)zerobus_headers_provider_set_invalidate(
            provider, rotating_invalidate, NULL);
    }
    return provider;
}

/* Create retries 2 with recovery_retries 0: the first open still retries a
 * rejected credential once, because the first open has retries of its own.
 * As test_create_retries_allows_one_refresh_with_zero_recovery_retries in the
 * Rust core. The fake service rejects the stale credential and accepts the
 * fresh one, so the build succeeds on the second call. */
static void test_create_retries_refresh_with_zero_recovery_retries(void)
{
    const fake_zerobus_options_t options = {.authorization = "Bearer fresh"};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    rotating_t rotating;
    atomic_init(&rotating.invalidates, 0);
    zerobus_headers_provider_t *provider = new_rotating(&rotating);
    const stream_options_t o = {.recovery = true,
                                .backoff_ms = 1,
                                .has_retries = true,
                                .retries = 0,
                                .has_create_retries = true,
                                .create_retries = 2,
                                .provider = provider};
    REQUIRE(provider != NULL);
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));
    /* The stale credential, then the fresh one, which opens the stream. */
    CHECK(stream != NULL);
    CHECK_EQ_INT(fake_zerobus_calls(service), 2);
    CHECK_EQ_INT(atomic_load(&rotating.invalidates), 1);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_headers_provider_free(provider);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Create retries 1: the one credential retry spends that retry, so a refused
 * open that follows it is not retried. The fake service rejects the stale
 * credential, then refuses the fresh one with UNAVAILABLE, so the build fails
 * after 2 calls. */
static void test_create_retries_credential_retry_spends_one(void)
{
    const fake_zerobus_options_t options = {
        .authorization = "Bearer fresh", .refuse_status = 14, .refuse_from = 2};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    rotating_t rotating;
    atomic_init(&rotating.invalidates, 0);
    zerobus_headers_provider_t *provider = new_rotating(&rotating);
    const stream_options_t o = {.recovery = true,
                                .backoff_ms = 1,
                                .has_create_retries = true,
                                .create_retries = 1,
                                .provider = provider};
    REQUIRE(provider != NULL);
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    CHECK_EQ_INT(build_stream(sdk, &o, &stream, &err),
                 ZEROBUS_STATUS_UNAVAILABLE);
    CHECK(stream == NULL);
    CHECK(err != NULL);
    /* The stale credential, then the refused open, with no third call. */
    CHECK_EQ_INT(fake_zerobus_calls(service), 2);
    CHECK_EQ_INT(atomic_load(&rotating.invalidates), 1);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_stream_free(stream);
    zerobus_headers_provider_free(provider);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* The setter rejects a NULL builder and a live out_error, as its neighbours
 * do, and otherwise leaves out_error NULL. */
static void test_create_retries_setter_contract(void)
{
    zerobus_sdk_t *sdk = make_sdk();
    zerobus_stream_builder_t *stb = NULL;
    zerobus_error_t *err = NULL;
    CHECK(sdk != NULL);
    CHECK_OK(zerobus_stream_builder_new(sdk, &stb, NULL));

    CHECK_EQ_INT(zerobus_stream_builder_set_create_retries(NULL, 1, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_stream_builder_set_create_retries(NULL, 1, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);
    const zerobus_error_t *seeded = err;

    /* A live out_error is rejected and left as it was. */
    CHECK_EQ_INT(zerobus_stream_builder_set_create_retries(stb, 0, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err == seeded);
    zerobus_error_free(err);
    err = NULL;

    /* 0 is a valid count, set with or without an error slot. */
    CHECK_OK(zerobus_stream_builder_set_create_retries(stb, 0, NULL));
    CHECK_OK(zerobus_stream_builder_set_create_retries(stb, 3, &err));
    CHECK(err == NULL);

    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
}

/* Each retry of a refused open waits at least the 50 ms base, so three retries
 * wait at least 150 ms. */
static void test_open_retries_wait_the_base(void)
{
    const fake_zerobus_options_t options = {.refuse_status = 14};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 50, .retries = 3};
    zb_deadline_t floor = 0;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    floor = zb_deadline_after_ms(150);
    CHECK_EQ_INT(build_stream(sdk, &o, &stream, &err),
                 ZEROBUS_STATUS_UNAVAILABLE);
    zerobus_error_free(err);
    CHECK(stream == NULL);
    CHECK_EQ_INT(fake_zerobus_calls(service), 4);
    CHECK(zb_deadline_expired(floor));
zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A record ingested after an idle gap longer than the lack-of-ack timeout
 * still gets the whole timeout. */
static void test_ack_timeout_after_idle(void)
{
    const fake_zerobus_options_t options = {.ack_every = 2};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 1, .ack_timeout_ms = 1000};
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));

    REQUIRE_OK(ingest_ids(stream, 0, 2, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    sleep_ms(1300);
    /* The service acknowledges this record only with the next one. */
    REQUIRE_OK(ingest_ids(stream, 2, 1, &digest));
    sleep_ms(200);
    REQUIRE_OK(ingest_ids(stream, 3, 1, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_calls(service), 1);
    CHECK_EQ_INT(fake_zerobus_records(service), 4);
    CHECK(fake_zerobus_digest(service) == digest);
    CHECK_OK(zerobus_stream_close(stream, NULL));

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A server that announces it closes the stream gets the announced time to
 * acknowledge what was sent, which the lack-of-ack timeout doesn't cut short,
 * then a half-close for its last acknowledgments. The new call resends
 * nothing the old one acknowledged. */
static void test_close_signal(void)
{
    const fake_zerobus_options_t options = {.close_after = 3, .close_ms = 600};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 1, .ack_timeout_ms = 200};
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));

    /* The third record is acknowledged only after the half-close. */
    REQUIRE_OK(ingest_ids(stream, 0, 3, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    REQUIRE_OK(ingest_ids(stream, 3, 1, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_calls(service), 2);
    CHECK_EQ_INT(fake_zerobus_records(service), 4);
    CHECK(fake_zerobus_digest(service) == digest);
    CHECK_OK(zerobus_stream_close(stream, NULL));

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A failing headers provider fails the open at once: no credential reached
 * the server, so there is nothing to invalidate or retry. */
static void test_provider_failure(void)
{
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    zerobus_error_t *err = NULL;
    counting_t counting = {.status = ZEROBUS_STATUS_UNAUTHENTICATED};
    atomic_init(&counting.gets, 0);
    atomic_init(&counting.invalidates, 0);
    zerobus_headers_provider_t *provider = new_counting(&counting);
    REQUIRE(provider != NULL);
    REQUIRE_OK(fake_zerobus_start(NULL, &service));
    sdk = make_sdk_for(service);
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 10000, .provider = provider};

    zb_deadline_t limit = zb_deadline_after_ms(5000);
    CHECK_EQ_INT(build_stream(sdk, &o, &stream, &err),
                 ZEROBUS_STATUS_UNAUTHENTICATED);
    CHECK(!zb_deadline_expired(limit));
    CHECK(stream == NULL);
    CHECK_EQ_INT(atomic_load(&counting.gets), 1);
    CHECK_EQ_INT(atomic_load(&counting.invalidates), 0);
    CHECK_EQ_INT(fake_zerobus_calls(service), 0);
    zerobus_string_view_t message = zerobus_error_message(err);
    char text[256] = {0};
    memcpy(text, message.data,
           message.len < sizeof(text) - 1 ? message.len : sizeof(text) - 1);
    CHECK(strstr(text, "token endpoint said 401") != NULL);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_stream_free(stream);
    zerobus_headers_provider_free(provider);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* As in the Rust core, losing an open stream doesn't spend a retry: with 2
 * retries, recovery makes 3 reconnect attempts before the stream fails. */
static void test_recovery_after_lost_stream_reconnects_retries_plus_one(void)
{
    const fake_zerobus_options_t options = {.fail_after = 1,
                                            .fail_calls = 1,
                                            .refuse_status = 14,
                                            .refuse_from = 2};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 1, .retries = 2};
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));

    REQUIRE_OK(ingest_ids(stream, 0, 1, &digest));
    CHECK_EQ_INT(zerobus_stream_flush(stream, NULL),
                 ZEROBUS_STATUS_UNAVAILABLE);
    /* The first call, then 2 + 1 refused reconnects. */
    CHECK_EQ_INT(fake_zerobus_calls(service), 4);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A stream that made progress before it was lost gets the same budget: the
 * reset of the failure count must not take the extra reconnect away. With 2
 * retries, recovery makes 3 reconnect attempts. */
static void test_recovery_after_progress_reconnects_retries_plus_one(void)
{
    const fake_zerobus_options_t options = {.fail_after = 100,
                                            .fail_calls = 1,
                                            .refuse_status = 14,
                                            .refuse_from = 2};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 1, .retries = 2};
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));

    /* The first call acknowledges 99 records, then ends. */
    REQUIRE_OK(ingest_ids(stream, 0, 100, &digest));
    CHECK_EQ_INT(zerobus_stream_flush(stream, NULL),
                 ZEROBUS_STATUS_UNAVAILABLE);
    /* The first call, then 2 + 1 refused reconnects. */
    CHECK_EQ_INT(fake_zerobus_calls(service), 4);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A server that rejects the credentials when the stream reconnects fails the
 * stream, after one invalidate. */
static void test_credentials_rejected_on_reopen(void)
{
    const fake_zerobus_options_t options = {.fail_after = 2,
                                            .fail_calls = 1,
                                            .refuse_status = 16,
                                            .refuse_from = 2};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    counting_t counting = {.status = ZEROBUS_STATUS_OK};
    atomic_init(&counting.gets, 0);
    atomic_init(&counting.invalidates, 0);
    zerobus_headers_provider_t *provider = new_counting(&counting);
    REQUIRE(provider != NULL);
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 1, .provider = provider};
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));

    REQUIRE_OK(ingest_ids(stream, 0, 2, &digest));
    CHECK_EQ_INT(zerobus_stream_flush(stream, NULL),
                 ZEROBUS_STATUS_UNAUTHENTICATED);
    CHECK_EQ_INT(fake_zerobus_calls(service), 2);
    CHECK_EQ_INT(atomic_load(&counting.gets), 2);
    CHECK_EQ_INT(atomic_load(&counting.invalidates), 1);
    CHECK_EQ_INT(zerobus_stream_close(stream, NULL),
                 ZEROBUS_STATUS_UNAUTHENTICATED);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_headers_provider_free(provider);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* A close during a recovery backoff, with every record acknowledged, doesn't
 * wait the backoff out. */
static void test_close_during_backoff(void)
{
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(NULL, &service));
    sdk = make_sdk_for(service);
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 10000, .retries = 100};
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));
    REQUIRE_OK(ingest_ids(stream, 0, 5, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));

    /* The call ends with the service, and recovery starts its backoff. */
    fake_zerobus_stop(service);
    service = NULL;
    sleep_ms(300);
    zb_deadline_t limit = zb_deadline_after_ms(5000);
    CHECK_OK(zerobus_stream_close(stream, NULL));
    CHECK(!zb_deadline_expired(limit));

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Free stops a reopen that waits for the server to create the stream,
 * without waiting the recovery timeout out. */
static void test_free_during_stalled_open(void)
{
    const fake_zerobus_options_t options = {
        .fail_after = 2, .fail_calls = 1, .stall_from = 2};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    const stream_options_t o = {.recovery = true,
                                .backoff_ms = 1,
                                .retries = 100,
                                .recovery_timeout_ms = 10000};
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));
    REQUIRE_OK(ingest_ids(stream, 0, 2, &digest));

    /* The first call ends after two records, and the second never opens. */
    sleep_ms(500);
    zb_deadline_t limit = zb_deadline_after_ms(5000);
    zerobus_stream_free(stream);
    stream = NULL;
    CHECK(!zb_deadline_expired(limit));
    CHECK_EQ_INT(fake_zerobus_calls(service), 2);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

struct producer {
    zerobus_stream_t *stream;
    unsigned count;
    zerobus_status_t status;
};

static void *produce(void *arg)
{
    struct producer *producer = arg;
    producer->status = ZEROBUS_STATUS_OK;
    for (unsigned i = 0;
         i < producer->count && producer->status == ZEROBUS_STATUS_OK; ++i) {
        producer->status = zerobus_stream_ingest_json_record(
            producer->stream, sv("{}"), NULL, NULL);
    }
    return NULL;
}

/* With room for one request, each ingest waits for the previous request's
 * acknowledgment, records arrive in order, and producers on two threads
 * still deliver every record on one call. */
static void test_backpressure(void)
{
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    uint64_t digest = FAKE_ZEROBUS_DIGEST_SEED;
    REQUIRE_OK(fake_zerobus_start(NULL, &service));
    sdk = make_sdk_for(service);
    const stream_options_t o = {
        .recovery = true, .backoff_ms = 1, .max_inflight_requests = 1};
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));

    REQUIRE_OK(ingest_ids(stream, 0, 100, &digest));
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_records(service), 100);
    CHECK(fake_zerobus_digest(service) == digest);

    struct producer producers[2] = {{stream, 200, ZEROBUS_STATUS_OK},
                                    {stream, 200, ZEROBUS_STATUS_OK}};
    zb_thread_t threads[2];
    REQUIRE_OK(zb_thread_create(&threads[0], produce, &producers[0]));
    if (zb_thread_create(&threads[1], produce, &producers[1]) !=
        ZEROBUS_STATUS_OK) {
        must_sync(zb_thread_join(&threads[0], NULL));
        REQUIRE(false);
    }
    must_sync(zb_thread_join(&threads[0], NULL));
    must_sync(zb_thread_join(&threads[1], NULL));
    CHECK_OK(producers[0].status);
    CHECK_OK(producers[1].status);
    CHECK_OK(zerobus_stream_flush(stream, NULL));
    CHECK_EQ_INT(fake_zerobus_records(service), 500);
    CHECK_EQ_INT(fake_zerobus_calls(service), 1);
    CHECK_OK(zerobus_stream_close(stream, NULL));

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Close releases an ingest blocked on max in-flight requests. */
static void test_close_releases_blocked_ingest(void)
{
    const fake_zerobus_options_t options = {.ack_every = 1000};
    fake_zerobus_t *service = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_t *stream = NULL;
    REQUIRE_OK(fake_zerobus_start(&options, &service));
    sdk = make_sdk_for(service);
    const stream_options_t o = {.recovery = true,
                                .backoff_ms = 1,
                                .flush_timeout_ms = 300,
                                .max_inflight_requests = 1};
    REQUIRE_OK(build_stream(sdk, &o, &stream, NULL));
    REQUIRE_OK(zerobus_stream_ingest_json_record(stream, sv("{}"), NULL, NULL));

    struct producer producer = {stream, 1, ZEROBUS_STATUS_OK};
    zb_thread_t thread;
    REQUIRE_OK(zb_thread_create(&thread, produce, &producer));
    sleep_ms(100);
    /* Nothing is acknowledged, so the flush in close times out. */
    CHECK_EQ_INT(zerobus_stream_close(stream, NULL),
                 ZEROBUS_STATUS_DEADLINE_EXCEEDED);
    must_sync(zb_thread_join(&thread, NULL));
    CHECK_EQ_INT(producer.status, ZEROBUS_STATUS_FAILED_PRECONDITION);
    CHECK_EQ_INT(fake_zerobus_records(service), 1);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    fake_zerobus_stop(service);
}

/* Streams that would share one connection are refused for now. */
static void test_shared_connection_unimplemented(void)
{
    zerobus_sdk_builder_t *b = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_stream_builder_t *stb = NULL;
    zerobus_stream_t *stream = NULL;
    REQUIRE_OK(zerobus_sdk_builder_new(&b, NULL));
    REQUIRE_OK(
        zerobus_sdk_builder_set_endpoint(b, sv("http://127.0.0.1:1"), NULL));
    REQUIRE_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
        b, sv("http://127.0.0.1:1"), NULL));
    REQUIRE_OK(zerobus_sdk_builder_set_connection_per_stream(b, false, NULL));
    REQUIRE_OK(zerobus_sdk_builder_build(b, &sdk, NULL));
    REQUIRE_OK(zerobus_stream_builder_new(sdk, &stb, NULL));
    REQUIRE_OK(zerobus_stream_builder_set_table(stb, sv("cat.sch.tbl"), NULL));
    REQUIRE_OK(set_empty_provider(stb));
    CHECK_EQ_INT(zerobus_stream_builder_build(stb, &stream, NULL),
                 ZEROBUS_STATUS_UNIMPLEMENTED);

zb_cleanup:
    zerobus_stream_free(stream);
    zerobus_stream_builder_free(stb);
    zerobus_sdk_free(sdk);
    zerobus_sdk_builder_free(b);
}

int main(void)
{
    test_default_is_recovery_retries();
    test_unset_follows_recovery();
    test_set_overrides_recovery();
    if (fake_zerobus_start(NULL, &server) != ZEROBUS_STATUS_OK) {
        fprintf(stderr, "starting the fake Zerobus service failed\n");
        return 1;
    }
    test_stream_builder_validation();
    test_stream_builder_edges();
    test_stream_oauth_transactional();
    test_stream_options();
    test_stream_headers_provider();
    test_stream_retains_headers_provider();
    test_ingest_validation();
    test_flush_close_idempotent();
    test_stream_free_null_safe();
    test_stream_builder_retains_sdk();
    test_stream_retains_sdk();
    test_concurrent_sdk_child_ownership();
    test_concurrent_ingest_flush_close();
    test_stream_out_error_must_be_null();
    test_stream_out_handle_untouched_on_failure();
    test_delivery();
    test_recovery();
    test_recovery_budget_resets_on_progress();
    test_batch_delivery();
    test_wait_for_offset();
    test_batch_validation();
    test_batch_recovery();
    test_failure_without_recovery();
    test_open_refused();
    test_create_retries_zero_fails_open_at_once();
    test_create_retries_zero_keeps_reconnects();
    test_create_retries_override_recovery_retries();
    test_create_retries_without_recovery_retry_open();
    test_create_retries_without_recovery_no_reconnect();
    test_recovery_off_refused_open_fails_at_once();
    test_create_retries_credential_retry();
    test_create_retries_refresh_with_zero_recovery_retries();
    test_create_retries_credential_retry_spends_one();
    test_create_retries_setter_contract();
    test_open_retries_wait_the_base();
    test_oauth();
    test_flush_timeout();
    test_lack_of_ack();
    test_ack_timeout_after_idle();
    test_close_signal();
    test_provider_failure();
    test_recovery_after_lost_stream_reconnects_retries_plus_one();
    test_recovery_after_progress_reconnects_retries_plus_one();
    test_credentials_rejected_on_reopen();
    test_close_during_backoff();
    test_free_during_stalled_open();
    test_backpressure();
    test_close_releases_blocked_ingest();
    test_shared_connection_unimplemented();
    fake_zerobus_stop(server);
    TEST_MAIN_RETURN();
}
