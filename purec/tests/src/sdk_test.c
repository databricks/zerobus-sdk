/* Unit tests for the SDK builder and SDK handle (sdk.c). */
#include <string.h>

#include "internal/common/utils.h"
#include "sdk.h"
#include "test_common.h"

static void test_sdk_builder_validation(void)
{
    zerobus_error_t *err = NULL;

    /* NULL out_builder. */
    CHECK_EQ_INT(zerobus_sdk_builder_new(NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    zerobus_sdk_builder_t *b = NULL;
    CHECK_OK(zerobus_sdk_builder_new(&b, &err));
    CHECK(b != NULL);
    CHECK(err == NULL);

    /* Empty endpoint views are invalid, for both setters. */
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(
                     b, (zerobus_string_view_t){NULL, 0}, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(zerobus_sdk_builder_set_unity_catalog_endpoint(
                     b, (zerobus_string_view_t){NULL, 0}, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    /* Build with no endpoint at all. */
    zerobus_sdk_t *sdk = NULL;
    CHECK_EQ_INT(zerobus_sdk_builder_build(b, &sdk, &err),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);
    CHECK(sdk == NULL);
    zerobus_error_free(err);
    err = NULL;

    /* Endpoint set, but no UC endpoint. */
    CHECK_OK(zerobus_sdk_builder_set_endpoint(
        b, sv("https://ws.zerobus.r.cloud.databricks.com"), &err));
    CHECK_EQ_INT(zerobus_sdk_builder_build(b, &sdk, &err),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);
    zerobus_error_free(err);
    err = NULL;

    zerobus_sdk_builder_free(b);
}

static void test_sdk_builder_endpoint_rules(void)
{
    zerobus_error_t *err = NULL;
    zerobus_sdk_builder_t *b = NULL;
    zerobus_sdk_builder_new(&b, NULL);

    /* The setter validates the URL immediately (fail-fast), leaving the
     * builder's previous value untouched on rejection. */

    /* Rejected: missing scheme. */
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(
                     b, sv("ws.zerobus.databricks.com"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);
    zerobus_error_free(err);
    err = NULL;

    /* Rejected: no host, an empty label, a malformed port. */
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(b, sv("https://"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(b, sv("https://a..b"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(
                     b, sv("https://ws.zerobus.databricks.com:notaport"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    /* Rejected: a path or a trailing slash — only a bare origin is stored. */
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(
                     b, sv("https://ws.zerobus.databricks.com/path"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(
                     b, sv("https://ws.zerobus.databricks.com/"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    /* Accepted: http (plaintext, for local/dev) and a single-label host — no
     * https-only or workspace-subdomain rule. */
    CHECK_OK(zerobus_sdk_builder_set_endpoint(
        b, sv("http://ws.zerobus.databricks.com"), &err));
    CHECK(err == NULL);
    CHECK_OK(zerobus_sdk_builder_set_endpoint(b, sv("https://localhost:8080"),
                                              &err));
    CHECK(err == NULL);

    /* The UC endpoint setter uses the same rules. */
    CHECK_EQ_INT(zerobus_sdk_builder_set_unity_catalog_endpoint(
                     b, sv("https://a..b"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
        b, sv("http://localhost"), &err));
    CHECK(err == NULL);

    zerobus_sdk_builder_free(b);
}

/* NULL-builder setters and NULL out_sdk. */
static void test_sdk_builder_edges(void)
{
    zerobus_error_t *err = NULL;

    CHECK_EQ_INT(
        zerobus_sdk_builder_set_endpoint(NULL, sv("https://a.b"), &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;
    CHECK_EQ_INT(zerobus_sdk_builder_set_unity_catalog_endpoint(
                     NULL, sv("https://a.b"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);
    err = NULL;

    zerobus_sdk_builder_t *b = NULL;
    zerobus_sdk_builder_new(&b, NULL);

    /* NULL out_sdk. */
    zerobus_sdk_builder_set_endpoint(
        b, sv("https://ws.zerobus.r.cloud.databricks.com"), NULL);
    zerobus_sdk_builder_set_unity_catalog_endpoint(
        b, sv("https://ws.cloud.databricks.com"), NULL);
    CHECK_EQ_INT(zerobus_sdk_builder_build(b, NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_error_free(err);

    zerobus_sdk_builder_free(b);
}

static void test_sdk_build_ok(void)
{
    /* A valid configuration builds an SDK locally (no network at build time).
     */
    zerobus_sdk_builder_t *b = NULL;
    zerobus_sdk_builder_new(&b, NULL);
    zerobus_sdk_builder_set_endpoint(
        b, sv("https://myws.zerobus.us-west.cloud.databricks.com"), NULL);
    zerobus_sdk_builder_set_unity_catalog_endpoint(
        b, sv("https://myws.cloud.databricks.com"), NULL);

    zerobus_error_t *err = NULL;
    zerobus_sdk_t *sdk = NULL;
    CHECK_OK(zerobus_sdk_builder_build(b, &sdk, &err));
    CHECK(sdk != NULL);
    CHECK(err == NULL);

    zerobus_sdk_builder_free(b);
    zerobus_sdk_free(sdk);
}

/* The workspace id is the first label of the Zerobus endpoint's host. */
static void test_sdk_workspace_id(void)
{
    const char *const endpoints[] = {
        "https://6051921418418893.zerobus.us-west-2.cloud.databricks.com:443",
        "http://localhost:50051",
    };
    const char *const ids[] = {"6051921418418893", "localhost"};
    for (size_t i = 0; i < sizeof(ids) / sizeof(ids[0]); ++i) {
        zerobus_sdk_builder_t *b = NULL;
        zerobus_sdk_t *sdk = NULL;
        CHECK_OK(zerobus_sdk_builder_new(&b, NULL));
        CHECK_OK(zerobus_sdk_builder_set_endpoint(b, sv(endpoints[i]), NULL));
        CHECK_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
            b, sv("https://ws.cloud.databricks.com"), NULL));
        CHECK_OK(zerobus_sdk_builder_build(b, &sdk, NULL));
        CHECK(sdk != NULL && strcmp(sdk->workspace_id, ids[i]) == 0);
        zerobus_sdk_builder_free(b);
        zerobus_sdk_free(sdk);
    }
}

/* The SDK gets one TLS context if either endpoint is https, and none if
 * both are http. */
static void test_sdk_tls_context(void)
{
    static const struct {
        const char *endpoint;
        const char *uc_endpoint;
        bool tls;
    } cases[] = {
        {"https://ws.zerobus.us-west-2.cloud.databricks.com",
         "https://ws.cloud.databricks.com", true},
        {"http://localhost:50051", "https://ws.cloud.databricks.com", true},
        {"https://ws.zerobus.us-west-2.cloud.databricks.com",
         "http://localhost:8080", true},
        {"http://localhost:50051", "http://localhost:8080", false},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        zerobus_sdk_builder_t *b = NULL;
        zerobus_sdk_t *sdk = NULL;
        CHECK_OK(zerobus_sdk_builder_new(&b, NULL));
        CHECK_OK(
            zerobus_sdk_builder_set_endpoint(b, sv(cases[i].endpoint), NULL));
        CHECK_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
            b, sv(cases[i].uc_endpoint), NULL));
        CHECK_OK(zerobus_sdk_builder_build(b, &sdk, NULL));
        CHECK(sdk != NULL && (sdk->tls_context != NULL) == cases[i].tls);
        zerobus_sdk_builder_free(b);
        zerobus_sdk_free(sdk);
    }
}

/* The Zerobus endpoint gives the host, the port, with the scheme's default
 * when none is given, and the scheme. */
static void test_sdk_endpoint_parts(void)
{
    static const struct {
        const char *endpoint;
        const char *host;
        uint16_t port;
        bool plaintext;
    } cases[] = {
        {"https://ws.zerobus.us-west-2.cloud.databricks.com",
         "ws.zerobus.us-west-2.cloud.databricks.com", 443, false},
        {"https://localhost:8443", "localhost", 8443, false},
        {"http://localhost", "localhost", 80, true},
        {"http://localhost:50051", "localhost", 50051, true},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        zerobus_sdk_builder_t *b = NULL;
        zerobus_sdk_t *sdk = NULL;
        CHECK_OK(zerobus_sdk_builder_new(&b, NULL));
        CHECK_OK(
            zerobus_sdk_builder_set_endpoint(b, sv(cases[i].endpoint), NULL));
        CHECK_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
            b, sv("https://ws.cloud.databricks.com"), NULL));
        CHECK_OK(zerobus_sdk_builder_build(b, &sdk, NULL));
        CHECK(sdk != NULL && strcmp(sdk->host, cases[i].host) == 0 &&
              sdk->port == cases[i].port &&
              sdk->plaintext == cases[i].plaintext);
        zerobus_sdk_builder_free(b);
        zerobus_sdk_free(sdk);
    }
}

/* A builder with both endpoints set, ready to build. */
static zerobus_sdk_builder_t *new_user_agent_builder(void)
{
    zerobus_sdk_builder_t *b = NULL;
    CHECK_OK(zerobus_sdk_builder_new(&b, NULL));
    CHECK_OK(zerobus_sdk_builder_set_endpoint(
        b, sv("https://ws.zerobus.us-west-2.cloud.databricks.com"), NULL));
    CHECK_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
        b, sv("https://ws.cloud.databricks.com"), NULL));
    return b;
}

/* Builds the SDK and checks its user agent: "zerobus-sdk-c/<version>", then
 * exactly `suffix` after the first space, or no space when `suffix` is NULL.
 * Tests do not get ZEROBUS_VERSION, so the version is only checked as
 * present. */
static void check_user_agent(const zerobus_sdk_builder_t *b, const char *suffix)
{
    zerobus_sdk_t *sdk = NULL;
    CHECK_OK(zerobus_sdk_builder_build(b, &sdk, NULL));
    const char *agent = sdk != NULL ? sdk->user_agent : "";
    const char *space = strchr(agent, ' ');
    CHECK(strncmp(agent, "zerobus-sdk-c/", 14) == 0 && agent[14] != '\0');
    CHECK(suffix == NULL ? space == NULL
                         : space != NULL && strcmp(space + 1, suffix) == 0);
    zerobus_sdk_free(sdk);
}

/* The user agent names the SDK and its version, then the producer id, if one
 * is set, then the application, if one is set. The application name is set
 * first, so the order does not follow the call order. */
static void test_sdk_user_agent(void)
{
    static const struct {
        const char *application_name;
        const char *producer_id;
        const char *suffix;
    } cases[] = {
        {NULL, NULL, NULL},
        {"my app/1.0", NULL, "my app/1.0"},
        {NULL, "team/app-1", "producer/team/app-1"},
        {"my app/1.0", "team/app-1", "producer/team/app-1 my app/1.0"},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        zerobus_sdk_builder_t *b = new_user_agent_builder();
        if (cases[i].application_name != NULL) {
            CHECK_OK(zerobus_sdk_builder_set_application_name(
                b, sv(cases[i].application_name), NULL));
        }
        if (cases[i].producer_id != NULL) {
            CHECK_OK(zerobus_sdk_builder_set_producer_id(
                b, sv(cases[i].producer_id), NULL));
        }
        check_user_agent(b, cases[i].suffix);
        zerobus_sdk_builder_free(b);
    }
}

#define BYTE_ERROR(hex)                                                        \
    "producer_id contains the byte " hex "; only ASCII letters, digits and "   \
    "!#$%&'*+-.^_`|~/ are allowed"

/* Surrounding whitespace, Unicode included, is trimmed from the producer id.
 * Whitespace inside the id is still rejected. */
static void test_sdk_producer_id_trims_whitespace(void)
{
    zerobus_error_t *err = NULL;
    zerobus_sdk_builder_t *b = new_user_agent_builder();

    CHECK_OK(zerobus_sdk_builder_set_producer_id(
        b, sv(" \t\v\f\r\nteam/app-1 \n"), NULL));
    check_user_agent(b, "producer/team/app-1");

    static const char *const trimmed[] = {
        "\xc2\xa0orders",           /* leading U+00A0 (no-break space) */
        "orders\xe3\x80\x80",       /* trailing U+3000 (ideographic space) */
        "\xc2\x85orders\xc2\x85",   /* U+0085 (next line) */
        "\xe2\x80\x80orders",       /* U+2000 (en quad) */
        "orders\xe2\x80\x8a",       /* U+200A (hair space) */
        " \xc2\xa0orders \xc2\xa0", /* a space and U+00A0 */
    };
    for (size_t i = 0; i < sizeof(trimmed) / sizeof(trimmed[0]); ++i) {
        CHECK_OK(zerobus_sdk_builder_set_producer_id(b, sv(trimmed[i]), NULL));
        check_user_agent(b, "producer/orders");
    }

    /* Not trimmed: whitespace inside the id, U+200B (zero width space, not
     * White_Space), and an overlong 3-byte encoding of a space. */
    static const struct {
        const char *id;
        const char *message;
    } rejected[] = {
        {"ord\xc2\xa0"
         "ers",
         BYTE_ERROR("0xc2")},
        {"\xe2\x80\x8borders", BYTE_ERROR("0xe2")},
        {"\xe0\x80\xa0orders", BYTE_ERROR("0xe0")},
    };
    for (size_t i = 0; i < sizeof(rejected) / sizeof(rejected[0]); ++i) {
        CHECK_EQ_INT(
            zerobus_sdk_builder_set_producer_id(b, sv(rejected[i].id), &err),
            ZEROBUS_STATUS_INVALID_ARGUMENT);
        CHECK(err != NULL &&
              zb_view_equals(zerobus_error_message(err), rejected[i].message));
        zerobus_error_free(err);
        err = NULL;
    }
    check_user_agent(b, "producer/orders");

    zerobus_sdk_builder_free(b);
}

/* A blank producer id clears an earlier one, and leaves no extra space. */
static void test_sdk_producer_id_blank_clears(void)
{
    static const zerobus_string_view_t blanks[] = {
        {"", 0},      {"   ", 3},
        {" \t\n", 3}, {"\xc2\xa0", 2}, /* U+00A0 (no-break space) */
        {NULL, 0},
    };
    zerobus_sdk_builder_t *b = new_user_agent_builder();
    for (size_t i = 0; i < sizeof(blanks) / sizeof(blanks[0]); ++i) {
        CHECK_OK(
            zerobus_sdk_builder_set_producer_id(b, sv("team/app-1"), NULL));
        CHECK_OK(zerobus_sdk_builder_set_producer_id(b, blanks[i], NULL));
        check_user_agent(b, NULL);
    }

    CHECK_OK(
        zerobus_sdk_builder_set_application_name(b, sv("my app/1.0"), NULL));
    CHECK_OK(zerobus_sdk_builder_set_producer_id(b, sv("team/app-1"), NULL));
    CHECK_OK(zerobus_sdk_builder_set_producer_id(b, sv(" "), NULL));
    check_user_agent(b, "my app/1.0");

    zerobus_sdk_builder_free(b);
}

/* Every allowed byte class: letters, digits, the token symbols, and '/'. */
static void test_sdk_producer_id_accepts_every_allowed_byte(void)
{
    zerobus_sdk_builder_t *b = new_user_agent_builder();
    CHECK_OK(zerobus_sdk_builder_set_producer_id(
        b, sv("AZaz09!#$%&'*+-.^_`|~/"), NULL));
    check_user_agent(b, "producer/AZaz09!#$%&'*+-.^_`|~/");
    zerobus_sdk_builder_free(b);
}

/* The setter rejects each byte that is not allowed, with a non-NULL error.
 * Non-ASCII and control bytes are octal escapes, so the next letter is not
 * read as part of the escape.
 * Rows with a message pin the exact text: the first bad byte, as two lowercase
 * hex digits, and the length after trimming, checked before the bytes. */
static void test_sdk_producer_id_rejects_invalid(void)
{
    char long_a[129];
    char padded_a[131];
    char long_e[130];
    memset(long_a, 'a', sizeof(long_a));
    padded_a[0] = ' ';
    memset(padded_a + 1, 'a', 129);
    padded_a[130] = ' ';
    for (size_t i = 0; i < sizeof(long_e); i += 2) {
        long_e[i] = '\xc3';
        long_e[i + 1] = '\xa9';
    }

    const struct {
        zerobus_string_view_t id;
        const char *message; /* NULL: only the byte message prefix */
    } cases[] = {
        {{"team a", 6}, NULL},
        {{"team\ta", 6}, NULL},
        {{"team(a", 6}, NULL},
        {{"team)a", 6}, NULL},
        {{"team\"a", 6}, NULL},
        {{"team,a", 6}, NULL},
        {{"team;a", 6}, NULL},
        {{"team:a", 6}, NULL},
        {{"team<a", 6}, NULL},
        {{"team=a", 6}, NULL},
        {{"team>a", 6}, NULL},
        {{"team?a", 6}, NULL},
        {{"team@a", 6}, NULL},
        {{"team[a", 6}, NULL},
        {{"team\\a", 6}, NULL},
        {{"team]a", 6}, NULL},
        {{"team{a", 6}, NULL},
        {{"team}a", 6}, NULL},
        {{"team\na", 6}, NULL},
        {{"team\ra", 6}, NULL},
        {{"team\177a", 6}, NULL},
        {{"team\346\227\245a", 8}, NULL}, /* U+65E5 */
        {{"team\377a", 6}, NULL},
        {{"@", 1}, NULL},
        {{"team\303\251a", 7}, BYTE_ERROR("0xc3")}, /* U+00E9 */
        {{"team;a b", 8}, BYTE_ERROR("0x3b")},
        {{"team\001a", 6}, BYTE_ERROR("0x01")},
        {{"team\0a", 6}, BYTE_ERROR("0x00")},
        {{long_a, sizeof(long_a)},
         "producer_id is 129 bytes; the maximum is 128 bytes"},
        {{long_e, sizeof(long_e)},
         "producer_id is 130 bytes; the maximum is 128 bytes"},
        {{padded_a, sizeof(padded_a)},
         "producer_id is 129 bytes; the maximum is 128 bytes"},
    };
    const char *const byte_prefix = "producer_id contains the byte 0x";

    zerobus_error_t *err = NULL;
    zerobus_sdk_builder_t *b = new_user_agent_builder();
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        CHECK_EQ_INT(zerobus_sdk_builder_set_producer_id(b, cases[i].id, &err),
                     ZEROBUS_STATUS_INVALID_ARGUMENT);
        CHECK(err != NULL);
        if (err != NULL) {
            zerobus_string_view_t message = zerobus_error_message(err);
            CHECK_EQ_INT(zerobus_error_status(err),
                         ZEROBUS_STATUS_INVALID_ARGUMENT);
            CHECK(cases[i].message != NULL
                      ? zb_view_equals(message, cases[i].message)
                      : zb_starts_with(message.data, message.len, byte_prefix));
        }
        zerobus_error_free(err);
        err = NULL;
    }

    /* A NULL data pointer with a length is rejected, not read. */
    CHECK_EQ_INT(zerobus_sdk_builder_set_producer_id(
                     b, (zerobus_string_view_t){NULL, 1}, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);
    zerobus_error_free(err);

    zerobus_sdk_builder_free(b);
}

/* The producer id may be 128 bytes after trimming, and no longer. */
static void test_sdk_producer_id_length_limit(void)
{
    char id[129];
    char padded[133];
    char suffix[sizeof("producer/") + 128];
    memset(id, 'a', sizeof(id));
    memcpy(padded, "  ", 2);
    memset(padded + 2, 'a', 128);
    memcpy(padded + 130, "  ", 3);
    memcpy(suffix, "producer/", 9);
    memset(suffix + 9, 'a', 128);
    suffix[sizeof(suffix) - 1] = '\0';

    zerobus_sdk_builder_t *b = new_user_agent_builder();
    CHECK_OK(zerobus_sdk_builder_set_producer_id(
        b, (zerobus_string_view_t){id, 128}, NULL));
    check_user_agent(b, suffix);
    zerobus_sdk_builder_free(b);

    b = new_user_agent_builder();
    CHECK_OK(zerobus_sdk_builder_set_producer_id(b, sv(padded), NULL));
    check_user_agent(b, suffix);

    /* Rejected with no error out-parameter. */
    CHECK_EQ_INT(zerobus_sdk_builder_set_producer_id(
                     b, (zerobus_string_view_t){id, sizeof(id)}, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    zerobus_sdk_builder_free(b);
}

/* A rejected producer id keeps the earlier one, a valid one replaces it, and
 * a NULL builder is refused. */
static void test_sdk_producer_id_transactional(void)
{
    char too_long[129];
    memset(too_long, 'a', sizeof(too_long));

    zerobus_sdk_builder_t *b = new_user_agent_builder();
    CHECK_OK(zerobus_sdk_builder_set_producer_id(b, sv("team/app-1"), NULL));
    CHECK_EQ_INT(zerobus_sdk_builder_set_producer_id(b, sv("team a"), NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(
        zerobus_sdk_builder_set_producer_id(
            b, (zerobus_string_view_t){too_long, sizeof(too_long)}, NULL),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_sdk_builder_set_producer_id(
                     b, (zerobus_string_view_t){NULL, 1}, NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    check_user_agent(b, "producer/team/app-1");

    CHECK_OK(zerobus_sdk_builder_set_producer_id(b, sv("team/app-2"), NULL));
    check_user_agent(b, "producer/team/app-2");
    zerobus_sdk_builder_free(b);

    zerobus_error_t *err = NULL;
    CHECK_EQ_INT(
        zerobus_sdk_builder_set_producer_id(NULL, sv("team/app-1"), &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);
    zerobus_error_free(err);
}

/* A rejected setter is transactional: it leaves the previous value in place. */
static void test_sdk_setter_transactional(void)
{
    zerobus_sdk_builder_t *b = NULL;
    zerobus_sdk_builder_new(&b, NULL);

    CHECK_OK(zerobus_sdk_builder_set_endpoint(
        b, sv("https://myws.zerobus.us-west.cloud.databricks.com"), NULL));
    CHECK_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
        b, sv("https://myws.cloud.databricks.com"), NULL));

    /* A later rejected set_endpoint must not clobber the good value. */
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(b, sv("https://a..b"), NULL),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);

    /* Build still succeeds using the endpoint set before the failed call. */
    zerobus_sdk_t *sdk = NULL;
    CHECK_OK(zerobus_sdk_builder_build(b, &sdk, NULL));
    CHECK(sdk != NULL);

    zerobus_sdk_builder_free(b);
    zerobus_sdk_free(sdk);
}

/* Every option setter accepts a value, the application name is checked as
 * header text, and the configured builder builds. */
static void test_sdk_options(void)
{
    zerobus_sdk_builder_t *b = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_error_t *err = NULL;

    REQUIRE_OK(zerobus_sdk_builder_new(&b, NULL));
    REQUIRE_OK(zerobus_sdk_builder_set_endpoint(
        b, sv("https://myws.zerobus.us-west.cloud.databricks.com"), NULL));
    REQUIRE_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
        b, sv("https://myws.cloud.databricks.com"), NULL));

    CHECK_OK(zerobus_sdk_builder_set_token_refresh_buffer_ms(b, 0, NULL));
    CHECK_OK(zerobus_sdk_builder_set_connection_per_stream(b, false, NULL));

    /* Trimmed, then cleared by blank and empty names. */
    CHECK_OK(zerobus_sdk_builder_set_application_name(
        b, sv(" \tmy-app/1.0 beta \r\n"), NULL));
    CHECK_OK(zerobus_sdk_builder_set_application_name(b, sv(" \n"), NULL));
    CHECK_OK(zerobus_sdk_builder_set_application_name(
        b, (zerobus_string_view_t){NULL, 0}, NULL));

    static const zerobus_string_view_t bad_names[] = {
        {"my\tapp", 6},
        {"my\177app", 6},
        {"caf\xC3\xA9", 5},
        {NULL, 1},
    };
    for (size_t i = 0; i < sizeof(bad_names) / sizeof(bad_names[0]); ++i) {
        CHECK_EQ_INT(
            zerobus_sdk_builder_set_application_name(b, bad_names[i], &err),
            ZEROBUS_STATUS_INVALID_ARGUMENT);
        CHECK(err != NULL);
        zerobus_error_free(err);
        err = NULL;
    }

    CHECK_OK(
        zerobus_sdk_builder_set_application_name(b, sv("my-app/1.0"), NULL));
    REQUIRE_OK(zerobus_sdk_builder_build(b, &sdk, NULL));

    /* The argument checks every setter shares. */
    CHECK_EQ_INT(
        zerobus_sdk_builder_set_application_name(NULL, sv("app"), &err),
        ZEROBUS_STATUS_INVALID_ARGUMENT);
    REQUIRE(err != NULL);
    const zerobus_error_t *seeded = err;
    CHECK_EQ_INT(zerobus_sdk_builder_set_connection_per_stream(b, true, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err == seeded);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_sdk_free(sdk);
    zerobus_sdk_builder_free(b);
}

/* Every SDK-side *_free accepts NULL. */
static void test_sdk_free_null_safe(void)
{
    zerobus_sdk_builder_free(NULL);
    zerobus_sdk_free(NULL);
    CHECK(1);
}

static void test_sdk_retained_reference(void)
{
    zerobus_sdk_builder_t *builder = NULL;
    zerobus_sdk_t *sdk = NULL;
    zerobus_sdk_t *retained = NULL;
    zerobus_stream_builder_t *stream_builder = NULL;

    REQUIRE_OK(zerobus_sdk_builder_new(&builder, NULL));
    REQUIRE_OK(
        zerobus_sdk_builder_set_endpoint(builder, sv("https://a.b"), NULL));
    REQUIRE_OK(zerobus_sdk_builder_set_unity_catalog_endpoint(
        builder, sv("https://c.d"), NULL));
    REQUIRE_OK(zerobus_sdk_builder_build(builder, &sdk, NULL));

    zb_sdk_ref(sdk);
    retained = sdk;
    zerobus_sdk_free(sdk);
    sdk = NULL;
    REQUIRE_OK(zerobus_stream_builder_new(retained, &stream_builder, NULL));
    zerobus_sdk_free(retained);
    retained = NULL;
    CHECK_OK(
        zerobus_stream_builder_set_table(stream_builder, sv("c.s.t"), NULL));

zb_cleanup:
    zerobus_stream_builder_free(stream_builder);
    zerobus_sdk_free(retained);
    zerobus_sdk_free(sdk);
    zerobus_sdk_builder_free(builder);
}

/* A non-NULL *out_error on entry is refused at every entry point, and the
 * existing error is left untouched (not overwritten, freed, or replaced). */
static void test_sdk_out_error_must_be_null(void)
{
    zerobus_error_t *err = NULL;
    /* Seed a live error through a genuine failure. */
    CHECK_EQ_INT(zerobus_sdk_builder_new(NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);
    const zerobus_error_t *seeded = err;

    /* The guard runs first, so the other arguments do not matter. */
    zerobus_sdk_builder_t *b = NULL;
    zerobus_sdk_t *sdk = NULL;
    CHECK_EQ_INT(zerobus_sdk_builder_new(&b, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_sdk_builder_set_endpoint(b, sv("https://a.b.c"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_sdk_builder_set_unity_catalog_endpoint(
                     b, sv("https://a.b"), &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK_EQ_INT(zerobus_sdk_builder_build(b, &sdk, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);

    CHECK(err == seeded); /* same object: untouched */
    CHECK(b == NULL);
    CHECK(sdk == NULL);
    zerobus_error_free(err);
}

/* The realloc-style out-handle contract: a failed call leaves the caller's
 * out-handle untouched — the handle is written only on success. */
static void test_sdk_out_handle_untouched_on_failure(void)
{
    /* A sentinel we never dereference: any non-NULL value distinct from a real
     * handle works, so point it at a local object. */
    int marker;
    zerobus_sdk_builder_t *const builder_sentinel =
        (zerobus_sdk_builder_t *)&marker;
    zerobus_sdk_t *const sdk_sentinel = (zerobus_sdk_t *)&marker;

    /* Seed a live error through a genuine failure. */
    zerobus_error_t *err = NULL;
    CHECK_EQ_INT(zerobus_sdk_builder_new(NULL, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(err != NULL);

    /* builder_new rejected for a NULL sdk: out_builder is not touched. */
    zerobus_sdk_builder_t *b = builder_sentinel;
    CHECK_EQ_INT(zerobus_sdk_builder_new(&b, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(b == builder_sentinel);
    zerobus_error_free(err);
    err = NULL;

    /* A real builder with no endpoints set: build fails the precondition and
     * must not touch out_sdk. */
    b = NULL;
    REQUIRE_OK(zerobus_sdk_builder_new(&b, NULL));
    zerobus_sdk_t *sdk = sdk_sentinel;
    CHECK_EQ_INT(zerobus_sdk_builder_build(b, &sdk, &err),
                 ZEROBUS_STATUS_FAILED_PRECONDITION);
    CHECK(sdk == sdk_sentinel);
    zerobus_error_free(err);
    err = NULL;

    /* build rejected for a NULL builder: out_sdk still untouched. */
    sdk = sdk_sentinel;
    CHECK_EQ_INT(zerobus_sdk_builder_build(NULL, &sdk, &err),
                 ZEROBUS_STATUS_INVALID_ARGUMENT);
    CHECK(sdk == sdk_sentinel);

zb_cleanup:
    zerobus_error_free(err);
    zerobus_sdk_builder_free(b);
}

int main(void)
{
    test_sdk_builder_validation();
    test_sdk_builder_endpoint_rules();
    test_sdk_builder_edges();
    test_sdk_build_ok();
    test_sdk_workspace_id();
    test_sdk_tls_context();
    test_sdk_endpoint_parts();
    test_sdk_user_agent();
    test_sdk_producer_id_trims_whitespace();
    test_sdk_producer_id_blank_clears();
    test_sdk_producer_id_accepts_every_allowed_byte();
    test_sdk_producer_id_rejects_invalid();
    test_sdk_producer_id_length_limit();
    test_sdk_producer_id_transactional();
    test_sdk_setter_transactional();
    test_sdk_options();
    test_sdk_free_null_safe();
    test_sdk_retained_reference();
    test_sdk_out_error_must_be_null();
    test_sdk_out_handle_untouched_on_failure();
    TEST_MAIN_RETURN();
}
