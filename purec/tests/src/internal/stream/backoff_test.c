/* Unit tests for the retry delay in backoff.c, which mirrors retry_delay in
 * rust/sdk/src/backoff.rs without a server hint. */
#include <stdbool.h>
#include <stdint.h>

#include "internal/stream/backoff.h"
#include "test_common.h"

#define SAMPLES 200

/* Whether every drawn wait lies in [floor_ms, ceiling_ms). */
static bool all_waits_in(uint64_t base_ms, uint64_t floor_ms,
                         uint64_t ceiling_ms)
{
    for (int i = 0; i < SAMPLES; ++i) {
        uint64_t delay = zb_retry_delay_ms(base_ms);
        if (delay < floor_ms || delay >= ceiling_ms) {
            return false;
        }
    }
    return true;
}

static void test_base_plus_jitter_up_to_base(void)
{
    CHECK(all_waits_in(1000, 1000, 2000));
    CHECK(all_waits_in(60000, 60000, 120000));
}

static void test_jitter_comes_from_the_draw(void)
{
    CHECK(zb_retry_delay_with_random_ms(1000, 0) == 1000);
    CHECK(zb_retry_delay_with_random_ms(1000, 999) == 1999);
    CHECK(zb_retry_delay_with_random_ms(1000, 1000) == 1000);
    CHECK(zb_retry_delay_with_random_ms(1000, UINT64_MAX) ==
          1000 + UINT64_MAX % 1000);
}

static void test_zero_base_never_waits(void)
{
    CHECK(zb_retry_delay_ms(0) == 0);
    CHECK(zb_retry_delay_with_random_ms(0, UINT64_MAX) == 0);
}

static void test_extreme_inputs_saturate(void)
{
    CHECK(zb_retry_delay_with_random_ms(UINT64_MAX, UINT64_MAX - 1) ==
          UINT64_MAX);
}

static void test_is_jittered(void)
{
    uint64_t first = zb_retry_delay_ms(1000);
    bool differs = false;
    for (int i = 0; i < SAMPLES && !differs; ++i) {
        differs = zb_retry_delay_ms(1000) != first;
    }
    CHECK(differs);
}

int main(void)
{
    test_base_plus_jitter_up_to_base();
    test_jitter_comes_from_the_draw();
    test_zero_base_never_waits();
    test_extreme_inputs_saturate();
    test_is_jittered();
    TEST_MAIN_RETURN();
}
