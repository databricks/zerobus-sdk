#include "backoff.h"

#include <openssl/rand.h>

#include "internal/common/utils.h"

ZB_STATIC uint64_t zb_retry_delay_with_random_ms(uint64_t base_ms,
                                                 uint64_t random)
{
    if (base_ms == 0) {
        return 0;
    }
    uint64_t jitter_ms = random % base_ms;
    return base_ms > UINT64_MAX - jitter_ms ? UINT64_MAX : base_ms + jitter_ms;
}

uint64_t zb_retry_delay_ms(uint64_t base_ms)
{
    uint64_t random = 0;
    /* RAND_bytes is thread-safe. If it fails, the wait is the base only: still
     * never shorter than the backoff, only not spread out. */
    if (RAND_bytes((unsigned char *)&random, (int)sizeof(random)) != 1) {
        random = 0;
    }
    return zb_retry_delay_with_random_ms(base_ms, random);
}
