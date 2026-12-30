package authctx

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// MaxRetryAfter caps the wait taken from a token endpoint's Retry-After header,
// so a server that asks for hours delays one retry by at most this long.
const MaxRetryAfter = 60 * time.Second

// IsRetryAfterStatus reports whether an HTTP status is one whose Retry-After
// hint the SDK honors: 408 Request Timeout or 429 Too Many Requests. Both are
// temporary.
func IsRetryAfterStatus(code int) bool {
	return code == http.StatusRequestTimeout || code == http.StatusTooManyRequests
}

// ParseRetryAfter reads a Retry-After header value, either delta-seconds or an
// HTTP-date measured from now. A date is rounded up to whole seconds. A wait above
// MaxRetryAfter is capped, including a number too large to parse. It returns zero,
// meaning no hint, for an empty, signed, malformed, zero or past value.
func ParseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	var delay time.Duration
	if strings.Trim(value, "0123456789") == "" {
		secs, err := strconv.ParseUint(value, 10, 64)
		if err != nil || secs > uint64(MaxRetryAfter/time.Second) {
			return MaxRetryAfter
		}
		delay = time.Duration(secs) * time.Second
	} else {
		date, err := http.ParseTime(value)
		if err != nil {
			return 0
		}
		delay = date.Sub(now)
		if delay <= 0 {
			return 0
		}
		// Cap before rounding: a date far ahead saturates delay at the largest
		// Duration, and rounding it up would overflow to a negative wait.
		if delay >= MaxRetryAfter {
			return MaxRetryAfter
		}
		if rem := delay % time.Second; rem != 0 {
			delay += time.Second - rem
		}
	}
	return min(delay, MaxRetryAfter)
}
