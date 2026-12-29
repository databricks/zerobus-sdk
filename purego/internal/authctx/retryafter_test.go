package authctx

import (
	"net/http"
	"testing"
	"time"
)

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	date := func(offset time.Duration) string { return now.Add(offset).Format(http.TimeFormat) }
	for _, tc := range []struct {
		name, value string
		want        time.Duration
	}{
		{"seconds", "30", 30 * time.Second},
		{"seconds with spaces", " 30 ", 30 * time.Second},
		{"just under the cap", "59", 59 * time.Second},
		{"at the cap", "60", MaxRetryAfter},
		{"over the cap", "61", MaxRetryAfter},
		{"too large to parse", "18446744073709551616", MaxRetryAfter},
		{"future date", date(30 * time.Second), 30 * time.Second},
		{"date over the cap", date(time.Hour), MaxRetryAfter},
		{"date too far ahead to measure", "Fri, 31 Dec 9999 23:59:59 GMT", MaxRetryAfter},
		{"zero", "0", 0},
		{"past date", date(-time.Minute), 0},
		{"date at now", date(0), 0},
		{"negative", "-1", 0},
		{"signed", "+30", 0},
		{"junk", "abc", 0},
		{"fraction", "1.5", 0},
		{"blank", "  ", 0},
		{"empty", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ParseRetryAfter(tc.value, now); got != tc.want {
				t.Fatalf("ParseRetryAfter(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}
}

// An HTTP-date has whole-second precision, so a fractional wait rounds up and is
// never shorter than the server asked.
func TestParseRetryAfterRoundsDateUp(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 500*int(time.Millisecond), time.UTC)
	value := now.Truncate(time.Second).Add(30 * time.Second).Format(http.TimeFormat)
	if got := ParseRetryAfter(value, now); got != 30*time.Second {
		t.Fatalf("ParseRetryAfter(%q) = %v, want 30s", value, got)
	}
}
