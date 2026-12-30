package auth

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
)

func TestIDPTokenSupplierCallerCancellationIsNotRetryable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := callIDPTokenSupplier(ctx, func(ctx context.Context) (string, error) {
		return "", ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || isRetryable(err) {
		t.Fatalf("err = %v, want non-retryable context.Canceled", err)
	}
}

// The SDK's own header budget is not a caller cancellation: a supplier that
// returns ctx.Err() when it ends stays retryable.
func TestIDPTokenSupplierHeaderBudgetIsRetryable(t *testing.T) {
	ctx, cancel := context.WithTimeoutCause(context.Background(), time.Millisecond, authctx.ErrHeadersBudgetExceeded)
	defer cancel()
	<-ctx.Done()
	_, err := callIDPTokenSupplier(ctx, func(ctx context.Context) (string, error) {
		return "", ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) || !isRetryable(err) {
		t.Fatalf("err = %v, want retryable context.DeadlineExceeded", err)
	}
}

// jwtWithPayload builds an unsigned JWT whose payload is the JSON text, encoded
// with enc.
func jwtWithPayload(payload string, enc *base64.Encoding) string {
	return "eyJhbGciOiJSUzI1NiJ9." + enc.EncodeToString([]byte(payload)) + ".sig"
}

func TestCapToSubjectExpiry(t *testing.T) {
	now := time.Unix(1_900_000_000, 0)
	expIn := func(d time.Duration) string {
		return fmt.Sprintf(`{"exp":%d}`, now.Add(d).Unix())
	}
	hour := time.Hour
	for _, tc := range []struct {
		name      string
		subject   string
		expiresIn *time.Duration
		want      *time.Duration // nil with wantErr false means expires_in is nil
		wantErr   string
	}{
		{
			name:      "caps to the subject exp",
			subject:   jwtWithPayload(expIn(10*time.Minute), base64.RawURLEncoding),
			expiresIn: &hour,
			want:      durationPtr(10 * time.Minute),
		},
		{
			name:      "padded base64url payload",
			subject:   jwtWithPayload(`{"exp":1900000600,"sub":"a"}`, base64.URLEncoding),
			expiresIn: &hour,
			want:      durationPtr(10 * time.Minute),
		},
		{
			name:      "unpadded base64url payload",
			subject:   jwtWithPayload(`{"exp":1900000600,"sub":"a"}`, base64.RawURLEncoding),
			expiresIn: &hour,
			want:      durationPtr(10 * time.Minute),
		},
		{
			name:      "fractional exp is truncated",
			subject:   jwtWithPayload(`{"exp":1900000600.9}`, base64.RawURLEncoding),
			expiresIn: &hour,
			want:      durationPtr(10 * time.Minute),
		},
		{
			name:      "exp beyond expires_in keeps expires_in",
			subject:   jwtWithPayload(expIn(2*hour), base64.RawURLEncoding),
			expiresIn: &hour,
			want:      &hour,
		},
		{
			name:      "not a JWT keeps expires_in",
			subject:   "idp-jwt",
			expiresIn: &hour,
			want:      &hour,
		},
		{
			name:      "payload is not JSON keeps expires_in",
			subject:   "a." + base64.RawURLEncoding.EncodeToString([]byte("not json")) + ".c",
			expiresIn: &hour,
			want:      &hour,
		},
		{
			name:      "missing exp keeps expires_in",
			subject:   jwtWithPayload(`{"sub":"a"}`, base64.RawURLEncoding),
			expiresIn: &hour,
			want:      &hour,
		},
		{
			name:      "non-numeric exp keeps expires_in",
			subject:   jwtWithPayload(`{"exp":"soon"}`, base64.RawURLEncoding),
			expiresIn: &hour,
			want:      &hour,
		},
		{
			name:      "no expires_in stays absent",
			subject:   jwtWithPayload(expIn(-time.Minute), base64.RawURLEncoding),
			expiresIn: nil,
		},
		{
			name:      "expired subject is a retryable error",
			subject:   jwtWithPayload(expIn(-time.Minute), base64.RawURLEncoding),
			expiresIn: &hour,
			wantErr:   "auth: oauth: minted token already expired on arrival",
		},
		{
			name:      "zero exp is a retryable error",
			subject:   jwtWithPayload(`{"exp":0}`, base64.RawURLEncoding),
			expiresIn: &hour,
			wantErr:   "auth: oauth: minted token already expired on arrival",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := capToSubjectExpiry(fetchedToken{token: "tok", expiresIn: tc.expiresIn}, tc.subject, now)
			if tc.wantErr != "" {
				var tokenErr *TokenError
				if !errors.As(err, &tokenErr) || tokenErr.Error() != tc.wantErr || !isRetryable(err) {
					t.Fatalf("err = %v, want retryable *TokenError %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case tc.want == nil && got.expiresIn != nil:
				t.Fatalf("expiresIn = %v, want nil", *got.expiresIn)
			case tc.want != nil && (got.expiresIn == nil || *got.expiresIn != *tc.want):
				t.Fatalf("expiresIn = %v, want %v", got.expiresIn, *tc.want)
			}
		})
	}
}

func TestSubjectRemainingLifeNeedsAJWTPayload(t *testing.T) {
	now := time.Unix(1_900_000_000, 0)
	for _, subject := range []string{"", "idp-jwt", "a.b", "a." + strings.Repeat("!", 4) + ".c"} {
		if remaining, ok := subjectRemainingLife(subject, now); ok {
			t.Errorf("subjectRemainingLife(%q) = %v, want not readable", subject, remaining)
		}
	}
}

func durationPtr(d time.Duration) *time.Duration { return &d }
