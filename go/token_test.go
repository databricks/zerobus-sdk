package zerobus

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const testToken = "secret-token-value"

func fetchTestToken(t *testing.T, status int, body string) (OAuthToken, error) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	}))
	t.Cleanup(server.Close)
	return GetToken(server.URL, "c.s.t", "id", "secret", "ws")
}

func TestGetTokenReturnsTokenAndExpiry(t *testing.T) {
	before := time.Now().Truncate(time.Millisecond)
	token, err := fetchTestToken(t, http.StatusOK, `{"access_token":"`+testToken+`","expires_in":3600}`)
	after := time.Now()
	if err != nil {
		t.Fatalf("GetToken: %v", err)
	}

	if token.AccessToken != testToken {
		t.Errorf("AccessToken = %q, want %q", token.AccessToken, testToken)
	}
	if token.ExpiresAt.Before(before.Add(time.Hour)) || token.ExpiresAt.After(after.Add(time.Hour)) {
		t.Errorf("ExpiresAt = %v, want within an hour of the request", token.ExpiresAt)
	}
	if got := fmt.Sprintf("%#v", token); strings.Contains(got, testToken) {
		t.Errorf("formatting leaks the token: %s", got)
	}
}

func TestGetTokenRejectedRequestIsNotRetryable(t *testing.T) {
	_, err := fetchTestToken(t, http.StatusUnauthorized, `{"error":"invalid_client"}`)
	var zerr *ZerobusError
	if !errors.As(err, &zerr) || zerr.IsRetryable {
		t.Fatalf("err = %v, want non-retryable *ZerobusError", err)
	}
}
