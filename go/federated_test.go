package zerobus

import (
	"errors"
	"fmt"
	"runtime/cgo"
	"strings"
	"sync"
	"testing"
	"unsafe"
)

func okSupplier() (string, error) { return "idp-token", nil }

func TestNewFederatedTokenModes(t *testing.T) {
	account, err := NewFederatedToken(okSupplier)
	if err != nil {
		t.Fatal(err)
	}
	if account.clientID != "" || account.String() != "FederatedToken{accountLevel}" {
		t.Errorf("account-level token = %v (clientID %q)", account, account.clientID)
	}

	workload, err := NewFederatedToken(okSupplier, WithClientID("sp-client-id"))
	if err != nil {
		t.Fatal(err)
	}
	if workload.clientID != "sp-client-id" ||
		workload.String() != "FederatedToken{workloadIdentity, clientID=sp-client-id}" {
		t.Errorf("workload token = %v", workload)
	}
}

func TestNewFederatedTokenValidation(t *testing.T) {
	if _, err := NewFederatedToken(nil); err == nil || !strings.Contains(err.Error(), "must not be nil") {
		t.Errorf("nil supplier: err = %v", err)
	}
	for _, id := range []string{"", "   ", "\n"} {
		if _, err := NewFederatedToken(okSupplier, WithClientID(id)); err == nil ||
			!strings.Contains(err.Error(), "clientID must not be empty") {
			t.Errorf("WithClientID(%q): err = %v", id, err)
		}
	}
	if _, err := NewFederatedToken(okSupplier, WithClientID("sp\x00id")); err == nil ||
		!strings.Contains(err.Error(), "clientID must not contain a NUL byte") {
		t.Errorf("WithClientID with a NUL byte: err = %v", err)
	}
}

// A client ID read from an environment variable often ends in a newline.
func TestWithClientIDTrimsWhitespace(t *testing.T) {
	token, err := NewFederatedToken(okSupplier, WithClientID(" \tsp-client-id\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if token.clientID != "sp-client-id" {
		t.Errorf("clientID = %q, want %q", token.clientID, "sp-client-id")
	}
}

// A program can build its options once and share them. The option must only
// read its captured client ID: run with -race to catch a write.
func TestWithClientIDOptionIsSafeToShare(t *testing.T) {
	opt := WithClientID(" sp-client-id\n")
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				token, err := NewFederatedToken(okSupplier, opt)
				if err == nil && token.clientID != "sp-client-id" {
					err = fmt.Errorf("clientID = %q", token.clientID)
				}
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestFederatedTokenCacheIdentityIsUniquePerInstance(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		token, err := NewFederatedToken(okSupplier)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(token.cacheIdentity, "go:") || len(token.cacheIdentity) != len("go:")+32 {
			t.Fatalf("unexpected cache identity %q", token.cacheIdentity)
		}
		if seen[token.cacheIdentity] {
			t.Fatalf("duplicate cache identity %q", token.cacheIdentity)
		}
		seen[token.cacheIdentity] = true
	}
}

func TestCallIdpTokenSupplierClassifiesResults(t *testing.T) {
	permanent := &ZerobusError{Message: "permanent failure", IsRetryable: false}
	cases := []struct {
		name          string
		supplier      IdpTokenSupplier
		wantToken     string
		wantMessage   string // substring; empty means success
		wantRetryable bool
	}{
		{"token", okSupplier, "idp-token", "", false},
		{"plain error is retryable", func() (string, error) { return "", errors.New("transient failure") },
			"", "transient failure", true},
		{"retryable ZerobusError", func() (string, error) {
			return "", &ZerobusError{Message: "throttled", IsRetryable: true}
		}, "", "throttled", true},
		{"non-retryable ZerobusError", func() (string, error) { return "", permanent },
			"", "permanent failure", false},
		{"wrapped non-retryable ZerobusError", func() (string, error) {
			return "", fmt.Errorf("fetch entra token: %w", permanent)
		}, "", "fetch entra token", false},
		{"panic is permanent", func() (string, error) { panic("boom") },
			"", "IdpTokenSupplier panicked: boom", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := callIdpTokenSupplier(tc.supplier)
			if tc.wantMessage == "" {
				if res.errorMessage != "" || res.token != tc.wantToken {
					t.Fatalf("got %+v, want token %q", res, tc.wantToken)
				}
				return
			}
			if !strings.Contains(res.errorMessage, tc.wantMessage) || res.retryable != tc.wantRetryable {
				t.Fatalf("got %+v, want message containing %q and retryable=%v",
					res, tc.wantMessage, tc.wantRetryable)
			}
		})
	}
}

// TestGoFreeIdpTokenSupplierReleasesHandle verifies the FFI-owned destroy path:
// goFreeIdpTokenSupplier must delete the cgo.Handle it is handed.
func TestGoFreeIdpTokenSupplierReleasesHandle(t *testing.T) {
	token, err := NewFederatedToken(okSupplier)
	if err != nil {
		t.Fatal(err)
	}
	raw := newFederatedTokenHandle(token)
	handle := cgo.Handle(raw)
	if handle.Value().(*FederatedToken) != token {
		t.Fatal("handle should resolve to the token before free")
	}

	goFreeIdpTokenSupplier(raw)
	goFreeIdpTokenSupplier(0) // a zero handle is ignored

	defer func() {
		if recover() == nil {
			t.Fatal("expected handle.Value() to panic after goFreeIdpTokenSupplier")
		}
	}()
	_ = handle.Value()
}

// A nil or zero-value FederatedToken fails with a clear error before the FFI,
// which would otherwise report only an empty cache identity.
func TestCreateWithFederatedTokenRejectsUnbuiltToken(t *testing.T) {
	sdk := &ZerobusSdk{ptr: unsafe.Pointer(&struct{ b byte }{})} // never dereferenced
	const want = "FederatedToken must be created with NewFederatedToken"
	for name, token := range map[string]*FederatedToken{"nil": nil, "zero_value": {}} {
		t.Run(name, func(t *testing.T) {
			_, err := sdk.CreateStreamWithFederatedToken(TableProperties{TableName: "c.s.t"}, token, nil)
			assertPermanent(t, "CreateStreamWithFederatedToken", err, want)
			_, err = sdk.CreateArrowStreamWithFederatedToken("c.s.t", []byte{1}, token, nil)
			assertPermanent(t, "CreateArrowStreamWithFederatedToken", err, want)
		})
	}
}

func assertPermanent(t *testing.T, call string, err error, want string) {
	t.Helper()
	var zerr *ZerobusError
	if !errors.As(err, &zerr) || zerr.IsRetryable || !strings.Contains(err.Error(), want) {
		t.Errorf("%s: err = %v, want a non-retryable error containing %q", call, err, want)
	}
}

// A zero-value RecordAck has no stream; Await reports that instead of panicking.
func TestZeroValueRecordAckAwait(t *testing.T) {
	var ack RecordAck
	offset, err := ack.Await()
	if offset != -1 {
		t.Errorf("offset = %d, want -1", offset)
	}
	assertPermanent(t, "RecordAck.Await", err, "RecordAck has no stream")
}

// A zero-value ZerobusStream has no native stream: its calls report it closed,
// and Close returns nil without touching the FFI.
func TestZeroValueStreamReportsClosed(t *testing.T) {
	var st ZerobusStream
	_, err := st.IngestRecordOffset(`{"value":1}`)
	assertPermanent(t, "IngestRecordOffset", err, "Stream has been closed")
	assertPermanent(t, "WaitForOffset", st.WaitForOffset(0), "Stream has been closed")
	assertPermanent(t, "Flush", st.Flush(), "Stream has been closed")
	if err := st.Close(); err != nil {
		t.Errorf("Close = %v, want nil", err)
	}
}
