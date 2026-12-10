package zerobus

import (
	"runtime/cgo"
	"sync"
	"testing"
)

// TestGoFreeHeadersProviderReleasesHandle verifies the FFI-owned destroy path:
// goFreeHeadersProvider must delete the cgo.Handle it is handed, releasing the
// Go provider. This is the Go side of the ownership transfer that closes the
// recovery-vs-teardown use-after-free.
func TestGoFreeHeadersProviderReleasesHandle(t *testing.T) {
	raw := newHeadersProviderHandle(&mockHeadersProvider{})
	handle := cgo.Handle(raw)

	// The handle resolves to the provider while live.
	if _, ok := handle.Value().(HeadersProvider); !ok {
		t.Fatal("handle should resolve to the provider before free")
	}

	// The destroy callback releases it; the handle must no longer be valid.
	goFreeHeadersProvider(raw)
	goFreeHeadersProvider(0) // a zero handle is ignored

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected handle.Value() to panic after goFreeHeadersProvider")
		}
	}()
	_ = handle.Value() // panics: handle was deleted
}

// Mock HeadersProvider for testing
type mockHeadersProvider struct {
	headers map[string]string
	err     error
}

func (m *mockHeadersProvider) GetHeaders() (map[string]string, error) {
	if m.err != nil {
		return nil, m.err
	}
	if m.headers == nil {
		return map[string]string{
			"Authorization":   "Bearer test-token",
			"X-Custom-Header": "test-value",
		}, nil
	}
	return m.headers, nil
}

// TestMockHeadersProvider tests the mock provider
func TestMockHeadersProvider(t *testing.T) {
	provider := &mockHeadersProvider{}

	headers, err := provider.GetHeaders()
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if len(headers) != 2 {
		t.Fatalf("Expected 2 headers, got %d", len(headers))
	}

	if headers["Authorization"] != "Bearer test-token" {
		t.Errorf("Unexpected Authorization header: %s", headers["Authorization"])
	}
}

// TestMockHeadersProviderWithError tests the mock provider error handling
func TestMockHeadersProviderWithError(t *testing.T) {
	testErr := &ZerobusError{Message: "test error", IsRetryable: false}
	provider := &mockHeadersProvider{err: testErr}

	_, err := provider.GetHeaders()
	if err == nil {
		t.Fatal("Expected error, got nil")
	}

	if err != testErr {
		t.Errorf("Expected error %v, got %v", testErr, err)
	}
}

func TestNewZerobusSdkSignatureRemainsCompatible(t *testing.T) {
	var constructor func(string, string) (*ZerobusSdk, error) = NewZerobusSdk
	if constructor == nil {
		t.Fatal("expected NewZerobusSdk constructor")
	}
}

func TestSdkIdentifierFormat(t *testing.T) {
	got := sdkIdentifier()
	want := "zerobus-sdk-go/" + sdkVersion
	if got != want {
		t.Errorf("sdkIdentifier() = %q, want %q", got, want)
	}
}

func TestWithApplicationName(t *testing.T) {
	var options sdkOptions
	WithApplicationName("  my-app/1.0  ")(&options)
	if options.applicationName != "my-app/1.0" {
		t.Errorf("WithApplicationName did not normalize application name, got %q", options.applicationName)
	}
}

func TestNewZerobusSdkWithOptionsSkipsNilOption(t *testing.T) {
	sdk, err := NewZerobusSdkWithOptions(
		"https://workspace.zerobus.databricks.com",
		"https://workspace.cloud.databricks.com",
		nil,
		WithApplicationName("my-app/1.0"),
		nil,
	)
	if err != nil {
		t.Fatalf("NewZerobusSdkWithOptions should ignore nil options: %v", err)
	}
	sdk.Free()
}

func TestNewZerobusSdkWithOptionsAcceptsSharedConnectionMode(t *testing.T) {
	sdk, err := NewZerobusSdkWithOptions(
		"https://workspace.zerobus.databricks.com",
		"https://workspace.databricks.com",
		WithConnectionPerStream(false),
	)
	if err != nil {
		t.Fatalf("NewZerobusSdkWithOptions: %v", err)
	}
	sdk.Free()
}

func TestNewZerobusSdkWithOptionsRejectsInvalidApplicationName(t *testing.T) {
	sdk, err := NewZerobusSdkWithOptions(
		"https://workspace.zerobus.databricks.com",
		"https://workspace.cloud.databricks.com",
		WithApplicationName("my-app/1.0\ninvalid"),
	)
	if err == nil {
		sdk.Free()
		t.Fatal("expected an invalid application name error")
	}
}

func TestNewZerobusSdkWithOptionsRejectsNULApplicationName(t *testing.T) {
	sdk, err := NewZerobusSdkWithOptions(
		"https://workspace.zerobus.databricks.com",
		"https://workspace.cloud.databricks.com",
		WithApplicationName("my-app\x00ignored"),
	)
	if err == nil {
		sdk.Free()
		t.Fatal("expected an embedded NUL error")
	}
}

func TestNewZerobusSdkWithOptionsRejectsInvalidUTF8ApplicationName(t *testing.T) {
	sdk, err := NewZerobusSdkWithOptions(
		"https://workspace.zerobus.databricks.com",
		"https://workspace.cloud.databricks.com",
		WithApplicationName(string([]byte{0xff})),
	)
	if err == nil {
		sdk.Free()
		t.Fatal("expected an invalid UTF-8 error")
	}
}

// TestZerobusError tests the ZerobusError type
func TestZerobusError(t *testing.T) {
	err := &ZerobusError{
		Message:     "test error message",
		IsRetryable: true,
	}

	errStr := err.Error()
	if errStr != "ZerobusError (retryable): test error message" {
		t.Errorf("Expected 'ZerobusError (retryable): test error message', got '%s'", errStr)
	}

	if !err.IsRetryable {
		t.Error("Expected error to be retryable")
	}

	// Test non-retryable error
	err2 := &ZerobusError{
		Message:     "permanent error",
		IsRetryable: false,
	}

	errStr2 := err2.Error()
	if errStr2 != "ZerobusError: permanent error" {
		t.Errorf("Expected 'ZerobusError: permanent error', got '%s'", errStr2)
	}
}

// recordingAckCallback records what dispatchAck and dispatchError deliver. It
// panics on the first call to a method whose panic flag is set.
type recordingAckCallback struct {
	mu           sync.Mutex
	acks         []int64
	errors       []string
	errorOffsets []int64
	panicOnAck   bool
	panicOnError bool
}

func (c *recordingAckCallback) OnAck(offset int64) {
	c.mu.Lock()
	panicNow := c.panicOnAck
	c.panicOnAck = false
	if !panicNow {
		c.acks = append(c.acks, offset)
	}
	c.mu.Unlock()
	if panicNow {
		panic("OnAck test panic")
	}
}

func (c *recordingAckCallback) OnError(offset int64, err error) {
	message := err.(*ZerobusError).Message
	c.mu.Lock()
	panicNow := c.panicOnError
	c.panicOnError = false
	if !panicNow {
		c.errorOffsets = append(c.errorOffsets, offset)
		c.errors = append(c.errors, message)
	}
	c.mu.Unlock()
	if panicNow {
		panic("OnError test panic")
	}
}

func (c *recordingAckCallback) snapshot() ([]int64, []int64, []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int64(nil), c.acks...),
		append([]int64(nil), c.errorOffsets...),
		append([]string(nil), c.errors...)
}

func uint64Ptr(v uint64) *uint64 { return &v }

// TestConvertConfigToCMapsAckCallbackAndWait pins how the AckCallback and
// CallbackMaxWaitTimeMs reach the C options.
func TestConvertConfigToCMapsAckCallbackAndWait(t *testing.T) {
	ffiDefaults := convertConfigToC(nil, 0)
	if !bool(ffiDefaults.has_callback_max_wait_time_ms) {
		t.Fatal("the FFI default must have a callback wait limit")
	}

	// No callback (nil or default options): the C ack fields stay empty.
	for _, options := range []*StreamConfigurationOptions{nil, DefaultStreamConfigurationOptions()} {
		cOpts := convertConfigToC(options, ackCallbacks.register(ackCallbackFromOptions(options)))
		if cOpts.ack_on_ack != nil || cOpts.ack_on_error != nil || cOpts.ack_user_data != nil {
			t.Fatal("no AckCallback must leave ack_on_ack, ack_on_error and ack_user_data nil")
		}
	}

	// A callback: both trampolines set, ack_user_data carries the key.
	const key uint64 = 42
	cOpts := convertConfigToC(DefaultStreamConfigurationOptions(), key)
	if cOpts.ack_on_ack == nil || cOpts.ack_on_error == nil {
		t.Fatal("a registered AckCallback must set both trampolines")
	}
	if got := uint64(uintptr(cOpts.ack_user_data)); got != key {
		t.Fatalf("ack_user_data = %d, want key %d", got, key)
	}

	cases := []struct {
		name      string
		options   *StreamConfigurationOptions
		wantHas   bool
		wantValue uint64
	}{
		{"nil options", nil, true, uint64(ffiDefaults.callback_max_wait_time_ms)},
		{"default options", DefaultStreamConfigurationOptions(), true, uint64(ffiDefaults.callback_max_wait_time_ms)},
		{"explicit 0", &StreamConfigurationOptions{CallbackMaxWaitTimeMs: uint64Ptr(0)}, true, 0},
		{"explicit 1234", &StreamConfigurationOptions{CallbackMaxWaitTimeMs: uint64Ptr(1234)}, true, 1234},
		{"wait forever", &StreamConfigurationOptions{CallbackMaxWaitTimeMs: uint64Ptr(CallbackWaitForever)}, false, 0},
	}
	for _, tc := range cases {
		cOpts := convertConfigToC(tc.options, 0)
		has := bool(cOpts.has_callback_max_wait_time_ms)
		if has != tc.wantHas {
			t.Errorf("%s: has_callback_max_wait_time_ms = %v, want %v", tc.name, has, tc.wantHas)
		}
		if has && uint64(cOpts.callback_max_wait_time_ms) != tc.wantValue {
			t.Errorf("%s: callback_max_wait_time_ms = %d, want %d",
				tc.name, uint64(cOpts.callback_max_wait_time_ms), tc.wantValue)
		}
	}
}

// TestAckRegistryKeysAndUnknownKeys checks register/lookup/remove, and that a
// removed or never-issued key dispatches nothing.
func TestAckRegistryKeysAndUnknownKeys(t *testing.T) {
	if key := ackCallbacks.register(nil); key != 0 {
		t.Fatalf("register(nil) = %d, want 0", key)
	}
	first, second := &recordingAckCallback{}, &recordingAckCallback{}
	firstKey := ackCallbacks.register(first)
	secondKey := ackCallbacks.register(second)
	defer ackCallbacks.remove(secondKey)
	if firstKey == 0 || secondKey == 0 || firstKey == secondKey {
		t.Fatalf("keys must be distinct and non-zero: %d, %d", firstKey, secondKey)
	}
	if cb, ok := ackCallbacks.lookup(firstKey); !ok || cb != first {
		t.Fatal("lookup(firstKey) must find the first callback")
	}
	if cb, ok := ackCallbacks.lookup(secondKey); !ok || cb != second {
		t.Fatal("lookup(secondKey) must find the second callback")
	}

	ackCallbacks.remove(firstKey)
	if _, ok := ackCallbacks.lookup(firstKey); ok {
		t.Fatal("lookup must miss after remove")
	}
	const neverIssued = ^uint64(0)
	for _, key := range []uint64{firstKey, neverIssued} {
		dispatchAck(key, 1)
		dispatchError(key, 1, "boom")
	}
	if acks, _, errs := first.snapshot(); len(acks) != 0 || len(errs) != 0 {
		t.Fatalf("a removed key must dispatch nothing: acks=%v errors=%v", acks, errs)
	}
	if acks, _, errs := second.snapshot(); len(acks) != 0 || len(errs) != 0 {
		t.Fatalf("an unknown key must not reach another callback: acks=%v errors=%v", acks, errs)
	}
}

// TestDispatchRecoversCallbackPanics checks that a panicking OnAck or OnError
// doesn't escape dispatch, and the same key keeps working.
func TestDispatchRecoversCallbackPanics(t *testing.T) {
	cb := &recordingAckCallback{panicOnAck: true, panicOnError: true}
	key := ackCallbacks.register(cb)
	defer ackCallbacks.remove(key)

	dispatchAck(key, 0)
	dispatchError(key, 0, "first")
	dispatchAck(key, 1)
	dispatchError(key, 2, "second")

	acks, errorOffsets, errs := cb.snapshot()
	if len(acks) != 1 || acks[0] != 1 {
		t.Fatalf("acks after the panic = %v, want [1]", acks)
	}
	if len(errorOffsets) != 1 || errorOffsets[0] != 2 || errs[0] != "second" {
		t.Fatalf("errors after the panic = %v %v, want [2] [second]", errorOffsets, errs)
	}
}

// TestDispatchErrorPassesMessageUnchanged checks that OnError gets the
// offset and the message as given, "" included.
func TestDispatchErrorPassesMessageUnchanged(t *testing.T) {
	cb := &recordingAckCallback{}
	key := ackCallbacks.register(cb)
	defer ackCallbacks.remove(key)

	dispatchError(key, -7, "boom: stream failed")
	dispatchError(key, 3, "")

	_, offsets, errs := cb.snapshot()
	if len(offsets) != 2 || offsets[0] != -7 || offsets[1] != 3 {
		t.Fatalf("offsets = %v, want [-7 3]", offsets)
	}
	if errs[0] != "boom: stream failed" || errs[1] != "" {
		t.Fatalf("messages = %q, want [\"boom: stream failed\" \"\"]", errs)
	}
}

// TestFailedCreateRemovesAckCallback checks that a create that fails before
// any I/O (malformed descriptor) leaves the registry as it was.
func TestFailedCreateRemovesAckCallback(t *testing.T) {
	sdk, err := NewZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
	if err != nil {
		t.Fatalf("NewZerobusSdk: %v", err)
	}
	defer sdk.Free()
	tableProps := TableProperties{
		TableName:       "catalog.schema.table",
		DescriptorProto: []byte{0xff, 0xff, 0xff},
	}
	options := DefaultStreamConfigurationOptions()
	options.AckCallback = &recordingAckCallback{}

	before := ackCallbacks.size()
	if _, err := sdk.CreateStream(tableProps, "id", "secret", options); err == nil {
		t.Fatal("CreateStream with a malformed descriptor must fail")
	}
	if after := ackCallbacks.size(); after != before {
		t.Fatalf("CreateStream: registry size %d after a failed create, want %d", after, before)
	}
	if _, err := sdk.CreateStreamWithHeadersProvider(tableProps, &mockHeadersProvider{}, options); err == nil {
		t.Fatal("CreateStreamWithHeadersProvider with a malformed descriptor must fail")
	}
	if after := ackCallbacks.size(); after != before {
		t.Fatalf("CreateStreamWithHeadersProvider: registry size %d after a failed create, want %d", after, before)
	}
	token, err := NewFederatedToken(func() (string, error) { return "idp-token", nil })
	if err != nil {
		t.Fatalf("NewFederatedToken: %v", err)
	}
	if _, err := sdk.CreateStreamWithFederatedToken(tableProps, token, options); err == nil {
		t.Fatal("CreateStreamWithFederatedToken with a malformed descriptor must fail")
	}
	if after := ackCallbacks.size(); after != before {
		t.Fatalf("CreateStreamWithFederatedToken: registry size %d after a failed create, want %d", after, before)
	}
}

// size returns the number of registered callbacks (test-only).
func (r *ackCallbackRegistry) size() int {
	n := 0
	r.callbacks.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}
