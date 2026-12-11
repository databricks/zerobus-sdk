package zerobus

import (
	"runtime/cgo"
	"testing"
	"unsafe"
)

func TestCreateRetriesFFILayout(t *testing.T) {
	grpc := convertConfigToC(&StreamConfigurationOptions{})
	arrow := convertArrowConfigToC(&ArrowStreamConfigurationOptions{})
	cases := []struct {
		name         string
		size, has, n uintptr
		wantSize     uintptr
		wantHas      uintptr
		wantN        uintptr
	}{
		{"grpc", unsafe.Sizeof(grpc), unsafe.Offsetof(grpc.has_create_retries), unsafe.Offsetof(grpc.create_retries), 128, 120, 124},
		{"arrow", unsafe.Sizeof(arrow), unsafe.Offsetof(arrow.has_create_retries), unsafe.Offsetof(arrow.create_retries), 88, 80, 84},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.size != tc.wantSize || tc.has != tc.wantHas || tc.n != tc.wantN {
				t.Fatalf("size/has/value = %d/%d/%d, want %d/%d/%d", tc.size, tc.has, tc.n, tc.wantSize, tc.wantHas, tc.wantN)
			}
		})
	}
}

func TestCreateRetriesConfigConversion(t *testing.T) {
	zero, three := uint32(0), uint32(3)
	cases := []struct {
		name  string
		opts  *StreamConfigurationOptions
		has   bool
		value uint32
	}{
		{"nil", nil, false, 0},
		{"zero options", &StreamConfigurationOptions{}, false, 0},
		{"defaults", DefaultStreamConfigurationOptions(), false, 0},
		{"zero retries", &StreamConfigurationOptions{CreateRetries: &zero}, true, 0},
		{"three retries", &StreamConfigurationOptions{CreateRetries: &three}, true, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := convertConfigToC(tc.opts)
			if bool(c.has_create_retries) != tc.has || uint32(c.create_retries) != tc.value {
				t.Fatalf("got has=%t value=%d, want has=%t value=%d", bool(c.has_create_retries), uint32(c.create_retries), tc.has, tc.value)
			}
		})
	}
}

func TestCreateRetriesRecoveryConfigConversion(t *testing.T) {
	retries := uint32(3)
	zeroValueOpts := &StreamConfigurationOptions{Recovery: false, CreateRetries: &retries}
	if !bool(convertConfigToC(zeroValueOpts).recovery) {
		t.Fatal("zero-value recovery timing fields must use default recovery")
	}
	defaultOpts := DefaultStreamConfigurationOptions()
	defaultOpts.Recovery = false
	defaultOpts.CreateRetries = &retries
	if bool(convertConfigToC(defaultOpts).recovery) {
		t.Fatal("defaults with Recovery = false must disable reconnects")
	}
}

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
