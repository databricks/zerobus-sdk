package tests

import (
	"errors"
	"strings"
	"testing"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

// funcHeadersProvider adapts a function to HeadersProvider.
type funcHeadersProvider func() (map[string]string, error)

func (f funcHeadersProvider) GetHeaders() (map[string]string, error) { return f() }

// openWithHeaders creates a stream whose headers come from get. It returns the
// mock server and the create error.
func openWithHeaders(t *testing.T, get func() (map[string]string, error)) (*MockZerobusServer, error) {
	t.Helper()
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("start mock server: %v", err)
	}
	t.Cleanup(grpcServer.Stop)
	mockServer.InjectResponses(testTableName, []MockResponse{CreateStreamResponse("headers_stream", 0)})
	sdk, err := zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	if err != nil {
		t.Fatalf("create SDK: %v", err)
	}
	t.Cleanup(sdk.Free)
	stream, err := sdk.CreateStreamWithHeadersProvider(
		zerobus.TableProperties{TableName: testTableName, DescriptorProto: CreateTestDescriptorProto()},
		funcHeadersProvider(get),
		&zerobus.StreamConfigurationOptions{MaxInflightRequests: 100, Recovery: false},
	)
	if err == nil {
		stream.Close()
	}
	return mockServer, err
}

// A header with a NUL byte is rejected. Copied with C.CString, the value would
// be cut at the NUL and the rest sent as a valid-looking header.
func TestHeadersProviderNulByteIsRejected(t *testing.T) {
	for _, tc := range []struct{ name, key, value string }{
		{"value", "authorization", "Bearer secret-head\x00tail"},
		{"name", "x-custom\x00header", "v"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockServer, err := openWithHeaders(t, func() (map[string]string, error) {
				return map[string]string{
					"x-databricks-zerobus-table-name": testTableName,
					"authorization":                   "Bearer ok",
					tc.key:                            tc.value,
				}, nil
			})
			if err == nil || !strings.Contains(err.Error(), "NUL byte") {
				t.Fatalf("create: err = %v, want a NUL byte error", err)
			}
			if strings.Contains(err.Error(), "secret-head") {
				t.Errorf("the error must not contain the header value: %v", err)
			}
			if auths := mockServer.GetStreamAuths(); len(auths) != 0 {
				t.Errorf("no stream may open with a rejected header, got %+v", auths)
			}
		})
	}
}

// A provider error reaches the caller in full, even if it contains a NUL byte
// or is empty.
func TestHeadersProviderErrorIsReported(t *testing.T) {
	for _, tc := range []struct{ name, message, want string }{
		{"plain", "idp unavailable", "idp unavailable"},
		{"nul", "idp unavailable\x00: tenant down", `idp unavailable\x00: tenant down`},
		{"empty", "", "HeadersProvider returned an error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockServer, err := openWithHeaders(t, func() (map[string]string, error) {
				return nil, errors.New(tc.message)
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("create: err = %v, want it to contain %q", err, tc.want)
			}
			if auths := mockServer.GetStreamAuths(); len(auths) != 0 {
				t.Errorf("no stream may open without headers, got %+v", auths)
			}
		})
	}
}

// A panicking provider fails the create instead of crashing the program.
func TestHeadersProviderPanicIsContained(t *testing.T) {
	_, err := openWithHeaders(t, func() (map[string]string, error) { panic("provider bug") })
	if err == nil || !strings.Contains(err.Error(), "HeadersProvider panicked: provider bug") {
		t.Fatalf("create: err = %v, want a contained panic", err)
	}
}
