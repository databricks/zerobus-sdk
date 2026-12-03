package tests

import (
	"strings"
	"testing"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

func openStreamForUserAgent(
	t *testing.T,
	serverURL string,
	options ...zerobus.SdkOption,
) {
	t.Helper()

	var sdk *zerobus.ZerobusSdk
	var err error
	if len(options) == 0 {
		// Exercise the original constructor as a compatibility and default
		// user-agent regression check.
		sdk, err = zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	} else {
		sdk, err = zerobus.NewZerobusSdkWithOptions(
			serverURL,
			"https://mock-uc.com",
			options...,
		)
	}
	if err != nil {
		t.Fatalf("failed to create SDK: %v", err)
	}
	defer sdk.Free()

	stream, err := sdk.CreateStreamWithHeadersProvider(
		zerobus.TableProperties{
			TableName:       testTableName,
			DescriptorProto: CreateTestDescriptorProto(),
		},
		&TestHeadersProvider{},
		&zerobus.StreamConfigurationOptions{
			MaxInflightRequests: 100,
			Recovery:            false,
		},
	)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}
	defer stream.Close()
}

func openArrowStreamForUserAgent(
	t *testing.T,
	serverURL string,
	options ...zerobus.SdkOption,
) {
	t.Helper()

	var sdk *zerobus.ZerobusSdk
	var err error
	if len(options) == 0 {
		sdk, err = zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	} else {
		sdk, err = zerobus.NewZerobusSdkWithOptions(
			serverURL,
			"https://mock-uc.com",
			options...,
		)
	}
	if err != nil {
		t.Fatalf("failed to create SDK: %v", err)
	}
	defer sdk.Free()

	schema := testArrowSchema()
	stream, err := sdk.CreateArrowStreamWithHeadersProvider(
		arrowTestTable,
		makeSchemaIPC(schema),
		&TestHeadersProvider{},
		arrowOpts(),
	)
	if err != nil {
		t.Fatalf("failed to create Arrow stream: %v", err)
	}
	defer stream.Close()
}

func startUserAgentTestServer(t *testing.T) (*MockZerobusServer, string) {
	t.Helper()

	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("failed to start mock server: %v", err)
	}
	t.Cleanup(grpcServer.Stop)
	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("user_agent_stream", 0),
	})
	return mockServer, serverURL
}

// assertGoUserAgent checks that userAgent has a Go SDK field and that the
// fields right after it are afterSDK, in order.
func assertGoUserAgent(t *testing.T, userAgent string, afterSDK ...string) {
	t.Helper()

	const sdkPrefix = "zerobus-sdk-go/"
	fields := strings.Fields(userAgent)
	sdkFieldIndex := -1
	for i, field := range fields {
		if !strings.HasPrefix(field, sdkPrefix) {
			continue
		}
		if strings.TrimPrefix(field, sdkPrefix) == "" {
			t.Fatalf("Go SDK user-agent version must not be empty: %q", userAgent)
		}
		sdkFieldIndex = i
		break
	}

	if sdkFieldIndex == -1 {
		t.Fatalf("expected Go SDK user-agent, got %q", userAgent)
	}
	for i, want := range afterSDK {
		j := sdkFieldIndex + 1 + i
		if j >= len(fields) || fields[j] != want {
			t.Fatalf("expected %q immediately after Go SDK user-agent, got %q", afterSDK, userAgent)
		}
	}
	if strings.Contains(userAgent, "zerobus-sdk-rs/") {
		t.Fatalf("user-agent must not advertise the Rust SDK: %q", userAgent)
	}
}

func TestDefaultUserAgentIdentifiesGoSdk(t *testing.T) {
	mockServer, serverURL := startUserAgentTestServer(t)

	openStreamForUserAgent(t, serverURL)

	assertGoUserAgent(t, mockServer.GetLastUserAgent())
}

func TestApplicationNameIsAppendedToUserAgent(t *testing.T) {
	mockServer, serverURL := startUserAgentTestServer(t)

	openStreamForUserAgent(
		t,
		serverURL,
		zerobus.WithApplicationName("my-app/1.0"),
	)

	assertGoUserAgent(t, mockServer.GetLastUserAgent(), "my-app/1.0")
}

func TestProducerIDGoesBeforeApplicationNameInUserAgent(t *testing.T) {
	mockServer, serverURL := startUserAgentTestServer(t)

	openStreamForUserAgent(
		t,
		serverURL,
		zerobus.WithProducerID("team/app-1"),
		zerobus.WithApplicationName("my-app/1.0"),
	)

	assertGoUserAgent(t, mockServer.GetLastUserAgent(), "producer/team/app-1", "my-app/1.0")
}

func TestEmptyApplicationNameIsIgnored(t *testing.T) {
	mockServer, serverURL := startUserAgentTestServer(t)

	openStreamForUserAgent(
		t,
		serverURL,
		zerobus.WithApplicationName("   "),
	)

	assertGoUserAgent(t, mockServer.GetLastUserAgent())
}

func TestArrowDefaultUserAgentIdentifiesGoSdk(t *testing.T) {
	mockServer, serverURL, stop, err := StartMockArrowServer()
	if err != nil {
		t.Fatalf("failed to start Arrow mock server: %v", err)
	}
	t.Cleanup(stop)

	openArrowStreamForUserAgent(t, serverURL)

	assertGoUserAgent(t, mockServer.GetLastUserAgent())
}

func TestArrowApplicationNameIsAppendedToUserAgent(t *testing.T) {
	mockServer, serverURL, stop, err := StartMockArrowServer()
	if err != nil {
		t.Fatalf("failed to start Arrow mock server: %v", err)
	}
	t.Cleanup(stop)

	openArrowStreamForUserAgent(
		t,
		serverURL,
		zerobus.WithApplicationName("my-app/1.0"),
	)

	assertGoUserAgent(t, mockServer.GetLastUserAgent(), "my-app/1.0")
}

func TestArrowProducerIDGoesBeforeApplicationNameInUserAgent(t *testing.T) {
	mockServer, serverURL, stop, err := StartMockArrowServer()
	if err != nil {
		t.Fatalf("failed to start Arrow mock server: %v", err)
	}
	t.Cleanup(stop)

	openArrowStreamForUserAgent(
		t,
		serverURL,
		zerobus.WithProducerID("team/app-1"),
		zerobus.WithApplicationName("my-app/1.0"),
	)

	assertGoUserAgent(t, mockServer.GetLastUserAgent(), "producer/team/app-1", "my-app/1.0")
}
