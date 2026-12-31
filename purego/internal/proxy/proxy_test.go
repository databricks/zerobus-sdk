package proxy

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

func clearProxyEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range append(append([]string{}, proxyEnv...), noProxyEnv...) {
		t.Setenv(name, "")
	}
}

type roundTripperStub struct{}

func (*roundTripperStub) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, nil
}

func TestConfigureDefaultTransportPreservesReplacement(t *testing.T) {
	replacement := &roundTripperStub{}
	if got := configureDefaultTransport(replacement); got != replacement {
		t.Errorf("transport = %T, want the replaced DefaultTransport", got)
	}
	if got, ok := configureDefaultTransport(&http.Transport{}).(*http.Transport); !ok || got.Proxy == nil {
		t.Error("*http.Transport does not select proxies with HTTPProxy")
	}
}

func TestSelectsProxyOnlyForSharedTransport(t *testing.T) {
	if !SelectsProxy(DefaultHTTPClient(time.Second)) {
		t.Error("SelectsProxy(DefaultHTTPClient) = false, want true")
	}
	if SelectsProxy(&http.Client{Transport: &roundTripperStub{}}) {
		t.Error("SelectsProxy(custom transport) = true, want false")
	}
	if SelectsProxy(nil) {
		t.Error("SelectsProxy(nil) = true, want false")
	}
	// A replaced DefaultTransport that is not an *http.Transport is shared but
	// keeps its own proxy settings.
	stub := &roundTripperStub{}
	if selectsProxy(&http.Client{Transport: stub}, stub) {
		t.Error("selectsProxy(shared RoundTripper stub) = true, want false")
	}
}

func TestFromEnvironmentUsesGRPCPrecedence(t *testing.T) {
	names := []string{
		"grpc_proxy", "GRPC_PROXY", "https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY",
	}
	for i, name := range names {
		t.Run(name, func(t *testing.T) {
			clearProxyEnvironment(t)
			for j := i; j < len(names); j++ {
				t.Setenv(names[j], "http://"+names[j]+".example:3128")
			}

			proxyURL, err := FromEnvironment("service.example.com")
			if err != nil {
				t.Fatalf("FromEnvironment: %v", err)
			}
			if got, want := proxyURL.Host, name+".example:3128"; got != want {
				t.Errorf("proxy host = %q, want %q", got, want)
			}
		})
	}
}

func TestEachNoProxyEnvironmentFallback(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("grpc_proxy", "http://proxy.example:3128")
	names := []string{"no_grpc_proxy", "NO_GRPC_PROXY", "no_proxy", "NO_PROXY"}
	for i := len(names) - 1; i >= 0; i-- {
		t.Setenv(names[i], fmt.Sprintf("target%d.example", i))
		got, err := FromEnvironment(fmt.Sprintf("target%d.example", i))
		if err != nil || got != nil {
			t.Errorf("%s bypass = %v, %v; want nil, nil", names[i], got, err)
		}
		got, err = FromEnvironment("target99.example")
		if err != nil || got == nil {
			t.Errorf("%s unmatched = %v, %v; want proxy", names[i], got, err)
		}
	}
}

func TestFromEnvironmentUsesNoProxyPrecedence(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("grpc_proxy", "http://proxy.example:3128")
	t.Setenv("no_grpc_proxy", "other.example")
	t.Setenv("NO_PROXY", "*")

	proxyURL, err := FromEnvironment("service.example.com")
	if err != nil {
		t.Fatalf("FromEnvironment: %v", err)
	}
	if proxyURL == nil || proxyURL.Host != "proxy.example:3128" {
		t.Errorf("FromEnvironment = %v, want proxy.example:3128", proxyURL)
	}
}

func TestFromEnvironmentParsesSchemeLessProxy(t *testing.T) {
	for _, value := range []string{"proxy.corp:3128", "10.0.0.1:3128"} {
		t.Run(value, func(t *testing.T) {
			clearProxyEnvironment(t)
			t.Setenv("HTTPS_PROXY", value)

			proxyURL, err := FromEnvironment("service.example.com")
			if err != nil {
				t.Fatalf("FromEnvironment: %v", err)
			}
			if got, want := proxyURL.String(), "http://"+value; got != want {
				t.Errorf("proxy URL = %q, want %q", got, want)
			}
		})
	}
}

func TestFromEnvironmentChecksProxyPortRange(t *testing.T) {
	tests := []struct {
		value   string
		wantErr bool
		wantMsg string
	}{
		{value: "http://proxy.example:1:2", wantErr: true, wantMsg: "proxy URL in grpc_proxy must have one host and at most one port"},
		{value: "http://proxy.example:1]:2", wantErr: true, wantMsg: "proxy URL in grpc_proxy must have one host and at most one port"},
		{value: "http://proxy.example]:2", wantErr: true, wantMsg: "proxy URL in grpc_proxy must have one host and at most one port"},
		{value: "http://proxy.example:0", wantErr: true},
		{value: "proxy.example:0", wantErr: true},
		{value: "https://proxy.example:65536", wantErr: true},
		{value: "http://proxy.example:1"},
		{value: "https://proxy.example:65535"},
		{value: "http://proxy.example"},
	}
	for _, tc := range tests {
		t.Run(tc.value, func(t *testing.T) {
			clearProxyEnvironment(t)
			t.Setenv("grpc_proxy", tc.value)

			proxyURL, err := FromEnvironment("service.example.com")
			if tc.wantErr {
				if err == nil || proxyURL != nil {
					t.Fatalf("FromEnvironment = %v, %v; want error", proxyURL, err)
				}
				want := "proxy URL in grpc_proxy port must be between 1 and 65535"
				if tc.wantMsg != "" {
					want = tc.wantMsg
				}
				if got := err.Error(); got != want {
					t.Errorf("error = %q, want %q", got, want)
				}
				return
			}
			if err != nil || proxyURL == nil {
				t.Fatalf("FromEnvironment = %v, %v; want proxy", proxyURL, err)
			}
		})
	}
}

func TestValidHostAgreesWithSplitHostPort(t *testing.T) {
	tests := []struct {
		hostport string
		want     bool
	}{
		{"host.example", true},
		{"host.example:443", true},
		{"[::1]", true},
		{"[::1]:443", true},
		{"[fe80::1%25eth0]:443", true},
		{"host.example:1:443", false},
		{"host.example:1]:443", false},
		{"host.example]:443", false},
		{"ho[st.example:443", false},
		{"[::1]]:443", false},
		{"[::1]x:443", false},
		{"[a[b]:443", false},
	}
	for _, tc := range tests {
		if got := ValidHost(tc.hostport); got != tc.want {
			t.Errorf("ValidHost(%q) = %v, want %v", tc.hostport, got, tc.want)
		}
	}
}

func TestFromEnvironmentBypassesLoopbackHosts(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("grpc_proxy", "invalid-proxy-value")
	t.Setenv("no_grpc_proxy", "other.example")

	for _, host := range []string{"localhost", "localhost.", "127.0.0.1", "::1", "::1%lo"} {
		t.Run(host, func(t *testing.T) {
			proxyURL, err := FromEnvironment(host)
			if err != nil || proxyURL != nil {
				t.Errorf("FromEnvironment(%q) = %v, %v; want nil, nil", host, proxyURL, err)
			}
		})
	}
}

func TestInvalidProxyURLDoesNotExposeCredentials(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("grpc_proxy", "http://proxy-user:secret@proxy.example:bad")

	_, err := FromEnvironment("service.example.com")
	if err == nil {
		t.Fatal("FromEnvironment succeeded, want invalid proxy URL error")
	}
	if strings.Contains(err.Error(), "proxy-user") || strings.Contains(err.Error(), "secret") {
		t.Errorf("proxy error exposes credentials: %v", err)
	}
	if got, want := err.Error(), "invalid proxy URL in grpc_proxy"; got != want {
		t.Errorf("proxy error = %q, want %q", got, want)
	}
}

func TestFromEnvironmentMatchesSuffixAndWildcard(t *testing.T) {
	if !matchesNoProxy("api.example.com", "example.com") {
		t.Error("suffix entry did not match host")
	}
	if matchesNoProxy("notexample.com", "example.com") {
		t.Error("suffix entry matched a partial label")
	}
	if !matchesNoProxy("api.example.com", "*") {
		t.Error("wildcard did not match host")
	}
}

func TestHTTPProxyUsesSameEnvironmentSelection(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("grpc_proxy", "http://grpc-proxy:3128")
	t.Setenv("HTTPS_PROXY", "http://https-proxy:3128")

	client := DefaultHTTPClient(5 * time.Second)
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport type = %T, want *http.Transport", client.Transport)
	}
	request, err := http.NewRequest(http.MethodGet, "https://service.example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	proxyURL, err := transport.Proxy(request)
	if err != nil {
		t.Fatalf("HTTP proxy: %v", err)
	}
	if got, want := proxyURL.Host, "grpc-proxy:3128"; got != want {
		t.Errorf("proxy host = %q, want %q", got, want)
	}
}

func TestHTTPClientUsesLocalConnectProxy(t *testing.T) {
	clearProxyEnvironment(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()

	proxyListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxyListener.Close()
	t.Setenv("https_proxy", "http://"+proxyListener.Addr().String())

	targetSeen := make(chan string, 1)
	go func() {
		clientConn, err := proxyListener.Accept()
		if err != nil {
			return
		}
		defer clientConn.Close()
		reader := bufio.NewReader(clientConn)
		request, err := http.ReadRequest(reader)
		if err != nil {
			return
		}
		targetSeen <- request.Host
		upstream, err := net.Dial("tcp", server.Listener.Addr().String())
		if err != nil {
			return
		}
		defer upstream.Close()
		if _, err := io.WriteString(clientConn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
			return
		}
		go func() {
			_, _ = io.Copy(upstream, reader)
			_ = upstream.Close()
		}()
		_, _ = io.Copy(clientConn, upstream)
	}()

	serverTransport := server.Client().Transport.(*http.Transport).Clone()
	serverTransport.Proxy = HTTPProxy
	serverTransport.TLSClientConfig.ServerName = "127.0.0.1"
	client := &http.Client{Transport: serverTransport, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	target := "https://service.example.com:" + strings.TrimPrefix(server.Listener.Addr().String(), "127.0.0.1:")
	response, err := client.Get(target)
	if err != nil {
		t.Fatalf("HTTP GET through proxy: %v", err)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	if got := string(body); got != "ok" {
		t.Errorf("response body = %q, want ok", got)
	}
	if err := response.Body.Close(); err != nil {
		t.Errorf("close response body: %v", err)
	}
	client.CloseIdleConnections()
	select {
	case got := <-targetSeen:
		if want := strings.TrimPrefix(target, "https://"); got != want {
			t.Errorf("CONNECT target = %q, want %q", got, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("proxy received no CONNECT request")
	}
}

func TestDefaultHTTPClientSharesTransport(t *testing.T) {
	clearProxyEnvironment(t)
	defaultBefore := http.DefaultTransport
	defaultTransport, ok := defaultBefore.(*http.Transport)
	if !ok {
		t.Fatalf("http.DefaultTransport type = %T, want *http.Transport", defaultBefore)
	}
	defaultProxy := reflect.ValueOf(defaultTransport.Proxy).Pointer()

	first := DefaultHTTPClient(5 * time.Second)
	second := DefaultHTTPClient(10 * time.Second)
	if first.Transport != second.Transport {
		t.Fatal("DefaultHTTPClient returned different transports")
	}
	if first.Timeout != 5*time.Second || second.Timeout != 10*time.Second {
		t.Errorf("timeouts = %v and %v, want 5s and 10s", first.Timeout, second.Timeout)
	}
	if http.DefaultTransport != defaultBefore {
		t.Error("DefaultHTTPClient replaced http.DefaultTransport")
	}
	currentDefault, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		t.Fatalf("http.DefaultTransport type = %T, want *http.Transport", http.DefaultTransport)
	}
	if got := reflect.ValueOf(currentDefault.Proxy).Pointer(); got != defaultProxy {
		t.Error("DefaultHTTPClient changed http.DefaultTransport.Proxy")
	}
}

func TestDialerStopsWhenConnectIsCanceled(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	proxyURL, err := url.Parse("http://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	requestSeen := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err == nil {
			close(requestSeen)
			_, _ = io.Copy(io.Discard, conn)
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		conn, err := Dialer(proxyURL)(ctx, "target.example:443")
		if conn != nil {
			_ = conn.Close()
		}
		result <- err
	}()
	select {
	case <-requestSeen:
	case <-time.After(3 * time.Second):
		t.Fatal("proxy did not receive CONNECT")
	}
	cancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("dial succeeded after cancellation")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("dial did not stop on cancellation")
	}
}

func TestDialerConnectsThroughLocalProxy(t *testing.T) {
	clearProxyEnvironment(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	t.Setenv("grpc_proxy", "http://user:secret@"+listener.Addr().String())

	type connectRequest struct {
		method string
		host   string
		auth   string
	}
	requestSeen := make(chan connectRequest, 1)
	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		request, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			serverErr <- err
			return
		}
		requestSeen <- connectRequest{
			method: request.Method,
			host:   request.Host,
			auth:   request.Header.Get("Proxy-Authorization"),
		}
		_, err = fmt.Fprint(conn, "HTTP/1.1 200 Connection established\r\n\r\nready")
		serverErr <- err
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	proxyURL, err := FromEnvironment("target.example")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := Dialer(proxyURL)(ctx, "target.example:443")
	if err != nil {
		t.Fatalf("Dialer: %v", err)
	}
	defer conn.Close()
	if err := <-serverErr; err != nil {
		t.Fatalf("proxy server: %v", err)
	}

	request := <-requestSeen
	if request.method != http.MethodConnect {
		t.Errorf("request method = %q, want CONNECT", request.method)
	}
	if request.host != "target.example:443" {
		t.Errorf("request host = %q, want target.example:443", request.host)
	}
	if got, want := request.auth, "Basic dXNlcjpzZWNyZXQ="; got != want {
		t.Errorf("Proxy-Authorization = %q, want %q", got, want)
	}
	data := make([]byte, len("ready"))
	if _, err := io.ReadFull(conn, data); err != nil {
		t.Fatalf("read tunneled data: %v", err)
	}
	if got := string(data); got != "ready" {
		t.Errorf("tunneled data = %q, want ready", got)
	}
}

func TestDialerReturnsRawConnWithoutBufferedData(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	proxyURL, err := url.Parse("http://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	serverDone := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer conn.Close()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			serverDone <- err
			return
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
			serverDone <- err
			return
		}
		_, err = io.Copy(io.Discard, conn)
		serverDone <- err
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := Dialer(proxyURL)(ctx, "target.example:443")
	if err != nil {
		t.Fatalf("Dialer: %v", err)
	}
	if _, ok := conn.(*net.TCPConn); !ok {
		_ = conn.Close()
		t.Fatalf("connection type = %T, want *net.TCPConn", conn)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("close connection: %v", err)
	}
	if err := <-serverDone; err != nil {
		t.Fatalf("proxy server: %v", err)
	}
}

func TestDialerRejectsNon200Connect(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	proxyURL, err := url.Parse("http://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			serverErr <- err
			return
		}
		_, err = io.WriteString(conn,
			"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")
		serverErr <- err
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := Dialer(proxyURL)(ctx, "target.example:443")
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "407 Proxy Authentication Required") {
		t.Fatalf("Dialer error = %v, want 407 proxy response", err)
	}
	if err := <-serverErr; err != nil {
		t.Fatalf("proxy server: %v", err)
	}
}
