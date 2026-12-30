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

func TestFromEnvironmentUsesGRPCPrecedence(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("grpc_proxy", "http://grpc-lower:3128")
	t.Setenv("GRPC_PROXY", "http://grpc-upper:3128")
	t.Setenv("https_proxy", "http://https-lower:3128")
	t.Setenv("HTTPS_PROXY", "http://https-upper:3128")
	t.Setenv("http_proxy", "http://http-lower:3128")
	t.Setenv("HTTP_PROXY", "http://http-upper:3128")

	proxyURL, err := FromEnvironment("service.example.com")
	if err != nil {
		t.Fatalf("FromEnvironment: %v", err)
	}
	if got, want := proxyURL.Host, "grpc-lower:3128"; got != want {
		t.Errorf("proxy host = %q, want %q", got, want)
	}
}

func TestEachProxyEnvironmentFallback(t *testing.T) {
	clearProxyEnvironment(t)
	for i := len(proxyEnv) - 1; i >= 0; i-- {
		t.Setenv(proxyEnv[i], "http://"+proxyEnv[i]+".example:3128")
		got, err := FromEnvironment("target.example")
		if err != nil {
			t.Fatal(err)
		}
		want := proxyEnv[i] + ".example:3128"
		if got.Host != want {
			t.Errorf("%s selected %q, want %q", proxyEnv[i], got.Host, want)
		}
	}
}

func TestEachNoProxyEnvironmentFallback(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("grpc_proxy", "http://proxy.example:3128")
	for i := len(noProxyEnv) - 1; i >= 0; i-- {
		t.Setenv(noProxyEnv[i], fmt.Sprintf("target%d.example", i))
		got, err := FromEnvironment(fmt.Sprintf("target%d.example", i))
		if err != nil || got != nil {
			t.Errorf("%s bypass = %v, %v; want nil, nil", noProxyEnv[i], got, err)
		}
		got, err = FromEnvironment("target99.example")
		if err != nil || got == nil {
			t.Errorf("%s unmatched = %v, %v; want proxy", noProxyEnv[i], got, err)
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

func TestFromEnvironmentBypassesLoopbackHosts(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("grpc_proxy", "invalid-proxy-value")
	t.Setenv("no_grpc_proxy", "other.example")

	for _, host := range []string{"localhost", "127.0.0.1", "::1"} {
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

	client := ConfigureHTTPClient(&http.Client{})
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
	serverTransport.Proxy = nil
	serverTransport.TLSClientConfig.ServerName = "127.0.0.1"
	client := ConfigureHTTPClient(&http.Client{Transport: serverTransport, Timeout: 5 * time.Second})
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

func TestConfigureHTTPClientPreservesCustomProxy(t *testing.T) {
	clearProxyEnvironment(t)
	customURL, err := url.Parse("http://custom-proxy:3128")
	if err != nil {
		t.Fatal(err)
	}
	customTransport := &http.Transport{Proxy: http.ProxyURL(customURL)}
	client := ConfigureHTTPClient(&http.Client{Transport: customTransport})
	got, err := client.Transport.(*http.Transport).Proxy(&http.Request{URL: &url.URL{Host: "service.example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	if got.Host != customURL.Host {
		t.Errorf("proxy host = %q, want %q", got.Host, customURL.Host)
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
	if !strings.HasPrefix(request.auth, "Basic ") {
		t.Errorf("Proxy-Authorization = %q, want Basic credentials", request.auth)
	}
	data := make([]byte, len("ready"))
	if _, err := conn.Read(data); err != nil {
		t.Fatalf("read tunneled data: %v", err)
	}
	if got := string(data); got != "ready" {
		t.Errorf("tunneled data = %q, want ready", got)
	}
}
