// Package proxy selects the proxy used by gRPC and HTTP connections.
package proxy

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
)

var proxyEnv = []string{
	"grpc_proxy", "GRPC_PROXY",
	"https_proxy", "HTTPS_PROXY",
	"http_proxy", "HTTP_PROXY",
}

var noProxyEnv = []string{
	"no_grpc_proxy", "NO_GRPC_PROXY", "no_proxy", "NO_PROXY",
}

// FromEnvironment returns the proxy for host, or nil when it must connect
// directly. It follows gRPC's proxy and no-proxy environment variable order.
func FromEnvironment(host string) (*url.URL, error) {
	if isLoopbackHost(host) || matchesNoProxy(host, firstEnvironmentValue(noProxyEnv)) {
		return nil, nil
	}
	name, value := firstEnvironmentEntry(proxyEnv)
	if value == "" {
		return nil, nil
	}

	proxyURL, err := url.Parse(value)
	if err != nil {
		if strings.Contains(value, "://") {
			return nil, fmt.Errorf("invalid proxy URL in %s", name)
		}
		proxyURL, err = url.Parse("http://" + value)
	} else if proxyURL.Scheme == "" || proxyURL.Hostname() == "" {
		proxyURL, err = url.Parse("http://" + value)
	}
	if err != nil {
		return nil, fmt.Errorf("invalid proxy URL in %s", name)
	}
	proxyURL.Scheme = strings.ToLower(proxyURL.Scheme)
	if (proxyURL.Scheme != "http" && proxyURL.Scheme != "https") || proxyURL.Hostname() == "" {
		return nil, fmt.Errorf("proxy URL in %s must use http or https and have a host", name)
	}
	return proxyURL, nil
}

func firstEnvironmentEntry(names []string) (name, value string) {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return name, value
		}
	}
	return "", ""
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// HTTPProxy returns the environment-selected proxy for an HTTP request.
func HTTPProxy(req *http.Request) (*url.URL, error) {
	return FromEnvironment(req.URL.Hostname())
}

// Dialer returns a dialer for the selected proxy. The caller must pass an
// unresolved target so the proxy can resolve the endpoint.
func Dialer(proxyURL *url.URL) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, target string) (net.Conn, error) {
		return dialTunnel(ctx, proxyURL, target)
	}
}

// ConfigureHTTPClient applies environment proxy selection to SDK HTTP requests.
// It preserves an explicit proxy function and a custom RoundTripper.
func ConfigureHTTPClient(client *http.Client) *http.Client {
	configured := *client
	switch transport := client.Transport.(type) {
	case nil:
		if defaultTransport, ok := http.DefaultTransport.(*http.Transport); ok {
			defaultTransport = defaultTransport.Clone()
			defaultTransport.Proxy = HTTPProxy
			configured.Transport = defaultTransport
		} else {
			configured.Transport = http.DefaultTransport
		}
	case *http.Transport:
		if transport.Proxy == nil {
			transport = transport.Clone()
			transport.Proxy = HTTPProxy
			configured.Transport = transport
		}
	}
	return &configured
}

func firstEnvironmentValue(names []string) string {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return value
		}
	}
	return ""
}

func matchesNoProxy(host, entries string) bool {
	if entries == "" {
		return false
	}
	if strings.TrimSpace(entries) == "*" {
		return true
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	for _, entry := range strings.Split(entries, ",") {
		entry = strings.TrimPrefix(strings.TrimSpace(entry), ".")
		entry = strings.TrimSuffix(strings.ToLower(entry), ".")
		if entry != "" && (host == entry || strings.HasSuffix(host, "."+entry)) {
			return true
		}
	}
	return false
}

func dialDirect(ctx context.Context, target string) (net.Conn, error) {
	// Match grpc-go's TCP dialer: enable the OS defaults without overriding
	// their idle, interval, or probe-count values.
	dialer := &net.Dialer{
		KeepAlive: -1,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     -1,
			Interval: -1,
			Count:    -1,
		},
	}
	return dialer.DialContext(ctx, "tcp", target)
}

func dialTunnel(ctx context.Context, proxyURL *url.URL, target string) (net.Conn, error) {
	port := proxyURL.Port()
	if port == "" {
		if proxyURL.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	proxyAddress := net.JoinHostPort(proxyURL.Hostname(), port)
	conn, err := dialDirect(ctx, proxyAddress)
	if err != nil {
		return nil, fmt.Errorf("connect to proxy: %w", err)
	}
	// CONNECT writes and response reads must also stop on cancellation.
	rawConn := conn
	stopCancel := context.AfterFunc(ctx, func() { _ = rawConn.Close() })
	defer stopCancel()
	if proxyURL.Scheme == "https" {
		tlsConn := tls.Client(conn, &tls.Config{
			ServerName: proxyURL.Hostname(),
			MinVersion: tls.VersionTLS12,
		})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("connect to HTTPS proxy: %w", err)
		}
		conn = tlsConn
	}

	request := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: target},
		Host:   target,
		Header: make(http.Header),
	}
	if proxyURL.User != nil {
		password, _ := proxyURL.User.Password()
		credentials := proxyURL.User.Username() + ":" + password
		request.Header.Set("Proxy-Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(credentials)))
	}
	if err := request.Write(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("send CONNECT request: %w", err)
	}

	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, request)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("read CONNECT response: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		_ = conn.Close()
		_ = response.Body.Close()
		return nil, fmt.Errorf("CONNECT to %s failed: %s", target, response.Status)
	}
	if !stopCancel() {
		_ = conn.Close()
		return nil, ctx.Err()
	}
	return &bufferedConn{Conn: conn, reader: reader}, nil
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}
