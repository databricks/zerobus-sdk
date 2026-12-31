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
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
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
	if IsLoopbackHost(host) || matchesNoProxy(host, firstEnvironmentValue(noProxyEnv)) {
		return nil, nil
	}
	name, value := firstEnvironmentEntry(proxyEnv)
	if value == "" {
		return nil, nil
	}

	if !strings.Contains(value, "://") {
		value = "http://" + value
	}
	proxyURL, err := url.Parse(value)
	if err != nil {
		return nil, fmt.Errorf("invalid proxy URL in %s", name)
	}
	proxyURL.Scheme = strings.ToLower(proxyURL.Scheme)
	if (proxyURL.Scheme != "http" && proxyURL.Scheme != "https") || proxyURL.Hostname() == "" {
		return nil, fmt.Errorf("proxy URL in %s must use http or https and have a host", name)
	}
	if !ValidHost(proxyURL.Host) {
		return nil, fmt.Errorf("proxy URL in %s must have one host and at most one port", name)
	}
	if proxyURL.Port() != "" && !ValidPort(proxyURL.Port()) {
		return nil, fmt.Errorf("proxy URL in %s port must be between 1 and 65535", name)
	}
	return proxyURL, nil
}

// ValidHost reports whether hostport, the host and port of a URL, is one host
// and at most one port, as net.SplitHostPort reads them. The gRPC dialer splits
// the target with net.SplitHostPort, so a value it rejects can never connect.
// url.Parse accepts "host:1:2", "host]:443" and "ho[st:443"; this rejects them.
// A hostport without a port is checked with a placeholder port.
func ValidHost(hostport string) bool {
	if _, _, err := net.SplitHostPort(hostport); err == nil {
		return true
	}
	_, _, err := net.SplitHostPort(hostport + ":443")
	return err == nil
}

// ValidPort reports whether port is a decimal TCP port from 1 to 65535.
func ValidPort(port string) bool {
	for i := 0; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return false
		}
	}
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= 65535
}

func firstEnvironmentEntry(names []string) (name, value string) {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return name, value
		}
	}
	return "", ""
}

// IsLoopbackHost reports whether host is localhost or a loopback IP.
func IsLoopbackHost(host string) bool {
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return true
	}
	// netip, unlike net.ParseIP, accepts a zoned address such as "::1%lo".
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback()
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

var (
	defaultTransportOnce sync.Once
	defaultTransport     http.RoundTripper
)

func sharedTransport() http.RoundTripper {
	defaultTransportOnce.Do(func() {
		defaultTransport = configureDefaultTransport(http.DefaultTransport)
	})
	return defaultTransport
}

// DefaultHTTPClient returns a client that uses the shared proxy-aware transport.
func DefaultHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Transport: sharedTransport(), Timeout: timeout}
}

// SelectsProxy reports whether client uses the shared transport and that
// transport selects its proxy with HTTPProxy. It is false when the application
// replaced http.DefaultTransport with a RoundTripper that is not an
// *http.Transport: the SDK uses that RoundTripper with its own proxy settings.
func SelectsProxy(client *http.Client) bool {
	return selectsProxy(client, sharedTransport())
}

// selectsProxy reports whether client uses shared and shared selects its proxy
// with HTTPProxy, which configureDefaultTransport sets only on an
// *http.Transport.
func selectsProxy(client *http.Client, shared http.RoundTripper) bool {
	_, proxied := shared.(*http.Transport)
	return proxied && client != nil && client.Transport == shared
}

// configureDefaultTransport returns the transport for SDK-managed HTTP
// requests. It sets HTTPProxy on a clone of an *http.Transport and returns
// any other RoundTripper unchanged.
func configureDefaultTransport(transport http.RoundTripper) http.RoundTripper {
	if httpTransport, ok := transport.(*http.Transport); ok {
		httpTransport = httpTransport.Clone()
		httpTransport.Proxy = HTTPProxy
		return httpTransport
	}
	return transport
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
	if reader.Buffered() == 0 {
		return conn, nil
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
