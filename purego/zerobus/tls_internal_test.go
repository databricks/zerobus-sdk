package zerobus

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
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

func TestHTTPClientUsesHTTP1WhenHTTP2HandlerMissing(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	roots := server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs

	original := http.DefaultTransport
	base, ok := original.(*http.Transport)
	if !ok {
		t.Fatal("http.DefaultTransport is not an *http.Transport")
	}
	wrapped := base.Clone()
	wrapped.Proxy = nil
	targetAddr := server.Listener.Addr().String()
	wrapped.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, targetAddr)
	}
	wrapped.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	http.DefaultTransport = wrapped
	t.Cleanup(func() { http.DefaultTransport = original })

	client := newHTTPClient(managedTLS{roots: roots})
	t.Cleanup(client.CloseIdleConnections)
	targetURL := strings.Replace(server.URL, "127.0.0.1", "example.com", 1)
	resp, err := client.Get(targetURL)
	if err != nil {
		t.Fatalf("GET with an HTTP/1-only transport: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
}

func TestHTTPClientTLSHandshakeTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	t.Cleanup(func() { _ = listener.Close() })

	client := newHTTPClient(managedTLS{})
	transport := client.Transport.(*http.Transport)
	transport.TLSHandshakeTimeout = 100 * time.Millisecond
	t.Cleanup(client.CloseIdleConnections)

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = transport.DialTLSContext(ctx, "tcp", listener.Addr().String())
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("TLS dial succeeded against a silent listener")
	}
	if elapsed > 750*time.Millisecond {
		t.Fatalf("TLS dial took %v, want the %v transport timeout", elapsed, transport.TLSHandshakeTimeout)
	}
	conn := <-accepted
	_ = conn.Close()
}

func startHTTPConnectProxy(t *testing.T, target string) *url.URL {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveConnectProxy(t, listener, target)
	return &url.URL{Scheme: "http", Host: listener.Addr().String()}
}

// serveConnectProxy serves CONNECT requests on listener, each one tunneled to
// target, until the test ends.
func serveConnectProxy(t *testing.T, listener net.Listener, target string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				req, err := http.ReadRequest(reader)
				if err != nil || req.Method != http.MethodConnect {
					return
				}
				upstream, err := net.DialTimeout("tcp", target, time.Second)
				if err != nil {
					return
				}
				defer upstream.Close()
				if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
					return
				}
				copied := make(chan struct{})
				go func() {
					_, _ = io.Copy(upstream, reader)
					close(copied)
				}()
				_, _ = io.Copy(conn, upstream)
				_ = upstream.Close()
				<-copied
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
}

func TestHTTPClientVerifiesTLSThroughProxy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		host      string
		untrusted bool
		wantError string
	}{
		{name: "trusted name", host: "example.com"},
		{name: "untrusted CA", host: "example.com", untrusted: true, wantError: "certificate signed by unknown authority"},
		{name: "wrong name", host: "wrong.example", wantError: "not wrong.example"},
		{name: "IP target", host: "127.0.0.1", wantError: "TLS server name is empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "ok")
			}))
			defer server.Close()
			_, port, err := net.SplitHostPort(server.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			proxy := startHTTPConnectProxy(t, server.Listener.Addr().String())
			roots := server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
			if tc.untrusted {
				roots = x509.NewCertPool()
			}
			client := newHTTPClient(managedTLS{roots: roots})
			transport := client.Transport.(*http.Transport)
			transport.Proxy = http.ProxyURL(proxy)
			t.Cleanup(client.CloseIdleConnections)

			resp, err := client.Get("https://" + net.JoinHostPort(tc.host, port))
			if tc.wantError == "" {
				if err != nil {
					t.Fatalf("GET through proxy: %v", err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
				}
				return
			}
			if err == nil {
				if resp != nil {
					_ = resp.Body.Close()
				}
				t.Fatalf("GET through proxy succeeded, want error containing %q", tc.wantError)
			}
			if !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("GET through proxy error = %v, want substring %q", err, tc.wantError)
			}
		})
	}
}

// TestHTTPClientSendsNoClientIdentityToHTTPSProxy pins that the handshake
// with an https:// proxy offers no client certificate, also when the proxy asks
// for one, while the server behind it gets the client identity.
func TestHTTPClientSendsNoClientIdentityToHTTPSProxy(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "%d", len(r.TLS.PeerCertificates))
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	server.StartTLS()
	defer server.Close()
	_, port, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	// The proxy and the client identity reuse the server certificate, which
	// is valid for 127.0.0.1 and trusted by roots.
	serverCert := server.TLS.Certificates[0]
	proxyCerts := make(chan int, 4)
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveConnectProxy(t, tls.NewListener(raw, &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequestClientCert,
		VerifyConnection: func(state tls.ConnectionState) error {
			proxyCerts <- len(state.PeerCertificates)
			return nil
		},
	}), server.Listener.Addr().String())

	original := http.DefaultTransport
	base, ok := original.(*http.Transport)
	if !ok {
		t.Fatal("http.DefaultTransport is not an *http.Transport")
	}
	proxied := base.Clone()
	proxied.Proxy = http.ProxyURL(&url.URL{Scheme: "https", Host: raw.Addr().String()})
	http.DefaultTransport = proxied
	t.Cleanup(func() { http.DefaultTransport = original })

	roots := server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	client := newHTTPClient(managedTLS{roots: roots, identity: identityOf(t, serverCert)})
	t.Cleanup(client.CloseIdleConnections)
	resp, err := client.Get("https://" + net.JoinHostPort("example.com", port))
	if err != nil {
		t.Fatalf("GET through the https proxy: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "1" {
		t.Errorf("server got %q client certificates, want 1", body)
	}
	if got := <-proxyCerts; got != 0 {
		t.Fatalf("proxy handshake got %d client certificates, want 0", got)
	}
}

// identityOf returns an in-memory client identity that holds cert.
func identityOf(t *testing.T, cert tls.Certificate) *clientIdentitySource {
	t.Helper()
	keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	return &clientIdentitySource{
		option: "WithClientIdentityPEM",
		cert:   pemBytes("WithClientIdentityPEM", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})),
		key:    pemBytes("WithClientIdentityPEM", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})),
	}
}

// TestClientCertificateChecksOnlySignatureSchemes pins that the client
// identity is sent when the server's CA list does not name its issuer, but not
// when the server accepts none of the key's signature schemes.
func TestClientCertificateChecksOnlySignatureSchemes(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	server.Close()
	m := managedTLS{identity: identityOf(t, server.TLS.Certificates[0])}
	cfg, err := m.clientConfig()
	if err != nil {
		t.Fatal(err)
	}
	for _, get := range []func(*tls.CertificateRequestInfo) (*tls.Certificate, error){cfg.GetClientCertificate, m.clientCertificate} {
		cri := &tls.CertificateRequestInfo{
			AcceptableCAs:    [][]byte{[]byte("other CA")},
			SignatureSchemes: []tls.SignatureScheme{tls.PSSWithSHA256, tls.ECDSAWithP256AndSHA256},
			Version:          tls.VersionTLS13,
		}
		if cert, err := get(cri); err != nil || len(cert.Certificate) == 0 {
			t.Errorf("CA list without the issuer: certificate = %v, %v; want it sent", cert, err)
		}
		cri.SignatureSchemes = []tls.SignatureScheme{tls.Ed25519}
		if cert, err := get(cri); err != nil || len(cert.Certificate) != 0 {
			t.Errorf("no accepted signature scheme: sent %d certificates, %v; want none", len(cert.Certificate), err)
		}
	}
}
