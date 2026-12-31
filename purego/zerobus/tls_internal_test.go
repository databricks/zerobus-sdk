package zerobus

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"github.com/databricks/zerobus-sdk/purego/internal/ucschema"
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

// testPEMPair returns a self-signed certificate and its key as PEM.
func testPEMPair(t *testing.T, name string) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

// TestTLSWatchReportsOnlyUsableChanges pins when a TLS file check replaces a
// connection: only for files that differ from the latest dial and that a
// handshake can use.
func TestTLSWatchReportsOnlyUsableChanges(t *testing.T) {
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	caOne, _ := testPEMPair(t, "ca-one")
	caTwo, _ := testPEMPair(t, "ca-two")
	certOne, keyOne := testPEMPair(t, "client-one")
	certTwo, keyTwo := testPEMPair(t, "client-two")
	write(caPath, caOne)
	write(certPath, certOne)
	write(keyPath, keyOne)
	managed, err := newManagedTLS(tlsSources{
		ca: []pemSource{pemFile("WithCACertificateFile", caPath)},
		identity: &clientIdentitySource{
			option: "WithClientIdentityFiles",
			cert:   pemFile("WithClientIdentityFiles", certPath),
			key:    pemFile("WithClientIdentityFiles", keyPath),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	watch := &tlsWatch{tls: managed}
	dial := watch.dialer(func(*tlsFileState) (*transport.Conn, error) { return nil, nil })
	mustDial := func() {
		t.Helper()
		if _, err := dial(); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(step string, want bool) {
		t.Helper()
		if got := watch.changed(); got != want {
			t.Errorf("%s: changed = %v, want %v", step, got, want)
		}
	}

	mustDial()
	expect("unchanged files", false)
	write(certPath, certOne)
	write(keyPath, keyOne)
	expect("identical rewrite", false)
	if err := os.Remove(keyPath); err != nil {
		t.Fatal(err)
	}
	expect("missing key", false)
	write(certPath, certTwo)
	write(keyPath, keyOne)
	expect("key of another certificate", false)
	write(keyPath, keyTwo)
	expect("new pair", true)
	mustDial()
	expect("after the dial for the new pair", false)
	write(caPath, caTwo)
	expect("new CA", true)

	// A dial records the files that the check saw, also when they changed
	// again in between, so a half-done rotation that is undone causes no
	// second reconnect.
	if err := os.Remove(keyPath); err != nil {
		t.Fatal(err)
	}
	mustDial()
	write(keyPath, keyTwo)
	expect("files back to what the check saw", false)
}

// TestTLSWatchDialUsesCheckedFiles pins that a dial builds its TLS settings
// from the files that the check read, not from a later read. The files change
// back between the check and the dial; the connection must still use what the
// check saw, which is also what the dial records.
func TestTLSWatchDialUsesCheckedFiles(t *testing.T) {
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	caOne, _ := testPEMPair(t, "ca-one")
	caTwo, _ := testPEMPair(t, "ca-two")
	certOne, keyOne := testPEMPair(t, "client-one")
	certTwo, keyTwo := testPEMPair(t, "client-two")
	write(caPath, caOne)
	write(certPath, certOne)
	write(keyPath, keyOne)
	managed, err := newManagedTLS(tlsSources{
		ca: []pemSource{pemFile("WithCACertificateFile", caPath)},
		identity: &clientIdentitySource{
			option: "WithClientIdentityFiles",
			cert:   pemFile("WithClientIdentityFiles", certPath),
			key:    pemFile("WithClientIdentityFiles", keyPath),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	watch := &tlsWatch{tls: managed}
	var dialed *tls.Config
	dial := watch.dialer(func(files *tlsFileState) (*transport.Conn, error) {
		creds := newGRPCTLSCredentials(managed, files).(grpcTLSCredentials)
		cfg, err := creds.tls.clientConfigFrom(creds.files)
		dialed = cfg
		return nil, err
	})
	if _, err := dial(); err != nil {
		t.Fatal(err)
	}

	write(caPath, caTwo)
	write(certPath, certTwo)
	write(keyPath, keyTwo)
	if !watch.changed() {
		t.Fatal("changed = false for a new CA and pair")
	}
	write(caPath, caOne)
	write(certPath, certOne)
	write(keyPath, keyOne)
	if _, err := dial(); err != nil {
		t.Fatal(err)
	}

	cert, err := dialed.GetClientCertificate(&tls.CertificateRequestInfo{
		Version:          tls.VersionTLS13,
		SignatureSchemes: []tls.SignatureScheme{tls.ECDSAWithP256AndSHA256},
	})
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if leaf.Subject.CommonName != "client-two" {
		t.Errorf("dial sent client %q, want the checked client-two", leaf.Subject.CommonName)
	}
	wantRoots, err := managed.rootsFrom([][]byte{caTwo})
	if err != nil {
		t.Fatal(err)
	}
	if !dialed.RootCAs.Equal(wantRoots) {
		t.Error("dial roots are not the checked CA file")
	}
	// The dial recorded the checked files, so the files now on disk are a
	// change that the next check reports.
	if !watch.changed() {
		t.Error("changed = false after the files went back")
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

	useDefaultProxy(t, &url.URL{Scheme: "https", Host: raw.Addr().String()})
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

// useDefaultProxy makes http.DefaultTransport, which newHTTPClient clones, use
// proxy until the test ends.
func useDefaultProxy(t *testing.T, proxy *url.URL) {
	t.Helper()
	original := http.DefaultTransport
	base, ok := original.(*http.Transport)
	if !ok {
		t.Fatal("http.DefaultTransport is not an *http.Transport")
	}
	proxied := base.Clone()
	proxied.Proxy = http.ProxyURL(proxy)
	http.DefaultTransport = proxied
	t.Cleanup(func() { http.DefaultTransport = original })
}

// TestProxyDialAddrMatchesNetHTTP pins that proxyDialAddr gives the address
// that net/http dials for an https:// proxy, so that hop gets no client
// identity. An ASCII host keeps its case; a non-ASCII host is converted.
func TestProxyDialAddrMatchesNetHTTP(t *testing.T) {
	for _, raw := range []string{"https://Proxy.corp.example:3128", "https://proxy.example", "https://bücher.example"} {
		proxy, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		dialed := make(chan string, 1)
		tr := &http.Transport{
			Proxy: http.ProxyURL(proxy),
			DialTLSContext: func(_ context.Context, _, addr string) (net.Conn, error) {
				dialed <- addr
				return nil, io.EOF
			},
		}
		req, err := http.NewRequest(http.MethodGet, "https://example.com", nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp, err := tr.RoundTrip(req); err == nil {
			_ = resp.Body.Close()
		}
		if got, want := <-dialed, proxyDialAddr(proxy); got != want {
			t.Errorf("%s: net/http dials %q, proxyDialAddr = %q", raw, got, want)
		}
	}
}

// TestTLSSetupErrorThroughProxyIsNotRetryable pins that a CA file that cannot
// be read fails OAuth and Unity Catalog requests through an https:// proxy as
// not retryable. net/http wraps the error of the proxy hop in a *net.OpError,
// which alone counts as transient.
func TestTLSSetupErrorThroughProxyIsNotRetryable(t *testing.T) {
	useDefaultProxy(t, &url.URL{Scheme: "https", Host: "127.0.0.1:1"})
	client := newHTTPClient(managedTLS{
		roots:   x509.NewCertPool(),
		caFiles: []pemSource{pemFile("WithCACertificateFile", filepath.Join(t.TempDir(), "missing.pem"))},
	})
	t.Cleanup(client.CloseIdleConnections)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	provider, err := auth.NewOAuthTokenProvider("id", "secret", "https://ws.zerobus.databricks.com",
		"https://workspace.example.com", auth.WithHTTPClient(client))
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.FetchToken(ctx, "main.sales.orders")
	var tokenErr *auth.TokenError
	if !errors.As(err, &tokenErr) || tokenErr.IsRetryable() || !errors.Is(err, os.ErrNotExist) {
		t.Errorf("OAuth error = %v, want a non-retryable TokenError for the missing file", err)
	}

	fetcher, err := ucschema.New(ucschema.Config{WorkspaceEndpoint: "https://workspace.example.com",
		ClientID: "id", ClientSecret: "secret", HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	_, err = fetcher.FetchTableSchema(ctx, "main.sales.orders")
	var fetchErr *ucschema.FetchError
	if !errors.As(err, &fetchErr) || fetchErr.IsRetryable() || !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Unity Catalog error = %v, want a non-retryable FetchError for the missing file", err)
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

// A check whose read ends after a newer read does not replace the newer
// files, also after a dial used them.
func TestTLSWatchKeepsNewestRead(t *testing.T) {
	w := &tlsWatch{}
	older := tlsFileState{sum: [32]byte{1}}
	newer := tlsFileState{sum: [32]byte{2}}
	w.setNext(2, newer)
	w.setNext(1, older)
	if !w.hasNext || w.next.sum != newer.sum {
		t.Fatalf("next = %x, want the newer read", w.next.sum[:1])
	}
	w.next, w.hasNext = tlsFileState{}, false // a dial used it
	w.setNext(1, older)
	if w.hasNext {
		t.Fatal("an older read set next after a dial used the newer one")
	}
	w.setNext(3, older)
	if !w.hasNext || w.next.sum != older.sum {
		t.Fatal("a newer read did not set next")
	}
}
