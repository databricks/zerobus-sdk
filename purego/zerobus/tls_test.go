package zerobus_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

type testCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

type testCredential struct {
	cert    tls.Certificate
	certPEM []byte
	keyPEM  []byte
}

func newTestCA(t *testing.T, name string) testCA {
	t.Helper()
	return signTestCA(t, name, nil)
}

// issueCA returns an intermediate CA signed by ca.
func (ca testCA) issueCA(t *testing.T, name string) testCA {
	t.Helper()
	return signTestCA(t, name, &ca)
}

// signTestCA returns a CA signed by parent, or a self-signed CA if parent is
// nil.
func signTestCA(t *testing.T, name string, parent *testCA) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          serial.Add(serial, big.NewInt(1)),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}
	signer, signerKey := template, key
	if parent != nil {
		signer, signerKey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, signer, &key.PublicKey, signerKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{cert: cert, key: key, certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue returns a leaf for localhost and 127.0.0.1 when server is true, or a
// client leaf otherwise.
func (ca testCA) issue(t *testing.T, commonName string, server bool) testCredential {
	t.Helper()
	if !server {
		return ca.issueWithNames(t, commonName, x509.ExtKeyUsageClientAuth, nil, nil)
	}
	return ca.issueWithNames(t, commonName, x509.ExtKeyUsageServerAuth,
		[]string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")})
}

func (ca testCA) issueWithNames(t *testing.T, commonName string, usage x509.ExtKeyUsage, dnsNames []string, ips []net.IP) testCredential {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial.Add(serial, big.NewInt(1)),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		DNSNames:     dnsNames,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return testCredential{cert: cert, certPEM: certPEM, keyPEM: keyPEM}
}

func rootsFor(t *testing.T, cas ...testCA) *x509.CertPool {
	t.Helper()
	roots := x509.NewCertPool()
	for _, ca := range cas {
		if !roots.AppendCertsFromPEM(ca.certPEM) {
			t.Fatal("could not add test CA")
		}
	}
	return roots
}

func startMTLSGRPC(t *testing.T, initial testCredential, clientRoots *x509.CertPool) (string, func(testCredential), <-chan string) {
	t.Helper()
	return startMTLSServer(t, initial, clientRoots, &echoServer{streamID: "tls-test"})
}

// startMTLSServer serves srv with mutual TLS. The channel gets the client
// certificate name of each stream and unary call.
func startMTLSServer(t *testing.T, initial testCredential, clientRoots *x509.CertPool, srv zerobuspb.ZerobusServer) (string, func(testCredential), <-chan string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	currentCert := &atomic.Pointer[tls.Certificate]{}
	currentCert.Store(&initial.cert)
	peerNames := make(chan string, 10)
	record := func(ctx context.Context) {
		if p, ok := peer.FromContext(ctx); ok {
			if info, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(info.State.PeerCertificates) != 0 {
				select {
				case peerNames <- info.State.PeerCertificates[0].Subject.CommonName:
				default:
				}
			}
		}
	}
	serverTLS := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  clientRoots,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return currentCert.Load(), nil
		},
	}
	server := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(serverTLS)),
		grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			record(stream.Context())
			return handler(srv, stream)
		}),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			record(ctx)
			return handler(ctx, req)
		}),
	)
	zerobuspb.RegisterZerobusServer(server, srv)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(listener); err != nil && err != grpc.ErrServerStopped {
			t.Errorf("gRPC server: %v", err)
		}
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		<-done
	})
	return listener.Addr().String(), func(cert testCredential) { currentCert.Store(&cert.cert) }, peerNames
}

func writeTLSFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func openTLSStream(t *testing.T, sdk *zerobus.SDK, provider zerobus.HeadersProvider, options ...zerobus.StreamOption) *zerobus.Stream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := sdk.CreateStreamWithProvider(ctx, "catalog.schema.table", provider,
		append([]zerobus.StreamOption{zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0)}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream
}

func TestTLSHelpersAcceptPEMAndFiles(t *testing.T) {
	for _, caFromFile := range []bool{false, true} {
		for _, identityFromFile := range []bool{false, true} {
			name := fmt.Sprintf("ca_file_%t_identity_file_%t", caFromFile, identityFromFile)
			t.Run(name, func(t *testing.T) {
				ca := newTestCA(t, "test-ca")
				serverCert := ca.issue(t, "server", true)
				clientCert := ca.issue(t, "client", false)
				addr, _, _ := startMTLSGRPC(t, serverCert, rootsFor(t, ca))
				opts := make([]zerobus.Option, 0, 2)
				if caFromFile {
					caPath := filepath.Join(t.TempDir(), "ca.pem")
					writeTLSFile(t, caPath, ca.certPEM)
					opts = append(opts, zerobus.WithCACertificateFile(caPath))
				} else {
					opts = append(opts, zerobus.WithCACertificatePEM(ca.certPEM))
				}
				if identityFromFile {
					certPath := filepath.Join(t.TempDir(), "client.pem")
					keyPath := filepath.Join(t.TempDir(), "client-key.pem")
					writeTLSFile(t, certPath, clientCert.certPEM)
					writeTLSFile(t, keyPath, clientCert.keyPEM)
					opts = append(opts, zerobus.WithClientIdentityFiles(certPath, keyPath))
				} else {
					opts = append(opts, zerobus.WithClientIdentityPEM(clientCert.certPEM, clientCert.keyPEM))
				}
				sdk, err := zerobus.New("https://"+addr, "https://workspace.example", opts...)
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				defer sdk.Close()
				_ = openTLSStream(t, sdk, zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}))
			})
		}
	}
}

func TestTLSConfigAndHelperOptionOrder(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	serverCert := ca.issue(t, "server", true)
	clientCert := ca.issue(t, "client", false)
	addr, _, _ := startMTLSGRPC(t, serverCert, rootsFor(t, ca))
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})

	t.Run("WithTLSConfig last clears earlier helpers", func(t *testing.T) {
		sdk, err := zerobus.New("https://"+addr, "https://workspace.example",
			zerobus.WithCACertificatePEM(ca.certPEM),
			zerobus.WithClientIdentityPEM(clientCert.certPEM, clientCert.keyPEM),
			zerobus.WithTLSConfig(&tls.Config{RootCAs: rootsFor(t, ca)}))
		if err != nil {
			t.Fatal(err)
		}
		defer sdk.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err = sdk.CreateStreamWithProvider(ctx, "catalog.schema.table", provider,
			zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
		// The server requires a client certificate. Only the helper had one, so
		// the handshake fails with Unavailable.
		if err == nil || !strings.Contains(err.Error(), "code = Unavailable") {
			t.Fatalf("TLS config after helper options: error = %v, want a handshake failure without the helper client certificate", err)
		}

		// Control: the same client certificate in WithTLSConfig connects, so the
		// failure above comes from the dropped helper certificate.
		control, err := zerobus.New("https://"+addr, "https://workspace.example",
			zerobus.WithTLSConfig(&tls.Config{RootCAs: rootsFor(t, ca), Certificates: []tls.Certificate{clientCert.cert}}))
		if err != nil {
			t.Fatal(err)
		}
		defer control.Close()
		_ = openTLSStream(t, control, provider)
	})

	t.Run("helper after WithTLSConfig replaces it", func(t *testing.T) {
		// A wrong ServerName fails the handshake if WithTLSConfig's settings
		// survive the helper.
		sdk, err := zerobus.New("https://"+addr, "https://workspace.example",
			zerobus.WithTLSConfig(&tls.Config{ServerName: "wrong.example"}),
			zerobus.WithCACertificatePEM(ca.certPEM),
			zerobus.WithClientIdentityPEM(clientCert.certPEM, clientCert.keyPEM))
		if err != nil {
			t.Fatal(err)
		}
		defer sdk.Close()
		_ = openTLSStream(t, sdk, provider)
	})
}

// A file that is valid at New and fails later fails each new TLS connection
// until it is fixed. A later connection uses the fixed file.
func TestTLSFilesFailAfterNewUntilFixed(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	serverCert := ca.issue(t, "server", true)
	clientCert := ca.issue(t, "client", false)
	addr, _, peerNames := startMTLSGRPC(t, serverCert, rootsFor(t, ca))
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	writeTLSFile(t, caPath, ca.certPEM)
	writeTLSFile(t, certPath, clientCert.certPEM)
	writeTLSFile(t, keyPath, clientCert.keyPEM)
	sdk, err := zerobus.New("https://"+addr, "https://workspace.example",
		zerobus.WithCACertificateFile(caPath), zerobus.WithClientIdentityFiles(certPath, keyPath))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})
	first := openTLSStream(t, sdk, provider)
	if got := receiveWithin(t, peerNames); got != "client" {
		t.Fatalf("client certificate = %q, want client", got)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	writeTLSFile(t, caPath, []byte("not a certificate"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = sdk.CreateStreamWithProvider(ctx, "catalog.schema.table", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
	if err == nil {
		t.Fatal("stream opened with a corrupt CA file")
	}
	if !zerobus.Retryable(err) {
		t.Fatalf("corrupt CA file error is not retryable: %v", err)
	}

	writeTLSFile(t, caPath, ca.certPEM)
	second := openTLSStream(t, sdk, provider)
	if got := receiveWithin(t, peerNames); got != "client" {
		t.Fatalf("client certificate after restore = %q, want client", got)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

// Files often hold text around the PEM blocks, such as a curl cacert.pem
// header, or a certificate and its key in one file. Both are accepted.
func TestTLSHelpersAcceptPEMBundleAndCombinedFile(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	other := newTestCA(t, "other-ca")
	serverCert := ca.issue(t, "server", true)
	clientCert := ca.issue(t, "client", false)
	addr, _, _ := startMTLSGRPC(t, serverCert, rootsFor(t, ca))
	dir := t.TempDir()
	bundle := "# Issuer: test\n" + string(other.certPEM) + "\nBag Attributes\n" + string(ca.certPEM) + "# trailing text\n"
	caPath := filepath.Join(dir, "bundle.pem")
	writeTLSFile(t, caPath, []byte(bundle))
	combined := append(append([]byte(nil), clientCert.certPEM...), clientCert.keyPEM...)
	combinedPath := filepath.Join(dir, "combined.pem")
	writeTLSFile(t, combinedPath, combined)
	sdk, err := zerobus.New("https://"+addr, "https://workspace.example",
		zerobus.WithCACertificateFile(caPath),
		zerobus.WithClientIdentityFiles(combinedPath, combinedPath))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sdk.Close()
	_ = openTLSStream(t, sdk, zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}))
}

// New copies PEM bytes when the option is built, so later changes by the
// caller do not reach the SDK.
func TestPEMOptionCopiesBytesWhenBuilt(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	data := append([]byte(nil), ca.certPEM...)
	opt := zerobus.WithCACertificatePEM(data)
	for i := range data {
		data[i] = 'x'
	}
	sdk, err := zerobus.New("https://localhost:443", "https://workspace.example", opt)
	if err != nil {
		t.Fatalf("New after the caller changed its PEM bytes: %v", err)
	}
	_ = sdk.Close()
}

func TestTLSHelpersRejectMissingClientCertificate(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	serverCert := ca.issue(t, "server", true)
	addr, _, _ := startMTLSGRPC(t, serverCert, rootsFor(t, ca))
	sdk, err := zerobus.New("https://"+addr, "https://workspace.example", zerobus.WithCACertificatePEM(ca.certPEM))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = sdk.CreateStreamWithProvider(ctx, "catalog.schema.table",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}),
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
	if err == nil {
		t.Fatal("CreateStreamWithProvider succeeded without the required client certificate")
	}
}

// receiveWithin waits for a test signal and fails the test instead of hanging.
func receiveWithin[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a test signal")
		var zero T
		return zero
	}
}

// An IP endpoint has no SNI. The server name check must still run against the
// dialed IP, so a certificate that does not cover it is rejected.
func TestTLSHelpersRejectServerCertificateForIPEndpoint(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	otherCA := newTestCA(t, "other-ca")
	clientCert := ca.issue(t, "client", false)
	for _, tc := range []struct {
		name      string
		server    testCredential
		wantCause string
	}{
		{name: "certificate for another name", server: ca.issueWithNames(t, "other", x509.ExtKeyUsageServerAuth, nil, []net.IP{net.ParseIP("127.0.0.2")}), wantCause: "certificate is valid for 127.0.0.2, not 127.0.0.1"},
		{name: "certificate from untrusted CA", server: otherCA.issue(t, "server", true), wantCause: "certificate signed by unknown authority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, _, _ := startMTLSGRPC(t, tc.server, rootsFor(t, ca))
			sdk, err := zerobus.New("https://"+addr, "https://workspace.example",
				zerobus.WithCACertificatePEM(ca.certPEM),
				zerobus.WithClientIdentityPEM(clientCert.certPEM, clientCert.keyPEM))
			if err != nil {
				t.Fatal(err)
			}
			defer sdk.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = sdk.CreateStreamWithProvider(ctx, "catalog.schema.table",
				zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}),
				zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
			if err == nil {
				t.Fatal("stream opened to an IP endpoint with a server certificate that does not match it")
			}
			if !strings.Contains(err.Error(), tc.wantCause) {
				t.Fatalf("IP endpoint error = %v, want cause %q", err, tc.wantCause)
			}
		})
	}
}

// The OAuth token request goes to an IP workspace URL. Its server certificate
// must match the IP too.
func TestTLSHelpersRejectServerCertificateForIPWorkspaceURL(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	grpcServer := ca.issue(t, "server", true)
	clientCert := ca.issue(t, "oauth-client", false)
	grpcAddr, _, _ := startMTLSGRPC(t, grpcServer, rootsFor(t, ca))
	var tokenHits atomic.Int32
	httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		tokenHits.Add(1)
		_, _ = w.Write([]byte(`{"access_token":"token","expires_in":3600}`))
	}))
	httpServer.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{ca.issueWithNames(t, "other", x509.ExtKeyUsageServerAuth, []string{"other.example"}, nil).cert},
	}
	httpServer.StartTLS()
	defer httpServer.Close()

	sdk, err := zerobus.New("https://"+grpcAddr, httpServer.URL,
		zerobus.WithCACertificatePEM(ca.certPEM),
		zerobus.WithClientIdentityPEM(clientCert.certPEM, clientCert.keyPEM))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := sdk.CreateStream(ctx, "catalog.schema.table", "client-id", "client-secret",
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
	if got := tokenHits.Load(); got != 0 {
		t.Fatalf("OAuth token handler hits = %d, want 0", got)
	}
	if err == nil {
		_ = stream.Close()
		t.Fatal("OAuth token request to an IP workspace URL accepted a certificate for another name")
	}
}

func TestTLSFilesAreReloadedForNextConnection(t *testing.T) {
	caOne := newTestCA(t, "first-ca")
	caTwo := newTestCA(t, "second-ca")
	serverOne := caOne.issue(t, "first-server", true)
	serverTwo := caTwo.issue(t, "second-server", true)
	clientOne := caOne.issue(t, "first-client", false)
	clientTwo := caTwo.issue(t, "second-client", false)
	addr, rotateServer, peerNames := startMTLSGRPC(t, serverOne, rootsFor(t, caOne, caTwo))
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	writeTLSFile(t, caPath, caOne.certPEM)
	writeTLSFile(t, certPath, clientOne.certPEM)
	writeTLSFile(t, keyPath, clientOne.keyPEM)
	sdk, err := zerobus.New("https://"+addr, "https://workspace.example",
		zerobus.WithCACertificateFile(caPath), zerobus.WithClientIdentityFiles(certPath, keyPath))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})
	first := openTLSStream(t, sdk, provider)
	if got := receiveWithin(t, peerNames); got != "first-client" {
		t.Fatalf("first client certificate = %q, want first-client", got)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	writeTLSFile(t, caPath, caTwo.certPEM)
	writeTLSFile(t, certPath, clientTwo.certPEM)
	writeTLSFile(t, keyPath, clientTwo.keyPEM)
	rotateServer(serverTwo)
	second := openTLSStream(t, sdk, provider)
	if got := receiveWithin(t, peerNames); got != "second-client" {
		t.Fatalf("second client certificate = %q, want second-client", got)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

// rotationServer acks streams like echoServer and accepts unary calls.
type rotationServer struct{ *echoServer }

func (rotationServer) InsertRecords(context.Context, *zerobuspb.InsertRecordsRequest) (*zerobuspb.InsertRecordsResponse, error) {
	return &zerobuspb.InsertRecordsResponse{}, nil
}

// rotationFiles writes a client identity to files and returns the options that
// read them.
func rotationFiles(t *testing.T, ca testCA, client testCredential) (zerobus.Option, zerobus.Option, func(testCredential)) {
	t.Helper()
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	writeTLSFile(t, caPath, ca.certPEM)
	write := func(c testCredential) {
		writeTLSFile(t, certPath, c.certPEM)
		writeTLSFile(t, keyPath, c.keyPEM)
	}
	write(client)
	return zerobus.WithCACertificateFile(caPath), zerobus.WithClientIdentityFiles(certPath, keyPath), write
}

// TestTLSRotationReachesSharedConnections pins that a new stream on the shared
// stream connection and a unary attempt get a new connection after the files
// change, while a stream on the old connection keeps working.
func TestTLSRotationReachesSharedConnections(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	clientOne := ca.issue(t, "first-client", false)
	clientTwo := ca.issue(t, "second-client", false)
	addr, _, peerNames := startMTLSServer(t, ca.issue(t, "server", true), rootsFor(t, ca),
		rotationServer{&echoServer{streamID: "tls-test"}})
	caOption, identityOption, rotate := rotationFiles(t, ca, clientOne)
	sdk, err := zerobus.New("https://"+addr, "https://workspace.example",
		caOption, identityOption, zerobus.WithConnectionPerStream(false))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})
	unary, err := sdk.NewUnaryClientWithProvider("catalog.schema.table", provider, zerobus.WithUnaryJSON())
	if err != nil {
		t.Fatal(err)
	}
	ingestUnary := func(want string) {
		t.Helper()
		if _, err := unary.IngestRecords(context.Background(), [][]byte{[]byte(`{"id":1}`)}); err != nil {
			t.Fatalf("IngestRecords: %v", err)
		}
		if got := receiveWithin(t, peerNames); got != want {
			t.Errorf("unary client certificate = %q, want %q", got, want)
		}
	}

	// Without recovery, a stream that lost its connection cannot pass Flush
	// below on a new one.
	first := openTLSStream(t, sdk, provider, zerobus.WithRecovery(zerobus.RecoveryDisabled))
	if got := receiveWithin(t, peerNames); got != "first-client" {
		t.Fatalf("first stream client certificate = %q, want first-client", got)
	}
	ingestUnary("first-client")

	rotate(clientTwo)
	openTLSStream(t, sdk, provider)
	if got := receiveWithin(t, peerNames); got != "second-client" {
		t.Errorf("stream after rotation: client certificate = %q, want second-client", got)
	}
	ingestUnary("second-client")
	if _, err := first.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := first.Flush(); err != nil {
		t.Fatalf("stream on the replaced connection: Flush: %v", err)
	}
}

// TestTLSRotationReachesDedicatedRecovery pins that a stream's recovery gets a
// new dedicated connection after the files change.
func TestTLSRotationReachesDedicatedRecovery(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	clientOne := ca.issue(t, "first-client", false)
	clientTwo := ca.issue(t, "second-client", false)
	caOption, identityOption, rotate := rotationFiles(t, ca, clientOne)
	server := &echoServer{streamID: "tls-test", endAfterCreate: 1}
	server.createHook = func(n int64) error {
		if n == 1 {
			rotate(clientTwo)
		}
		return nil
	}
	addr, _, peerNames := startMTLSServer(t, ca.issue(t, "server", true), rootsFor(t, ca), server)
	sdk, err := zerobus.New("https://"+addr, "https://workspace.example", caOption, identityOption)
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	stream := openTLSStream(t, sdk, zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}))
	if got := receiveWithin(t, peerNames); got != "first-client" {
		t.Fatalf("first open: client certificate = %q, want first-client", got)
	}
	if got := receiveWithin(t, peerNames); got != "second-client" {
		t.Fatalf("recovery: client certificate = %q, want second-client", got)
	}
	if err := stream.Flush(); err != nil {
		t.Fatal(err)
	}
}

func TestTLSHelpersConfigureOAuthTokenHTTPClient(t *testing.T) {
	for _, tc := range []struct {
		name     string
		useFiles bool
	}{
		{name: "PEM"},
		{name: "files", useFiles: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ca := newTestCA(t, "test-ca")
			serverCert := ca.issue(t, "server", true)
			clientCert := ca.issue(t, "oauth-client", false)
			grpcAddr, _, _ := startMTLSGRPC(t, serverCert, rootsFor(t, ca))
			seenClient := make(chan string, 1)
			httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
					t.Error("OAuth token request did not present a client certificate")
				} else {
					seenClient <- r.TLS.PeerCertificates[0].Subject.CommonName
				}
				_, _ = w.Write([]byte(`{"access_token":"token","expires_in":3600}`))
			}))
			httpServer.TLS = &tls.Config{
				MinVersion:   tls.VersionTLS12,
				Certificates: []tls.Certificate{serverCert.cert},
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    rootsFor(t, ca),
			}
			httpServer.StartTLS()
			defer httpServer.Close()

			var caOption, identityOption zerobus.Option
			if tc.useFiles {
				dir := t.TempDir()
				caPath := filepath.Join(dir, "ca.pem")
				certPath := filepath.Join(dir, "client.pem")
				keyPath := filepath.Join(dir, "client-key.pem")
				writeTLSFile(t, caPath, ca.certPEM)
				writeTLSFile(t, certPath, clientCert.certPEM)
				writeTLSFile(t, keyPath, clientCert.keyPEM)
				caOption = zerobus.WithCACertificateFile(caPath)
				identityOption = zerobus.WithClientIdentityFiles(certPath, keyPath)
			} else {
				caOption = zerobus.WithCACertificatePEM(ca.certPEM)
				identityOption = zerobus.WithClientIdentityPEM(clientCert.certPEM, clientCert.keyPEM)
			}
			sdk, err := zerobus.New("https://"+grpcAddr, httpServer.URL, caOption, identityOption)
			if err != nil {
				t.Fatal(err)
			}
			defer sdk.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			stream, err := sdk.CreateStream(ctx, "catalog.schema.table", "client-id", "client-secret",
				zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
			if err != nil {
				t.Fatalf("CreateStream: %v", err)
			}
			defer stream.Close()
			if got := receiveWithin(t, seenClient); got != "oauth-client" {
				t.Fatalf("OAuth HTTP client certificate = %q, want oauth-client", got)
			}
		})
	}
}

func TestTLSClientIdentityFileIsLoadedBeforeHTTPHandshake(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	serverCert := ca.issue(t, "workspace", true)
	clientCert := ca.issue(t, "client", false)
	httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oidc/v1/token":
			_, _ = w.Write([]byte(`{"access_token":"token","expires_in":3600}`))
		case "/api/2.1/unity-catalog/tables/catalog.schema.table":
			_, _ = w.Write([]byte(`{"name":"table","catalog_name":"catalog","schema_name":"schema","columns":[{"name":"id","type_name":"LONG","position":0}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	httpServer.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{serverCert.cert}}
	httpServer.StartTLS()
	defer httpServer.Close()

	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	writeTLSFile(t, caPath, ca.certPEM)
	writeTLSFile(t, certPath, clientCert.certPEM)
	writeTLSFile(t, keyPath, clientCert.keyPEM)
	sdk, err := zerobus.New("https://localhost:443", httpServer.URL,
		zerobus.WithCACertificateFile(caPath),
		zerobus.WithClientIdentityFiles(certPath, keyPath))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()

	writeTLSFile(t, certPath, []byte("not a certificate"))
	_, err = sdk.FetchProtoDescriptorFromUC(context.Background(), "catalog.schema.table", "client-id", "client-secret")
	if err == nil || !strings.Contains(err.Error(), "WithClientIdentityFiles: invalid PEM certificate") {
		t.Fatalf("FetchProtoDescriptorFromUC error = %v, want invalid client identity file", err)
	}
}

// TestTLSClientIdentityIsSentWhenServerCAListOmitsItsIssuer pins that the
// identity is sent on a direct connection even when the server's CA list names
// only the root and the leaf is issued by an intermediate that the identity
// does not include.
func TestTLSClientIdentityIsSentWhenServerCAListOmitsItsIssuer(t *testing.T) {
	root := newTestCA(t, "root-ca")
	serverCert := root.issue(t, "workspace", true)
	clientCert := root.issueCA(t, "intermediate-ca").issue(t, "client", false)
	seenClient := make(chan string, 2)
	httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenClient <- r.TLS.PeerCertificates[0].Subject.CommonName
		switch r.URL.Path {
		case "/oidc/v1/token":
			_, _ = w.Write([]byte(`{"access_token":"token","expires_in":3600}`))
		case "/api/2.1/unity-catalog/tables/catalog.schema.table":
			_, _ = w.Write([]byte(`{"name":"table","catalog_name":"catalog","schema_name":"schema","columns":[{"name":"id","type_name":"LONG","position":0}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	httpServer.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert.cert},
		ClientAuth:   tls.RequireAnyClientCert,
		ClientCAs:    rootsFor(t, root),
	}
	httpServer.StartTLS()
	defer httpServer.Close()

	sdk, err := zerobus.New("https://localhost:443", httpServer.URL,
		zerobus.WithCACertificatePEM(root.certPEM),
		zerobus.WithClientIdentityPEM(clientCert.certPEM, clientCert.keyPEM))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	if _, err := sdk.FetchProtoDescriptorFromUC(context.Background(), "catalog.schema.table", "client-id", "client-secret"); err != nil {
		t.Fatalf("FetchProtoDescriptorFromUC: %v", err)
	}
	if got := receiveWithin(t, seenClient); got != "client" {
		t.Fatalf("client certificate = %q, want client", got)
	}
}

func TestWithHTTPClientKeepsItsTLSSettings(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	serverCert := ca.issue(t, "server", true)
	helperClientCert := ca.issue(t, "grpc-helper-client", false)
	httpClientCert := ca.issue(t, "http-client", false)
	grpcAddr, _, peerNames := startMTLSGRPC(t, serverCert, rootsFor(t, ca))
	seenClient := make(chan string, 1)
	httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			t.Error("OAuth token request did not present a client certificate")
		} else {
			seenClient <- r.TLS.PeerCertificates[0].Subject.CommonName
		}
		_, _ = w.Write([]byte(`{"access_token":"token","expires_in":3600}`))
	}))
	httpServer.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert.cert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    rootsFor(t, ca),
	}
	httpServer.StartTLS()
	defer httpServer.Close()
	customClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      rootsFor(t, ca),
		Certificates: []tls.Certificate{httpClientCert.cert},
	}}}

	sdk, err := zerobus.New("https://"+grpcAddr, httpServer.URL,
		zerobus.WithCACertificatePEM(ca.certPEM),
		zerobus.WithClientIdentityPEM(helperClientCert.certPEM, helperClientCert.keyPEM),
		zerobus.WithHTTPClient(customClient))
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := sdk.CreateStream(ctx, "catalog.schema.table", "client-id", "client-secret",
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	defer stream.Close()
	if got := receiveWithin(t, seenClient); got != "http-client" {
		t.Fatalf("HTTP client certificate = %q, want http-client", got)
	}
	if got := receiveWithin(t, peerNames); got != "grpc-helper-client" {
		t.Fatalf("gRPC client certificate = %q, want grpc-helper-client", got)
	}
}

// wrappedRoundTripper stands in for an application that wraps
// http.DefaultTransport, for example with tracing.
type wrappedRoundTripper struct{ next http.RoundTripper }

func (w wrappedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return w.next.RoundTrip(req)
}

func TestNewWithWrappedDefaultTransport(t *testing.T) {
	original := http.DefaultTransport
	http.DefaultTransport = wrappedRoundTripper{next: original}
	t.Cleanup(func() { http.DefaultTransport = original })

	ca := newTestCA(t, "test-ca")
	sdk, err := zerobus.New("https://localhost:443", "https://workspace.example",
		zerobus.WithCACertificatePEM(ca.certPEM))
	if err != nil {
		t.Fatalf("New with a wrapped http.DefaultTransport: %v", err)
	}
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
}

// Close must release idle connections of the HTTP client the SDK built, so
// the server sees them close without waiting for the idle timeout.
func TestCloseReleasesSDKHTTPConnections(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	serverCert := ca.issue(t, "server", true)
	clientCert := ca.issue(t, "oauth-client", false)
	grpcAddr, _, _ := startMTLSGRPC(t, serverCert, rootsFor(t, ca))
	closed := make(chan struct{}, 4)
	httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"token","expires_in":3600}`))
	}))
	httpServer.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert.cert},
	}
	httpServer.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- struct{}{}
		}
	}
	httpServer.StartTLS()
	defer httpServer.Close()

	sdk, err := zerobus.New("https://"+grpcAddr, httpServer.URL,
		zerobus.WithCACertificatePEM(ca.certPEM),
		zerobus.WithClientIdentityPEM(clientCert.certPEM, clientCert.keyPEM))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := sdk.CreateStream(ctx, "catalog.schema.table", "client-id", "client-secret",
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
	receiveWithin(t, closed)
}

func TestCloseCancelsInFlightUnityCatalogRequest(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	serverCert := ca.issue(t, "workspace", true)
	schemaStarted := make(chan struct{}, 1)
	schemaCanceled := make(chan struct{}, 1)
	httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oidc/v1/token":
			_, _ = w.Write([]byte(`{"access_token":"token","expires_in":3600}`))
		case "/api/2.1/unity-catalog/tables/catalog.schema.table":
			schemaStarted <- struct{}{}
			<-r.Context().Done()
			schemaCanceled <- struct{}{}
		default:
			http.NotFound(w, r)
		}
	}))
	httpServer.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{serverCert.cert}}
	httpServer.StartTLS()
	defer httpServer.Close()

	sdk, err := zerobus.New("https://localhost:443", httpServer.URL, zerobus.WithCACertificatePEM(ca.certPEM))
	if err != nil {
		t.Fatal(err)
	}
	fetchDone := make(chan error, 1)
	go func() {
		_, err := sdk.FetchProtoDescriptorFromUC(context.Background(), "catalog.schema.table", "client-id", "client-secret")
		fetchDone <- err
	}()
	receiveWithin(t, schemaStarted)
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
	receiveWithin(t, schemaCanceled)
	err = receiveWithin(t, fetchDone)
	if err == nil || !strings.Contains(err.Error(), "SDK is closed") || zerobus.Retryable(err) {
		t.Fatalf("FetchProtoDescriptorFromUC error = %v, want non-retryable SDK is closed", err)
	}
}

func TestNewRejectsInvalidTLSOptions(t *testing.T) {
	ca := newTestCA(t, "test-ca")
	first := ca.issue(t, "first", false)
	second := ca.issue(t, "second", false)
	missingPath := filepath.Join(t.TempDir(), "missing.pem")
	largePath := filepath.Join(t.TempDir(), "large.pem")
	writeTLSFile(t, largePath, make([]byte, (1<<20)+1))
	directoryPath := t.TempDir()
	badBase64 := append(append([]byte(nil), ca.certPEM...), "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n"...)
	cutOff := append(append([]byte(nil), first.certPEM...), first.certPEM[:len(first.certPEM)/2]...)
	cases := []struct {
		name string
		opt  zerobus.Option
		want string
	}{
		{name: "bad CA PEM", opt: zerobus.WithCACertificatePEM([]byte("not PEM")), want: "WithCACertificatePEM: invalid PEM certificate"},
		{name: "missing CA file", opt: zerobus.WithCACertificateFile(missingPath), want: "WithCACertificateFile: cannot read file " + fmt.Sprintf("%q", missingPath)},
		{name: "oversized CA file", opt: zerobus.WithCACertificateFile(largePath), want: "WithCACertificateFile: file " + fmt.Sprintf("%q", largePath) + " is larger than 1 MiB"},
		{name: "CA path is a directory", opt: zerobus.WithCACertificateFile(directoryPath), want: "WithCACertificateFile: file " + fmt.Sprintf("%q", directoryPath) + " is not a regular file"},
		{name: "CA PEM block with bad base64", opt: zerobus.WithCACertificatePEM(badBase64), want: "WithCACertificatePEM: invalid PEM certificate: 1 of 2 CERTIFICATE blocks do not decode"},
		{name: "client PEM with cut-off last block", opt: zerobus.WithClientIdentityPEM(cutOff, first.keyPEM), want: "WithClientIdentityPEM: invalid PEM certificate: 1 of 2 CERTIFICATE blocks do not decode"},
		{name: "mismatched client key", opt: zerobus.WithClientIdentityPEM(first.certPEM, second.keyPEM), want: "WithClientIdentityPEM: invalid client certificate or key: tls: private key does not match public key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sdk, err := zerobus.New("https://localhost:443", "https://workspace.example", tc.opt)
			if sdk != nil {
				_ = sdk.Close()
			}
			if err == nil {
				t.Fatal("New succeeded, want TLS configuration error")
			}
			if zerobus.Retryable(err) {
				t.Fatalf("TLS configuration error is retryable: %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("New error = %q, want substring %q", err, tc.want)
			}
		})
	}
}
