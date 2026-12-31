package zerobus

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/net/idna"
	"google.golang.org/grpc/credentials"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

const maxTLSFileBytes = 1 << 20

// pemSource keeps certificate bytes private and reads file sources whenever a
// TLS handshake needs them.
type pemSource struct {
	option   string
	data     []byte
	path     string
	fromFile bool
}

// pemBytes keeps data as given. The option that calls it copies the caller's
// slice when the option is built.
func pemBytes(option string, data []byte) pemSource {
	return pemSource{option: option, data: data}
}

func pemFile(option, path string) pemSource {
	return pemSource{option: option, path: path, fromFile: true}
}

func (s pemSource) read() ([]byte, error) {
	if !s.fromFile {
		if len(s.data) == 0 {
			return nil, fmt.Errorf("%s: PEM data is empty", s.option)
		}
		return append([]byte(nil), s.data...), nil
	}
	if strings.TrimSpace(s.path) == "" {
		return nil, fmt.Errorf("%s: file path is empty", s.option)
	}
	info, err := os.Stat(s.path)
	if err != nil {
		return nil, fmt.Errorf("%s: cannot read file %q: %w", s.option, s.path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: file %q is not a regular file", s.option, s.path)
	}
	file, err := os.Open(s.path)
	if err != nil {
		return nil, fmt.Errorf("%s: cannot read file %q: %w", s.option, s.path, err)
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return nil, fmt.Errorf("%s: cannot read file %q: %w", s.option, s.path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: file %q is not a regular file", s.option, s.path)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxTLSFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%s: cannot read file %q: %w", s.option, s.path, err)
	}
	if len(data) > maxTLSFileBytes {
		return nil, fmt.Errorf("%s: file %q is larger than 1 MiB", s.option, s.path)
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("%s: file %q is empty", s.option, s.path)
	}
	return data, nil
}

type clientIdentitySource struct {
	option string
	cert   pemSource
	key    pemSource
}

type tlsSources struct {
	ca       []pemSource
	identity *clientIdentitySource
}

// managedTLS builds TLS settings for each new connection. CA PEM bytes are
// parsed once in New. The SDK reads the files before each stream open,
// recovery and unary attempt. A gRPC connection uses the bytes read before its
// dial, also when grpc-go reconnects it; with no usable bytes at its dial, its
// handshakes read the files. SDK-managed HTTP reads the files for each
// connection.
type managedTLS struct {
	roots    *x509.CertPool // system roots plus PEM-byte CAs; nil without CA sources
	caFiles  []pemSource
	identity *clientIdentitySource
}

func newManagedTLS(sources tlsSources) (managedTLS, error) {
	m := managedTLS{identity: sources.identity}
	if len(sources.ca) != 0 {
		m.roots = systemRoots()
	}
	for _, ca := range sources.ca {
		data, err := ca.read()
		if err != nil {
			return managedTLS{}, err
		}
		certs, err := parseCertificates(data, ca.option)
		if err != nil {
			return managedTLS{}, err
		}
		if ca.fromFile {
			m.caFiles = append(m.caFiles, ca)
			continue
		}
		for _, cert := range certs {
			m.roots.AddCert(cert)
		}
	}
	if m.identity != nil {
		if _, err := m.identity.load(); err != nil {
			return managedTLS{}, err
		}
	}
	return m, nil
}

func systemRoots() *x509.CertPool {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		return x509.NewCertPool()
	}
	return roots
}

// currentRoots returns the root pool for one handshake. Nil means the system
// roots, which crypto/tls uses when RootCAs is nil.
func (m managedTLS) currentRoots() (*x509.CertPool, error) {
	if m.roots == nil {
		return nil, nil
	}
	if len(m.caFiles) == 0 {
		return m.roots, nil
	}
	caData := make([][]byte, len(m.caFiles))
	for i, ca := range m.caFiles {
		data, err := ca.read()
		if err != nil {
			return nil, err
		}
		caData[i] = data
	}
	return m.rootsFrom(caData)
}

// rootsFrom returns m.roots plus the certificates in caData, one entry for
// each CA file in m.caFiles.
func (m managedTLS) rootsFrom(caData [][]byte) (*x509.CertPool, error) {
	if m.roots == nil || len(m.caFiles) == 0 {
		return m.roots, nil
	}
	pool := m.roots.Clone()
	for i, ca := range m.caFiles {
		certs, err := parseCertificates(caData[i], ca.option)
		if err != nil {
			return nil, err
		}
		for _, cert := range certs {
			pool.AddCert(cert)
		}
	}
	return pool, nil
}

// hasFiles reports whether a CA or the client identity is read from a file.
func (m managedTLS) hasFiles() bool {
	return len(m.caFiles) != 0 ||
		(m.identity != nil && (m.identity.cert.fromFile || m.identity.key.fromFile))
}

// tlsFileState is what the TLS files held at one read.
type tlsFileState struct {
	// sum hashes the raw bytes of the file sources only. PEM bytes given in
	// memory cannot change, so they are not read or hashed.
	sum             [sha256.Size]byte
	ca              [][]byte
	certPEM, keyPEM []byte
}

// readFiles reads the file sources and hashes them. It does not parse them.
func (m managedTLS) readFiles() (tlsFileState, error) {
	var st tlsFileState
	h := sha256.New()
	add := func(data []byte) {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(data)))
		h.Write(size[:])
		h.Write(data)
	}
	for _, ca := range m.caFiles {
		data, err := ca.read()
		if err != nil {
			return st, err
		}
		st.ca = append(st.ca, data)
		add(data)
	}
	if id := m.identity; id != nil && (id.cert.fromFile || id.key.fromFile) {
		var err error
		st.certPEM, st.keyPEM, err = id.readPair()
		if err != nil {
			return st, err
		}
		if id.cert.fromFile {
			add(st.certPEM)
		}
		if id.key.fromFile {
			add(st.keyPEM)
		}
	}
	h.Sum(st.sum[:0])
	return st, nil
}

// check reports whether a handshake can use the files in st: each CA file
// parses, and the client certificate parses and matches its key.
func (m managedTLS) check(st tlsFileState) error {
	for i, ca := range m.caFiles {
		if _, err := parseCertificates(st.ca[i], ca.option); err != nil {
			return err
		}
	}
	if st.certPEM != nil {
		if _, err := parseCertificates(st.certPEM, m.identity.option); err != nil {
			return err
		}
		if _, err := tls.X509KeyPair(st.certPEM, st.keyPEM); err != nil {
			return err
		}
	}
	return nil
}

// tlsWatch tells a connection source when the TLS files changed since its
// latest dial. A file that cannot be read or parsed, or a key that does not
// match its certificate, keeps the connection, so a rotation in progress does
// not drop a connection that still works.
type tlsWatch struct {
	tls managedTLS

	mu sync.Mutex
	// dialed is the sum of the files at the latest dial; known is false until
	// a dial saw usable files.
	dialed [sha256.Size]byte
	known  bool
	// next is the usable change that changed found, for the dial it causes.
	next    tlsFileState
	hasNext bool
	// reads numbers the reads of changed; nextRead is the read that set next
	// last. A read that ends after a newer one does not replace its files.
	reads, nextRead uint64
}

// dialer wraps dial so each dial records the files it used. dial builds the
// connection's TLS settings from the files it gets, the same bytes the dial
// records, so a change after the check is seen by the next check. A nil
// state means that no usable files were read; the handshake reads them.
func (w *tlsWatch) dialer(dial func(*tlsFileState) (*transport.Conn, error)) func() (*transport.Conn, error) {
	return func() (*transport.Conn, error) {
		w.mu.Lock()
		st, ok := w.next, w.hasNext
		w.next, w.hasNext = tlsFileState{}, false
		w.mu.Unlock()
		if !ok {
			// No check came first, as on the first dial or after a discard.
			var err error
			st, err = w.tls.readFiles()
			ok = err == nil && w.tls.check(st) == nil
		}
		files := &st
		if !ok {
			files = nil
		}
		conn, err := dial(files)
		if err == nil {
			w.mu.Lock()
			w.dialed, w.known = st.sum, ok
			w.mu.Unlock()
		}
		return conn, err
	}
}

// changed reports whether the files differ from the latest dial and a
// handshake can use them. It parses the files only when their bytes changed.
func (w *tlsWatch) changed() bool {
	w.mu.Lock()
	w.reads++
	read := w.reads
	w.mu.Unlock()
	st, err := w.tls.readFiles()
	if err != nil {
		return false
	}
	w.mu.Lock()
	same := w.known && st.sum == w.dialed
	w.mu.Unlock()
	if same || w.tls.check(st) != nil {
		return false
	}
	w.setNext(read, st)
	return true
}

// setNext keeps st for the next dial unless a newer read already set next,
// also when a dial has used it since.
func (w *tlsWatch) setNext(read uint64, st tlsFileState) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if read <= w.nextRead {
		return
	}
	w.next, w.hasNext, w.nextRead = st, true, read
}

// proxyConfig returns the settings for the handshake with an https:// proxy:
// the same roots as clientConfig, and no client identity.
func (m managedTLS) proxyConfig() (*tls.Config, error) {
	roots, err := m.currentRoots()
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}, nil
}

// clientConfig returns the settings for one gRPC or direct HTTP handshake. It
// loads the client identity before the handshake, so a missing or invalid file
// fails even when the server does not request a client certificate. It sends
// that identity whenever the server asks for one, also when the server's CA
// list does not name the issuer of the leaf, unless the server accepts none of
// the key's signature schemes. It has no server name: the caller
// sets it, so crypto/tls checks the name it dialed.
func (m managedTLS) clientConfig() (*tls.Config, error) {
	return m.clientConfigFrom(nil)
}

// clientConfigFrom is clientConfig built from the file bytes in files. With
// nil files, it reads the files.
func (m managedTLS) clientConfigFrom(files *tlsFileState) (*tls.Config, error) {
	var roots *x509.CertPool
	var err error
	if files != nil {
		roots, err = m.rootsFrom(files.ca)
	} else {
		roots, err = m.currentRoots()
	}
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	if m.identity != nil {
		var cert tls.Certificate
		if files != nil && files.certPEM != nil {
			cert, err = m.identity.pair(files.certPEM, files.keyPEM)
		} else {
			cert, err = m.identity.load()
		}
		if err != nil {
			return nil, err
		}
		cfg.GetClientCertificate = func(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return sendable(cri, &cert), nil
		}
	}
	return cfg, nil
}

func (m managedTLS) clientCertificate(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	cert, err := m.identity.load()
	if err != nil {
		return nil, err
	}
	return sendable(cri, &cert), nil
}

// sendable ignores the server's CA list, as rustls does, but sends no
// certificate when the server accepts none of the key's signature schemes.
func sendable(cri *tls.CertificateRequestInfo, cert *tls.Certificate) *tls.Certificate {
	schemesOnly := *cri
	schemesOnly.AcceptableCAs = nil
	if schemesOnly.SupportsCertificate(cert) != nil {
		return new(tls.Certificate)
	}
	return cert
}

// verifyChain checks the server chain against the current roots for name.
func (m managedTLS) verifyChain(state tls.ConnectionState, name string) error {
	if len(state.PeerCertificates) == 0 {
		return fmt.Errorf("TLS peer did not provide a certificate")
	}
	roots, err := m.currentRoots()
	if err != nil {
		return err
	}
	intermediates := x509.NewCertPool()
	for _, cert := range state.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}
	_, err = state.PeerCertificates[0].Verify(x509.VerifyOptions{
		DNSName:       name,
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	if err != nil {
		return fmt.Errorf("TLS server certificate verification failed: %w", err)
	}
	return nil
}

// grpcTLSCredentials builds a TLS config for each new gRPC connection. The
// name check uses the authority that grpc-go dials, so an IP endpoint is
// verified against its IP address.
type grpcTLSCredentials struct {
	credentials.TransportCredentials
	tls managedTLS
	// files holds the file bytes that the connection's dial checked. Nil
	// means each handshake reads the files.
	files *tlsFileState
}

func newGRPCTLSCredentials(m managedTLS, files *tlsFileState) credentials.TransportCredentials {
	return grpcTLSCredentials{
		TransportCredentials: credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12}),
		tls:                  m,
		files:                files,
	}
}

func (c grpcTLSCredentials) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	cfg, err := c.tls.clientConfigFrom(c.files)
	if err != nil {
		_ = raw.Close()
		return nil, nil, err
	}
	return credentials.NewTLS(cfg).ClientHandshake(ctx, authority, raw)
}

// Clone returns c. The credentials hold no per-connection state.
func (c grpcTLSCredentials) Clone() credentials.TransportCredentials { return c }

// sdkHTTPTimeout bounds each OAuth and Unity Catalog request, and each dial.
const sdkHTTPTimeout = 30 * time.Second

// newSDKHTTPDialer returns the dialer for SDK-built HTTP transports.
func newSDKHTTPDialer() *net.Dialer {
	return &net.Dialer{Timeout: sdkHTTPTimeout, KeepAlive: sdkHTTPTimeout}
}

// newHTTPTransport clones http.DefaultTransport when it is an *http.Transport.
// An application may replace it, for example with a tracing RoundTripper, so
// otherwise the SDK builds its own transport with the same defaults.
func newHTTPTransport() *http.Transport {
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		return base.Clone()
	}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           newSDKHTTPDialer().DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// newHTTPClient returns the client for OAuth and Unity Catalog requests. Each
// direct TLS connection is verified against the host it dials, IP addresses
// included. Requests through an HTTP proxy go through TLSClientConfig, which
// does not see the dialed address, so they fail closed for an IP endpoint.
// An https:// proxy gets no client identity: it is only for the server.
// The caller owns the client and should call CloseIdleConnections when done.
func newHTTPClient(m managedTLS) *http.Client {
	tr := newHTTPTransport()
	dial := tr.DialContext
	if dial == nil {
		dial = newSDKHTTPDialer().DialContext
	}
	// net/http also calls DialTLSContext for the hop to an https:// proxy, with
	// the proxy address. Proxy records those addresses, so that hop is told
	// apart from a server.
	var proxyAddrs sync.Map
	if proxy := tr.Proxy; proxy != nil {
		tr.Proxy = func(req *http.Request) (*url.URL, error) {
			u, err := proxy(req)
			if err == nil && u != nil && u.Scheme == "https" {
				proxyAddrs.Store(proxyDialAddr(u), struct{}{})
			}
			return u, err
		}
	}
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		var cfg *tls.Config
		if _, toProxy := proxyAddrs.Load(addr); toProxy {
			cfg, err = m.proxyConfig()
		} else {
			cfg, err = m.clientConfig()
		}
		if err != nil {
			return nil, &tlsSetupError{err: err}
		}
		cfg.ServerName = host
		cfg.NextProtos = []string{"http/1.1"}
		raw, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		conn := tls.Client(raw, cfg)
		handshakeCtx := ctx
		var cancel context.CancelFunc
		if tr.TLSHandshakeTimeout > 0 {
			handshakeCtx, cancel = context.WithTimeout(ctx, tr.TLSHandshakeTimeout)
			defer cancel()
		}
		if err := conn.HandshakeContext(handshakeCtx); err != nil {
			_ = raw.Close()
			return nil, err
		}
		return conn, nil
	}
	tr.TLSClientConfig = &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // VerifyConnection checks the chain and name
		VerifyConnection: func(state tls.ConnectionState) error {
			if state.ServerName == "" {
				return errors.New("TLS server name is empty: an IP address endpoint cannot be verified through an HTTP proxy")
			}
			return m.verifyChain(state, state.ServerName)
		},
	}
	if m.identity != nil {
		tr.TLSClientConfig.GetClientCertificate = m.clientCertificate
	}
	return &http.Client{Timeout: sdkHTTPTimeout, Transport: tr}
}

// tlsSetupError is a TLS file that cannot be read or used before a handshake.
// The same files fail again on a retry. net/http wraps the error of the hop to
// a proxy in a *net.OpError, which the retry checks count as transient, so
// this type marks it as not retryable.
type tlsSetupError struct{ err error }

func (e *tlsSetupError) Error() string   { return e.err.Error() }
func (e *tlsSetupError) Unwrap() error   { return e.err }
func (*tlsSetupError) IsRetryable() bool { return false }

// proxyDialAddr returns the address that net/http dials for proxy u: the host,
// converted to ASCII only when it has non-ASCII characters, and the port, 443
// when u names none. An ASCII host keeps its case, as in net/http.
func proxyDialAddr(u *url.URL) string {
	host := u.Hostname()
	if !isASCII(host) {
		if ascii, err := idna.Lookup.ToASCII(host); err == nil {
			host = ascii
		}
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	return net.JoinHostPort(host, port)
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// parseCertificates returns every CERTIFICATE block in data. Text outside PEM
// blocks and blocks of other types, such as a private key, are skipped, so a
// bundle or a combined certificate and key file is accepted. It fails when
// data holds no certificate, a certificate that does not parse, or a
// CERTIFICATE block that does not decode, such as one with bad base64 or with
// no END line.
func parseCertificates(data []byte, option string) ([]*x509.Certificate, error) {
	var certs []*x509.Certificate
	for rest := data; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%s: invalid PEM certificate: %w", option, err)
		}
		certs = append(certs, cert)
	}
	if len(certs) == 0 {
		return nil, fmt.Errorf("%s: invalid PEM certificate: no CERTIFICATE block", option)
	}
	// pem.Decode finds a marker only at the start of data or of a line, so
	// count only those, not a marker inside a comment line.
	marker := []byte("-----BEGIN CERTIFICATE-----")
	begun := bytes.Count(data, append([]byte("\n"), marker...))
	if bytes.HasPrefix(data, marker) {
		begun++
	}
	if len(certs) < begun {
		return nil, fmt.Errorf("%s: invalid PEM certificate: %d of %d CERTIFICATE blocks do not decode", option, begun-len(certs), begun)
	}
	return certs, nil
}

// readPair reads the cert, the key, and the cert again. If the cert changed
// during the read, it reads the key again, so the pair it returns matches.
func (s clientIdentitySource) readPair() ([]byte, []byte, error) {
	cert, err := s.cert.read()
	if err != nil {
		return nil, nil, err
	}
	key, err := s.key.read()
	if err != nil {
		return nil, nil, err
	}
	for range 2 {
		certAgain, err := s.cert.read()
		if err != nil {
			return nil, nil, err
		}
		if bytes.Equal(certAgain, cert) {
			return cert, key, nil
		}
		cert = certAgain
		key, err = s.key.read()
		if err != nil {
			return nil, nil, err
		}
	}
	return cert, key, nil
}

func (s clientIdentitySource) load() (tls.Certificate, error) {
	certPEM, keyPEM, err := s.readPair()
	if err != nil {
		return tls.Certificate{}, err
	}
	return s.pair(certPEM, keyPEM)
}

// pair parses a certificate and key that readPair returned.
func (s clientIdentitySource) pair(certPEM, keyPEM []byte) (tls.Certificate, error) {
	if _, err := parseCertificates(certPEM, s.option); err != nil {
		return tls.Certificate{}, err
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("%s: invalid client certificate or key: %w", s.option, err)
	}
	return cert, nil
}
