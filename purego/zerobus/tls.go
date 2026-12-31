package zerobus

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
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

	"golang.org/x/net/idna"
	"google.golang.org/grpc/credentials"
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
// parsed once in New. File sources are read again for each handshake, so later
// connections use the current files.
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
	pool := m.roots.Clone()
	for _, ca := range m.caFiles {
		data, err := ca.read()
		if err != nil {
			return nil, err
		}
		certs, err := parseCertificates(data, ca.option)
		if err != nil {
			return nil, err
		}
		for _, cert := range certs {
			pool.AddCert(cert)
		}
	}
	return pool, nil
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
	roots, err := m.currentRoots()
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	if m.identity != nil {
		cert, err := m.identity.load()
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
}

func newGRPCTLSCredentials(m managedTLS) credentials.TransportCredentials {
	return grpcTLSCredentials{
		TransportCredentials: credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12}),
		tls:                  m,
	}
}

func (c grpcTLSCredentials) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	cfg, err := c.tls.clientConfig()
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
			return nil, err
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

// proxyDialAddr returns the address that net/http dials for proxy u: the host
// in ASCII form and the port, 443 when u names none.
func proxyDialAddr(u *url.URL) string {
	host := u.Hostname()
	if ascii, err := idna.Lookup.ToASCII(host); err == nil {
		host = ascii
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	return net.JoinHostPort(host, port)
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
	if _, err := parseCertificates(certPEM, s.option); err != nil {
		return tls.Certificate{}, err
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("%s: invalid client certificate or key: %w", s.option, err)
	}
	return cert, nil
}
