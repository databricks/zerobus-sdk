package zerobus

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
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

func pemBytes(option string, data []byte) pemSource {
	return pemSource{option: option, data: append([]byte(nil), data...)}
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

func (s tlsSources) validate() error {
	for _, ca := range s.ca {
		data, err := ca.read()
		if err != nil {
			return err
		}
		if _, err := parseCertificates(data, ca.option); err != nil {
			return err
		}
	}
	if s.identity != nil {
		if _, err := s.identity.load(); err != nil {
			return err
		}
	}
	return nil
}

func parseCertificates(data []byte, option string) ([]*x509.Certificate, error) {
	var certs []*x509.Certificate
	remaining := data
	for len(bytes.TrimSpace(remaining)) != 0 {
		remaining = bytes.TrimLeft(remaining, " \t\r\n")
		if !bytes.HasPrefix(remaining, []byte("-----BEGIN ")) {
			return nil, fmt.Errorf("%s: invalid PEM certificate", option)
		}
		block, rest := pem.Decode(remaining)
		if block == nil {
			return nil, fmt.Errorf("%s: invalid PEM certificate", option)
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("%s: PEM block is %q, want CERTIFICATE", option, block.Type)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%s: invalid PEM certificate: %w", option, err)
		}
		certs = append(certs, cert)
		remaining = rest
	}
	if len(certs) == 0 {
		return nil, fmt.Errorf("%s: PEM contains no certificates", option)
	}
	return certs, nil
}

// readPair follows the Rust TLS file rotation rule: read cert, key, and cert
// again. If the cert changed during the read, read the key again as a pair.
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

// newManagedTLSConfig builds TLS callbacks that reread file sources for each
// connection. Go invokes these callbacks for new TLS handshakes, including
// reconnects made by grpc-go and new connections made by net/http.
func newManagedTLSConfig(sources tlsSources) (*tls.Config, error) {
	if err := sources.validate(); err != nil {
		return nil, err
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if len(sources.ca) != 0 {
		// VerifyConnection performs standard x509 chain and hostname checks with
		// the current roots. The default verifier must be skipped so that CA files
		// can rotate without replacing the grpc-go or net/http client.
		config.InsecureSkipVerify = true // verification is performed below
		config.VerifyConnection = func(state tls.ConnectionState) error {
			roots, err := currentRootPool(sources.ca)
			if err != nil {
				return err
			}
			if len(state.PeerCertificates) == 0 {
				return fmt.Errorf("TLS peer did not provide a certificate")
			}
			intermediates := x509.NewCertPool()
			for _, cert := range state.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			_, err = state.PeerCertificates[0].Verify(x509.VerifyOptions{
				DNSName:       state.ServerName,
				Roots:         roots,
				Intermediates: intermediates,
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			})
			if err != nil {
				return fmt.Errorf("TLS server certificate verification failed: %w", err)
			}
			return nil
		}
	}
	if sources.identity != nil {
		identity := *sources.identity
		config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := identity.load()
			if err != nil {
				return nil, err
			}
			return &cert, nil
		}
	}
	return config, nil
}

func currentRootPool(sources []pemSource) (*x509.CertPool, error) {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	for _, source := range sources {
		data, err := source.read()
		if err != nil {
			return nil, err
		}
		certs, err := parseCertificates(data, source.option)
		if err != nil {
			return nil, err
		}
		for _, cert := range certs {
			roots.AddCert(cert)
		}
	}
	return roots, nil
}

func defaultHTTPClient(config *tls.Config) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = config.Clone()
	return &http.Client{Timeout: 30 * time.Second, Transport: transport}
}
