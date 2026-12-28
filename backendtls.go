package main

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

// certReloader serves the client certificate from disk, reloading the pair
// when either file's modification time changes so a rotated certificate is
// picked up on the next handshake without a restart.
type certReloader struct {
	certFile, keyFile string

	mu      sync.Mutex
	cert    *tls.Certificate
	certMod time.Time
	keyMod  time.Time
}

func newCertReloader(certFile, keyFile string) (*certReloader, error) {
	r := &certReloader{certFile: certFile, keyFile: keyFile}
	if _, err := r.load(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *certReloader) load() (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	certSt, err := os.Stat(r.certFile)
	if err != nil {
		return r.cached(fmt.Errorf("tls_cert_file: %w", err))
	}
	keySt, err := os.Stat(r.keyFile)
	if err != nil {
		return r.cached(fmt.Errorf("tls_key_file: %w", err))
	}
	if r.cert != nil && certSt.ModTime().Equal(r.certMod) && keySt.ModTime().Equal(r.keyMod) {
		return r.cert, nil
	}
	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return r.cached(fmt.Errorf("load client certificate: %w", err))
	}
	r.cert, r.certMod, r.keyMod = &pair, certSt.ModTime(), keySt.ModTime()
	return r.cert, nil
}

// cached keeps a half-written rotation from breaking traffic: the last good
// pair is served until the new one loads.
func (r *certReloader) cached(err error) (*tls.Certificate, error) {
	if r.cert != nil {
		return r.cert, nil
	}
	return nil, err
}

func (r *certReloader) getClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return r.load()
}

// newBackendTLSConfig is nil for a backend with no TLS settings, which leaves
// the system roots and no client certificate.
func newBackendTLSConfig(b Backend) (*tls.Config, error) {
	if !b.hasTLS() {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if b.TLSCAFile != "" {
		pem, err := os.ReadFile(b.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("tls_ca_file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("tls_ca_file %s holds no PEM certificates", b.TLSCAFile)
		}
		cfg.RootCAs = pool
	}
	if b.TLSCertFile != "" || b.TLSKeyFile != "" {
		r, err := newCertReloader(b.TLSCertFile, b.TLSKeyFile)
		if err != nil {
			return nil, err
		}
		cfg.GetClientCertificate = r.getClientCertificate
	}
	return cfg, nil
}

// failingTransport stands in for a backend whose TLS settings would not load,
// so its requests fail with the reason rather than going out unauthenticated.
type failingTransport struct{ err error }

func (f failingTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, f.err }

// newBackendTransports builds one transport per backend, shared by its
// PuppetDB and CA URLs.
func newBackendTransports(backends []Backend, logger *log.Logger) map[string]http.RoundTripper {
	out := make(map[string]http.RoundTripper, len(backends))
	for _, b := range backends {
		tlsCfg, err := newBackendTLSConfig(b)
		if err != nil {
			logger.Printf("backend %q: %v", b.Name, err)
			out[b.Name] = failingTransport{err: fmt.Errorf("backend %q tls: %w", b.Name, err)}
			continue
		}
		t := http.DefaultTransport.(*http.Transport).Clone()
		if tlsCfg != nil {
			t.TLSClientConfig = tlsCfg
		}
		out[b.Name] = t
	}
	return out
}

func closeIdle(transports map[string]http.RoundTripper) {
	for _, t := range transports {
		if c, ok := t.(interface{ CloseIdleConnections() }); ok {
			c.CloseIdleConnections()
		}
	}
}
