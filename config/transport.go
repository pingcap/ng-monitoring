package config

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strings"
	"time"
)

// ServerTLS describes incoming clients. The outbound [security] identity
// must never implicitly grant Dashboard write access.
type ServerTLS struct {
	CA         string `toml:"client-ca"`
	Cert       string `toml:"cert"`
	Key        string `toml:"key"`
	Reader     string `toml:"reader-cn"`
	Writer     string `toml:"writer-cn"`
	Monitor    string `toml:"monitor-cn"`
	Diagnostic string `toml:"diagnostic-cn"`
}

func (s ServerTLS) validateRoles() error {
	if s.Reader == "" || s.Writer == "" {
		return fmt.Errorf("http.tls requires reader-cn and writer-cn")
	}
	seen := make(map[string]bool)
	for _, role := range []string{s.Reader, s.Writer, s.Monitor, s.Diagnostic} {
		if role == "" {
			continue
		}
		if strings.TrimSpace(role) != role || seen[role] || strings.Contains(role, "*") {
			return fmt.Errorf("http.tls requires distinct exact client identities")
		}
		seen[role] = true
	}
	return nil
}

// PrepareTLS validates both directions before opening storage or publishing
// an endpoint. Certificate files are replaced by a coordinated rolling restart.
func (c *Config) PrepareTLS() (*tls.Config, error) {
	s := c.HTTP.TLS
	if err := s.validateRoles(); err != nil {
		return nil, err
	}
	if s.CA == "" || s.Cert == "" || s.Key == "" {
		return nil, fmt.Errorf("http.tls requires client-ca, cert and key")
	}
	if c.Security.SSLCA == "" || c.Security.SSLCert == "" || c.Security.SSLKey == "" {
		return nil, fmt.Errorf("security requires ca-path, cert-path and key-path for cluster TLS")
	}
	if err := c.PD.valid(); err != nil {
		return nil, err
	}
	pem, err := os.ReadFile(s.CA)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("invalid http.tls client CA")
	}
	cert, err := tls.LoadX509KeyPair(s.Cert, s.Key)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, err
	}
	if now := time.Now(); now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return nil, fmt.Errorf("http.tls certificate is outside its validity period")
	}
	host, _, err := net.SplitHostPort(c.AdvertiseAddress)
	if err != nil {
		return nil, err
	}
	if err = leaf.VerifyHostname(host); err != nil {
		return nil, err
	}
	if err = c.Security.loadTLS(); err != nil {
		return nil, fmt.Errorf("outbound TLS: %w", err)
	}
	// Only /health accepts a connection without a client certificate.
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.VerifyClientCertIfGiven}, nil
}
