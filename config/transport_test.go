package config

import (
	"crypto/tls"
	"testing"

	"github.com/pingcap/ng-monitoring/utils/testutil"
	"github.com/stretchr/testify/require"
)

func TestPrepareTLS(t *testing.T) {
	cert, key := testutil.ProfileTLS(t)
	base := GetDefaultConfig()
	base.AdvertiseAddress = "127.0.0.1:12020"
	base.Security = Security{SSLCA: cert, SSLCert: cert, SSLKey: key}
	base.HTTP.TLS = ServerTLS{CA: cert, Cert: cert, Key: key, Reader: "read", Writer: "write"}
	for name, mutate := range map[string]func(*Config){
		"no server credentials":  func(c *Config) { c.HTTP.TLS = ServerTLS{} },
		"missing cluster key":    func(c *Config) { c.Security.SSLKey = "" },
		"invalid client CA":      func(c *Config) { c.HTTP.TLS.CA = key },
		"plaintext PD":           func(c *Config) { c.PD.Endpoints = []string{"http://127.0.0.1:2379"} },
		"PD URL":                 func(c *Config) { c.PD.Endpoints = []string{"https://localhost:2379"} },
		"missing PD port":        func(c *Config) { c.PD.Endpoints = []string{"pd"} },
		"bad PD port":            func(c *Config) { c.PD.Endpoints = []string{"pd:0"} },
		"wrong advertised host":  func(c *Config) { c.AdvertiseAddress = "other.invalid:12020" },
		"overlapping identities": func(c *Config) { c.HTTP.TLS.Monitor = "write" },
		"wildcard":               func(c *Config) { c.HTTP.TLS.Writer = "*" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			mutate(&cfg)
			_, err := cfg.PrepareTLS()
			require.Error(t, err)
		})
	}
	base.PD.Endpoints = []string{"pd:2379", "[::1]:2379"}
	s, err := base.PrepareTLS()
	require.NoError(t, err)
	require.Equal(t, tls.VerifyClientCertIfGiven, s.ClientAuth)
	require.NotNil(t, s.ClientCAs)
	require.Equal(t, "https", base.GetHTTPScheme())
	require.Equal(t, uint16(tls.VersionTLS12), base.Security.GetTLSConfig().MinVersion)
}
