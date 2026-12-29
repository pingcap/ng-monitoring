package jeprof

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/utils/testutil"
	"github.com/prometheus/common/config"
	"github.com/stretchr/testify/require"
)

func TestHeapClientTLS(t *testing.T) {
	cert, key := testutil.ProfileTLS(t)
	srv := testutil.CreateMockProfileServer(t, cert, key)
	defer srv.Stop(t)
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	cfg := config.HTTPClientConfig{TLSConfig: config.TLSConfig{CAFile: cert, CertFile: cert, KeyFile: key}}
	url := fmt.Sprintf("https://%s:%d/debug/pprof/heap", srv.Addr, srv.Port)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	data, err := FetchRaw(ctx, url, cfg)
	require.NoError(t, err)
	require.NotEmpty(t, data)
	wrong, _ := testutil.ProfileTLS(t)
	bad := cfg
	bad.TLSConfig.CAFile = wrong
	data, err = FetchRaw(ctx, url, bad)
	require.Error(t, err)
	require.Empty(t, data)
	_, err = FetchRaw(ctx, "http://127.0.0.1/debug/pprof/heap", cfg)
	require.Error(t, err)
	cancel()
	_, err = FetchRaw(ctx, url, cfg)
	require.ErrorIs(t, err, context.Canceled)
	entries, err := os.ReadDir(temp)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestCancelRunningHeapRequest(t *testing.T) {
	cert, key := testutil.ProfileTLS(t)
	pair, err := tls.LoadX509KeyPair(cert, key)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	ca, err := os.ReadFile(cert)
	require.NoError(t, err)
	require.True(t, roots.AppendCertsFromPEM(ca))
	t.Setenv("TMPDIR", t.TempDir())
	started, ended, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
			close(ended)
		case <-release:
		}
	}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}
	srv.StartTLS()
	defer srv.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := FetchRaw(ctx, srv.URL+"/debug/pprof/heap", config.HTTPClientConfig{TLSConfig: config.TLSConfig{CAFile: cert, CertFile: cert, KeyFile: key}})
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("fetch exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("request never started")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("jeprof did not stop")
	}
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("curl outlived cancellation")
	}
	files, err := os.ReadDir(os.TempDir())
	require.NoError(t, err)
	require.Empty(t, files)
}
