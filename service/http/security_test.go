package http

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/database/docdb"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/log"
	"github.com/pingcap/ng-monitoring/utils/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestManagementScope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var calls int
	router := gin.New()
	router.POST("/config", requireClient("ngm-write", true), func(c *gin.Context) { calls++; c.Status(200) })
	for _, tc := range []struct {
		name, actor string
		verified    bool
		status      int
	}{
		{"ngm-read", "sql:reader", true, 403}, {"ngm-write", "", true, 403}, {"ngm-write", "sql:writer", false, 401},
		{"ngm-write", "sql:writer", true, 200},
	} {
		req := httptest.NewRequest(http.MethodPost, "https://ngm/config", nil)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(actorHeader, tc.actor)
		req.Header.Set(requestHeader, "test-request")
		cert := &x509.Certificate{Subject: pkix.Name{CommonName: tc.name}}
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
		if tc.verified {
			req.TLS.VerifiedChains = [][]*x509.Certificate{{cert}}
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, tc.status, w.Code)
	}
	require.Equal(t, 1, calls)
}

type recordingDB struct {
	docdb.DocDB
	writes int
	err    error
}

func (d *recordingDB) SaveConfig(context.Context, map[string]string) error {
	d.writes++
	return d.err
}
func TestRegisteredRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	original := config.GetGlobalConfig()
	defer config.StoreGlobalConfig(original)
	cfg := config.GetDefaultConfig()
	cfg.HTTP.TLS = config.ServerTLS{Reader: "read", Writer: "write", Monitor: "metrics", Key: "hidden-key-path"}
	config.StoreGlobalConfig(cfg)
	db := &recordingDB{}
	router := gin.New()
	var result string
	router.Use(func(c *gin.Context) { c.Next(); result = c.GetString("ngm.config.result") })
	registerRoutes(router, cfg.HTTP.TLS, db, VictoriaMetricsAllowlist{})
	request := func(method, path, client, body string, status int) {
		t.Helper()
		r := httptest.NewRequest(method, "https://ngm"+path, strings.NewReader(body))
		if client != "" {
			leaf := &x509.Certificate{Subject: pkix.Name{CommonName: client}}
			r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}}
		}
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set(actorHeader, "sql:actor")
		r.Header.Set(requestHeader, "request")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		require.Equal(t, status, w.Code, "%s %s %s", method, path, client)
		require.NotContains(t, w.Body.String(), "hidden-key-path")
	}
	const valid = `{"continuous_profiling":{"enable":true}}`
	request("GET", "/health", "", "", 200)
	request("GET", "/config", "", "", 401)
	request("GET", "/config", "read", "", 200)
	request("GET", "/topsql/v1/summary", "write", "", 403)
	request("GET", "/continuous_profiling/download", "metrics", "", 403)
	request("GET", "/debug/pprof/", "metrics", "", 404)
	request("GET", "/metrics", "read", "", 403)
	request("GET", "/metrics", "metrics", "", 200)
	for _, role := range []string{"read", "metrics", "generic"} {
		request("POST", "/config", role, valid, 403)
	}
	for _, body := range []string{`{"continuous_profiling":{"enable":null}}`, `{"continuous_profiling":{"other":true}}`, valid + valid, `{"continuous_profiling":{"enable":"true"}}`, `{"continuous_profiling":{"enable":true},"other":{}}`} {
		request("POST", "/config", "write", body, 503)
		require.Equal(t, "rejected", result)
	}
	require.Zero(t, db.writes)
	require.False(t, config.GetGlobalConfig().ContinueProfiling.Enable)
	request("POST", "/config", "write", valid, 200)
	require.Equal(t, "published_saved", result)
	require.True(t, config.GetGlobalConfig().ContinueProfiling.Enable)
	db.err = errors.New("storage failure")
	request("POST", "/config", "write", `{"continuous_profiling":{"enable":false}}`, 503)
	require.Equal(t, "published_save_failed", result)
	require.Equal(t, 2, db.writes)
	current := config.GetGlobalConfig().ContinueProfiling
	require.False(t, current.Enable)
	require.Equal(t, cfg.ContinueProfiling.IntervalSeconds, current.IntervalSeconds)

	router = gin.New()
	cfg.HTTP.TLS.Diagnostic = "diagnostic"
	registerRoutes(router, cfg.HTTP.TLS, db, VictoriaMetricsAllowlist{})
	request("GET", "/debug/pprof/", "read", "", 403)
	request("GET", "/debug/pprof/", "diagnostic", "", 200)
	request("POST", "/config", "diagnostic", valid, 403)
	require.Equal(t, 2, db.writes)
}

type panicStore struct{ docdb.DocDB }

func (*panicStore) SaveConfig(context.Context, map[string]string) error { panic("private-panic-text") }

func TestWritePanicAudit(t *testing.T) {
	core, entries := observer.New(zap.InfoLevel)
	restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.InfoLevel)})
	defer restore()
	cert, key := testutil.ProfileTLS(t)
	cfg := config.GetDefaultConfig()
	cfg.Log.Path = t.TempDir()
	cfg.Security = config.Security{SSLCA: cert, SSLCert: cert, SSLKey: key}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg.AdvertiseAddress = ln.Addr().String()
	cfg.HTTP.TLS = config.ServerTLS{CA: cert, Cert: cert, Key: key, Reader: "test-reader", Writer: "test-profile"}
	srvTLS, err := cfg.PrepareTLS()
	require.NoError(t, err)
	defer config.StoreGlobalConfig(config.GetGlobalConfig())
	config.StoreGlobalConfig(cfg)
	stop := ServeHTTP(&cfg, tls.NewListener(ln, srvTLS), &panicStore{}, VictoriaMetricsAllowlist{})
	defer stop()
	cli := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg.Security.GetTLSConfig().Clone()}}
	defer cli.CloseIdleConnections()
	req, err := http.NewRequest(http.MethodPost, "https://"+ln.Addr().String()+"/config?test=private-query", strings.NewReader(`{"continuous_profiling":{"enable":true}}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(actorHeader, "sql:writer")
	req.Header.Set(requestHeader, "test-request")
	req.Header.Set("Cookie", "private-cookie")
	resp, err := cli.Do(req)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	access, err := os.ReadFile(filepath.Join(cfg.Log.Path, "service.log"))
	require.NoError(t, err)
	require.Contains(t, string(access), " /config 500 ")
	logs := entries.FilterMessage("ngm management").All()
	require.Len(t, logs, 1)
	require.EqualValues(t, 500, logs[0].ContextMap()["status"])
	require.Equal(t, "test-request", logs[0].ContextMap()["request_id"])
	require.Equal(t, 1, entries.FilterMessage("NGM handler panic").Len())
	require.NotContains(t, string(access)+fmt.Sprint(entries.All()), "private-")
}
