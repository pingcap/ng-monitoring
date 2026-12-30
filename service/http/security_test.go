package http

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/log"
	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/database/docdb"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type recordingDB struct {
	docdb.DocDB
	writes int
	err    error
}

func (d *recordingDB) SaveConfig(context.Context, map[string]string) error {
	d.writes++
	if d.writes == 3 {
		panic("private-panic")
	}
	return d.err
}

func TestConfigAccess(t *testing.T) {
	for _, level := range []zapcore.Level{zap.InfoLevel, zap.WarnLevel, zap.ErrorLevel} {
		t.Run(level.String(), func(t *testing.T) { testConfigAccess(t, level) })
	}
}

func testConfigAccess(t *testing.T, level zapcore.Level) {
	defer config.StoreGlobalConfig(config.GetGlobalConfig())
	config.StoreGlobalConfig(config.GetDefaultConfig())
	core, logs := observer.New(level)
	restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(level)})
	defer restore()
	db := &recordingDB{}
	router := gin.New()
	router.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, _ any) { c.AbortWithStatus(500) }))
	const valid = `{"continuous_profiling":{"enable":true}}`
	consume := func(_ context.Context, token, id string, body []byte) (string, error) {
		require.Equal(t, "private-read", token)
		if id == "unavailable" {
			return "", errors.New("private-error")
		}
		if id != "authorized" || string(body) != valid {
			return "", nil
		}
		return "sql:verified", nil
	}
	registerRoutes(router, db, VictoriaMetricsAllowlist{}, func(v string) bool { return v == "private-read" }, consume, "")
	send := func(token, id, typ, body string, want int) {
		t.Helper()
		r := httptest.NewRequest("POST", "/config", strings.NewReader(body))
		r.Header.Set(DashboardAuthHeader, token)
		r.Header.Set("X-Ngm-Actor", "private-spoof")
		r.Header.Set("Content-Type", typ)
		if id != "" {
			r.Header.Set(requestHeader, id)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		require.Equal(t, want, w.Code)
	}
	require.Equal(t, 200, performRequest(router, "GET", "/health").Code)
	require.Equal(t, 200, performRequest(router, "GET", "/metrics").Code)
	require.Equal(t, 404, performRequest(router, "GET", "/debug/pprof/").Code)
	require.Equal(t, 401, performRequest(router, "GET", "/config").Code)
	send("wrong", "authorized", "application/json", valid, 401)
	send("private-read", "", "application/json", valid, 403)
	send("private-read", "unknown", "application/json", valid, 403)
	send("private-read", "unavailable", "application/json", valid, 503)
	send("private-read", "authorized", "text/plain", valid, 415)
	send("private-read", "authorized", "application/json", strings.Repeat("a", 65537), 413)
	require.Zero(t, db.writes)
	require.False(t, config.GetGlobalConfig().ContinueProfiling.Enable)
	send("private-read", "authorized", "Application/JSON; charset=UTF-8", valid, 200)
	db.err = errors.New("storage failure")
	send("private-read", "authorized", "application/json", valid, 503)
	send("private-read", "authorized", "application/json", valid, 500)
	events := logs.FilterMessage("ngm configuration write").All()
	require.Len(t, events, 9)
	require.Equal(t, "authorization_unavailable", events[3].ContextMap()["result"])
	require.Equal(t, "unavailable", events[3].ContextMap()["request_id"])
	require.Equal(t, level, log.GetLevel())
	for i, result := range []string{"published_saved", "published_save_failed", "published_save_unknown"} {
		fields := events[6+i].ContextMap()
		require.Equal(t, result, fields["result"])
		require.Equal(t, "sql:verified", fields["actor"])
	}
	require.Equal(t, true, events[8].ContextMap()["interrupted"])
	require.EqualValues(t, 500, events[8].ContextMap()["status"])
	require.NotContains(t, fmt.Sprint(events), "private-")
}

func TestUnusablePprofTokenFile(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	defer log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.WarnLevel)})()
	file := filepath.Join(t.TempDir(), "private-path")
	for _, token := range []string{"", "private-short"} {
		if token != "" {
			require.NoError(t, os.WriteFile(file, []byte(token), 0600))
		}
		router := gin.New()
		registerRoutes(router, nil, VictoriaMetricsAllowlist{}, nil, nil, file)
		warnings := logs.TakeAll()
		require.Len(t, warnings, 1)
		require.Equal(t, zap.WarnLevel, warnings[0].Level)
		require.Contains(t, warnings[0].Message, "pprof-token-file")
		require.NotContains(t, fmt.Sprint(warnings), "private-")
		r := httptest.NewRequest("GET", "/debug/pprof/", nil)
		r.RemoteAddr = "127.0.0.1:1234"
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		require.Equal(t, 403, w.Code)
		events := logs.TakeAll()
		require.Len(t, events, 1)
		require.Equal(t, "NGM diagnostic access", events[0].Message)
		require.Equal(t, false, events[0].ContextMap()["allowed"])
		require.NotContains(t, fmt.Sprint(events), "private-")
	}
}

func TestOptInLocalPprof(t *testing.T) {
	file := filepath.Join(t.TempDir(), "diagnostic")
	token := strings.Repeat("x", 32)
	require.NoError(t, os.WriteFile(file, []byte(token), 0600))
	router := gin.New()
	registerRoutes(router, nil, VictoriaMetricsAllowlist{}, nil, nil, file)
	for _, tc := range []struct {
		peer, secret string
		status       int
	}{
		{"192.0.2.1:1234", token, 403}, {"127.0.0.1:1234", "wrong", 403}, {"[::1]:1234", token, 200},
	} {
		r := httptest.NewRequest("GET", "/debug/pprof/", nil)
		r.RemoteAddr = tc.peer
		r.Header.Set("X-Forwarded-For", "127.0.0.1")
		r.Header.Set("Authorization", "Bearer "+tc.secret)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		require.Equal(t, tc.status, w.Code)
	}
}
