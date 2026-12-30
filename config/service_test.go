package config

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/procutil"
	"github.com/gin-gonic/gin"
	"github.com/pingcap/log"
	"github.com/pingcap/ng-monitoring/database/docdb"
	"github.com/pingcap/ng-monitoring/utils/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type testSuite struct {
	tmpDir string
	db     docdb.DocDB
}

func (ts *testSuite) setup(t *testing.T) {
	var err error
	ts.tmpDir, err = os.MkdirTemp(os.TempDir(), "ngm-test-.*")
	require.NoError(t, err)
	ts.db, err = docdb.NewGenjiDBFromGenji(testutil.NewGenjiDB(t, ts.tmpDir))
	require.NoError(t, err)
	def := GetDefaultConfig()
	StoreGlobalConfig(def)
	err = LoadConfigFromStorage(context.Background(), ts.db)
	require.NoError(t, err)
}

func (ts *testSuite) close(t *testing.T) {
	err := ts.db.Close()
	require.NoError(t, err)
	err = os.RemoveAll(ts.tmpDir)
	require.NoError(t, err)
}

type failedConfigStore struct{ docdb.DocDB }

func (failedConfigStore) SaveConfig(context.Context, map[string]string) error {
	return io.ErrClosedPipe
}

func TestConfigLogRedaction(t *testing.T) {
	t.Run("Genji", func(t *testing.T) {
		db, err := docdb.NewGenjiDBFromGenji(testutil.NewGenjiDB(t, t.TempDir()))
		require.NoError(t, err)
		testConfigLogRedaction(t, db)
	})
	t.Run("SQLite", func(t *testing.T) {
		db, err := docdb.NewSQLiteDB(t.TempDir(), true)
		require.NoError(t, err)
		testConfigLogRedaction(t, db)
	})
}

func testConfigLogRedaction(t *testing.T, db docdb.DocDB) {
	defer func() { require.NoError(t, db.Close()) }()
	defer StoreGlobalConfig(GetGlobalConfig())
	StoreGlobalConfig(GetDefaultConfig())
	var buf bytes.Buffer
	logger := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&buf), zap.DebugLevel))
	defer log.ReplaceGlobals(logger, &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.DebugLevel)})()

	require.NoError(t, handleContinueProfilingConfigModify(map[string]any{"data_retention_seconds": 123457}, db))
	StoreGlobalConfig(GetDefaultConfig())
	require.NoError(t, LoadConfigFromStorage(context.Background(), db))
	require.Equal(t, 123457, GetGlobalConfig().ContinueProfiling.DataRetentionSeconds)
	require.NotContains(t, buf.String(), "123457")
	require.Contains(t, buf.String(), `"fields":["data_retention_seconds"]`)
	require.Contains(t, buf.String(), `"saved":true`)

	buf.Reset()
	update := map[string]any{"enable": true}
	err := handleContinueProfilingConfigModify(update, failedConfigStore{db})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Contains(t, buf.String(), `"fields":["enable"]`)
	require.Contains(t, buf.String(), `"saved":false`)
	require.NotContains(t, buf.String(), `"saved":true`)
	require.NotContains(t, buf.String(), "123457")

	// The failed save already updated memory, so an identical retry changes no fields.
	buf.Reset()
	require.NoError(t, handleContinueProfilingConfigModify(update, db))
	require.Contains(t, buf.String(), `"saved":true`)
	require.NotContains(t, buf.String(), `"saved":false`)
	require.Contains(t, buf.String(), `"fields":[]`)
	require.NotContains(t, buf.String(), "123457")
	StoreGlobalConfig(GetDefaultConfig())
	require.NoError(t, LoadConfigFromStorage(context.Background(), db))
	require.True(t, GetGlobalConfig().ContinueProfiling.Enable)
}

func TestHTTPService(t *testing.T) {
	ts := testSuite{}
	ts.setup(t)
	defer ts.close(t)
	addr := setupHTTPService(t, ts.db)
	resp, err := http.Get("http://" + addr + "/config")
	require.NoError(t, err)
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	err = resp.Body.Close()
	require.NoError(t, err)
	cfg := Config{}
	require.Equal(t, len(data) > 10, true)
	err = json.Unmarshal(data, &cfg)
	require.NoError(t, err)

	res, err := http.Post("http://"+addr+"/config", "application/json", bytes.NewReader([]byte(`{"continuous_profiling": {"enable": true,"profile_seconds":6,"interval_seconds":11}}`)))
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)
	globalCfg := GetGlobalConfig()
	require.Equal(t, true, globalCfg.ContinueProfiling.Enable)
	require.Equal(t, 6, globalCfg.ContinueProfiling.ProfileSeconds)
	require.Equal(t, 11, globalCfg.ContinueProfiling.IntervalSeconds)
	err = res.Body.Close()
	require.NoError(t, err)

	// test for post invalid config
	res, err = http.Post("http://"+addr+"/config", "application/json", bytes.NewReader([]byte(`{"continuous_profiling": {"enable": true,"profile_seconds":1000,"interval_seconds":11}}`)))
	require.NoError(t, err)
	require.Equal(t, 503, res.StatusCode)
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	require.Equal(t, `{"message":"new config is invalid: {\"data_retention_seconds\":259200,\"enable\":true,\"interval_seconds\":11,\"profile_seconds\":1000,\"timeout_seconds\":120}","status":"error"}`, string(body))
	err = res.Body.Close()
	require.NoError(t, err)

	// test empty body config
	res, err = http.Post("http://"+addr+"/config", "application/json", bytes.NewReader([]byte(``)))
	require.NoError(t, err)
	require.Equal(t, 503, res.StatusCode)
	body, err = io.ReadAll(res.Body)
	require.NoError(t, err)
	require.Equal(t, `{"message":"EOF","status":"error"}`, string(body))
	err = res.Body.Close()
	require.NoError(t, err)

	// test unknown config
	res, err = http.Post("http://"+addr+"/config", "application/json", bytes.NewReader([]byte(`{"unknown_module": {"enable": true}}`)))
	require.NoError(t, err)
	require.Equal(t, 503, res.StatusCode)
	body, err = io.ReadAll(res.Body)
	require.NoError(t, err)
	require.Equal(t, `{"message":"config unknown_module not support modify or unknow","status":"error"}`, string(body))
	err = res.Body.Close()
	require.NoError(t, err)

	globalCfg = GetGlobalConfig()
	require.Equal(t, true, globalCfg.ContinueProfiling.Enable)
	require.Equal(t, 6, globalCfg.ContinueProfiling.ProfileSeconds)
	require.Equal(t, 11, globalCfg.ContinueProfiling.IntervalSeconds)
}

func TestCombineHTTPWithFile(t *testing.T) {
	ts := testSuite{}
	ts.setup(t)
	defer ts.close(t)
	addr := setupHTTPService(t, ts.db)

	cfgFileName := "test-cfg.toml"
	err := os.WriteFile(cfgFileName, []byte(""), 0666)
	require.NoError(t, err)
	defer os.Remove(cfgFileName)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ReloadRoutine(ctx, cfgFileName)

	res, err := http.Post("http://"+addr+"/config", "application/json", bytes.NewReader([]byte(`{"continuous_profiling": {"enable": true}}`)))
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())

	time.Sleep(100 * time.Millisecond)
	cfg := GetGlobalConfig()
	require.Equal(t, cfg.ContinueProfiling.Enable, true)

	err = os.WriteFile(cfgFileName, []byte("[pd]\nendpoints = [\"10.0.1.8:2379\"]"), 0666)
	require.NoError(t, err)
	procutil.SelfSIGHUP()

	time.Sleep(100 * time.Millisecond)
	cfg = GetGlobalConfig()
	require.Equal(t, cfg.ContinueProfiling.Enable, true)
	require.Equal(t, cfg.PD.Endpoints, []string{"10.0.1.8:2379"})

	res, err = http.Post("http://"+addr+"/config", "application/json", bytes.NewReader([]byte(`{"continuous_profiling": {"enable": false}}`)))
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())

	time.Sleep(100 * time.Millisecond)
	cfg = GetGlobalConfig()
	require.Equal(t, cfg.ContinueProfiling.Enable, false)
	require.Equal(t, cfg.PD.Endpoints, []string{"10.0.1.8:2379"})

	err = os.WriteFile(cfgFileName, []byte("[pd]\nendpoints = [\"10.0.1.8:2479\"]"), 0666)
	require.NoError(t, err)
	procutil.SelfSIGHUP()

	time.Sleep(100 * time.Millisecond)
	cfg = GetGlobalConfig()
	require.Equal(t, cfg.ContinueProfiling.Enable, false)
	require.Equal(t, cfg.PD.Endpoints, []string{"10.0.1.8:2479"})
}

func setupHTTPService(t *testing.T, docDB docdb.DocDB) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gin.SetMode(gin.ReleaseMode)
	ng := gin.New()

	ng.Use(gin.Recovery())
	configGroup := ng.Group("/config")
	HTTPService(configGroup, docDB)
	httpServer := &http.Server{Handler: ng}

	go func() {
		if err = httpServer.Serve(listener); err != nil && err != http.ErrServerClosed {
			require.NoError(t, err)
		}
	}()
	return listener.Addr().String()
}
