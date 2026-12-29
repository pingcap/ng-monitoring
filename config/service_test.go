package config

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/procutil"
	"github.com/gin-gonic/gin"
	"github.com/pingcap/ng-monitoring/database/docdb"
	"github.com/pingcap/ng-monitoring/utils/testutil"
	"github.com/stretchr/testify/require"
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
	HTTPService(configGroup, configGroup, docDB)
	httpServer := &http.Server{Handler: ng}

	go func() {
		if err = httpServer.Serve(listener); err != nil && err != http.ErrServerClosed {
			require.NoError(t, err)
		}
	}()
	return listener.Addr().String()
}

// Hold the first save open while a second request changes the same field.
type blockingConfigStore struct {
	docdb.DocDB
	entered chan struct{}
	release chan struct{}
}

func (db *blockingConfigStore) SaveConfig(ctx context.Context, cfg map[string]string) error {
	var v ContinueProfilingConfig
	if err := json.Unmarshal([]byte(cfg[continuousProfilingModule]), &v); err != nil {
		return err
	}
	if v.Enable {
		close(db.entered)
		<-db.release
	}
	return db.DocDB.SaveConfig(ctx, cfg)
}

func TestConcurrentProfileWrites(t *testing.T) {
	defer StoreGlobalConfig(GetGlobalConfig())
	StoreGlobalConfig(GetDefaultConfig())
	dir := t.TempDir()
	db, err := docdb.NewSQLiteDB(dir, true)
	require.NoError(t, err)
	blocking := &blockingConfigStore{DocDB: db, entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(blocking.release) })
	defer release()
	handler := handlePostConfig(blocking)
	post := func(body string) <-chan string {
		result := make(chan string, 1)
		go func() {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(body))
			handler(c)
			result <- c.GetString("ngm.config.result")
		}()
		return result
	}
	first := post(`{"continuous_profiling":{"enable":true,"profile_seconds":4}}`)
	select {
	case <-blocking.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first save never started")
	}
	require.True(t, GetGlobalConfig().ContinueProfiling.Enable)
	second := post(`{"continuous_profiling":{"enable":false}}`)
	select {
	case <-second:
		release()
		<-first
		db.Close()
		t.Fatal("second write overtook first save")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	require.Equal(t, "published_saved", <-first)
	require.Equal(t, "published_saved", <-second)
	current := GetGlobalConfig().ContinueProfiling
	require.False(t, current.Enable)
	require.Equal(t, 4, current.ProfileSeconds)
	require.NoError(t, db.Close())
	reopened, err := docdb.NewSQLiteDB(dir, true)
	require.NoError(t, err)
	defer reopened.Close()
	StoreGlobalConfig(GetDefaultConfig())
	require.NoError(t, LoadConfigFromStorage(context.Background(), reopened))
	require.Equal(t, current, GetGlobalConfig().ContinueProfiling)
}
