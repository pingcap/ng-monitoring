package timeseries

import (
	"bytes"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/config"

	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmstorage"
	"github.com/stretchr/testify/require"
)

func TestSetVMFlagsSearchMaxQueryDuration(t *testing.T) {
	f := flag.Lookup("search.maxQueryDuration")
	require.NotNil(t, f, "VictoriaMetrics must register search.maxQueryDuration")
	require.Equal(t, "30s", f.DefValue, "VictoriaMetrics registered default changed; update the documented default")

	// Unset preserves the incoming flag value, whatever a previous -count
	// iteration or a parent command line left there.
	incoming := f.Value.String()
	t.Cleanup(func() { require.NoError(t, flag.Set("search.maxQueryDuration", incoming)) })

	cfg := &config.Config{}
	setVMFlags(cfg)
	require.Equal(t, incoming, flag.Lookup("search.maxQueryDuration").Value.String())

	// A configured value is applied to the VM flag.
	cfg.TSDB.SearchMaxQueryDuration = "5m"
	setVMFlags(cfg)
	require.Equal(t, "5m0s", flag.Lookup("search.maxQueryDuration").Value.String())
}

func TestSetVMFlagsSearchMaxQueueDuration(t *testing.T) {
	f := flag.Lookup("search.maxQueueDuration")
	require.NotNil(t, f, "NGM must register search.maxQueueDuration")
	require.Equal(t, "10s", f.DefValue, "registered default changed; update the documented default")

	// Unset preserves the incoming flag value.
	incoming := f.Value.String()
	t.Cleanup(func() { require.NoError(t, flag.Set("search.maxQueueDuration", incoming)) })

	cfg := &config.Config{}
	setVMFlags(cfg)
	require.Equal(t, incoming, flag.Lookup("search.maxQueueDuration").Value.String())

	// A configured value is applied to the VM flag. The Top SQL summary queue
	// reads the same flag.CommandLine entry; its lookup is covered by the
	// query package tests.
	cfg.TSDB.SearchMaxQueueDuration = "2s"
	setVMFlags(cfg)
	require.Equal(t, "2s", flag.Lookup("search.maxQueueDuration").Value.String())
}

// A one-row aggregation must still honor the limit on input series.
func TestSearchMaxUniqueTimeseries(t *testing.T) {
	cfg := config.GetDefaultConfig()
	cfg.Storage.Path = t.TempDir()
	cfg.TSDB.SearchMaxUniqueTimeseries = 2
	Init(&cfg)
	t.Cleanup(Stop)

	ts := time.Now().Unix() - 120
	var samples bytes.Buffer
	for _, digest := range []string{"aa", "bb", "cc"} {
		fmt.Fprintf(&samples, "cpu_time{sql_digest=%q} 1 %d\n", digest, ts*1000)
	}
	w := httptest.NewRecorder()
	InsertHandler(w, httptest.NewRequest(http.MethodPost, "/api/v1/import/prometheus", &samples))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	vmstorage.DebugFlush()

	for _, endpoint := range []string{"query", "query_range"} {
		t.Run(endpoint, func(t *testing.T) {
			query := func(selector string) *httptest.ResponseRecorder {
				at := fmt.Sprint(ts)
				params := url.Values{"time": {at}, "start": {at}, "end": {at}, "step": {"1s"}, "nocache": {"1"}}
				params.Set("query", "sum(sum_over_time("+selector+"[60s]))")
				rec := httptest.NewRecorder()
				SelectHandler(rec, httptest.NewRequest(http.MethodGet, "/api/v1/"+endpoint+"?"+params.Encode(), nil))
				return rec
			}
			ok := query(`cpu_time{sql_digest=~"aa|bb"}`)
			require.Equal(t, http.StatusOK, ok.Code, ok.Body.String())
			require.Contains(t, ok.Body.String(), `"2"`)
			over := query("cpu_time")
			require.Equal(t, http.StatusUnprocessableEntity, over.Code, over.Body.String())
			require.Contains(t, over.Body.String(), "exceeds 2")
		})
	}
}
