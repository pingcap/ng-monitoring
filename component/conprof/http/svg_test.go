package http

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/component/conprof"
	"github.com/pingcap/ng-monitoring/component/conprof/meta"
	"github.com/pingcap/ng-monitoring/config"

	"github.com/gin-gonic/gin"
	"github.com/google/pprof/profile"
	"github.com/stretchr/testify/require"
)

func makeCPUProfile(t *testing.T, name string) []byte {
	t.Helper()
	fn := &profile.Function{ID: 1, Name: name, SystemName: name}
	loc := &profile.Location{ID: 1, Line: []profile.Line{{Function: fn}}}
	p := &profile.Profile{
		SampleType: []*profile.ValueType{{Type: "cpu", Unit: "nanoseconds"}},
		Sample:     []*profile.Sample{{Location: []*profile.Location{loc}, Value: []int64{1_000_000}}},
		Location:   []*profile.Location{loc},
		Function:   []*profile.Function{fn},
	}
	var buf bytes.Buffer
	require.NoError(t, p.Write(&buf))
	return buf.Bytes()
}

func TestConcurrentProfileGraphViews(t *testing.T) {
	defer config.StoreGlobalConfig(config.GetGlobalConfig())
	var suite testSuite
	suite.setup(t)
	defer suite.close(t)
	require.NoError(t, conprof.Init(suite.db, nil))
	defer conprof.Stop()

	router := gin.New()
	HTTPService(router.Group("/continuous_profiling"))
	now := time.Now()
	add := func(component, address, kind string, data []byte) string {
		t.Helper()
		target := meta.ProfileTarget{Component: component, Address: address, Kind: kind}
		require.NoError(t, conprof.GetStorage().AddProfile(target, now, data, nil))
		return fmt.Sprintf("/continuous_profiling/single_profile/view?ts=%d&component=%s&address=%s&profile_type=%s",
			now.Unix(), component, address, kind)
	}
	first := add("tidb", "127.0.0.1:4000", "profile", makeCPUProfile(t, "sqlWorkerA"))
	second := add("tidb", "127.0.0.1:4001", "profile", makeCPUProfile(t, "sqlWorkerB"))

	check := func(t *testing.T, path, want string) {
		t.Helper()
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, http.StatusOK, rec.Code)
		// A failed pprof conversion can also return 200 with the raw profile.
		var graph struct {
			XMLName xml.Name `xml:"http://www.w3.org/2000/svg svg"`
		}
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &graph))
		// pprof and jeprof wrap their text labels in different SVG groups.
		body := rec.Body.String()
		require.Contains(t, body, ">"+want+"</text>")
		for _, other := range []string{"sqlWorkerA", "sqlWorkerB", "kvAlloc"} {
			if other != want {
				require.NotContains(t, body, other)
			}
		}
	}

	parallelView := func(t *testing.T, path, want string) {
		t.Run(want, func(t *testing.T) {
			t.Parallel()
			check(t, path, want)
		})
	}

	t.Run("two CPU views", func(t *testing.T) {
		parallelView(t, first, "sqlWorkerA") // SVG is the default.
		parallelView(t, second+"&data_format=svg", "sqlWorkerB")
	})
	t.Run("CPU and TiKV heap views", func(t *testing.T) {
		if _, err := exec.LookPath("perl"); err != nil {
			t.Skip("jeprof needs Perl")
		}
		// A symbolized jeprof profile needs no running TiKV or symbol server.
		const heap = `--- symbol
binary=tikv-server
0x1000 kvAlloc
---
--- heap
heap_v2/524288
  t*: 2: 1048576 [2: 1048576]
@ 0x1000
  t*: 2: 1048576 [2: 1048576]
`
		third := add("tikv", "127.0.0.1:20160", "heap", []byte(heap))
		parallelView(t, first+"&data_format=svg", "sqlWorkerA")
		parallelView(t, second+"&data_format=svg", "sqlWorkerB")
		parallelView(t, third+"&data_format=svg", "kvAlloc")
	})
	check(t, first+"&data_format=svg", "sqlWorkerA")
}
