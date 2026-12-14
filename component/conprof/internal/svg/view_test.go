package svg_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/ng-monitoring/component/conprof"
	conprofhttp "github.com/pingcap/ng-monitoring/component/conprof/http"
	"github.com/pingcap/ng-monitoring/component/conprof/internal/svg"
	"github.com/pingcap/ng-monitoring/component/conprof/meta"
	"github.com/pingcap/ng-monitoring/database/docdb"

	"github.com/genjidb/genji"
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
	// Use Genji's memory engine so a Badger worker outside synctest cannot
	// close a channel created by a profile read inside the bubble.
	g, err := genji.Open(":memory:")
	require.NoError(t, err)
	db, err := docdb.NewGenjiDBFromGenji(g)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, conprof.Init(db, nil))
	defer conprof.Stop()

	router := gin.New()
	conprofhttp.HTTPService(router.Group("/continuous_profiling"))
	now := time.Now()
	add := func(target meta.ProfileTarget, data []byte, label string) graphView {
		t.Helper()
		require.NoError(t, conprof.GetStorage().AddProfile(target, now, data, nil))
		path := fmt.Sprintf("/continuous_profiling/single_profile/view?ts=%d&component=%s&address=%s&profile_type=%s",
			now.Unix(), target.Component, target.Address, target.Kind)
		return graphView{path: path, label: label}
	}
	cpu := func(address, name string) graphView {
		target := meta.ProfileTarget{Component: "tidb", Address: address, Kind: "profile"}
		return add(target, makeCPUProfile(t, name), name)
	}
	first := cpu("127.0.0.1:4000", "sqlWorkerA") // SVG is the default.
	second := cpu("127.0.0.1:4001", "sqlWorkerB")
	second.path += "&data_format=svg"

	t.Run("two CPU views", func(t *testing.T) {
		checkGraphViews(t, router, first, second)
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
		target := meta.ProfileTarget{Component: "tikv", Address: "127.0.0.1:20160", Kind: "heap"}
		third := add(target, []byte(heap), "kvAlloc")
		third.path += "&data_format=svg"
		checkGraphViews(t, router, first, second, third)
	})
}

type graphView struct {
	path  string
	label string
}

func checkGraphViews(t *testing.T, router http.Handler, views ...graphView) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		release := svg.HoldSlot(t)
		request := func(ctx context.Context, v graphView) <-chan *httptest.ResponseRecorder {
			t.Helper()
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, v.path, nil))
				done <- rec
			}()
			// Let each converter finish its own DOT preparation, including
			// the Perl subprocess. Neither may return while the slot is held.
			synctest.Wait()
			require.Empty(t, done, "%s bypassed the shared render slot", v.label)
			return done
		}

		live := make([]<-chan *httptest.ResponseRecorder, len(views))
		for i, v := range views {
			live[i] = request(context.Background(), v)
			ctx, cancel := context.WithCancel(context.Background())
			queued := request(ctx, v)
			cancel()
			synctest.Wait()
			require.Len(t, queued, 1, "%s still waiting after cancellation", v.label)
			rec := <-queued
			require.Equal(t, http.StatusServiceUnavailable, rec.Code)
			require.Contains(t, rec.Body.String(), context.Canceled.Error())
		}

		release()
		for i, v := range views {
			rec := <-live[i]
			require.Equal(t, http.StatusOK, rec.Code)
			// pprof may also return 200 with a raw profile on conversion failure.
			var graph struct {
				XMLName xml.Name `xml:"http://www.w3.org/2000/svg svg"`
			}
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &graph))
			body := rec.Body.String()
			require.Contains(t, body, ">"+v.label+"</text>")
			for j, other := range views {
				if i != j {
					require.NotContains(t, body, other.label)
				}
			}
		}
	})
}
