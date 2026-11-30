package query

import (
	"context"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/database/docdb"

	"github.com/stretchr/testify/require"
)

type summaryTestMetaDB struct {
	docdb.DocDB
}

func (summaryTestMetaDB) QuerySQLMeta(context.Context, string) (string, error) {
	return "select 1", nil
}

func (summaryTestMetaDB) QueryPlanMeta(context.Context, string) (string, string, error) {
	return "", "", nil
}

func TestSummaryParallelPhase2AndCancelOnError(t *testing.T) {
	t.Run("phase 2 queries overlap concurrently", func(t *testing.T) {
		prev := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prev)

		var inFlight atomic.Int32
		bothStarted := make(chan struct{})
		var closeOnce sync.Once

		dq := NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
			expr := r.URL.Query().Get("query")
			if strings.HasPrefix(expr, "topk(") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{"sql_digest":"sql1"},"value":[100,"10"]}]}}`))
				return
			}
			// Require at least two Phase 2 queries in flight simultaneously; sequential
			// execution would block until the context timeout.
			if n := inFlight.Add(1); n >= 2 {
				closeOnce.Do(func() { close(bothStarted) })
			}
			select {
			case <-bothStarted:
			case <-r.Context().Done():
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if r.URL.Path == "/api/v1/query_range" {
				_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{"sql_digest":"sql1","plan_digest":"p1"},"values":[[100,"10"]]}]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		}, summaryTestMetaDB{})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var items []SummaryItem
		require.NoError(t, dq.Summary(ctx, 100, 100, 6, 5, "instance", "tikv", &items, OrderByCPU))
		require.Len(t, items, 1)
	})

	t.Run("phase 2 error cancels siblings before fillText", func(t *testing.T) {
		prev := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prev)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const failure = "injected sql_exec_count failure"
		var canceledSibling atomic.Bool
		var siblingEntered atomic.Bool
		siblingReady := make(chan struct{})
		var readyOnce sync.Once

		dq := NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
			expr := r.URL.Query().Get("query")
			if strings.HasPrefix(expr, "topk(") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{"sql_digest":"sql1"},"value":[100,"10"]}]}}`))
				return
			}
			if strings.Contains(expr, "sql_duration_sum") {
				siblingEntered.Store(true)
				readyOnce.Do(func() { close(siblingReady) })
				<-r.Context().Done()
				canceledSibling.Store(r.Context().Err() == context.Canceled && ctx.Err() == nil)
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if strings.Contains(expr, "sql_exec_count") {
				select {
				case <-siblingReady:
				case <-r.Context().Done():
					return
				}
				http.Error(w, failure, http.StatusInternalServerError)
				return
			}
			if r.URL.Path == "/api/v1/query_range" {
				_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{"sql_digest":"sql1","plan_digest":"p1"},"values":[[100,"10"]]}]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		}, nil)

		var items []SummaryItem
		err := dq.Summary(ctx, 100, 100, 6, 5, "instance", "tikv", &items, OrderByCPU)
		require.EqualError(t, err, failure+"\n")
		require.Empty(t, items)
		require.True(t, siblingEntered.Load())
		require.True(t, canceledSibling.Load(), "sibling must observe cancellation before the parent deadline")
	})
}

func TestSummaryEmptyPrimarySkipsAuxiliaryQueries(t *testing.T) {
	for _, tc := range []struct {
		name string
		top  int
	}{
		{"unlimited top<=0", 0},
		{"empty ranking top>0", 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var auxCalls atomic.Int32
			dq := NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
				expr := r.URL.Query().Get("query")
				if strings.HasPrefix(expr, "topk(") || r.URL.Path == "/api/v1/query_range" {
					_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
					return
				}
				auxCalls.Add(1)
				http.Error(w, "the number of matching timeseries exceeds 2", http.StatusUnprocessableEntity)
			}, nil)

			var items []SummaryItem
			require.NoError(t, dq.Summary(context.Background(), 100, 100, 6, tc.top, "instance", "tikv", &items, OrderByCPU))
			require.Empty(t, items)
			require.Zero(t, auxCalls.Load(), "empty primary results must return without running auxiliary queries")
		})
	}
}

func TestSummaryLateDigestStillIncludedInOtherWhenSelectedBelowTop(t *testing.T) {
	var otherMainQueries, otherAuxQueries atomic.Int32
	dq := NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
		expr := r.URL.Query().Get("query")
		if strings.HasPrefix(expr, "topk(") {
			// Only 1 digest ranked even though top=5.
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{"sql_digest":"aa"},"value":[100,"100"]}]}}`))
			return
		}
		if r.URL.Path == "/api/v1/query_range" {
			if strings.Contains(expr, `sql_digest!~"aa"`) {
				otherMainQueries.Add(1)
				// Late-arriving digest folded into Other after ranking.
				_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{},"values":[[100,"1000"]]}]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{"sql_digest":"aa","plan_digest":"p1"},"values":[[100,"100"]]}]}}`))
			return
		}
		if strings.Contains(expr, `sql_digest!~"aa"`) {
			otherAuxQueries.Add(1)
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}, summaryTestMetaDB{})

	var items []SummaryItem
	require.NoError(t, dq.Summary(context.Background(), 100, 100, 6, 5, "instance", "tikv", &items, OrderByCPU))
	require.Equal(t, int32(1), otherMainQueries.Load())
	require.Equal(t, int32(5), otherAuxQueries.Load())

	var total uint64
	var otherItem *SummaryItem
	for i := range items {
		total += items[i].CPUTimeMs
		if items[i].IsOther {
			otherItem = &items[i]
		}
	}
	require.NotNil(t, otherItem)
	require.Equal(t, uint64(1000), otherItem.CPUTimeMs)
	require.Equal(t, uint64(1100), total)
}
