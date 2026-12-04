package query

import (
	"context"
	"errors"
	"flag"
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

// Only data queries participate in the simulated phase-two work.
func newSummaryQueryFixture(handler http.HandlerFunc, db docdb.DocDB) *DefaultQuery {
	dq := NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/query", "/api/v1/query_range":
			handler(w, r)
		default:
			http.NotFound(w, r)
		}
	}, db)
	dq.summarySlots = make(chan struct{}, 2)
	return dq
}

func TestSummaryParallelPhase2AndCancelOnError(t *testing.T) {
	t.Run("phase 2 queries overlap concurrently", func(t *testing.T) {
		prev := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prev)

		var inFlight atomic.Int32
		bothStarted := make(chan struct{})
		var closeOnce sync.Once

		dq := newSummaryQueryFixture(func(w http.ResponseWriter, r *http.Request) {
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

		dq := newSummaryQueryFixture(func(w http.ResponseWriter, r *http.Request) {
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
		name   string
		top    int
		ranked bool
	}{
		{"unlimited top<=0", 0, false},
		{"empty ranking top>0", 5, false},
		{"ranked digest with empty curves", 5, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var auxCalls atomic.Int32
			dq := newSummaryQueryFixture(func(w http.ResponseWriter, r *http.Request) {
				expr := r.URL.Query().Get("query")
				if tc.ranked && strings.HasPrefix(expr, "topk(") {
					_, _ = w.Write([]byte(`{"data":{"result":[{"metric":{"sql_digest":"aa"},"value":[100,"1"]}]}}`))
					return
				}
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
	dq := newSummaryQueryFixture(func(w http.ResponseWriter, r *http.Request) {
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

func TestPhase2ContentionRetriesOnlyIncompleteReads(t *testing.T) {
	for _, rejection := range []string{
		"total available memory for concurrent requests: 4194304 bytes",
		"couldn't start executing the request in 1 seconds, since -search.maxConcurrentRequests=1",
	} {
		var successful, retried int
		pending := make(chan struct{})
		tasks := []func(context.Context) error{
			func(ctx context.Context) error {
				select {
				case <-pending:
				case <-ctx.Done():
					return ctx.Err()
				}
				successful++
				return nil
			},
			func(context.Context) error {
				retried++
				if retried == 1 {
					close(pending)
					return errors.New(rejection)
				}
				return nil
			},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := runBoundedTasks(ctx, make(chan struct{}, 2), 2, tasks)
		cancel()
		require.NoError(t, err)
		require.Equal(t, 1, successful)
		require.Equal(t, 2, retried)
	}
}

func TestPhase2PanicCancelsSibling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ready := make(chan struct{})
	tasks := []func(context.Context) error{
		func(ctx context.Context) error {
			close(ready)
			<-ctx.Done()
			return ctx.Err()
		},
		func(context.Context) error {
			<-ready
			panic("fixture panic")
		},
	}
	require.ErrorContains(t, runBoundedTasks(ctx, make(chan struct{}, 2), 2, tasks), "worker panicked")
	require.NoError(t, ctx.Err())
}

func TestPhase2AdmissionHonorsCancellation(t *testing.T) {
	summarySlots := make(chan struct{}, 2)
	// Occupy every slot just as other in-flight Summary requests would.
	for i := 0; i < cap(summarySlots); i++ {
		summarySlots <- struct{}{}
		defer func() { <-summarySlots }()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := runBoundedTasks(ctx, summarySlots, 1, []func(context.Context) error{
		func(context.Context) error {
			t.Fatal("a queued query executed without a slot")
			return nil
		},
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestSummarySingleWorkerContention(t *testing.T) {
	summarySlots := make(chan struct{}, 2)
	for i := 0; i < cap(summarySlots)-1; i++ {
		summarySlots <- struct{}{}
		defer func() { <-summarySlots }()
	}
	for _, persistent := range []bool{false, true} {
		completed, attempts := 0, 0
		err := runBoundedTasks(context.Background(), summarySlots, 2, []func(context.Context) error{
			func(context.Context) error { completed++; return nil },
			func(context.Context) error {
				attempts++
				if attempts == 1 || persistent {
					return errors.New("total available memory for concurrent requests: 4 MiB")
				}
				return nil
			},
		})
		require.Equal(t, 1, completed)
		require.Equal(t, 2, attempts)
		if persistent {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestSummaryPrimaryRespectsOccupiedSlots(t *testing.T) {
	summarySlots := make(chan struct{}, 2)
	for i := 0; i < cap(summarySlots); i++ {
		summarySlots <- struct{}{}
		defer func() { <-summarySlots }()
	}
	for _, top := range []int{-1, 5} {
		var ranges int
		dq := newSummaryQueryFixture(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/query_range" {
				ranges++
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		}, nil)
		dq.summarySlots = summarySlots
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		var items []SummaryItem
		err := dq.Summary(ctx, 100, 100, 6, top, "instance", "tikv", &items, OrderByCPU)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Zero(t, ranges)
	}
}

func TestOversizedOtherRetryKeepsSelectedBatches(t *testing.T) {
	digests := make([]string, 300)
	for i := range digests {
		digests[i] = digestLabel(i)
	}
	for _, failAt := range []string{"second selected batch", "total"} {
		t.Run(failAt, func(t *testing.T) {
			seen := map[string]int{}
			attempts, totals := 0, 0
			dq := NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
				expr := r.URL.Query().Get("query")
				if strings.Contains(expr, "sql_digest=~") {
					seen[expr]++
					attempts++
					if failAt == "second selected batch" && attempts == 2 {
						http.Error(w, "total available memory for concurrent requests: 42", 422)
						return
					}
					_, _ = w.Write([]byte(`{"data":{"result":[{"metric":{"sql_digest":"aa"},"values":[[100,"1"]]}]}}`))
				} else {
					totals++
					if failAt == "total" && totals == 1 {
						http.Error(w, "total available memory for concurrent requests: 42", 422)
						return
					}
					_, _ = w.Write([]byte(`{"data":{"result":[{"metric":{},"values":[[100,"100"]]}]}}`))
				}
			}, nil)
			var out topSummaryFetch
			tasks, err := dq.buildTopSummaryTasks(context.Background(), OrderByCPU, 100, 100, 6, "instance", "tikv", digests, &out)
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			require.NoError(t, runBoundedTasks(context.Background(), make(chan struct{}, 2), 2, tasks))
			require.Greater(t, len(seen), 1)
			require.Len(t, out.topResults, len(seen))
			require.Len(t, out.otherResults, 1)
			if failAt == "total" {
				require.Equal(t, len(seen), attempts)
				require.Equal(t, 2, totals)
			} else {
				require.Equal(t, len(seen)+1, attempts)
				require.Equal(t, 1, totals)
			}
		})
	}
}

func TestSharedSummaryBudget(t *testing.T) {
	fs := flag.NewFlagSet("vm", flag.ContinueOnError)
	require.Equal(t, 1, cap(newSummarySlots(fs)))
	vmLimit := fs.Int("search.maxConcurrentRequests", 16, "")
	for _, tc := range []struct{ vm, slots int }{{1, 1}, {2, 1}, {4, 2}, {7, 3}, {12, 6}, {16, 6}, {32, 6}} {
		*vmLimit = tc.vm
		require.Equal(t, tc.slots, cap(newSummarySlots(fs)))
	}
	a, b := NewDefaultQuery(nil, nil), NewDefaultQuery(nil, nil)
	require.Equal(t, a.summarySlots, b.summarySlots)
	require.Equal(t, cap(newSummarySlots(flag.CommandLine)), cap(a.summarySlots))
}

func TestSummaryStrictPlanContention(t *testing.T) {
	var calls int
	dq := newSummaryQueryFixture(func(w http.ResponseWriter, r *http.Request) {
		calls++
		require.Equal(t, "instance_type=tikv", r.URL.Query().Get("extra_label"))
		require.NotContains(t, r.URL.Query().Get("query"), "label_match(")
		http.Error(w, "total available memory for concurrent requests: 4 MiB", http.StatusUnprocessableEntity)
	}, summaryTestMetaDB{})
	var items []SummaryItem
	err := dq.Summary(context.Background(), 100, 200, 2, -1, "node", "tikv", &items, OrderByCPU)
	require.ErrorContains(t, err, "total available memory")
	require.Equal(t, 2, calls)
}

func TestPhase2RetriesFirstContentionInSerialTail(t *testing.T) {
	tasks := make([]func(context.Context) error, 4)
	attempts := make([]int, len(tasks))
	for i := range tasks {
		tasks[i] = func(context.Context) error {
			attempts[i]++
			if attempts[i] == 1 {
				return errors.New("total available memory for concurrent requests: 4 MiB")
			}
			return nil
		}
	}
	require.NoError(t, runBoundedTasks(context.Background(), make(chan struct{}, 2), 2, tasks))
	require.Equal(t, []int{2, 2, 2, 2}, attempts)
}
