package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/component/topsql/query"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type summaryQueryStub struct {
	calls     int
	onSummary func(context.Context) error
	orderBy   string
	groupBy   string
	window    int
}

func (s *summaryQueryStub) Records(string, int, int, int, int, string, string, *[]query.RecordItem) error {
	return nil
}

func (s *summaryQueryStub) Summary(ctx context.Context, _ int, _ int, window int, _ int, _ string, _ string, _ *[]query.SummaryItem, orderBy string) error {
	s.calls++
	s.window = window
	s.orderBy = orderBy
	if s.onSummary != nil {
		return s.onSummary(ctx)
	}
	return nil
}

func (s *summaryQueryStub) SummaryBy(_ int, _ int, window int, _ int, _ string, _ string, groupBy string, _ *[]query.SummaryByItem, orderBy string) error {
	s.calls++
	s.window = window
	s.orderBy = orderBy
	s.groupBy = groupBy
	return nil
}

func (s *summaryQueryStub) Instances(int, int, *[]query.InstanceItem) error { return nil }
func (s *summaryQueryStub) Close()                                          {}

func TestSummaryHandlerOrderBy(t *testing.T) {
	for _, tc := range []struct {
		name, params, orderBy, groupBy string
		status                         int
	}{
		{"default", "", query.OrderByCPU, "", http.StatusOK},
		{"snake case", "&order_by=network", query.OrderByNetwork, "", http.StatusOK},
		{"camel case", "&orderBy=NETWORK", query.OrderByNetwork, "", http.StatusOK},
		{"logical IO alias", "&order_by=%20LogicalIO%20", query.OrderByLogicalIO, "", http.StatusOK},
		{"logical read", "&order_by=logical_read", query.OrderByLogicalRead, "", http.StatusOK},
		{"logical write", "&order_by=logical_write", query.OrderByLogicalWrite, "", http.StatusOK},
		{"block read", "&orderBy=block_read", query.OrderByBlockRead, "", http.StatusOK},
		{"precedence", "&orderBy=cpu&order_by=network", query.OrderByCPU, "", http.StatusOK},
		{"table", "&group_by=table&order_by=network", query.OrderByNetwork, query.AggLevelTable, http.StatusOK},
		{"database", "&group_by=db&order_by=logical_io", query.OrderByLogicalIO, query.AggLevelDB, http.StatusOK},
		{"region", "&group_by=region&order_by=network", query.OrderByNetwork, query.AggByRegionID, http.StatusOK},
		{"region block read", "&group_by=region&order_by=block_read", query.OrderByBlockRead, query.AggByRegionID, http.StatusOK},
		{"subsecond region window", "&group_by=region&window=500ms", query.OrderByCPU, query.AggByRegionID, http.StatusOK},
		{"zero window", "&window=0s", "", "", http.StatusBadRequest},
		{"negative window", "&window=-1s", "", "", http.StatusBadRequest},
		{"invalid order", "&order_by=invalid", query.OrderByCPU, "", http.StatusOK},
		{"unknown camel case", "&orderBy=unavailable&group_by=table", query.OrderByCPU, query.AggLevelTable, http.StatusOK},
		{"subsecond query window", "&window=1ns", query.OrderByCPU, "", http.StatusOK},
		{"invalid duration", "&window=oops", "", "", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &summaryQueryStub{}
			router := gin.New()
			router.GET("/v1/summary", NewService(stub).summaryHandler)
			r := httptest.NewRequest(http.MethodGet, "/v1/summary?instance=test&instance_type=tikv&start=1&end=2"+tc.params, nil)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			require.Equal(t, tc.orderBy, stub.orderBy)
			require.Equal(t, tc.groupBy, stub.groupBy)
			if tc.status == http.StatusBadRequest {
				require.Zero(t, stub.calls)
			} else {
				require.Equal(t, 1, stub.calls)
				if tc.name == "subsecond region window" || tc.name == "subsecond query window" {
					require.Equal(t, 1, stub.window)
				}
			}
		})
	}
}

func TestSummaryHandlerCallerDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	deadline, _ := ctx.Deadline()
	stub := &summaryQueryStub{onSummary: func(got context.Context) error {
		gotDeadline, ok := got.Deadline()
		require.True(t, ok)
		require.Equal(t, deadline, gotDeadline)
		<-got.Done()
		return got.Err()
	}}
	router := gin.New()
	router.GET("/v1/summary", NewService(stub).summaryHandler)
	request := httptest.NewRequest(http.MethodGet, "/v1/summary?instance=test&instance_type=tikv&start=1&end=2", nil).WithContext(ctx)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.Contains(t, response.Body.String(), context.DeadlineExceeded.Error())
	require.Equal(t, 1, stub.calls)
}

func TestSummaryHandlerPreservesCallerContext(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		callerDeadline, abort bool
	}{
		{"no deadline", false, false},
		{"caller deadline", true, false},
		{"caller cancel", false, true},
		{"caller deadline and cancel", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			if tc.callerDeadline {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), time.Minute)
			}
			defer cancel()
			stub := &summaryQueryStub{onSummary: func(got context.Context) error {
				require.Equal(t, ctx, got, "the request context must pass through unchanged")
				deadline, ok := got.Deadline()
				wantDeadline, wantOK := ctx.Deadline()
				require.Equal(t, wantOK, ok)
				require.Equal(t, wantDeadline, deadline)
				if tc.abort {
					cancel()
					require.ErrorIs(t, got.Err(), context.Canceled)
					return got.Err()
				}
				return nil
			}}
			router := gin.New()
			router.GET("/v1/summary", NewService(stub).summaryHandler)
			r := httptest.NewRequest(http.MethodGet, "/v1/summary?instance=test&instance_type=tikv&start=1&end=2", nil).WithContext(ctx)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			if tc.abort {
				require.Equal(t, http.StatusServiceUnavailable, w.Code)
				require.Contains(t, w.Body.String(), context.Canceled.Error())
			} else {
				require.Equal(t, http.StatusOK, w.Code)
			}
			require.Equal(t, 1, stub.calls)
		})
	}
}
