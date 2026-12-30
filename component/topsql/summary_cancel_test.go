package topsql_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/component/topology"
	"github.com/pingcap/ng-monitoring/component/topsql/mock"
	"github.com/pingcap/ng-monitoring/component/topsql/query"
	"github.com/pingcap/ng-monitoring/component/topsql/service"
	"github.com/pingcap/ng-monitoring/component/topsql/store"
	"github.com/pingcap/ng-monitoring/component/topsql/subscriber"
	"github.com/pingcap/ng-monitoring/database/timeseries"

	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmstorage"
	"github.com/gin-gonic/gin"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

// The scraper handles metadata and samples in stream order. Wait for the
// sample write before flushing VictoriaMetrics and querying the batch.
type notifyingStore struct {
	store.Store
	applied chan error
}

func (s *notifyingStore) TopSQLRecord(instance, kind string, record *tipb.TopSQLRecord) error {
	err := s.Store.TopSQLRecord(instance, kind, record)
	s.applied <- err
	return err
}

func (s *testTopSQLSuite) TestSummaryCancellationKeepsSubscription() {
	for _, kind := range []string{"sql", "plan"} {
		s.Run(kind, func() { checkSummaryCancellation(s.T(), kind) })
	}
}

func checkSummaryCancellation(t *testing.T, kind string) {
	db := newMetaReadDB(t)
	ds := &notifyingStore{
		Store:   store.NewDefaultStore(timeseries.InsertHandler, db, 0),
		applied: make(chan error, 1),
	}
	t.Cleanup(ds.Close)
	dq := query.NewDefaultQuery(timeseries.SelectHandler, db)
	t.Cleanup(dq.Close)
	router := gin.New()
	service.NewService(dq).HTTPService(router.Group("/topsql"))

	pub := mock.NewMockPubSub()
	ip, port, err := pub.Listen("127.0.0.1:0", nil)
	require.NoError(t, err)
	go pub.Serve()
	t.Cleanup(pub.Stop)
	component := topology.Component{Name: topology.ComponentTiDB, IP: ip, StatusPort: port}
	scraper := subscriber.NewScraper(t.Context(), nil, component, ds, nil)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		scraper.Run()
	}()
	t.Cleanup(func() {
		scraper.Close()
		awaitTopSQL(t, stopped, "scraper exit")
	})

	// Acquire the stream once. A reconnect must not mask a stalled subscription.
	streams := make(chan tipb.TopSQLPubSub_SubscribeServer, 1)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	require.NoError(t, pub.AccessTiDBStream(ctx, func(stream tipb.TopSQLPubSub_SubscribeServer) error {
		streams <- stream
		<-stream.Context().Done()
		return nil
	}))
	stream := awaitTopSQL(t, streams, "TiDB subscription")

	firstTS := now - 60
	summary := func(ctx context.Context, ts uint64) *httptest.ResponseRecorder {
		t.Helper()
		url := fmt.Sprintf("/topsql/v1/summary?instance=%s:%d&instance_type=tidb&top=5&window=1s&start=%d&end=%d", ip, port, ts, ts)
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, url, nil))
			done <- rec
		}()
		return awaitTopSQL(t, done, "Summary response")
	}
	sendBatch := func(id byte) {
		t.Helper()
		ts := firstTS + uint64(id-1)
		cpu := uint32(id) * 11
		sql := &tipb.SQLMeta{SqlDigest: []byte{id}, NormalizedSql: fmt.Sprintf("sql-%d", id)}
		plan := &tipb.PlanMeta{PlanDigest: []byte{id + 10}, NormalizedPlan: fmt.Sprintf("plan-%d", id)}
		record := &tipb.TopSQLRecord{
			SqlDigest:  sql.SqlDigest,
			PlanDigest: plan.PlanDigest,
			Items:      []*tipb.TopSQLRecordItem{{TimestampSec: ts, CpuTimeMs: cpu}},
		}
		require.NoError(t, stream.Send(&tipb.TopSQLSubResponse{RespOneof: &tipb.TopSQLSubResponse_SqlMeta{SqlMeta: sql}}))
		require.NoError(t, stream.Send(&tipb.TopSQLSubResponse{RespOneof: &tipb.TopSQLSubResponse_PlanMeta{PlanMeta: plan}}))
		require.NoError(t, stream.Send(&tipb.TopSQLSubResponse{RespOneof: &tipb.TopSQLSubResponse_Record{Record: record}}))
		require.NoError(t, awaitTopSQL(t, ds.applied, "subscriber batch"))
		vmstorage.Storage.DebugFlush()
	}
	checkSummary := func(id byte) {
		t.Helper()
		ts := firstTS + uint64(id-1)
		rec := summary(t.Context(), ts)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var body struct{ Data []query.SummaryItem }
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
		require.Len(t, body.Data, 1)
		item := body.Data[0]
		require.Equal(t, fmt.Sprintf("%02x", id), item.SQLDigest)
		require.Equal(t, fmt.Sprintf("sql-%d", id), item.SQLText)
		require.Equal(t, uint64(id)*11, item.CPUTimeMs)
		require.Len(t, item.Plans, 1)
		plan := item.Plans[0]
		require.Equal(t, fmt.Sprintf("%02x", id+10), plan.PlanDigest)
		require.Equal(t, fmt.Sprintf("plan-%d", id), plan.PlanText)
		require.Equal(t, []uint64{ts}, plan.TimestampSec)
		require.Equal(t, []uint64{uint64(id) * 11}, plan.CPUTimeMs)
	}

	sendBatch(1)
	checkSummary(1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	request := onMetadataHit(ctx, kind+"-1", cancel)
	rec := summary(request, firstTS)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), context.Canceled.Error())

	for _, id := range []byte{2, 3} {
		sendBatch(id)
		checkSummary(id)
	}
	checkSummary(1)
	require.NoError(t, stream.Context().Err())
}
