package topsql_test

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"

	"github.com/pingcap/ng-monitoring/component/subscriber/model"
	"github.com/pingcap/ng-monitoring/component/topsql/query"
	"github.com/pingcap/ng-monitoring/component/topsql/service"

	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmstorage"
	"github.com/gin-gonic/gin"
	rsmetering "github.com/pingcap/kvproto/pkg/resource_usage_agent"
	"github.com/pingcap/tipb/go-tipb"
)

func (s *testTopSQLSuite) TestDashboardReadIOPS() {
	const instance = "127.0.0.1:30448"
	var schema sync.Map

	// The CPU winner must lose when ranking by block reads.
	for _, row := range []struct {
		id      int64
		sql, db string
		cpu     uint32
		reads   uint64
	}{
		{1, "cpu", "db1", 100, 3},
		{2, "reads", "db2", 1, 42},
	} {
		schema.Store(row.id, &model.TableDetail{DB: row.db, Name: "tbl"})
		tag := tipb.ResourceGroupTag{SqlDigest: []byte(row.sql), PlanDigest: []byte("plan"), TableId: row.id}
		raw, err := tag.Marshal()
		s.Require().NoError(err)
		values := []*rsmetering.GroupTagRecordItem{{TimestampSec: testBaseTs, CpuTimeMs: row.cpu, RocksdbBlockReadCount: row.reads}}
		s.Require().NoError(s.ds.ResourceMeteringRecord(instance, "tikv", &rsmetering.ResourceUsageRecord{
			RecordOneof: &rsmetering.ResourceUsageRecord_Record{Record: &rsmetering.GroupTagRecord{ResourceGroupTag: raw, Items: values}},
		}, &schema))
		s.Require().NoError(s.ds.ResourceMeteringRecord(instance, "tikv", &rsmetering.ResourceUsageRecord{
			RecordOneof: &rsmetering.ResourceUsageRecord_RegionRecord{RegionRecord: &rsmetering.RegionRecord{RegionId: uint64(row.id), Items: values}},
		}, nil))
	}
	vmstorage.Storage.DebugFlush()

	router := gin.New()
	service.NewService(s.dq).HTTPService(router.Group("/topsql"))
	// Exercise both the Dashboard spelling and the original ng-monitoring value.
	for _, group := range []string{"query", "table", "db", "region"} {
		for _, param := range []string{
			"order_by=rocksdb_block_read", "order_by=block_read",
			"orderBy=rocksdb_block_read", "orderBy=block_read",
		} {
			s.Run(group+"/"+param, func() {
				url := fmt.Sprintf("/topsql/v1/summary?instance=%s&instance_type=tikv&start=%d&end=%d&window=10s&top=1&group_by=%s&%s",
					instance, testBaseTs, testBaseTs+10, group, param)
				w := httptest.NewRecorder()
				router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, url, nil))
				s.Require().Equal(http.StatusOK, w.Code, "%s", w.Body.String())

				var body struct {
					Status string                `json:"status"`
					Data   []query.SummaryItem   `json:"data"`
					By     []query.SummaryByItem `json:"data_by"`
				}
				s.Require().NoError(json.Unmarshal(w.Body.Bytes(), &body))
				s.Require().Equal("ok", body.Status)

				winners := 0
				for _, item := range body.Data {
					if item.IsOther {
						continue
					}
					winners++
					s.Equal("query", group)
					s.Equal(hex.EncodeToString([]byte("reads")), item.SQLDigest)
					s.Equal(uint64(42), item.RocksdbBlockReadCount)
					s.Require().Len(item.Plans, 1)
					s.Equal([]uint64{42}, item.Plans[0].RocksdbBlockReadCount)
				}
				for _, item := range body.By {
					if item.IsOther {
						continue
					}
					winners++
					s.Require().NotEqual("query", group)
					s.Equal(map[string]string{"table": "2-tbl", "db": "db2", "region": "2"}[group], item.Text)
					s.Equal(uint64(42), item.RocksdbBlockReadCountSum)
					s.Equal([]uint64{42}, item.RocksdbBlockReadCount)
				}
				s.Equal(1, winners)
			})
		}
	}
}
