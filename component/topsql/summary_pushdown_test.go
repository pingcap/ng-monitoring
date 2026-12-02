package topsql_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/ng-monitoring/component/topsql/query"
	"github.com/pingcap/ng-monitoring/database/timeseries"
	"github.com/pingcap/ng-monitoring/utils"

	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/searchutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmstorage"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/querytracer"
)

func (s *testTopSQLSuite) TestSummaryCompositeIncrementalAggregation() {
	for _, tc := range []struct {
		order, instanceType, in, out string
	}{
		{query.OrderByNetwork, "tikv", "network_in_bytes", "network_out_bytes"},
		{query.OrderByNetwork, "tidb", "sql_network_in_bytes", "sql_network_out_bytes"},
		{query.OrderByLogicalIO, "tikv", "logical_read_bytes", "logical_write_bytes"},
	} {
		s.Run(tc.order+"-"+tc.instanceType, func() {
			instance := "incremental-" + tc.order + "-" + tc.instanceType
			var mu sync.Mutex
			line := func(metric, sql, plan, table string, offset, value int) string {
				return fmt.Sprintf("%s{instance=%q,instance_type=%q,sql_digest=%q,plan_digest=%q,table=%q} %d %d\n", metric, instance, tc.instanceType, sql, plan, table, value, (testBaseTs+uint64(offset))*1000)
			}
			// Include disjoint tables, a plan with only one side, different sample
			// windows, and native Other. No raw-series vector join is necessary.
			s.importSummarySamples(line(tc.in, "aa", "11", "t1", 0, 100) +
				line(tc.out, "aa", "11", "t1", 6, 7) +
				line(tc.in, "aa", "11", "t2", 0, 3) +
				line(tc.out, "aa", "11", "t3", 0, 5) +
				line(tc.out, "aa", "22", "t1", 0, 11) +
				line(tc.in, "bb", "11", "t1", 0, 2) +
				line(tc.out, "bb", "11", "t1", 0, 2) +
				line(tc.in, "", "", "", 0, 200)) // Native Other outranks every SQL.
			mainQueries := 0
			var mainExpressions []string
			dq := query.NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
				expr := r.URL.Query().Get("query")
				main := strings.Contains(expr, tc.in+"{")
				if main {
					q := r.URL.Query()
					q.Set("trace", "1")
					r.URL.RawQuery = q.Encode()
				}
				timeseries.SelectHandler(w, r)
				if main {
					trace := w.(*utils.ResponseWriter).Body.String()
					mu.Lock()
					mainQueries++
					mainExpressions = append(mainExpressions, expr)
					s.GreaterOrEqual(strings.Count(trace, "with incremental aggregation sum()"), 2, "both metric scans must aggregate incrementally: %s", trace)
					mu.Unlock()
				}
			}, s.docDB)
			var items []query.SummaryItem
			s.Require().NoError(dq.Summary(context.Background(), int(testBaseTs), int(testBaseTs+6), 6, 1, instance, tc.instanceType, &items, tc.order))
			s.Require().Equal(3, mainQueries, "ranking, selected curve and Other")
			s.sortSummary(items)
			s.Require().Len(items, 2)
			s.True(items[0].IsOther)
			s.Equal("aa", items[1].SQLDigest)
			usage := func(item query.SummaryItem) uint64 {
				if tc.order == query.OrderByNetwork {
					return item.NetworkBytes
				}
				return item.LogicalIoBytes
			}
			s.Equal(uint64(204), usage(items[0]))
			s.Equal(uint64(126), usage(items[1]))
			s.Require().Len(items[1].Plans, 2)
			for _, plan := range items[1].Plans {
				values := plan.NetworkBytes
				if tc.order == query.OrderByLogicalIO {
					values = plan.LogicalIoBytes
				}
				if plan.PlanDigest == "11" {
					s.Equal([]uint64{testBaseTs, testBaseTs + 6}, plan.TimestampSec)
					s.Equal([]uint64{108, 7}, values)
				} else {
					s.Equal("22", plan.PlanDigest)
					s.Equal([]uint64{11}, values)
				}
			}
			// Each metric has at most four raw series. Keep those scan budgets
			// independent: the combined selector's eight series exceed the same
			// limit even though both approaches produce few aggregate results.
			exec := func(expr string) error {
				ec := &promql.EvalConfig{
					Start: int64(testBaseTs) * 1000, End: int64(testBaseTs+6) * 1000, Step: 6000,
					MaxSeries: 4, MaxPointsPerSeries: 10, RoundDigits: 100,
					Deadline: searchutil.NewDeadline(time.Now(), 5*time.Second, "test"),
				}
				_, err := promql.Exec(querytracer.New(false, "scan limit"), ec, expr, false)
				return err
			}
			for _, expr := range mainExpressions {
				s.NoError(exec(expr))
			}
			combined := fmt.Sprintf("sum(sum_over_time({__name__=~%q,instance=%q,instance_type=%q}[12]))", tc.in+"|"+tc.out, instance, tc.instanceType)
			s.ErrorContains(exec(combined), "number of matching timeseries exceeds 4", "a combined metric selector would lower the effective per-family limit")
		})
	}
}

func (s *testTopSQLSuite) importSummarySamples(lines string) {
	s.Require().NoError(writeSummarySamples(lines))
}

func writeSummarySamples(lines string) error {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/import/prometheus", strings.NewReader(lines))
	w := httptest.NewRecorder()
	timeseries.InsertHandler(w, req)
	if w.Code != http.StatusNoContent {
		return fmt.Errorf("sample import returned HTTP %d: %s", w.Code, w.Body.String())
	}
	vmstorage.Storage.DebugFlush()
	return nil
}

func (s *testTopSQLSuite) TestSummaryUnlimitedTableAggregation() {
	for _, tc := range []struct{ order, metric string }{
		{query.OrderByCPU, "cpu_time"},
		{query.OrderByNetwork, "network_in_bytes"},
		{query.OrderByLogicalIO, "logical_read_bytes"},
	} {
		s.Run(tc.order, func() {
			instance := "unlimited-tables-" + tc.order
			line := func(sql, plan, table string, offset, value int) string {
				return fmt.Sprintf("%s{instance=%q,instance_type=\"tikv\",sql_digest=%q,plan_digest=%q,table=%q} %d %d\n", tc.metric, instance, sql, plan, table, value, (testBaseTs+uint64(offset))*1000)
			}
			s.importSummarySamples(line("aa", "11", "t1", 0, 10) + line("aa", "11", "t2", 0, 20) +
				line("aa", "11", "t1", 6, 3) + line("aa", "11", "t2", 6, 4) +
				line("aa", "22", "t1", 0, 5) + line("", "", "", 0, 2))
			for _, top := range []int{0, -1} {
				var items []query.SummaryItem
				s.Require().NoError(s.dq.Summary(context.Background(), int(testBaseTs), int(testBaseTs+6), 6, top, instance, "tikv", &items, tc.order))
				s.sortSummary(items)
				s.Require().Len(items, 2)
				s.True(items[0].IsOther)
				s.Equal("aa", items[1].SQLDigest)
				s.Require().Len(items[1].Plans, 2)
				for _, plan := range items[1].Plans {
					values := plan.CPUTimeMs
					if tc.order == query.OrderByNetwork {
						values = plan.NetworkBytes
					} else if tc.order == query.OrderByLogicalIO {
						values = plan.LogicalIoBytes
					}
					if plan.PlanDigest == "11" {
						s.Equal([]uint64{testBaseTs, testBaseTs + 6}, plan.TimestampSec)
						s.Equal([]uint64{30, 7}, values, "one point per timestamp after summing tables")
					} else {
						s.Equal("22", plan.PlanDigest)
						s.Equal([]uint64{5}, values)
					}
				}
			}
		})
	}
}

func (s *testTopSQLSuite) TestSummaryLateSamplesKeepInitialSelection() {
	// Ranking is a separate read. Samples arriving afterwards update the selected
	// curves and Other, but do not change the SQL selection during this request.
	for _, initiallyEmpty := range []bool{false, true} {
		s.Run(fmt.Sprintf("empty=%t", initiallyEmpty), func() {
			instance := fmt.Sprintf("late-samples-%t", initiallyEmpty)
			line := func(sql, plan string, value int) string {
				return fmt.Sprintf("cpu_time{instance=%q,instance_type=\"tikv\",sql_digest=%q,plan_digest=%q} %d %d\n", instance, sql, plan, value, testBaseTs*1000)
			}
			initial := line("", "", 2)
			if !initiallyEmpty {
				initial += line("aa", "11", 100)
			}
			s.importSummarySamples(initial)
			rankings := 0
			dq := query.NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
				timeseries.SelectHandler(w, r)
				if strings.HasPrefix(r.URL.Query().Get("query"), "topk(") {
					rankings++
					// New high-scoring SQL and a new plan of the previously selected SQL.
					s.importSummarySamples(line("bb", "11", 1000) + line("aa", "22", 50))
				}
			}, s.docDB)
			var items []query.SummaryItem
			s.Require().NoError(dq.Summary(context.Background(), int(testBaseTs), int(testBaseTs), 6, 1, instance, "tikv", &items, query.OrderByCPU))
			s.Equal(1, rankings)
			s.sortSummary(items)
			if initiallyEmpty {
				s.Require().Len(items, 1)
				s.True(items[0].IsOther)
				s.Equal(uint64(1052), items[0].CPUTimeMs)
			} else {
				s.Require().Len(items, 2)
				s.True(items[0].IsOther)
				s.Equal(uint64(1002), items[0].CPUTimeMs)
				s.Equal("aa", items[1].SQLDigest)
				s.Equal(uint64(150), items[1].CPUTimeMs)
				s.Len(items[1].Plans, 2)
			}
		})
	}
}

func (s *testTopSQLSuite) TestSummaryAuxiliaryAggregation() {
	instance := "auxiliary-aggregation"
	line := func(metric, sql, plan, table string, value int) string {
		return fmt.Sprintf("%s{instance=%q,instance_type=\"tikv\",sql_digest=%q,plan_digest=%q,table=%q} %d %d\n", metric, instance, sql, plan, table, value, testBaseTs*1000)
	}
	var lines strings.Builder
	for _, row := range []struct {
		sql, plan, table                 string
		cpu, duration, count, exec, rows int
	}{
		{"aa", "11", "t1", 10, 10000000, 1, 3, 10},
		{"aa", "11", "t2", 20, 90000000, 3, 7, 20},
		{"aa", "22", "t1", 40, 200000000, 2, 11, 40},
		{"aa", "33", "t1", 0, 60000000, 2, 13, 50}, // auxiliary-only plan
		{"bb", "11", "t1", 5, 40000000, 4, 17, 60},
		{"", "", "", 3, 20000000, 1, 19, 70}, // original Other
	} {
		if row.cpu > 0 {
			lines.WriteString(line("cpu_time", row.sql, row.plan, row.table, row.cpu))
		}
		for metric, value := range map[string]int{
			"sql_duration_sum": row.duration, "sql_duration_count": row.count,
			"sql_exec_count": row.exec, "read_row": row.rows,
		} {
			lines.WriteString(line(metric, row.sql, row.plan, row.table, value))
		}
	}
	s.importSummarySamples(lines.String())
	for _, top := range []int{1, 0} {
		var items []query.SummaryItem
		s.Require().NoError(s.dq.Summary(context.Background(), int(testBaseTs), int(testBaseTs), 6, top, instance, "tikv", &items, query.OrderByCPU))
		var selected, other *query.SummaryItem
		var exec, rows float64
		for i := range items {
			item := &items[i]
			exec += item.ExecCountPerSec
			rows += item.ScanRecordsPerSec
			if item.SQLDigest == "aa" {
				selected = item
			}
			if item.IsOther {
				other = item
			}
		}
		s.Require().NotNil(selected)
		s.Require().NotNil(other)
		s.Equal(float64(50), selected.DurationPerExecMs, "aggregate sums and counts before computing means")
		s.Equal(float64(21), selected.ExecCountPerSec)
		s.Equal(float64(70), selected.ScanRecordsPerSec)
		s.Equal(float64(70), exec, "auxiliary-only plans belong to Other")
		s.Equal(float64(250), rows)
		if top == 1 {
			s.InDelta(120.0/7, other.DurationPerExecMs, 1e-8)
			s.Equal(uint64(8), other.CPUTimeMs)
		}
	}
}

<<<<<<< HEAD
func (s *testTopSQLSuite) TestGroupedSummaryWithOneSidedSamples() {
	const instance = "one-sided-io"
	labels := `instance="one-sided-io",instance_type="tikv"`
	s.importSummarySamples(fmt.Sprintf(
		"region_network_in_bytes{%s,region_id=\"42\"} 100 %d\n"+
			"region_network_out_bytes{%s,region_id=\"0\"} 17 %d\n"+
			"logical_write_bytes{%s,db=\"mydb\",table=\"t1\"} 30 %d\n",
		labels, testBaseTs*1000, labels, testBaseTs*1000, labels, testBaseTs*1000))

	for _, tc := range []struct {
		group, order string
		want         map[string]uint64
	}{
		{query.AggByRegionID, query.OrderByNetwork, map[string]uint64{"42": 100, "other": 17}},
		{query.AggLevelTable, query.OrderByLogicalIO, map[string]uint64{"t1": 30}},
		{query.AggLevelDB, query.OrderByLogicalIO, map[string]uint64{"mydb": 30}},
	} {
		var items []query.SummaryByItem
		s.Require().NoError(s.dq.SummaryBy(int(testBaseTs), int(testBaseTs), 6, 1, instance, "tikv", tc.group, &items, tc.order))
		got := make(map[string]uint64)
		for _, item := range items {
			got[item.Text] = item.NetworkBytesSum + item.LogicalIoBytesSum
		}
		s.Equal(tc.want, got)
	}
}
func (s *testTopSQLSuite) TestSummaryAllOrderBySparseLateAndRegion() {
	// 1. Late-arriving digest after Phase 1 when len(named) <= top and no native "".
	// Phase 2 must still query Other so the post-ranking digest is included rather than dropped.
	lateInstance := "late-arriving-below-top"
	s.importSummarySamples(fmt.Sprintf("cpu_time{instance=%q,instance_type=\"tikv\",sql_digest=\"aa\",plan_digest=\"p1\",table=\"t1\"} 150 %d\n", lateInstance, testBaseTs*1000))
	var inserted sync.Once
	dqLate := query.NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
		timeseries.SelectHandler(w, r)
		if strings.HasPrefix(r.URL.Query().Get("query"), "topk(") {
			inserted.Do(func() {
				s.importSummarySamples(fmt.Sprintf("cpu_time{instance=%q,instance_type=\"tikv\",sql_digest=\"bb\",plan_digest=\"p1\",table=\"t1\"} 1000 %d\n", lateInstance, testBaseTs*1000))
			})
		}
	}, s.docDB)
	var lateItems []query.SummaryItem
	s.Require().NoError(dqLate.Summary(context.Background(), int(testBaseTs), int(testBaseTs+6), 6, 5, lateInstance, "tikv", &lateItems, query.OrderByCPU))
	s.Require().Len(lateItems, 2)
	var lateTotal uint64
	var sawOther bool
	for _, it := range lateItems {
		lateTotal += it.CPUTimeMs
		if it.IsOther {
			sawOther = true
			s.Equal(uint64(1000), it.CPUTimeMs)
		}
	}
	s.True(sawOther)
	s.Equal(uint64(1150), lateTotal)

	// 2. All 6 order_by modes + group_by=region on sparse instance (omits sql_digest!="" on normal path).
	instance := "all-dimensions-sparse-region"
	bgInstance := "all-dimensions-bg"
	var lines strings.Builder
	for i := 1; i <= 100; i++ {
		labels := fmt.Sprintf("instance=%q,instance_type=\"tikv\",sql_digest=\"bg%062x\",plan_digest=\"01\",table=\"t1\"", bgInstance, i)
		for _, metric := range []string{"cpu_time", "network_in_bytes", "logical_read_bytes", "rocksdb_block_read_count"} {
			fmt.Fprintf(&lines, "%s{%s} 1 %d\n", metric, labels, testBaseTs*1000)
		}
	}
	sqlSpecs := []struct {
		digest                                  string
		cpu, netIn, netOut, lRead, lWrite, blkR uint64
	}{
		{"aa", 300, 10, 20, 50, 5, 10},
		{"bb", 100, 200, 100, 30, 300, 20},
		{"cc", 50, 30, 10, 400, 20, 500},
	}
	for _, spec := range sqlSpecs {
		labels := fmt.Sprintf("instance=%q,instance_type=\"tikv\",sql_digest=%q,plan_digest=\"p1\",table=\"t1\"", instance, spec.digest)
		ts := testBaseTs * 1000
		fmt.Fprintf(&lines, "cpu_time{%s} %d %d\n", labels, spec.cpu, ts)
		fmt.Fprintf(&lines, "network_in_bytes{%s} %d %d\n", labels, spec.netIn, ts)
		fmt.Fprintf(&lines, "network_out_bytes{%s} %d %d\n", labels, spec.netOut, ts)
		fmt.Fprintf(&lines, "logical_read_bytes{%s} %d %d\n", labels, spec.lRead, ts)
		fmt.Fprintf(&lines, "logical_write_bytes{%s} %d %d\n", labels, spec.lWrite, ts)
		fmt.Fprintf(&lines, "rocksdb_block_read_count{%s} %d %d\n", labels, spec.blkR, ts)
		fmt.Fprintf(&lines, "sql_exec_count{%s} 2 %d\n", labels, ts)
	}
	regionLabels := fmt.Sprintf("instance=%q,instance_type=\"tikv\",region_id=\"42\"", instance)
	for metric, val := range map[string]uint64{
		"region_cpu_time":                 11,
		"region_network_in_bytes":         22,
		"region_network_out_bytes":        33,
		"region_logical_read_bytes":       44,
		"region_logical_write_bytes":      55,
		"region_rocksdb_block_read_count": 66,
	} {
		fmt.Fprintf(&lines, "%s{%s} %d %d\n", metric, regionLabels, val, testBaseTs*1000)
	}
	s.importSummarySamples(lines.String())

	for _, tc := range []struct {
		order       string
		wantTop     string
		wantTopVal  uint64
		wantTotal   uint64
		value       func(query.SummaryItem) uint64
		regionValue func(query.SummaryByItem) uint64
		wantRegion  uint64
	}{
		{
			order: query.OrderByCPU, wantTop: "aa", wantTopVal: 300, wantTotal: 450,
			value:       func(it query.SummaryItem) uint64 { return it.CPUTimeMs },
			regionValue: func(it query.SummaryByItem) uint64 { return it.CPUTimeMsSum }, wantRegion: 11,
		},
		{
			order: query.OrderByNetwork, wantTop: "bb", wantTopVal: 300, wantTotal: 370,
			value:       func(it query.SummaryItem) uint64 { return it.NetworkBytes },
			regionValue: func(it query.SummaryByItem) uint64 { return it.NetworkBytesSum }, wantRegion: 55,
		},
		{
			order: query.OrderByLogicalIO, wantTop: "cc", wantTopVal: 420, wantTotal: 805,
			value:       func(it query.SummaryItem) uint64 { return it.LogicalIoBytes },
			regionValue: func(it query.SummaryByItem) uint64 { return it.LogicalIoBytesSum }, wantRegion: 99,
		},
		{
			order: query.OrderByLogicalRead, wantTop: "cc", wantTopVal: 400, wantTotal: 480,
			value:       func(it query.SummaryItem) uint64 { return it.LogicalReadBytes },
			regionValue: func(it query.SummaryByItem) uint64 { return it.LogicalReadBytesSum }, wantRegion: 44,
		},
		{
			order: query.OrderByLogicalWrite, wantTop: "bb", wantTopVal: 300, wantTotal: 325,
			value:       func(it query.SummaryItem) uint64 { return it.LogicalWriteBytes },
			regionValue: func(it query.SummaryByItem) uint64 { return it.LogicalWriteBytesSum }, wantRegion: 55,
		},
		{
			order: query.OrderByBlockRead, wantTop: "cc", wantTopVal: 500, wantTotal: 530,
			value:       func(it query.SummaryItem) uint64 { return it.RocksdbBlockReadCount },
			regionValue: func(it query.SummaryByItem) uint64 { return it.RocksdbBlockReadCountSum }, wantRegion: 66,
		},
	} {
		s.Run(tc.order, func() {
			var qmu sync.Mutex
			var queries []string
			dq := query.NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
				qmu.Lock()
				queries = append(queries, r.URL.Query().Get("query"))
				qmu.Unlock()
				timeseries.SelectHandler(w, r)
			}, s.docDB)

			var items []query.SummaryItem
			s.Require().NoError(dq.Summary(context.Background(), int(testBaseTs), int(testBaseTs+6), 6, 5, instance, "tikv", &items, tc.order))
			s.Require().Len(items, 3)

			var total uint64
			byDigest := make(map[string]uint64, len(items))
			for _, it := range items {
				s.False(it.IsOther)
				v := tc.value(it)
				byDigest[it.SQLDigest] = v
				total += v
			}
			s.Equal(tc.wantTopVal, byDigest[tc.wantTop])
			s.Equal(tc.wantTotal, total)
			for _, q := range queries {
				s.NotContains(q, `sql_digest!=""`)
			}

			var byItems []query.SummaryByItem
			s.Require().NoError(dq.SummaryBy(int(testBaseTs), int(testBaseTs+6), 6, 5, instance, "tikv", query.AggByRegionID, &byItems, tc.order))
			s.Require().Len(byItems, 1)
			s.Equal("42", byItems[0].Text)
			s.Equal(tc.wantRegion, tc.regionValue(byItems[0]))
		})
=======
func (s *testTopSQLSuite) TestBlockReadAuxiliaryOnlyPlan() {
	const instance = "sparse-block-read-plans"
	var samples strings.Builder
	add := func(metric, sql, plan string, value int) {
		fmt.Fprintf(&samples, "%s{instance=%q,instance_type=\"tikv\",sql_digest=%q,plan_digest=%q} %d %d\n",
			metric, instance, sql, plan, value, testBaseTs*1000)
	}
	add("rocksdb_block_read_count", "aa", "11", 10)
	add("read_row", "aa", "11", 3)
	add("read_row", "aa", "22", 7)
	add("read_index", "aa", "22", 4)
	add("sql_exec_count", "aa", "22", 6)
	add("sql_duration_sum", "aa", "11", 3000000)
	add("sql_duration_count", "aa", "11", 1)
	add("sql_duration_sum", "aa", "22", 21000000)
	add("sql_duration_count", "aa", "22", 3)
	add("rocksdb_block_read_count", "bb", "33", 1)
	add("read_row", "bb", "33", 2)
	s.importSummarySamples(samples.String())

	for _, top := range []int{1, 0} {
		var items []query.SummaryItem
		s.Require().NoError(s.dq.Summary(context.Background(), int(testBaseTs), int(testBaseTs),
			1, top, instance, "tikv", &items, query.OrderByBlockRead))
		s.Require().Len(items, 2)
		for _, item := range items {
			if item.SQLDigest == "aa" {
				s.Equal(uint64(10), item.RocksdbBlockReadCount)
				s.Equal(10.0, item.ScanRecordsPerSec)
				s.Equal(4.0, item.ScanIndexesPerSec)
				s.Equal(6.0, item.ExecCountPerSec)
				s.Equal(6.0, item.DurationPerExecMs)
				s.Require().Len(item.Plans, 1)
				s.Equal("11", item.Plans[0].PlanDigest)
				s.Equal(3.0, item.Plans[0].ScanRecordsPerSec)
			} else {
				s.Equal(top == 1, item.IsOther)
				s.Equal(uint64(1), item.RocksdbBlockReadCount)
				s.Equal(2.0, item.ScanRecordsPerSec)
				s.Zero(item.ScanIndexesPerSec)
			}
		}
>>>>>>> e73f01b (topsql: keep sparse block-read plan metrics with their SQL (#406))
	}
}
