package topsql_test

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/pingcap/ng-monitoring/component/topsql/query"
	"github.com/pingcap/ng-monitoring/database/timeseries"
)

func (s *testTopSQLSuite) TestSummarySameAddressDifferentTypes() {
	const instance = "shared-address"
	var samples strings.Builder
	add := func(typ, digest string, cpu, exec int) {
		for metric, value := range map[string]int{"cpu_time": cpu, "sql_exec_count": exec} {
			fmt.Fprintf(&samples, "%s{instance=%q,instance_type=%q,sql_digest=%q,plan_digest=\"11\"} %d %d\n",
				metric, instance, typ, digest, value, testBaseTs*1000)
		}
	}
	add("tidb", "aa", 90, 9)
	add("tidb", "bb", 30, 3)
	add("tidb", "", 9, 1)
	add("tikv", "aa", 2, 2)
	add("tikv", "bb", 200, 20)
	add("tikv", "", 20, 5)
	add("", "missing-type", 300, 30)
	s.importSummarySamples(samples.String())

	type usage struct {
		cpu  uint64
		exec float64
	}
	for _, tc := range []struct {
		typ  string
		top  int
		want map[string]usage
	}{
		{"tidb", 1, map[string]usage{"aa": {90, 9}, "": {39, 4}}},
		{"tikv", 1, map[string]usage{"bb": {200, 20}, "": {22, 7}}},
		{"tidb", -1, map[string]usage{"aa": {90, 9}, "bb": {30, 3}, "": {9, 1}}},
		{"ti.*", 5, map[string]usage{}},
	} {
		var items []query.SummaryItem
		s.Require().NoError(s.dq.Summary(context.Background(), int(testBaseTs), int(testBaseTs), 6, tc.top, instance, tc.typ, &items, query.OrderByCPU))
		got := make(map[string]usage)
		for _, item := range items {
			s.Equal(item.SQLDigest == "", item.IsOther)
			got[item.SQLDigest] = usage{item.CPUTimeMs, item.ExecCountPerSec}
		}
		s.Len(items, len(tc.want))
		s.Equal(tc.want, got, "type=%q top=%d", tc.typ, tc.top)
	}
}

func (s *testTopSQLSuite) TestSummaryMemoryLimitUsesStrictPlan() {
	limit := flag.Lookup("search.maxMemoryPerQuery").Value
	previous := limit.String()
	s.Require().NoError(limit.Set("128KiB"))
	s.T().Cleanup(func() { s.NoError(limit.Set(previous)) })

	const instance = "summary-strict-plan"
	var samples strings.Builder
	add := func(metric, typ, digest string, value int) {
		fmt.Fprintf(&samples, "%s{instance=%q,instance_type=%q,sql_digest=%q,plan_digest=\"01\"} %d %d\n", metric, instance, typ, digest, value, testBaseTs*1000)
	}
	add("cpu_time", "tikv", "aa", 10)
	add("cpu_time", "tikv", "bb", 1)
	add("sql_exec_count", "tikv", "aa", 1)
	for i := 1; i <= 500; i++ {
		digest := fmt.Sprintf("%064x", i)
		add("cpu_time", "tidb", digest, 100)
		add("sql_exec_count", "tikv", digest, 1)
		add("sql_exec_count", "tidb", digest, 100)
	}
	s.importSummarySamples(samples.String())
	var items []query.SummaryItem
	s.Require().NoError(s.dq.Summary(context.Background(), int(testBaseTs), int(testBaseTs), 6, 1, instance, "tikv", &items, query.OrderByCPU))
	s.Require().Len(items, 2)
	for _, item := range items {
		if item.IsOther {
			s.Equal(uint64(1), item.CPUTimeMs)
			s.Equal(500.0, item.ExecCountPerSec)
		} else {
			s.Equal("aa", item.SQLDigest)
			s.Equal(uint64(10), item.CPUTimeMs)
			s.Equal(1.0, item.ExecCountPerSec)
		}
	}
}

func (s *testTopSQLSuite) TestSummaryChoosesStorageFilterFromHistoricalTopology() {
	for _, tc := range []struct {
		name   string
		types  []string
		strict bool
	}{
		{"single", []string{"tikv"}, false},
		{"reused", []string{"tikv", "tidb"}, true},
		{"missing", nil, true},
		{"different", []string{"tidb"}, true},
	} {
		s.Run(tc.name, func() {
			address := "topology-" + tc.name
			var data strings.Builder
			for _, typ := range tc.types {
				fmt.Fprintf(&data, "instance{instance=%q,instance_type=%q} 1 %d\n", address, typ, testBaseTs*1000)
			}
			// Unregistered or late series must never leak into results either.
			for _, sample := range []struct {
				typ string
				cpu int
			}{{"tikv", 1}, {"tidb", 99}} {
				fmt.Fprintf(&data, "cpu_time{instance=%q,instance_type=%q,sql_digest=\"aa\"} %d %d\n", address, sample.typ, sample.cpu, testBaseTs*1000)
			}
			s.importSummarySamples(data.String())
			var probes, strict, lean atomic.Int32
			dq := query.NewDefaultQuery(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v1/series" {
					probes.Add(1)
				} else if r.URL.Query().Get("extra_label") == "instance_type=tikv" {
					strict.Add(1)
				} else {
					lean.Add(1)
				}
				timeseries.SelectHandler(w, r)
			}, s.docDB)
			for _, top := range []int{1, -1} {
				var items []query.SummaryItem
				s.Require().NoError(dq.Summary(context.Background(), int(testBaseTs)-30, int(testBaseTs), 6, top, address, "tikv", &items, query.OrderByCPU))
				s.Require().Len(items, 1)
				s.EqualValues(1, items[0].CPUTimeMs)
			}
			s.EqualValues(2, probes.Load())
			if tc.strict {
				s.Positive(strict.Load())
				s.Zero(lean.Load())
			} else {
				s.Positive(lean.Load())
				s.Zero(strict.Load())
			}
		})
	}
}
