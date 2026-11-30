package topsql_test

import (
	"context"
	"fmt"
	"strings"

	"github.com/pingcap/ng-monitoring/component/topsql/query"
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
