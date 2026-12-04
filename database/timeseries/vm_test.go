package timeseries_test

import (
	"flag"
	"testing"

	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/database/timeseries"
	"github.com/stretchr/testify/require"
)

// TestInitWiresTSDurationFlags verifies that Init maps the [tsdb] duration
// settings to the VictoriaMetrics flags before vmselect starts. The NGM
// summary queue wait reads the same flag.CommandLine entries on its first
// contended request; that lookup is covered by the query package tests.
func TestInitWiresTSDurationFlags(t *testing.T) {
	cfg := config.GetDefaultConfig()
	cfg.Storage.Path = t.TempDir()
	cfg.TSDB.SearchMaxQueryDuration = "25s"
	cfg.TSDB.SearchMaxQueueDuration = "2s"

	timeseries.Init(&cfg)
	t.Cleanup(timeseries.Stop)

	require.Equal(t, "25s", flag.Lookup("search.maxQueryDuration").Value.String())
	require.Equal(t, "2s", flag.Lookup("search.maxQueueDuration").Value.String())
}
