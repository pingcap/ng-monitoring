package timeseries

import (
	"flag"
	"testing"

	"github.com/pingcap/ng-monitoring/config"

	// Registers the search.maxQueryDuration flag so the wiring below can be verified.
	_ "github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect"
	"github.com/stretchr/testify/require"
)

func TestSetVMFlagsSearchMaxQueryDuration(t *testing.T) {
	f := flag.Lookup("search.maxQueryDuration")
	require.NotNil(t, f, "VictoriaMetrics must register search.maxQueryDuration")
	// Reset any value a previous -count iteration left on the shared flag.
	require.NoError(t, flag.Set("search.maxQueryDuration", "30s"))
	defaultValue := f.Value.String()
	require.Equal(t, "30s", defaultValue)

	// Unset preserves the VictoriaMetrics default.
	cfg := &config.Config{}
	setVMFlags(cfg)
	require.Equal(t, defaultValue, flag.Lookup("search.maxQueryDuration").Value.String())

	// A configured value is applied to the VM flag.
	cfg.TSDB.SearchMaxQueryDuration = "5m"
	setVMFlags(cfg)
	require.Equal(t, "5m0s", flag.Lookup("search.maxQueryDuration").Value.String())
}

func TestSetVMFlagsSearchMaxQueueDuration(t *testing.T) {
	f := flag.Lookup("search.maxQueueDuration")
	require.NotNil(t, f, "VictoriaMetrics must register search.maxQueueDuration")

	// Reset any value an earlier test left on the shared flag.
	require.NoError(t, flag.Set("search.maxQueueDuration", "10s"))

	// Unset preserves the VictoriaMetrics default.
	cfg := &config.Config{}
	setVMFlags(cfg)
	require.Equal(t, "10s", flag.Lookup("search.maxQueueDuration").Value.String())

	// A configured value is applied to the VM flag. The Top SQL summary queue
	// reads the same flag.CommandLine entry; its lookup is covered by the
	// query package tests.
	cfg.TSDB.SearchMaxQueueDuration = "2s"
	setVMFlags(cfg)
	require.Equal(t, "2s", flag.Lookup("search.maxQueueDuration").Value.String())
}
