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
	require.Equal(t, "30s", f.DefValue, "VictoriaMetrics registered default changed; update the documented default")

	// Unset preserves the incoming flag value, whatever a previous -count
	// iteration or a parent command line left there.
	incoming := f.Value.String()
	t.Cleanup(func() { require.NoError(t, flag.Set("search.maxQueryDuration", incoming)) })

	cfg := &config.Config{}
	setVMFlags(cfg)
	require.Equal(t, incoming, flag.Lookup("search.maxQueryDuration").Value.String())

	// A configured value is applied to the VM flag.
	cfg.TSDB.SearchMaxQueryDuration = "5m"
	setVMFlags(cfg)
	require.Equal(t, "5m0s", flag.Lookup("search.maxQueryDuration").Value.String())
}

func TestSetVMFlagsSearchMaxQueueDuration(t *testing.T) {
	f := flag.Lookup("search.maxQueueDuration")
	require.NotNil(t, f, "VictoriaMetrics must register search.maxQueueDuration")
	require.Equal(t, "10s", f.DefValue, "VictoriaMetrics registered default changed; update the documented default")

	// Unset preserves the incoming flag value.
	incoming := f.Value.String()
	t.Cleanup(func() { require.NoError(t, flag.Set("search.maxQueueDuration", incoming)) })

	cfg := &config.Config{}
	setVMFlags(cfg)
	require.Equal(t, incoming, flag.Lookup("search.maxQueueDuration").Value.String())

	// A configured value is applied to the VM flag. The Top SQL summary queue
	// reads the same flag.CommandLine entry; its lookup is covered by the
	// query package tests.
	cfg.TSDB.SearchMaxQueueDuration = "2s"
	setVMFlags(cfg)
	require.Equal(t, "2s", flag.Lookup("search.maxQueueDuration").Value.String())
}
