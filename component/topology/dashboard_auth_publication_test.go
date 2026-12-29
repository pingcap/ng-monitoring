package topology

import (
	"context"
	"encoding/json"
	"runtime"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/component/domain"
	"github.com/pingcap/ng-monitoring/config"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/tests/v3/integration"
)

func TestDashboardAuthTopologyPublication(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("embedded etcd uses paths containing colons")
	}
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	client := cluster.RandClient()
	cfg := config.GetDefaultConfig()
	cfg.AdvertiseAddress = "10.0.1.9:12020"
	config.StoreGlobalConfig(cfg)
	// Domain.Close owns its client; the cluster closes RandClient separately.
	domainClient, err := integration.NewClientV3(cluster.Members[0])
	require.NoError(t, err)
	do := domain.NewDomainForTest(nil, domainClient)
	defer do.Close()
	s, err := NewTopologySyncer(do)
	require.NoError(t, err)
	defer s.Stop()
	require.NoError(t, s.newTopologySessionAndStoreServerInfo())
	initial := s.dashboardAuth.currentToken()
	infoKey := topologyPrefix + "/" + cfg.AdvertiseAddress + "/info"
	ttlKey := topologyPrefix + "/" + cfg.AdvertiseAddress + "/ttl"
	readInfo := func() (ServerInfo, int64) {
		response, err := client.Get(context.Background(), infoKey)
		require.NoError(t, err)
		require.Len(t, response.Kvs, 1)
		var info ServerInfo
		require.NoError(t, json.Unmarshal(response.Kvs[0].Value, &info))
		require.NotNil(t, info.DashboardAuth)
		require.Equal(t, dashboardAuthScheme, info.DashboardAuth.Scheme)
		require.Equal(t, "grant-v1", info.DashboardAuth.ConfigWrite)
		return info, response.Kvs[0].ModRevision
	}
	info, initialRevision := readInfo()
	require.Equal(t, initial, info.DashboardAuth.Token)

	// A canceled publication must not activate a replacement or discard it:
	// a real failed request could have committed before losing its response.
	s.dashboardAuth.rotateAt = time.Now().Add(-time.Second)
	originalContext := s.ctx
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	s.ctx = canceled
	err = s.storeServerAndTopologyInfo()
	s.ctx = originalContext
	require.ErrorIs(t, err, context.Canceled)
	candidate, err := s.dashboardAuth.tokenForPublication(time.Now())
	require.NoError(t, err)
	require.NotEqual(t, initial, candidate)
	require.Equal(t, initial, s.dashboardAuth.currentToken())
	require.True(t, s.dashboardAuth.valid(initial, time.Now()))
	require.True(t, s.dashboardAuth.valid(candidate, time.Now()))
	info, revision := readInfo()
	require.Equal(t, initialRevision, revision)
	require.Equal(t, initial, info.DashboardAuth.Token)

	// The normal refresh loop retries the same candidate and publishes info
	// and liveness atomically, retaining the token-v1 wire format.
	require.NoError(t, s.refreshTopologyInfo())
	info, revision = readInfo()
	require.Greater(t, revision, initialRevision)
	require.Equal(t, candidate, info.DashboardAuth.Token)
	require.Equal(t, candidate, s.dashboardAuth.currentToken())
	ttl, err := client.Get(context.Background(), ttlKey)
	require.NoError(t, err)
	require.Len(t, ttl.Kvs, 1)
	require.Equal(t, revision, ttl.Kvs[0].ModRevision)
	require.True(t, s.dashboardAuth.valid(initial, time.Now()))
	require.False(t, s.dashboardAuth.valid(initial, time.Now().Add(dashboardAuthGracePeriod)))
	require.True(t, s.dashboardAuth.valid(candidate, time.Now().Add(dashboardAuthGracePeriod)))

	// Between rotations, the static-info revision remains unchanged.
	require.NoError(t, s.refreshTopologyInfo())
	_, unchanged := readInfo()
	require.Equal(t, revision, unchanged)
}
