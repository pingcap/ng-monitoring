package topology

import (
	"context"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/component/domain"
	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/utils/printer"
	"github.com/pingcap/ng-monitoring/utils/testutil"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
)

func TestConfigWriteWaitingForEtcd(t *testing.T) {
	defer config.StoreGlobalConfig(config.GetGlobalConfig())
	cfg := config.GetDefaultConfig()
	cfg.PD.Endpoints = nil
	config.StoreGlobalConfig(cfg)
	do := domain.NewDomain()
	defer do.Close()
	old := syncer
	defer func() { syncer = old }()
	syncer = &TopologySyncer{do: do}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := ConsumeConfigWrite(ctx, "token", "request", nil)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("configuration write ignored the request deadline during etcd initialization")
	}
}

func TestBasic(t *testing.T) {
	cfg := config.GetDefaultConfig()
	config.StoreGlobalConfig(cfg)
	do := domain.NewDomain()
	defer do.Close()
	err := Init(do)
	require.NoError(t, err)
	comps := GetCurrentComponent()
	require.Equal(t, len(comps), 0)

	Stop()
	InitForTest([]Component{
		{Name: ComponentTiDB},
	})
	comps = GetCurrentComponent()
	require.Equal(t, len(comps), 1)
	require.Equal(t, comps[0].Name, ComponentTiDB)
}

func TestTopology(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 will create file contains a colon which is not allowed on Windows")
	}

	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	mockPD := testutil.MockPDHTTPServer{}
	mockPD.Setup(t)
	defer mockPD.Close(t)

	cfg := config.GetDefaultConfig()
	cfg.PD.Endpoints = nil
	cfg.AdvertiseAddress = "10.0.1.8:12020"
	_, err := domain.CreatePDClient(&cfg)
	require.NotNil(t, err)
	require.Equal(t, "need specify pd endpoints", err.Error())
	cfg.PD.Endpoints = []string{mockPD.Addr}
	config.StoreGlobalConfig(cfg)
	mockPD.Health = false
	_, err = domain.CreatePDClient(&cfg)
	require.NotNil(t, err)
	require.Contains(t, err.Error(), "Response status 503")
	mockPD.Health = true
	pdCli, err := domain.CreatePDClient(&cfg)
	require.NoError(t, err)

	do := domain.NewDomainForTest(pdCli, cluster.RandClient())
	discover = &TopologyDiscoverer{
		do:     do,
		closed: make(chan struct{}),
	}
	err = discover.fetchTopology()
	require.NoError(t, err)

	sub := discover.Subscribe()
	discover.Start()

	getComponents := <-sub
	components := getComponents()
	require.Equal(t, len(components), 2)
	require.Equal(t, components[0].Name, "pd")
	require.Equal(t, components[1].Name, "tikv")

	// test syncer
	printer.NGMGitHash = "b225682e6660cb617b8f4ccc77da252f845f411c"
	syncer, err = NewTopologySyncer(do)
	require.NoError(t, err)
	require.Equal(t, "10.0.1.8", syncer.serverInfo.IP)
	require.Equal(t, uint64(12020), syncer.serverInfo.Port)
	require.Equal(t, "b225682e6660cb617b8f4ccc77da252f845f411c", syncer.serverInfo.GitHash)
	require.True(t, syncer.serverInfo.StartTimestamp > 0)
	require.NotEmpty(t, syncer.dashboardAuth.currentToken())
	syncer.serverInfo.StartTimestamp = 1639643120
	syncer.dashboardAuth = newDashboardAuthTokens("test-dashboard-token", time.Now())
	err = syncer.newTopologySessionAndStoreServerInfo()
	require.NoError(t, err)

	etcdCli := cluster.RandClient()
	t.Run("configuration grant", func(t *testing.T) {
		ctx := context.Background()
		lease, err := etcdCli.Grant(ctx, 30)
		require.NoError(t, err)
		// Independent protocol fixture shared with the Dashboard proxy test.
		const key = "/ng-monitoring/config-writes/20e3ce8998a18ab0a523d563529e874cb031207e6f09fe679b963cd1560b4648"
		_, err = etcdCli.Put(ctx, key, "sql:verified", clientv3.WithLease(lease.ID))
		require.NoError(t, err)
		check := func(token, id, body, want string) {
			t.Helper()
			got, err := ConsumeConfigWrite(ctx, token, id, []byte(body))
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
		check("other", "test-request", "{}", "")
		check("test-dashboard-token", "other", "{}", "")
		check("test-dashboard-token", "test-request", "{ }", "")
		check("test-dashboard-token", "test-request", "{}", "sql:verified")
		check("test-dashboard-token", "test-request", "{}", "")
		_, err = etcdCli.Put(ctx, key, "sql:verified", clientv3.WithLease(lease.ID))
		require.NoError(t, err)
		_, err = etcdCli.Revoke(ctx, lease.ID)
		require.NoError(t, err)
		check("test-dashboard-token", "test-request", "{}", "")
	})
	check := func(expectAtomicPublication bool) int64 {
		resp, err := etcdCli.Get(context.Background(), topologyPrefix, clientv3.WithPrefix())
		require.NoError(t, err)
		require.Equal(t, 2, int(resp.Count))
		if expectAtomicPublication {
			require.Equal(t, resp.Kvs[0].ModRevision, resp.Kvs[1].ModRevision)
		}
		infoRevision := resp.Kvs[0].ModRevision

		// get ngm topology from etcd.
		resp, err = etcdCli.Get(context.Background(), "/topology/ng-monitoring/10.0.1.8:12020/ttl")
		require.NoError(t, err)
		require.Equal(t, 1, int(resp.Count))
		require.Equal(t, "/topology/ng-monitoring/10.0.1.8:12020/ttl", string(resp.Kvs[0].Key))
		ts, err := strconv.Atoi(string(resp.Kvs[0].Value))
		require.NoError(t, err)
		require.True(t, ts > 0)

		// get ngm server info from etcd.
		resp, err = etcdCli.Get(context.Background(), "/topology/ng-monitoring/10.0.1.8:12020/info")
		require.NoError(t, err)
		require.Equal(t, 1, int(resp.Count))
		require.Equal(t, "/topology/ng-monitoring/10.0.1.8:12020/info", string(resp.Kvs[0].Key))
		require.JSONEq(t, `{"git_hash":"b225682e6660cb617b8f4ccc77da252f845f411c","ip":"10.0.1.8","listening_port":12020,"start_timestamp":1639643120,"dashboard_auth":{"scheme":"token-v1","token":"test-dashboard-token","config_write":"grant-v1"}}`, string(resp.Kvs[0].Value))
		return infoRevision
	}
	infoRevision := check(true)

	// Regular refreshes only update the leased ttl and preserve the static
	// server-info key's revision.
	err = syncer.refreshTopologyInfo()
	require.NoError(t, err)
	require.Equal(t, infoRevision, check(false))

	// If the initial atomic publication failed, the loop retries both entries.
	respd, err := etcdCli.Delete(context.Background(), topologyPrefix, clientv3.WithPrefix())
	require.NoError(t, err)
	require.Equal(t, 2, int(respd.Deleted))
	syncer.serverInfoPublished = false
	syncer.Start()
	require.Eventually(t, func() bool {
		resp, err := etcdCli.Get(context.Background(), topologyPrefix, clientv3.WithPrefix())
		return err == nil && resp.Count == 2
	}, 5*time.Second, 10*time.Millisecond)
	check(false)
	Stop()

	// Test invalid address
	cfg.AdvertiseAddress = "abcd"
	config.StoreGlobalConfig(cfg)
	serverInfo := getServerInfo()
	require.Equal(t, "", serverInfo.IP)
	require.Equal(t, uint64(0), serverInfo.Port)
	cfg.AdvertiseAddress = "abcd:x"
	config.StoreGlobalConfig(cfg)
	serverInfo = getServerInfo()
	require.Equal(t, "abcd", serverInfo.IP)
	require.Equal(t, uint64(0), serverInfo.Port)
}
