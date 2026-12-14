package pdvariable_test

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/ng-monitoring/component/domain"
	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/config/pdvariable"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
)

func TestPDVariableSubscribe(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 will create file contains a colon which is not allowed on Windows")
	}

	integration.BeforeTestExternal(t)
	for i := 0; i < 2; i++ {
		testPDVariableSubscribe(t, i%2 == 0)
	}
}

func testPDVariableSubscribe(t *testing.T, init bool) {
	cfg := config.GetDefaultConfig()
	config.StoreGlobalConfig(cfg)

	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)

	if init {
		cli := cluster.RandClient()
		_, err := cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "false")
		require.NoError(t, err)
	}

	do := domain.NewDomainForTest(nil, cluster.RandClient())
	pdvariable.Init(do)
	defer pdvariable.Stop()

	// wait for first load finish
	time.Sleep(time.Millisecond * 100)

	sub := pdvariable.Subscribe()
	getVars := <-sub
	require.Equal(t, false, getVars().EnableTopSQL)

	cli := cluster.RandClient()
	_, err := cli.Put(context.Background(), pdvariable.GlobalConfigPath+"unknown", "false")
	require.NoError(t, err)
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"unknown", "abcd")
	require.NoError(t, err)
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "true")
	require.NoError(t, err)

	time.Sleep(time.Millisecond * 100)
	getVars = <-sub
	require.Equal(t, true, getVars().EnableTopSQL)

	cli = cluster.RandClient()
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "false")
	require.NoError(t, err)
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "false")
	require.NoError(t, err)
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "true")
	require.NoError(t, err)

	time.Sleep(time.Millisecond * 100)
	getVars = <-sub
	require.Equal(t, true, getVars().EnableTopSQL)

	cli = cluster.RandClient()
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "true")
	require.NoError(t, err)
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "false")
	require.NoError(t, err)
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "true")
	require.NoError(t, err)

	time.Sleep(time.Millisecond * 100)
	getVars = <-sub
	require.Equal(t, true, getVars().EnableTopSQL)

	cli = cluster.RandClient()
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "false")
	require.NoError(t, err)
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "true")
	require.NoError(t, err)
	_, err = cli.Put(context.Background(), pdvariable.GlobalConfigPath+"enable_resource_metering", "false")
	require.NoError(t, err)

	time.Sleep(time.Millisecond * 100)
	getVars = <-sub
	require.Equal(t, false, getVars().EnableTopSQL)
}

type startupEtcd struct {
	clientv3.KV
	clientv3.Watcher
	events chan clientv3.WatchResponse
	ready  atomic.Bool
	value  *mvccpb.KeyValue
}

func (e *startupEtcd) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if !e.ready.Load() {
		return nil, context.DeadlineExceeded
	}
	return &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{e.value}}, nil
}

func (e *startupEtcd) Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
	return e.events
}

func (e *startupEtcd) Close() error { return nil }

func TestPDVariableStartupRecovery(t *testing.T) {
	for _, source := range []string{"poll", "watch"} {
		t.Run(source, func(t *testing.T) {
			etcd := &startupEtcd{value: &mvccpb.KeyValue{
				Key:   []byte(pdvariable.GlobalConfigPath + "enable_resource_metering"),
				Value: []byte("true"),
			}}
			cli := clientv3.NewCtxClient(context.Background())
			cli.KV, cli.Watcher = etcd, etcd
			// The domain subscribes to process-wide config outside the fake clock.
			do := domain.NewDomainForTest(nil, cli)

			synctest.Test(t, func(t *testing.T) {
				defer do.Close()
				etcd.events = make(chan clientv3.WatchResponse, 1)
				pdvariable.Init(do)
				defer pdvariable.Stop()

				// Advance past the startup retries but stay before the first poll.
				time.Sleep(10 * time.Second)
				synctest.Wait()
				sub := pdvariable.Subscribe()
				require.False(t, (<-sub)().EnableTopSQL)

				if source == "watch" {
					etcd.events <- clientv3.WatchResponse{Events: []*clientv3.Event{
						{Type: mvccpb.PUT, Kv: etcd.value},
					}}
				} else {
					etcd.ready.Store(true)
					time.Sleep(time.Minute)
				}
				synctest.Wait()
				select {
				case get := <-sub:
					require.True(t, get().EnableTopSQL)
				default:
					t.Fatal("missing Top SQL update after startup failure")
				}
			})
		})
	}
}
