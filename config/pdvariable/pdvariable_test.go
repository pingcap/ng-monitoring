package pdvariable_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/component/domain"
	"github.com/pingcap/ng-monitoring/component/subscriber"
	"github.com/pingcap/ng-monitoring/component/topology"
	"github.com/pingcap/ng-monitoring/component/topsql/mock"
	topsqlsub "github.com/pingcap/ng-monitoring/component/topsql/subscriber"
	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/config/pdvariable"

	"github.com/pingcap/tipb/go-tipb"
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

type fakeEtcdKV struct {
	clientv3.KV
	getFn func(attempt int64) (*clientv3.GetResponse, error)
	calls atomic.Int64
}

func (f *fakeEtcdKV) Get(_ context.Context, _ string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	attempt := f.calls.Add(1)
	return f.getFn(attempt)
}

type fakeWatchStream struct {
	mu     sync.Mutex
	closed bool
	ch     chan clientv3.WatchResponse
}

func (s *fakeWatchStream) send(resp clientv3.WatchResponse) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.ch <- resp
	return true
}

func (s *fakeWatchStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
}

type fakeEtcdWatcher struct {
	clientv3.Watcher
	streams chan *fakeWatchStream
}

func newFakeEtcdWatcher() *fakeEtcdWatcher {
	return &fakeEtcdWatcher{
		streams: make(chan *fakeWatchStream, 16),
	}
}

func (w *fakeEtcdWatcher) Watch(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
	s := &fakeWatchStream{ch: make(chan clientv3.WatchResponse, 8)}
	w.streams <- s
	go func() {
		<-ctx.Done()
		s.close()
	}()
	return s.ch
}

func (w *fakeEtcdWatcher) Close() error {
	return nil
}

func newFakeEtcdClient(kv clientv3.KV, watcher clientv3.Watcher) *clientv3.Client {
	cli := clientv3.NewCtxClient(context.Background())
	cli.KV = kv
	cli.Watcher = watcher
	return cli
}

func enableTopSQLGetResp(enabled string) *clientv3.GetResponse {
	return &clientv3.GetResponse{
		Kvs: []*mvccpb.KeyValue{
			{
				Key:   []byte(pdvariable.GlobalConfigPath + "enable_resource_metering"),
				Value: []byte(enabled),
			},
		},
	}
}

func startTopSQLSubscriberFixture(t *testing.T) (*mock.MockPubSub, *mock.MemStore, string) {
	t.Helper()

	memStore := mock.NewMemStore()
	t.Cleanup(memStore.Close)

	pubsub := mock.NewMockPubSub()
	ip, port, err := pubsub.Listen("127.0.0.1:0", nil)
	require.NoError(t, err)
	go func() {
		_ = pubsub.Serve()
	}()
	t.Cleanup(pubsub.Stop)

	topoSub := make(topology.Subscriber, 1)
	cfgSub := make(config.Subscriber, 1)
	cfgSub <- config.GetGlobalConfig
	topoSub <- func() []topology.Component {
		return []topology.Component{{
			Name:       topology.ComponentTiDB,
			IP:         ip,
			StatusPort: port,
		}}
	}

	controller := topsqlsub.NewSubscriberController(memStore)
	sub := subscriber.NewSubscriber(nil, topoSub, pdvariable.Subscribe(), cfgSub, controller)
	t.Cleanup(sub.Close)

	return pubsub, memStore, fmt.Sprintf("%s:%d", ip, port)
}

func verifyTiDBSampleIngested(t *testing.T, pubsub *mock.MockPubSub, memStore *mock.MemStore, addr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const (
		sqlDigest  = "recovery_sql_digest"
		sqlText    = "select 1"
		planDigest = "recovery_plan_digest"
		planText   = "TableDual"
		tsSec      = uint64(1700000000)
		cpuTimeMs  = uint32(42)
	)

	require.NoError(t, pubsub.AccessTiDBStream(ctx, func(stream tipb.TopSQLPubSub_SubscribeServer) error {
		require.NoError(t, stream.Send(&tipb.TopSQLSubResponse{RespOneof: &tipb.TopSQLSubResponse_Record{
			Record: &tipb.TopSQLRecord{
				SqlDigest:  []byte(sqlDigest),
				PlanDigest: []byte(planDigest),
				Items:      []*tipb.TopSQLRecordItem{{TimestampSec: tsSec, CpuTimeMs: cpuTimeMs}},
			},
		}}))
		require.NoError(t, stream.Send(&tipb.TopSQLSubResponse{RespOneof: &tipb.TopSQLSubResponse_SqlMeta{
			SqlMeta: &tipb.SQLMeta{
				SqlDigest:     []byte(sqlDigest),
				NormalizedSql: sqlText,
			},
		}}))
		require.NoError(t, stream.Send(&tipb.TopSQLSubResponse{RespOneof: &tipb.TopSQLSubResponse_PlanMeta{
			PlanMeta: &tipb.PlanMeta{
				PlanDigest:     []byte(planDigest),
				NormalizedPlan: planText,
			},
		}}))
		return nil
	}))

	require.True(t, memStore.Pred(func(ms *mock.MemStore) bool {
		recBySQL, ok := ms.TopSQLRecords[addr]
		if !ok {
			return false
		}
		recByPlan, ok := recBySQL[sqlDigest]
		if !ok {
			return false
		}
		rec, ok := recByPlan[planDigest]
		if !ok || len(rec.Items) == 0 {
			return false
		}
		return ms.SQLMetas[sqlDigest].Meta != nil && ms.PlanMetas[planDigest].Meta != nil
	}, 10*time.Millisecond, 3*time.Second))
}

func TestPDVariablePollRecoveryAfterStartupFailure(t *testing.T) {
	pdvariable.SetTimingForTest(t, time.Millisecond, 10*time.Millisecond, 5*time.Millisecond)

	var allowRecover atomic.Bool
	var failedOnce sync.Once
	initialFailed := make(chan struct{})

	kv := &fakeEtcdKV{
		getFn: func(attempt int64) (*clientv3.GetResponse, error) {
			if attempt >= 5 {
				failedOnce.Do(func() { close(initialFailed) })
			}
			if attempt <= 5 || !allowRecover.Load() {
				return nil, errors.New("transient etcd error")
			}
			return enableTopSQLGetResp("true"), nil
		},
	}
	watcher := newFakeEtcdWatcher()

	do := domain.NewDomainForTest(nil, newFakeEtcdClient(kv, watcher))
	t.Cleanup(do.Close)
	pdvariable.Init(do)
	t.Cleanup(pdvariable.Stop)

	select {
	case <-initialFailed:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial startup etcd load attempts to fail")
	}

	// Register subscriber AFTER startup failure and confirm Top SQL starts disabled.
	sub := pdvariable.Subscribe()
	getVars := <-sub
	require.False(t, getVars().EnableTopSQL)

	pubsub, memStore, addr := startTopSQLSubscriberFixture(t)

	// Confirm no Top SQL stream opens while still failing.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer shortCancel()
	require.ErrorIs(t, pubsub.AccessTiDBStream(shortCtx, func(tipb.TopSQLPubSub_SubscribeServer) error { return nil }), context.DeadlineExceeded)

	// Allow periodic polling to succeed without any watch event.
	allowRecover.Store(true)

	select {
	case getVars = <-sub:
		require.True(t, getVars().EnableTopSQL)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for poll recovery notification")
	}

	verifyTiDBSampleIngested(t, pubsub, memStore, addr)
}

func TestPDVariableWatchRecoveryAfterStartupFailure(t *testing.T) {
	pdvariable.SetTimingForTest(t, time.Millisecond, 10*time.Second, 5*time.Millisecond)

	var failedOnce sync.Once
	initialFailed := make(chan struct{})

	kv := &fakeEtcdKV{
		getFn: func(attempt int64) (*clientv3.GetResponse, error) {
			if attempt >= 5 {
				failedOnce.Do(func() { close(initialFailed) })
			}
			return nil, errors.New("etcd get unavailable")
		},
	}
	watcher := newFakeEtcdWatcher()

	do := domain.NewDomainForTest(nil, newFakeEtcdClient(kv, watcher))
	t.Cleanup(do.Close)
	pdvariable.Init(do)
	t.Cleanup(pdvariable.Stop)

	var stream *fakeWatchStream
	select {
	case stream = <-watcher.streams:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for watch stream")
	}
	select {
	case <-initialFailed:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial startup etcd load attempts to fail")
	}

	sub := pdvariable.Subscribe()
	getVars := <-sub
	require.False(t, getVars().EnableTopSQL)

	pubsub, memStore, addr := startTopSQLSubscriberFixture(t)

	// Unrelated PUT before any full load succeeded must not nil-dereference panic.
	require.True(t, stream.send(clientv3.WatchResponse{
		Events: []*clientv3.Event{
			{
				Type: mvccpb.PUT,
				Kv: &mvccpb.KeyValue{
					Key:   []byte(pdvariable.GlobalConfigPath + "unknown"),
					Value: []byte("foo"),
				},
			},
		},
	}))

	// Enabling via watch event should immediately recover and enable scraping.
	require.True(t, stream.send(clientv3.WatchResponse{
		Events: []*clientv3.Event{
			{
				Type: mvccpb.PUT,
				Kv: &mvccpb.KeyValue{
					Key:   []byte(pdvariable.GlobalConfigPath + "enable_resource_metering"),
					Value: []byte("true"),
				},
			},
		},
	}))

	select {
	case getVars = <-sub:
		require.True(t, getVars().EnableTopSQL)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for watch recovery notification")
	}

	verifyTiDBSampleIngested(t, pubsub, memStore, addr)
}

func TestPDVariableWatchReconnectRecoveryAfterStartupFailure(t *testing.T) {
	pdvariable.SetTimingForTest(t, time.Millisecond, 10*time.Second, 5*time.Millisecond)

	var failedOnce sync.Once
	initialFailed := make(chan struct{})

	kv := &fakeEtcdKV{
		getFn: func(attempt int64) (*clientv3.GetResponse, error) {
			if attempt <= 5 {
				if attempt == 5 {
					failedOnce.Do(func() { close(initialFailed) })
				}
				return nil, errors.New("transient etcd error")
			}
			return enableTopSQLGetResp("true"), nil
		},
	}
	watcher := newFakeEtcdWatcher()

	do := domain.NewDomainForTest(nil, newFakeEtcdClient(kv, watcher))
	t.Cleanup(do.Close)
	pdvariable.Init(do)
	t.Cleanup(pdvariable.Stop)

	var stream1 *fakeWatchStream
	select {
	case stream1 = <-watcher.streams:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial watch stream")
	}
	select {
	case <-initialFailed:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial startup etcd load attempts to fail")
	}

	sub := pdvariable.Subscribe()
	getVars := <-sub
	require.False(t, getVars().EnableTopSQL)

	// Closing watch stream triggers reconnect + immediate reload without waiting for poll ticker.
	stream1.close()

	select {
	case <-watcher.streams:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reconnected watch stream")
	}

	select {
	case getVars = <-sub:
		require.True(t, getVars().EnableTopSQL)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reconnect reload notification")
	}
}

func TestPDVariableUnchangedPollDoesNotNotify(t *testing.T) {
	pdvariable.SetTimingForTest(t, time.Millisecond, 10*time.Millisecond, 5*time.Millisecond)

	var pollAfterInit atomic.Int64
	fourPollsDone := make(chan struct{})
	var doneOnce sync.Once

	kv := &fakeEtcdKV{
		getFn: func(attempt int64) (*clientv3.GetResponse, error) {
			if attempt > 1 {
				if pollAfterInit.Add(1) >= 4 {
					doneOnce.Do(func() { close(fourPollsDone) })
				}
			}
			return enableTopSQLGetResp("true"), nil
		},
	}
	watcher := newFakeEtcdWatcher()

	do := domain.NewDomainForTest(nil, newFakeEtcdClient(kv, watcher))
	t.Cleanup(do.Close)
	pdvariable.Init(do)
	t.Cleanup(pdvariable.Stop)

	sub := pdvariable.Subscribe()
	// Wait until the initial load value (true) has arrived.
	deadline := time.After(3 * time.Second)
	for {
		select {
		case getVars := <-sub:
			if getVars().EnableTopSQL {
				goto initialLoaded
			}
		case <-deadline:
			t.Fatal("timed out waiting for initial load")
		}
	}

initialLoaded:
	// Drain any overlapping initial notification before checking subsequent polls.
	drainDone := false
	for !drainDone {
		select {
		case getVars := <-sub:
			require.True(t, getVars().EnableTopSQL)
		default:
			drainDone = true
		}
	}

	prevCalls := kv.calls.Load()
	select {
	case <-fourPollsDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for poll ticks")
	}
	// Ensure at least one more poll completed after initialLoaded.
	require.Eventually(t, func() bool {
		return kv.calls.Load() >= prevCalls+2
	}, 3*time.Second, 5*time.Millisecond)

	select {
	case <-sub:
		t.Fatal("unexpected subscriber notification for unchanged poll")
	default:
	}
}
