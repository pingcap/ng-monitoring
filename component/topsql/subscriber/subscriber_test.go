package subscriber_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/component/subscriber"
	"github.com/pingcap/ng-monitoring/component/topology"
	"github.com/pingcap/ng-monitoring/component/topsql/mock"
	sub "github.com/pingcap/ng-monitoring/component/topsql/subscriber"
	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/config/pdvariable"
	"github.com/pingcap/ng-monitoring/utils/testutil"

	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

type testSuite struct {
	subscriber *subscriber.Subscriber

	varSubscriber  pdvariable.Subscriber
	topoSubscriber topology.Subscriber
	cfgSubscriber  config.Subscriber

	store   *mock.MemStore
	service *mock.MockPubSub

	ip   string
	port uint
}

func newTestSuite() *testSuite {
	ts := &testSuite{}

	ts.varSubscriber = make(pdvariable.Subscriber)
	ts.topoSubscriber = make(topology.Subscriber)
	ts.cfgSubscriber = make(config.Subscriber)
	ts.store = mock.NewMemStore()

	controller := sub.NewSubscriberController(ts.store)
	ts.subscriber = subscriber.NewSubscriber(nil, ts.topoSubscriber, ts.varSubscriber, ts.cfgSubscriber, controller)

	ts.service = mock.NewMockPubSub()
	ts.ip, ts.port, _ = ts.service.Listen("127.0.0.1:0", nil)
	go ts.service.Serve()
	return ts
}

func (ts *testSuite) checkTiDBScrape(t *testing.T) {
	checkTiDBScrape(t, fmt.Sprintf("%s:%d", ts.ip, ts.port), ts.service, ts.store)
}

func (ts *testSuite) checkTiKVScrape(t *testing.T) {
	checkTiKVScrape(t, fmt.Sprintf("%s:%d", ts.ip, ts.port), ts.service, ts.store)
}

func (ts *testSuite) Close() {
	ts.service.Stop()
	ts.subscriber.Close()
	ts.store.Close()
}

func TestSubscriberBasic(t *testing.T) {
	t.Parallel()

	ts := newTestSuite()
	defer ts.Close()

	ts.varSubscriber <- enable
	topo := make([]topology.Component, 3, 4)
	topo[0] = topology.Component{
		Name:       topology.ComponentTiDB,
		IP:         ts.ip,
		StatusPort: ts.port,
	}
	topo[1] = topology.Component{
		Name: topology.ComponentPD,
	}
	topo[2] = topology.Component{
		Name: topology.ComponentTiFlash,
	}
	ts.topoSubscriber <- topoGetter(topo)
	ts.checkTiDBScrape(t)

	topo = append(topo, topology.Component{
		Name: topology.ComponentTiKV,
		IP:   ts.ip,
		Port: ts.port,
	})
	ts.topoSubscriber <- topoGetter(topo)
	ts.checkTiKVScrape(t)
}

func TestSubscriberEnableAfterTopoIsReady(t *testing.T) {
	t.Parallel()

	ts := newTestSuite()
	defer ts.Close()

	topo := []topology.Component{{
		Name:       topology.ComponentTiDB,
		IP:         ts.ip,
		StatusPort: ts.port,
	}}
	ts.topoSubscriber <- topoGetter(topo)
	ts.varSubscriber <- enable
	ts.checkTiDBScrape(t)
}

func TestSubscriberTopoChange(t *testing.T) {
	t.Parallel()

	ts := newTestSuite()
	defer ts.Close()

	ts.varSubscriber <- enable
	topo := []topology.Component{{
		Name:       topology.ComponentTiDB,
		IP:         ts.ip,
		StatusPort: ts.port,
	}, {
		Name: topology.ComponentTiKV,
		IP:   ts.ip,
		Port: ts.port,
	}}
	ts.topoSubscriber <- topoGetter(topo)

	ts.checkTiDBScrape(t)
	ts.checkTiKVScrape(t)

	// tidb component is out
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, ts.service.AccessTiDBStream(ctx, func(s tipb.TopSQLPubSub_SubscribeServer) error {
		retry := 0
		for {
			err := s.Send(&tipb.TopSQLSubResponse{})
			if err != nil && strings.Contains(err.Error(), "transport is closing") {
				return nil
			}

			if retry > 5 {
				require.Fail(t, "err should not be nil due to scraper should be closed")
			}
			retry += 1
			time.Sleep(10 * time.Millisecond)
		}
	}))
	ts.topoSubscriber <- topoGetter(topo[1:])
}

func TestSubscriberDisable(t *testing.T) {
	t.Parallel()

	ts := newTestSuite()
	defer ts.Close()

	ts.varSubscriber <- enable
	topo := []topology.Component{{
		Name:       topology.ComponentTiDB,
		IP:         ts.ip,
		StatusPort: ts.port,
	}}
	ts.topoSubscriber <- topoGetter(topo)
	ts.checkTiDBScrape(t)

	// disable
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, ts.service.AccessTiDBStream(ctx, func(s tipb.TopSQLPubSub_SubscribeServer) error {
		retry := 0
		for {
			err := s.Send(&tipb.TopSQLSubResponse{})
			if err != nil && strings.Contains(err.Error(), "transport is closing") {
				return nil
			}

			if retry > 5 {
				require.Fail(t, "err should not be nil due to scraper should be closed")
			}
			retry += 1
			time.Sleep(10 * time.Millisecond)
		}
	}))
	ts.varSubscriber <- disable
}

func enable() pdvariable.PDVariable {
	return pdvariable.PDVariable{EnableTopSQL: true}
}

func disable() pdvariable.PDVariable {
	return pdvariable.PDVariable{EnableTopSQL: false}
}

func topoGetter(topo []topology.Component) topology.GetLatestTopology {
	return func() []topology.Component {
		return topo
	}
}

// Force topology and EnableTopSQL to arrive before the configuration event.
// The initial subscription must already use the validated cluster credentials.
func TestSubscriberTLSBeforeConfigEvent(t *testing.T) {
	cert, key := testutil.ProfileTLS(t)
	cfg := config.GetDefaultConfig()
	cfg.AdvertiseAddress = "127.0.0.1:12020"
	cfg.HTTP.TLS = config.ServerTLS{CA: cert, Cert: cert, Key: key, Reader: "read", Writer: "write"}
	cfg.Security = config.Security{SSLCA: cert, SSLCert: cert, SSLKey: key}
	serverTLS, err := cfg.PrepareTLS()
	require.NoError(t, err)
	serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
	defer config.StoreGlobalConfig(config.GetGlobalConfig())
	config.StoreGlobalConfig(cfg)

	ts := &testSuite{varSubscriber: make(pdvariable.Subscriber), topoSubscriber: make(topology.Subscriber), cfgSubscriber: make(config.Subscriber), store: mock.NewMemStore(), service: mock.NewMockPubSub()}
	ts.ip, ts.port, err = ts.service.Listen("127.0.0.1:0", serverTLS)
	require.NoError(t, err)
	go ts.service.Serve()
	ts.subscriber = sub.NewSubscriber(ts.topoSubscriber, ts.varSubscriber, ts.cfgSubscriber, nil, ts.store)
	defer ts.Close()
	ts.topoSubscriber <- topoGetter([]topology.Component{
		{Name: topology.ComponentTiDB, IP: ts.ip, StatusPort: ts.port},
		{Name: topology.ComponentTiKV, IP: ts.ip, Port: ts.port},
	})
	ts.varSubscriber <- enable
	ts.cfgSubscriber <- config.GetGlobalConfig
	ts.checkTiDBScrape(t)
	ts.checkTiKVScrape(t)
}
