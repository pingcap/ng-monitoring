package domain

import (
	"context"
	"sync/atomic"

	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/utils"

	"github.com/pingcap/tidb-dashboard/util/client/pdclient"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type Domain struct {
	ctx         context.Context
	cancel      context.CancelFunc
	cm          atomic.Pointer[ClientMaintainer]
	cfgChangeCh config.Subscriber
}

func NewDomain() *Domain {
	cfgSub := config.Subscribe()
	getCurCfg := <-cfgSub
	curCfg := getCurCfg()

	ctx, cancel := context.WithCancel(context.Background())
	do := &Domain{
		ctx:         ctx,
		cancel:      cancel,
		cfgChangeCh: cfgSub,
	}
	do.cm.Store(NewClientMaintainer())
	go utils.GoWithRecovery(func() {
		do.start(curCfg)
	}, nil)
	return do
}

func NewDomainForTest(pdCli *pdclient.APIClient, etcdCli *clientv3.Client) *Domain {
	cfgSub := config.Subscribe()
	getCurCfg := <-cfgSub
	curCfg := getCurCfg()

	ctx, cancel := context.WithCancel(context.Background())
	do := &Domain{
		ctx:         ctx,
		cancel:      cancel,
		cfgChangeCh: cfgSub,
	}
	cm := NewClientMaintainer()
	cm.Init(curCfg.PD, pdCli, etcdCli)
	do.cm.Store(cm)
	return do
}

// WARN: call this function will blocked until successfully created PD client.
func (do *Domain) GetPDClient() (*pdclient.APIClient, error) {
	return do.cm.Load().GetPDClient(do.ctx)
}

// WARN: call this function will blocked until successfully created etcd client.
func (do *Domain) GetEtcdClient() (*clientv3.Client, error) {
	return do.GetEtcdClientContext(do.ctx)
}

// GetEtcdClientContext bounds the wait for a client during PD endpoint reload.
func (do *Domain) GetEtcdClientContext(ctx context.Context) (*clientv3.Client, error) {
	return do.cm.Load().GetEtcdClient(ctx)
}

func (do *Domain) start(cfg config.Config) {
	err := do.createClientWithRetry(cfg)
	if err != nil {
		return
	}
	for {
		select {
		case <-do.ctx.Done():
			return
		case getCfg := <-do.cfgChangeCh:
			cfg = getCfg()
			err = do.createClientWithRetry(cfg)
			if err == context.Canceled {
				return
			}
		}
	}
}

func (do *Domain) createClientWithRetry(cfg config.Config) error {
	cm := do.cm.Load()
	if cm.IsInitialized() {
		if !cm.NeedRecreateClient(cfg.PD) {
			return nil
		}
		cm.Close()
		cm = NewClientMaintainer()
		do.cm.Store(cm)
	}
	pdCli, etcdCli, err := createClientWithRetry(do.ctx)
	if err != nil {
		return err
	}
	cm.Init(cfg.PD, pdCli, etcdCli)
	return nil
}

func (do *Domain) Close() {
	do.cm.Load().Close()
	if do.cancel != nil {
		do.cancel()
	}
}
