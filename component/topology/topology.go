package topology

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/ng-monitoring/component/domain"
)

var (
	discover *TopologyDiscoverer
	syncer   *TopologySyncer
)

func Init(do *domain.Domain) error {
	var err error
	discover, err = NewTopologyDiscoverer(do)
	if err != nil {
		return err
	}
	syncer, err = NewTopologySyncer(do)
	if err != nil {
		return err
	}
	syncer.Start()
	discover.Start()
	return err
}

func GetDashboardAuthToken() string {
	if syncer == nil || syncer.dashboardAuth == nil {
		return ""
	}
	return syncer.dashboardAuth.currentToken()
}

// ValidateDashboardAuthToken checks the live credential set, including rotation grace.
func ValidateDashboardAuthToken(token string) bool {
	return syncer != nil && syncer.dashboardAuth != nil && syncer.dashboardAuth.valid(token, time.Now())
}

// ConsumeConfigWrite atomically consumes Dashboard's one-use authorization.
// The digest binds the exact body to a request and this NGM token generation.
// Neither the token nor the configuration is stored in the grant.
func ConsumeConfigWrite(ctx context.Context, token, id string, body []byte) (string, error) {
	if syncer == nil {
		return "", fmt.Errorf("topology not initialized")
	}
	// Authorization must fail closed while there is no published client.
	client := syncer.grantClient.Load()
	if client == nil || client.Ctx().Err() != nil {
		return "", fmt.Errorf("configuration authorization unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, defaultTimeout)
	defer cancel()
	key := fmt.Sprintf("/ng-monitoring/config-writes/%x", sha256.Sum256([]byte(token+"\n"+id+"\n"+string(body))))
	resp, err := client.Delete(ctx, key, clientv3.WithPrevKV())
	if err != nil {
		return "", err
	}
	if len(resp.PrevKvs) != 1 || resp.PrevKvs[0].Lease == 0 {
		return "", nil
	}
	return string(resp.PrevKvs[0].Value), nil
}

func InitForTest(comps []Component) {
	discover = &TopologyDiscoverer{}
	discover.components.Store(comps)
}

func GetCurrentComponent() []Component {
	if discover == nil {
		return nil
	}
	return discover.load()
}

func Subscribe() Subscriber {
	return discover.Subscribe()
}

func Stop() {
	if syncer != nil {
		syncer.Stop()
	}
	if discover != nil {
		_ = discover.Close()
	}
}
