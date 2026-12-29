package service

import (
	"crypto/tls"
	"net"

	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/database/docdb"
	"github.com/pingcap/ng-monitoring/service/http"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

func Init(cfg *config.Config, docDB docdb.DocDB, serverTLS *tls.Config) func() {
	vmAllowlist, err := http.LoadVictoriaMetricsAllowlist(cfg.HTTP.VictoriaMetricsAllowlistFile)
	if err != nil {
		log.Fatal("failed to load VictoriaMetrics HTTP API allowlist", zap.Error(err))
	}

	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		log.Fatal("failed to listen",
			zap.String("address", cfg.Address),
			zap.Error(err),
		)
	}

	return http.ServeHTTP(cfg, tls.NewListener(listener, serverTLS), docDB, vmAllowlist)
}
