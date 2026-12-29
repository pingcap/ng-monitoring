package main

import (
	"context"
	"fmt"
	stdlog "log"
	"os"
	"path/filepath"
	"runtime/debug"

	"github.com/pingcap/ng-monitoring/component/conprof"
	"github.com/pingcap/ng-monitoring/component/domain"
	"github.com/pingcap/ng-monitoring/component/topology"
	"github.com/pingcap/ng-monitoring/component/topsql"
	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/config/pdvariable"
	"github.com/pingcap/ng-monitoring/database"
	"github.com/pingcap/ng-monitoring/database/docdb"
	"github.com/pingcap/ng-monitoring/database/timeseries"
	"github.com/pingcap/ng-monitoring/service"
	"github.com/pingcap/ng-monitoring/utils/printer"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/procutil"
	"github.com/pingcap/log"
	"github.com/spf13/pflag"
	"go.uber.org/zap"
)

const (
	nmVersion          = "version"
	nmAddr             = "address"
	nmPdEndpoints      = "pd.endpoints"
	nmLogPath          = "log.path"
	nmStoragePath      = "storage.path"
	nmConfig           = "config"
	nmAdvertiseAddress = "advertise-address"
	nmRetentionPeriod  = "retention-period"
)

var (
	version          = pflag.BoolP(nmVersion, "V", false, "print version information and exit")
	listenAddr       = pflag.String(nmAddr, "", "TCP address to listen for HTTPS connections")
	pdEndpoints      = pflag.StringSlice(nmPdEndpoints, nil, "Addresses of PD instances within the TiDB cluster. Multiple addresses are separated by commas, e.g. --pd.endpoints 10.0.0.1:2379,10.0.0.2:2379")
	logPath          = pflag.String(nmLogPath, "", "Log path of ng monitoring server")
	storagePath      = pflag.String(nmStoragePath, "", "Storage path of ng monitoring server")
	configPath       = pflag.String(nmConfig, "", "config file path")
	advertiseAddress = pflag.String(nmAdvertiseAddress, "", "ngm server advertise IP:PORT")
	retentionPeriod  = pflag.String(nmRetentionPeriod, "", "Data with timestamps outside the retentionPeriod is automatically deleted\nThe following optional suffixes are supported: h (hour), d (day), w (week), y (year). If suffix isn't set, then the duration is counted in months")
)

func main() {
	// There are dependencies that use `flag`.
	// For isolation and avoiding conflict, we use another command line parser package `pflag`.
	pflag.Parse()

	if *version {
		fmt.Println(printer.GetNGMInfo())
		return
	}

	cfg, err := config.InitConfig(*configPath, overrideConfig)
	if err != nil {
		stdlog.Fatalf("Failed to initialize config, err: %s", err.Error())
	}

	serverTLS, err := cfg.PrepareTLS()
	if err != nil {
		stdlog.Fatalf("Failed to initialize TLS: %v", err)
	}
	config.StoreGlobalConfig(*cfg)
	if cfg.Go.GCPercent > 0 {
		debug.SetGCPercent(cfg.Go.GCPercent)
	}
	if cfg.Go.MemoryLimit > 0 {
		debug.SetMemoryLimit(cfg.Go.MemoryLimit)
	}

	mustCreateDirs(cfg)
	cfg.Log.InitDefaultLogger()
	printer.PrintNGMInfo()
	log.Info("NGM TLS enabled")

	if err := os.MkdirAll(filepath.Join(cfg.Storage.Path, "tsdb"), 0700); err != nil {
		stdlog.Fatal(err)
	}
	database.Init(cfg)
	defer database.Stop()

	var docDB docdb.DocDB
	switch cfg.Storage.DocDBBackend {
	case "sqlite":
		docDB, err = docdb.NewSQLiteDB(cfg.Storage.Path, cfg.Storage.SQLiteUseWAL)
	default:
		docDB, err = docdb.NewGenjiDB(context.Background(), &docdb.GenjiConfig{
			Path:          cfg.Storage.Path,
			LogPath:       cfg.Log.Path,
			LogLevel:      cfg.Log.Level,
			LogFileConfig: cfg.Log.FileLogConfig(""),
			BadgerConfig:  cfg.DocDB,
		})
	}
	if err != nil {
		stdlog.Fatalf("Failed to create docdb err: %s", err.Error())
	}
	defer func() {
		if err := docDB.Close(); err != nil {
			stdlog.Fatalf("Failed to close docdb err: %s", err.Error())
		}
	}()

	err = config.LoadConfigFromStorage(context.Background(), docDB)
	if err != nil {
		stdlog.Fatalf("Failed to load config from storage, err: %s", err.Error())
	}

	do := domain.NewDomain()
	defer do.Close()

	err = topology.Init(do)
	if err != nil {
		log.Fatal("Failed to initialize topology", zap.Error(err))
	}

	pdvariable.Init(do)
	defer pdvariable.Stop()

	err = topsql.Init(do, config.Subscribe(), docDB, timeseries.InsertHandler, timeseries.SelectHandler, topology.Subscribe(), pdvariable.Subscribe(), cfg.Storage.MetaRetentionSecs)
	if err != nil {
		log.Fatal("Failed to initialize topsql", zap.Error(err))
	}
	defer topsql.Stop()

	err = conprof.Init(docDB, topology.Subscribe())
	if err != nil {
		log.Fatal("Failed to initialize continuous profiling", zap.Error(err))
	}
	defer conprof.Stop()

	stopService := service.Init(cfg, docDB, serverTLS)
	defer stopService()
	topology.StartPublishing()
	defer topology.Stop() // withdraw discovery before draining the listener

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go config.ReloadRoutine(ctx, *configPath)
	sig := procutil.WaitForSigterm()
	log.Info("received signal", zap.String("sig", sig.String()))
}

func overrideConfig(config *config.Config) {
	pflag.Visit(func(f *pflag.Flag) {
		switch f.Name {
		case nmAddr:
			config.Address = *listenAddr
		case nmPdEndpoints:
			config.PD.Endpoints = *pdEndpoints
		case nmLogPath:
			config.Log.Path = *logPath
		case nmStoragePath:
			config.Storage.Path = *storagePath
		case nmAdvertiseAddress:
			config.AdvertiseAddress = *advertiseAddress
		case nmRetentionPeriod:
			config.TSDB.RetentionPeriod = *retentionPeriod
		}
	})
}

func mustCreateDirs(config *config.Config) {
	if config.Log.Path != "" {
		if err := os.MkdirAll(config.Log.Path, 0700); err != nil {
			log.Fatal("failed to init log path", zap.Error(err))
		}
	}

	if err := os.MkdirAll(config.Storage.Path, 0700); err != nil {
		log.Fatal("failed to init storage path", zap.Error(err))
	}
}
