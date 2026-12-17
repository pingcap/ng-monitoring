package timeseries

import (
	"flag"
	"fmt"
	"os"
	"path"
	"time"

	"github.com/pingcap/ng-monitoring/config"

	"github.com/VictoriaMetrics/VictoriaMetrics/app/vminsert"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmstorage"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/cgroup"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/pingcap/log"
	"go.uber.org/zap"
)

// These flags moved from vmselect to the standalone VictoriaMetrics main package.
// Register them here to preserve the embedded query limits and their defaults.
var (
	maxConcurrentRequests = flag.Int("search.maxConcurrentRequests", min(cgroup.AvailableCPUs()*2, 16), "The maximum number of concurrent search requests")
	maxQueueDuration      = flag.Duration("search.maxQueueDuration", 10*time.Second, "The maximum time a search request waits for execution")
)

func Init(cfg *config.Config) {
	if err := initLogger(cfg); err != nil {
		log.Fatal("Failed to open log file", zap.Error(err))
	}
	initDataDir(path.Join(cfg.Storage.Path, "tsdb"))

	_ = flag.Set("retentionPeriod", cfg.TSDB.RetentionPeriod)
	_ = flag.Set("search.maxStepForPointsAdjustment", "1s")
	_ = flag.Set("search.maxUniqueTimeseries", fmt.Sprintf("%d", cfg.TSDB.SearchMaxUniqueTimeseries))
	if cfg.TSDB.MemoryAllowedBytes > 0 {
		_ = flag.Set("memory.allowedBytes", fmt.Sprintf("%d", cfg.TSDB.MemoryAllowedBytes))
	}
	if cfg.TSDB.MemoryAllowedPercent > 0 {
		_ = flag.Set("memory.allowedPercent", fmt.Sprintf("%f", cfg.TSDB.MemoryAllowedPercent))
	}
	if cfg.TSDB.CacheSizeIndexDBDataBlocks != "" {
		_ = flag.Set("storage.cacheSizeIndexDBDataBlocks", cfg.TSDB.CacheSizeIndexDBDataBlocks)
	}
	if cfg.TSDB.CacheSizeIndexDBDataBlocksSparse != "" {
		_ = flag.Set("storage.cacheSizeIndexDBDataBlocksSparse", cfg.TSDB.CacheSizeIndexDBDataBlocksSparse)
	}
	if cfg.TSDB.CacheSizeIndexDBIndexBlocks != "" {
		_ = flag.Set("storage.cacheSizeIndexDBIndexBlocks", cfg.TSDB.CacheSizeIndexDBIndexBlocks)
	}
	if cfg.TSDB.CacheSizeIndexDBTagFilters != "" {
		_ = flag.Set("storage.cacheSizeIndexDBTagFilters", cfg.TSDB.CacheSizeIndexDBTagFilters)
	}
	if cfg.TSDB.CacheSizeMetricNamesStats != "" {
		_ = flag.Set("storage.cacheSizeMetricNamesStats", cfg.TSDB.CacheSizeMetricNamesStats)
	}
	if cfg.TSDB.CacheSizeStorageTSID != "" {
		_ = flag.Set("storage.cacheSizeStorageTSID", cfg.TSDB.CacheSizeStorageTSID)
	}
<<<<<<< HEAD

	// Some components in VictoriaMetrics want parsed arguments, i.e. assert `flag.Parsed()`. Make them happy.
	_ = flag.CommandLine.Parse(nil)

	startTime := time.Now()
	vmstorage.Init(*maxConcurrentRequests, promql.ResetRollupResultCacheIfNeeded)
	vmselect.Init(*maxConcurrentRequests, *maxQueueDuration)
	vminsert.Init()

	logger.Infof("started VictoriaMetrics in %.3f seconds", time.Since(startTime).Seconds())
=======
	if cfg.TSDB.SearchMaxQueryDuration != "" {
		_ = flag.Set("search.maxQueryDuration", cfg.TSDB.SearchMaxQueryDuration)
	}
	if cfg.TSDB.SearchMaxQueueDuration != "" {
		_ = flag.Set("search.maxQueueDuration", cfg.TSDB.SearchMaxQueueDuration)
	}
>>>>>>> 0493b05 (topsql: bound summary queue wait with VM's queue timeout (#418))
}

func Stop() {
	startTime := time.Now()
	vminsert.Stop()
	logger.Infof("successfully shut down the webservice in %.3f seconds", time.Since(startTime).Seconds())

	vmstorage.Stop()
	vmselect.Stop()

	logger.Infof("the VictoriaMetrics has been stopped in %.3f seconds", time.Since(startTime).Seconds())
}

func initLogger(cfg *config.Config) error {
	_ = flag.Set("loggerOutput", "stderr")
	_ = flag.Set("loggerLevel", mapLogLevel(cfg.Log.Level))

	var logDir string
	if cfg.Log.Path != "" {
		logDir = cfg.Log.Path
	} else {
		// create tsdb log dir
		logDir = path.Join(cfg.Storage.Path, "tsdb-log")
		err := os.MkdirAll(logDir, os.ModePerm)
		if err != nil {
			return err
		}
	}

	// VictoriaMetrics only supports stdout or stderr as log output.
	// To output the log to the specified file, redirect stderr to that file.
	logFileName := path.Join(logDir, "tsdb.log")
	file, err := os.OpenFile(logFileName, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	if err = dup2(int(file.Fd()), int(os.Stderr.Fd())); err != nil {
		return err
	}
	logger.Init()

	return nil
}

func initDataDir(dataPath string) {
	_ = flag.Set("storageDataPath", dataPath)
}

func mapLogLevel(level string) string {
	switch level {
	case config.LevelDebug, config.LevelInfo:
		return "INFO"
	case config.LevelWarn:
		return "WARN"
	case config.LevelError:
		return "ERROR"
	default:
		return "INFO"
	}
}
