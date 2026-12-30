package config

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/pingcap/log"
	"github.com/pingcap/ng-monitoring/database/docdb"
	"go.uber.org/zap"
)

const (
	continuousProfilingModule = "continuous_profiling"
)

func LoadConfigFromStorage(ctx context.Context, db docdb.DocDB) error {
	cfgMap, err := db.LoadConfig(ctx)
	if err != nil {
		return err
	}
	UpdateGlobalConfig(func(curCfg Config) (res Config) {
		res = curCfg
		for module, cfgStr := range cfgMap {
			switch module {
			case continuousProfilingModule:
				var newCfg ContinueProfilingConfig
				if err = json.NewDecoder(bytes.NewReader([]byte(cfgStr))).Decode(&newCfg); err != nil {
					return
				}
				if newCfg.Valid() {
					res.ContinueProfiling = newCfg
					log.Info("loaded config", zap.String("module", module))
				} else {
					log.Warn("invalid persisted profiling configuration")
				}
			default:
				err = fmt.Errorf("unknown stored module")
				return
			}
		}
		return
	})
	return err
}

func saveConfigIntoStorage(db docdb.DocDB) error {
	cfg := GetGlobalConfig()
	continuousProfilingCfg := cfg.ContinueProfiling
	data, err := json.Marshal(continuousProfilingCfg)
	if err != nil {
		return err
	}
	return db.SaveConfig(context.Background(), map[string]string{
		continuousProfilingModule: string(data),
	})
}
