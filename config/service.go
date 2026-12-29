package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"

	"github.com/pingcap/ng-monitoring/database/docdb"

	"github.com/gin-gonic/gin"
)

func HTTPService(g, write *gin.RouterGroup, docDB docdb.DocDB) {
	g.GET("", handleGetConfig(docDB))
	write.POST("", handlePostConfig(docDB))
}

func handleGetConfig(docDB docdb.DocDB) gin.HandlerFunc {
	return func(c *gin.Context) {
		cfg := GetGlobalConfig()
		c.JSON(http.StatusOK, cfg)
	}
}

func handlePostConfig(docDB docdb.DocDB) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set("ngm.config.result", "rejected")
		err := handleModifyConfig(c, docDB)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{
				"status":  "error",
				"message": err.Error(),
			})
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"status": "ok",
		})
	}
}

func handleModifyConfig(c *gin.Context, docDB docdb.DocDB) error {
	var reqNested map[string]interface{}
	decoder := json.NewDecoder(c.Request.Body)
	if err := decoder.Decode(&reqNested); err != nil {
		return err
	}
	if len(reqNested) != 1 || decoder.Decode(new(any)) != io.EOF {
		return fmt.Errorf("expected one configuration module")
	}
	for k, v := range reqNested {
		switch k {
		case "continuous_profiling":
			m, ok := v.(map[string]interface{})
			if !ok {
				return fmt.Errorf("%v config value is invalid: %v", k, v)
			}
			fields := make([]string, 0, len(m))
			for key := range m {
				switch key {
				case "enable", "profile_seconds", "interval_seconds", "timeout_seconds", "data_retention_seconds":
					if m[key] == nil {
						return fmt.Errorf("missing value for %s", key)
					}
				default:
					return fmt.Errorf("unknown config field")
				}
				fields = append(fields, key)
			}
			sort.Strings(fields)
			c.Set("ngm.config.fields", fields)
			err := handleContinueProfilingConfigModify(m, docDB, c)
			if err != nil {
				return err
			}
		default:
			return fmt.Errorf("config %v not support modify or unknow", k)
		}
	}
	return nil
}

// Serialize only profiling writers through the save. Config readers and
// unrelated updates never wait for disk I/O on the global config mutex.
var profilingWriteMu sync.Mutex

func handleContinueProfilingConfigModify(reqNested map[string]interface{}, docDB docdb.DocDB, c *gin.Context) (err error) {
	profilingWriteMu.Lock()
	defer profilingWriteMu.Unlock()
	if err := c.Request.Context().Err(); err != nil {
		return err
	}

	var newCfg ContinueProfilingConfig
	UpdateGlobalConfig(func(curCfg Config) (res Config) {
		res = curCfg
		var current []byte
		current, err = json.Marshal(curCfg.ContinueProfiling)
		if err != nil {
			return
		}

		var currentNested map[string]interface{}
		if err = json.NewDecoder(bytes.NewReader(current)).Decode(&currentNested); err != nil {
			return
		}

		for k, newValue := range reqNested {
			oldValue, ok := currentNested[k]
			if !ok {
				err = fmt.Errorf("unknown config `%v`", k)
				return
			}
			if oldValue == newValue {
				continue
			}
			currentNested[k] = newValue

		}

		var data []byte
		data, err = json.Marshal(currentNested)
		if err != nil {
			return
		}
		err = json.NewDecoder(bytes.NewReader(data)).Decode(&newCfg)
		if err != nil {
			return
		}

		if !newCfg.Valid() {
			err = fmt.Errorf("new config is invalid: %v", string(data))
			return
		}
		res.ContinueProfiling = newCfg
		return
	})

	if err != nil {
		return err
	}

	// After publication, a client disconnect must not cancel persistence.
	c.Set("ngm.config.result", "published_save_unknown")
	if err := saveConfigIntoStorage(docDB, newCfg); err != nil {
		c.Set("ngm.config.result", "published_save_failed")
		return err
	}
	c.Set("ngm.config.result", "published_saved")
	return nil
}
