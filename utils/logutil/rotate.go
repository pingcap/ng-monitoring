package logutil

import (
	"fmt"
	"os"

	"github.com/pingcap/log"
	"gopkg.in/natefinch/lumberjack.v2"
)

const defaultMaxSizeMB = 300

func NewRotateWriter(cfg log.FileLogConfig) (*lumberjack.Logger, error) {
	if cfg.Filename == "" {
		return nil, fmt.Errorf("unexpected empty log filename")
	}
	if cfg.MaxSize == 0 {
		cfg.MaxSize = defaultMaxSizeMB
	}
	if err := PrepareLogFile(cfg.Filename); err != nil {
		return nil, err
	}
	return &lumberjack.Logger{
		Filename:   cfg.Filename,
		MaxSize:    cfg.MaxSize,
		MaxBackups: cfg.MaxBackups,
		MaxAge:     cfg.MaxDays,
		LocalTime:  true,
	}, nil
}

// PrepareLogFile preserves the mode of existing files on upgrade.
func PrepareLogFile(filename string) error {
	f, err := os.OpenFile(filename, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	return f.Close()
}
