package logutil

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pingcap/log"
	"github.com/stretchr/testify/require"
)

func TestNewRotateWriter(t *testing.T) {
	logFile := filepath.Join(t.TempDir(), "test.log")
	writer, err := NewRotateWriter(log.FileLogConfig{
		Filename:   logFile,
		MaxSize:    10,
		MaxDays:    7,
		MaxBackups: 3,
	})
	require.NoError(t, err)
	require.Equal(t, logFile, writer.Filename)
	require.Equal(t, 10, writer.MaxSize)
	require.Equal(t, 7, writer.MaxAge)
	require.Equal(t, 3, writer.MaxBackups)

	info, err := os.Stat(logFile)
	require.NoError(t, err)
	require.False(t, info.IsDir())
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	_, err = writer.Write([]byte("entry"))
	require.NoError(t, err)
	require.NoError(t, writer.Rotate())
	entries, err := os.ReadDir(filepath.Dir(logFile))
	require.NoError(t, err)
	require.Len(t, entries, 2)
	for _, file := range entries {
		st, err := file.Info()
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0600), st.Mode().Perm())
	}
	require.NoError(t, writer.Close())
}

func TestNewRotateWriterFailsFast(t *testing.T) {
	_, err := NewRotateWriter(log.FileLogConfig{
		Filename: filepath.Join(t.TempDir(), "missing-dir", "test.log"),
	})
	require.Error(t, err)
}
