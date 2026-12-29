package http

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNoManagementByExtraRoutes(t *testing.T) {
	for _, value := range []string{"*", "GET /snapshot/list", "POST /api/v1/admin/tsdb/delete_series", "POST /prometheus/api/v1/admin/tsdb/delete_series"} {
		file := filepath.Join(t.TempDir(), "vm.toml")
		require.NoError(t, os.WriteFile(file, []byte(`routes=["`+value+`"]`), 0600))
		_, err := LoadVictoriaMetricsAllowlist(file)
		require.Error(t, err)
	}
}
