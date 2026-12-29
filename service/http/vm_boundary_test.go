package http

import (
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestVMExtensionsOnlyExposeData(t *testing.T) {
	for _, wildcard := range []bool{false, true} {
		router := gin.New()
		routes := []VictoriaMetricsRoute{{http.MethodGet, "/snapshot/list"}, {http.MethodPost, "/prometheus/api/v1/admin/tsdb/delete_series"}, {http.MethodPost, "/api/v1/import"}}
		registerVictoriaMetricsRoutesWithHandlers(router, VictoriaMetricsAllowlist{AllowAll: wildcard, Routes: routes}, successHandler, writeOnlyHandler)
		for _, route := range routes[:2] {
			require.Equal(t, http.StatusNotFound, performRequest(router, route.Method, route.Path).Code)
		}
		require.Equal(t, http.StatusNoContent, performRequest(router, "POST", "/api/v1/import").Code)
		if wildcard {
			require.Equal(t, http.StatusOK, performRequest(router, "GET", "/prometheus/api/v1/export").Code)
			require.Equal(t, http.StatusNotFound, performRequest(router, "POST", "/internal/force_merge").Code)
		}
	}
}
