package http

import (
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestVMExtensionsOnlyExposeData(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		want         int // The insert stub returns 204, the select stub returns 200.
	}{
		{"POST", "/api/v1/import", 204},
		{"POST", "/api/v1/push", 204},
		{"POST", "/write", 204},
		{"POST", "/api/v2/write", 204},
		{"POST", "/opentelemetry/v1/metrics", 204},
		{"POST", "/api/v1/import/prometheus/metrics/job/demo", 204},
		{"PUT", "/prometheus/api/v1/import/prometheus/metrics/job/demo/instance/test", 204},
		{"GET", "/api/v1/targets", 204},
		{"POST", "/api/v1/label/__name__/values", 200},
		{"GET", "/prometheus/api/v1/export", 200},
		{"GET", "/snapshot/list", 404},
		{"POST", "/prometheus/api/v1/admin/tsdb/delete_series", 404},
		{"POST", "/internal/force_merge", 404},
		{"GET", "/write", 404},
		{"DELETE", "/api/v1/import/prometheus/metrics/job/demo", 404},
		{"POST", "/api/v1/label/a/b/values", 404},
	} {
		route := VictoriaMetricsRoute{Method: tc.method, Path: tc.path}
		for _, allow := range []VictoriaMetricsAllowlist{{}, {Routes: []VictoriaMetricsRoute{route}}, {AllowAll: true}} {
			router := gin.New()
			registerVictoriaMetricsRoutesWithHandlers(router, allow, successHandler, writeOnlyHandler)
			want := tc.want
			if !allow.AllowAll && len(allow.Routes) == 0 {
				want = http.StatusNotFound
			}
			require.Equal(t, want, performRequest(router, tc.method, tc.path).Code, "%s %s %+v", tc.method, tc.path, allow)
		}
	}
}
