package http

import (
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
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
		{"POST", "/influx/write", 204},
		{"POST", "/influx/api/v2/write", 204},
		{"POST", "/opentelemetry/api/v1/push", 204},
		{"POST", "/datadog/api/v1/series", 204},
		{"POST", "/newrelic/infra/v2/metrics/events/bulk", 204},
		{"POST", "/api/v1/import/prometheus/metrics/job/demo", 204},
		{"PUT", "/prometheus/api/v1/import/prometheus/metrics/job/demo/instance/test", 204},
		{"PUT", "/api/v1/import/prometheus/metrics/job@base64/YS9i", 204},
		{"GET", "/ready", 204},
		{"GET", "/influx/health", 204},
		{"GET", "/influx/query", 204},
		{"GET", "/targets", 204},
		{"GET", "/api/v1/targets", 204},
		{"GET", "/vmui/", 200},
		{"GET", "/vmui/static/app.js", 200},
		{"GET", "/metrics/find", 200},
		{"GET", "/graphite/render", 200},
		{"POST", "/api/v1/status/tsdb", 200},
		{"POST", "/prometheus/federate", 200},
		{"POST", "/api/v1/label/__name__/values", 200},
		{"GET", "/prometheus/api/v1/export", 200},
		{"GET", "/snapshot/list", 404},
		{"POST", "/prometheus/api/v1/admin/tsdb/delete_series", 404},
		{"POST", "/internal/force_merge", 404},
		{"GET", "/internal/resetRollupResultCache", 404},
		{"POST", "/-/reload", 404},
		{"GET", "/prometheus/api/v1/status/config", 404},
		{"GET", "/target_response", 404},
		{"POST", "/graphite/tags/delSeries", 404},
		{"GET", "/api/v1/admin/status/metric_names_stats/reset", 404},
		{"POST", "/vmalert/api/v1/alerts", 404},
		{"GET", "/unknown", 404},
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
			assert.Equal(t, want, performRequest(router, tc.method, tc.path).Code, "%s %s %+v", tc.method, tc.path, allow)
		}
	}
}
