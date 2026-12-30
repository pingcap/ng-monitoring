package http

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vminsert"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect"
	"github.com/gin-gonic/gin"
	"github.com/pingcap/log"
)

type victoriaMetricsRequestHandler func(http.ResponseWriter, *http.Request) bool

type VictoriaMetricsRoute struct {
	Method string
	Path   string
}

type VictoriaMetricsAllowlist struct {
	AllowAll bool
	Routes   []VictoriaMetricsRoute
}

type victoriaMetricsAllowlistFile struct {
	Routes []string `toml:"routes"`
}

var victoriaMetricsGetAndPostPaths = []string{
	"/api/v1/query",
	"/api/v1/query_range",
	"/api/v1/series",
	"/api/v1/labels",
	"/api/v1/query_exemplars",
}

var victoriaMetricsGetPaths = []string{
	"/api/v1/label/:name/values",
	"/api/v1/metadata",
	"/api/v1/rules",
	"/api/v1/alerts",
	"/api/v1/status/buildinfo",
	"/api/v1/status/tsdb",
	"/federate",
}

var supportedHTTPMethods = map[string]struct{}{
	http.MethodConnect: {},
	http.MethodDelete:  {},
	http.MethodGet:     {},
	http.MethodHead:    {},
	http.MethodOptions: {},
	http.MethodPatch:   {},
	http.MethodPost:    {},
	http.MethodPut:     {},
	http.MethodTrace:   {},
}

// Match the local allowlist before resolving VM aliases. Delegate data-only
// protocol families to VM. Shared namespaces also contain admin operations,
// so only forward specific data paths there. Never fall back to vmstorage.
func extraRoute(r VictoriaMetricsRoute) (useInsert, ok bool) {
	read := r.Method == http.MethodGet || r.Method == http.MethodHead
	post := r.Method == http.MethodPost
	path := r.Path
	group, rest, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	if group == "prometheus" || group == "graphite" {
		path = strings.TrimPrefix(path, "/"+group)
		group, _, _ = strings.Cut(rest, "/")
	}
	switch path {
	case "/write", "/api/v2/write", "/api/v1/push", "/api/v1/import", "/api/v1/import/native", "/api/v1/import/prometheus", "/api/v1/import/csv":
		return true, post
	case "/ready", "/targets", "/api/v1/targets", "/influx/health", "/datadog/api/v1/validate", "/datadog/api/v1/validate/":
		return true, read
	case "/query", "/influx/query", "/newrelic":
		return true, read || post
	case "/api/v1/export", "/api/v1/export/csv", "/api/v1/export/native", "/api/v1/series/count",
		"/api/v1/status/active_queries", "/api/v1/status/top_queries", "/api/v1/status/tsdb", "/federate":
		return false, read || post
	}
	switch group {
	case "influx", "opentelemetry", "datadog", "newrelic":
		return true, post
	case "static":
		return true, read
	case "vmui", "graph", "functions":
		return false, read
	case "metrics", "render":
		return false, read || post
	}
	if labels, found := strings.CutPrefix(path, "/api/v1/import/prometheus/metrics/"); found {
		key, job, _ := strings.Cut(labels, "/")
		validJob := (key == "job" || key == "job@base64") && job != "" && job[0] != '/'
		return true, validJob && (post || r.Method == http.MethodPut)
	}
	if rest, found := strings.CutPrefix(path, "/api/v1/label/"); found {
		name, suffix, _ := strings.Cut(rest, "/")
		return false, (read || post) && name != "" && suffix == "values"
	}
	return false, false
}

func LoadVictoriaMetricsAllowlist(fileName string) (VictoriaMetricsAllowlist, error) {
	if fileName == "" {
		return VictoriaMetricsAllowlist{}, nil
	}

	var file victoriaMetricsAllowlistFile
	metadata, err := toml.DecodeFile(fileName, &file)
	if err != nil {
		return VictoriaMetricsAllowlist{}, fmt.Errorf("decode %q: %w", fileName, err)
	}
	if undecoded := metadata.Undecoded(); len(undecoded) > 0 {
		return VictoriaMetricsAllowlist{}, fmt.Errorf("decode %q: unknown field %q", fileName, undecoded[0].String())
	}

	allowlist := VictoriaMetricsAllowlist{}
	seen := make(map[VictoriaMetricsRoute]struct{}, len(file.Routes))
	for i, entry := range file.Routes {
		entry = strings.TrimSpace(entry)
		if entry == "*" {
			allowlist.AllowAll = true
			continue
		}

		fields := strings.Fields(entry)
		if len(fields) != 2 {
			return VictoriaMetricsAllowlist{}, fmt.Errorf("invalid route %d %q: expected METHOD PATH or *", i, entry)
		}
		method := strings.ToUpper(fields[0])
		if _, ok := supportedHTTPMethods[method]; !ok {
			return VictoriaMetricsAllowlist{}, fmt.Errorf("invalid route %d %q: unsupported HTTP method %q", i, entry, fields[0])
		}
		routePath := fields[1]
		if !strings.HasPrefix(routePath, "/") || strings.ContainsAny(routePath, "?#") {
			return VictoriaMetricsAllowlist{}, fmt.Errorf("invalid route %d %q: path must be absolute and cannot contain a query or fragment", i, entry)
		}
		if strings.ContainsAny(routePath, ":*") {
			return VictoriaMetricsAllowlist{}, fmt.Errorf("invalid route %d %q: only exact paths are supported", i, entry)
		}

		route := VictoriaMetricsRoute{Method: method, Path: routePath}
		if _, ok := seen[route]; ok {
			continue
		}
		seen[route] = struct{}{}
		allowlist.Routes = append(allowlist.Routes, route)
	}

	return allowlist, nil
}

// registerVictoriaMetricsRoutes exposes the built-in Prometheus-compatible API
// plus supported data routes from the optional allowlist. Even a wildcard
// must never forward requests to embedded storage administration.
func registerVictoriaMetricsRoutes(router *gin.Engine, allowlist VictoriaMetricsAllowlist) {
	registerVictoriaMetricsRoutesWithHandlers(
		router,
		allowlist,
		handleVictoriaMetricsInsert,
		handleVictoriaMetricsSelect,
	)
}

func registerVictoriaMetricsRoutesWithHandlers(
	router *gin.Engine,
	allowlist VictoriaMetricsAllowlist,
	insertHandler, selectHandler gin.HandlerFunc,
) {
	for _, prefix := range []string{"", "/prometheus"} {
		router.Handle(http.MethodPost, prefix+"/api/v1/write", insertHandler)
		for _, routePath := range victoriaMetricsGetAndPostPaths {
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				router.Handle(method, prefix+routePath, selectHandler)
			}
		}
		for _, routePath := range victoriaMetricsGetPaths {
			router.Handle(http.MethodGet, prefix+routePath, selectHandler)
		}
	}

	if len(allowlist.Routes) == 0 && !allowlist.AllowAll {
		return
	}

	if allowlist.AllowAll {
		log.Warn("VictoriaMetrics wildcard now enables only supported data APIs")
	}

	additionalRoutes := make(map[VictoriaMetricsRoute]struct{}, len(allowlist.Routes))
	for _, route := range allowlist.Routes {
		additionalRoutes[route] = struct{}{}
	}
	router.NoRoute(func(c *gin.Context) {
		route := VictoriaMetricsRoute{Method: c.Request.Method, Path: c.Request.URL.Path}
		if _, ok := additionalRoutes[route]; allowlist.AllowAll || ok {
			useInsert, allowed := extraRoute(route)
			if !allowed {
				c.String(http.StatusNotFound, "404 page not found")
				return
			}
			// Gin initializes NoRoute responses with a 404 status before invoking
			// this handler. Reset it so VictoriaMetrics can set the final status.
			c.Writer.WriteHeader(http.StatusOK)
			if useInsert {
				insertHandler(c)
			} else {
				selectHandler(c)
			}
			return
		}
		c.String(http.StatusNotFound, "404 page not found")
	})
}

func handleVictoriaMetricsInsert(c *gin.Context) {
	handleVictoriaMetricsRequest(c, vminsert.RequestHandler)
}

func handleVictoriaMetricsSelect(c *gin.Context) {
	handleVictoriaMetricsRequest(c, vmselect.RequestHandler)
}

func handleVictoriaMetricsRequest(c *gin.Context, handler victoriaMetricsRequestHandler) {
	if !handler(c.Writer, c.Request) {
		c.String(http.StatusNotFound, "404 page not found")
	}
}
