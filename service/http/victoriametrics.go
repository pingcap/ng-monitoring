package http

import (
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vminsert"
	"github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect"

	"github.com/gin-gonic/gin"
)

type victoriaMetricsRequestHandler func(http.ResponseWriter, *http.Request) bool

type VictoriaMetricsRoute struct {
	Method string
	Path   string
}

type VictoriaMetricsAllowlist struct {
	Routes []VictoriaMetricsRoute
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

// Route optional data APIs directly to their owner. Never dispatch to
// embedded storage administration, even for a locally supplied allowlist.
func extraRoute(r VictoriaMetricsRoute) (write, ok bool) {
	path := strings.TrimPrefix(r.Path, "/prometheus")
	switch path {
	case "/api/v1/import", "/api/v1/import/native", "/api/v1/import/prometheus", "/api/v1/import/csv":
		return true, r.Method == http.MethodPost
	case "/api/v1/export", "/api/v1/export/csv", "/api/v1/export/native", "/api/v1/series/count", "/api/v1/status/active_queries", "/api/v1/status/top_queries":
		return false, r.Method == http.MethodPost || r.Method == http.MethodGet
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
		fields := strings.Fields(entry)
		if len(fields) != 2 {
			return VictoriaMetricsAllowlist{}, fmt.Errorf("invalid VM route %d: expected explicit METHOD PATH", i)
		}
		route := VictoriaMetricsRoute{Method: strings.ToUpper(fields[0]), Path: fields[1]}
		path := strings.TrimPrefix(route.Path, "/prometheus")
		if (route.Method == http.MethodPost && path == "/api/v1/write") ||
			(route.Method == http.MethodGet && slices.Contains(victoriaMetricsGetPaths, path)) ||
			((route.Method == http.MethodGet || route.Method == http.MethodPost) && slices.Contains(victoriaMetricsGetAndPostPaths, path)) {
			continue // Already registered.
		}
		if _, ok := extraRoute(route); !ok {
			return VictoriaMetricsAllowlist{}, fmt.Errorf("VM route %d is not an approved data API", i)
		}
		if _, ok := seen[route]; ok {
			continue
		}
		seen[route] = struct{}{}
		allowlist.Routes = append(allowlist.Routes, route)
	}

	return allowlist, nil
}

// registerVictoriaMetricsRoutes exposes the built-in Prometheus-compatible API
// plus exact routes from the optional local allowlist. Unknown paths remain 404
// and wildcard or administrative entries are rejected at startup.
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

	for _, route := range allowlist.Routes {
		write, ok := extraRoute(route)
		if !ok {
			continue
		}
		handler := selectHandler
		if write {
			handler = insertHandler
		}
		router.Handle(route.Method, route.Path, handler)
	}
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
