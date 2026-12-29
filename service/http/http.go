package http

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"time"

	conprofhttp "github.com/pingcap/ng-monitoring/component/conprof/http"
	"github.com/pingcap/ng-monitoring/component/topsql"
	"github.com/pingcap/ng-monitoring/config"
	"github.com/pingcap/ng-monitoring/database/docdb"
	"github.com/pingcap/ng-monitoring/utils/logutil"

	"github.com/gin-contrib/pprof"
	"github.com/gin-gonic/gin"
	"github.com/pingcap/log"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

var (
	httpServer *http.Server = nil
)

const DashboardAuthHeader = "X-Ng-Monitoring-Dashboard-Token"

func ServeHTTP(cfg *config.Config, listener net.Listener, docDB docdb.DocDB, vmAllowlist VictoriaMetricsAllowlist, validateDashboardToken func(string) bool, consume ConfigGrantConsumer) {
	l := &cfg.Log
	gin.SetMode(gin.ReleaseMode)
	ng := gin.New()

	var err error
	accessLog := io.Writer(os.Stdout)
	if l.Path != "" {
		logFileName := path.Join(l.Path, "service.log")
		rotateWriter, err := logutil.NewRotateWriter(l.FileLogConfig(logFileName))
		if err != nil {
			log.Fatal("Failed to open the log file", zap.String("filename", logFileName))
		}
		accessLog = rotateWriter
		defer func() {
			if err := rotateWriter.Close(); err != nil {
				log.Warn("failed to close http access log writer", zap.Error(err))
			}
		}()
	}
	ng.Use(gin.LoggerWithConfig(gin.LoggerConfig{Output: accessLog, Formatter: func(p gin.LogFormatterParams) string {
		return fmt.Sprintf("%s %s %s %d %s\n", p.TimeStamp.UTC().Format(time.RFC3339), p.Method, p.Request.URL.EscapedPath(), p.StatusCode, p.Latency)
	}}))
	ng.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, cause any) {
		log.Error("NGM handler panic", zap.String("type", fmt.Sprintf("%T", cause)), zap.String("route", c.FullPath()))
		c.AbortWithStatus(http.StatusInternalServerError)
	}))
	registerRoutes(ng, docDB, vmAllowlist, validateDashboardToken, consume, cfg.HTTP.PProfTokenFile)
	httpServer = &http.Server{
		Handler:           ng,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err = httpServer.Serve(listener); err != nil && err != http.ErrServerClosed {
		log.Warn("failed to serve http service", zap.Error(err))
	}
}

func registerRoutes(ng *gin.Engine, docDB docdb.DocDB, vmAllowlist VictoriaMetricsAllowlist, validateDashboardToken func(string) bool, consume ConfigGrantConsumer, pprofTokenFile string) {
	ng.Handle(http.MethodGet, "/health", func(g *gin.Context) {
		g.JSON(http.StatusOK, Status{Health: true})
	})

	// The rotating topology token alone grants read access only.
	dashboardOnly := ng.Group("")
	dashboardOnly.Use(requireDashboardAuth(validateDashboardToken))
	configGroup := dashboardOnly.Group("/config")
	config.HTTPService(configGroup, ng.Group("/config", requireConfigWrite(validateDashboardToken, consume)), docDB)
	topSQLGroup := dashboardOnly.Group("/topsql")
	topsql.HTTPService(topSQLGroup)
	if pprofTokenFile != "" {
		pprof.RouteRegister(ng.Group("", requireLocalDiagnostic(pprofTokenFile)))
	}

	continuousProfilingGroup := dashboardOnly.Group("/continuous_profiling")
	conprofhttp.HTTPService(continuousProfilingGroup)

	promHandler := promhttp.Handler()
	promGroup := ng.Group("/metrics")
	promGroup.Any("", func(c *gin.Context) {
		promHandler.ServeHTTP(c.Writer, c.Request)
	})
	registerVictoriaMetricsRoutes(ng, vmAllowlist)
}

func requireDashboardAuth(validateToken func(string) bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		providedToken := c.GetHeader(DashboardAuthHeader)
		if providedToken == "" || validateToken == nil || !validateToken(providedToken) {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
				"status":  "error",
				"message": "dashboard authentication required",
			})
			return
		}
		c.Next()
	}
}

type Status struct {
	Health bool `json:"health"`
}

func StopHTTP() {
	if httpServer == nil {
		return
	}

	log.Info("shutting down http server")
	_ = httpServer.Close()
	log.Info("http server is down")
}
