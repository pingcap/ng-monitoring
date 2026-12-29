package http

import (
	"context"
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

func ServeHTTP(cfg *config.Config, listener net.Listener, docDB docdb.DocDB, vmAllowlist VictoriaMetricsAllowlist) func() {
	l := &cfg.Log
	gin.SetMode(gin.ReleaseMode)
	ng := gin.New()

	var closer io.Closer
	accessLog := io.Writer(os.Stdout)
	if l.Path != "" {
		logFileName := path.Join(l.Path, "service.log")
		rotateWriter, err := logutil.NewRotateWriter(l.FileLogConfig(logFileName))
		if err != nil {
			log.Fatal("Failed to open the log file", zap.String("filename", logFileName))
		}
		accessLog = rotateWriter
		closer = rotateWriter
	}
	ng.Use(gin.LoggerWithConfig(gin.LoggerConfig{Output: accessLog, Formatter: func(p gin.LogFormatterParams) string {
		// Queries may contain SQL or download credentials.
		return fmt.Sprintf("%s %s %s %d %s\n", p.TimeStamp.UTC().Format(time.RFC3339), p.Method, p.Request.URL.EscapedPath(), p.StatusCode, p.Latency)
	}}))
	// Gin's default panic dump can contain the request or raw panic value.
	ng.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, cause any) {
		log.Error("NGM handler panic", zap.String("type", fmt.Sprintf("%T", cause)),
			zap.String("method", c.Request.Method), zap.String("route", c.FullPath()),
			zap.String("request_id", c.GetString(requestHeader)))
		c.AbortWithStatus(http.StatusInternalServerError)
	}))
	registerRoutes(ng, cfg.HTTP.TLS, docDB, vmAllowlist)
	server := &http.Server{
		Handler:           ng,
		ReadHeaderTimeout: 5 * time.Second,
	}
	// Finish route and log setup before the caller advertises this listener.
	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Fatal("failed to serve HTTPS", zap.Error(err))
		}
	}()
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			log.Warn("draining HTTPS", zap.Error(err))
			_ = server.Close()
		}
		if closer != nil {
			if err := closer.Close(); err != nil {
				log.Warn("closing HTTP access log", zap.Error(err))
			}
		}
	}
}

func registerRoutes(ng *gin.Engine, roles config.ServerTLS, db docdb.DocDB, vm VictoriaMetricsAllowlist) {
	ng.GET("/health", func(c *gin.Context) { c.JSON(http.StatusOK, Status{Health: true}) })
	read := ng.Group("", requireClient(roles.Reader, false))
	write := ng.Group("", requireClient(roles.Writer, true))
	config.HTTPService(read.Group("/config"), write.Group("/config"), db)
	topsql.HTTPService(read.Group("/topsql"))
	conprofhttp.HTTPService(read.Group("/continuous_profiling"))
	if roles.Diagnostic != "" {
		pprof.RouteRegister(ng.Group("", requireClient(roles.Diagnostic, true)))
	}
	// Only subsequently registered monitoring routes use this credential.
	ng.Use(requireClient(roles.Monitor, false))
	ng.Any("/metrics", gin.WrapH(promhttp.Handler()))
	registerVictoriaMetricsRoutes(ng, vm)
}

type Status struct {
	Health bool `json:"health"`
}
