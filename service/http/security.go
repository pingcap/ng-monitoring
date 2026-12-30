package http

import (
	"bytes"
	"context"
	"crypto/subtle"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// ConfigGrantConsumer returns the user asserted by Dashboard, or an empty
// actor if the grant was never issued, expired or has already been used.
type ConfigGrantConsumer func(context.Context, string, string, []byte) (string, error)

const requestHeader = "X-Ngm-Request-Id"

var auditID = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,160}$`)

// Keep privileged events at INFO even when the application filters ordinary
// INFO logs. Reuse the configured sink without changing the global log level.
func logAdminAudit(message string, fields ...zap.Field) {
	logger := log.L()
	entry := logger.Check(zap.InfoLevel, message)
	if entry == nil {
		entry = entry.AddCore(zapcore.Entry{Time: time.Now(), Level: zap.InfoLevel, Message: message}, logger.Core())
		entry.ErrorOutput = zapcore.AddSync(os.Stderr)
	}
	entry.Write(fields...)
}

func requireConfigWrite(validate func(string) bool, consume ConfigGrantConsumer) gin.HandlerFunc {
	return func(c *gin.Context) {
		var id, actor string
		completed := false
		c.Set("ngm.config.result", "denied")
		defer func() {
			status := c.Writer.Status()
			if !completed && !c.Writer.Written() && status == http.StatusOK {
				status = http.StatusInternalServerError
			}
			fields, _ := c.Get("ngm.config.fields")
			logAdminAudit("ngm configuration write", zap.String("actor", actor), zap.String("request_id", id),
				zap.Int("status", status), zap.String("result", c.GetString("ngm.config.result")),
				zap.Any("fields", fields), zap.Bool("interrupted", actor != "" && !completed))
		}()
		token := c.GetHeader(DashboardAuthHeader)
		if token == "" || validate == nil || len(c.Request.Header.Values(DashboardAuthHeader)) != 1 || !validate(token) {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		if len(c.Request.Header.Values(requestHeader)) != 1 || !auditID.MatchString(c.GetHeader(requestHeader)) {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"message": "use a Dashboard with configuration write support"})
			return
		}
		id = c.GetHeader(requestHeader)
		if !strings.EqualFold(c.ContentType(), "application/json") {
			c.AbortWithStatus(http.StatusUnsupportedMediaType)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 64<<10))
		if err != nil {
			c.AbortWithStatus(http.StatusRequestEntityTooLarge)
			return
		}
		if consume == nil {
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		subject, err := consume(c.Request.Context(), token, id, body)
		if err != nil {
			c.Set("ngm.config.result", "authorization_unavailable")
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		if !auditID.MatchString(subject) {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		actor = subject
		c.Request.Body = io.NopCloser(bytes.NewReader(body))
		c.Next()
		completed = true
	}
}

// Check the immediate peer. Forwarded addresses cannot authorize diagnostics.
func requireLocalDiagnostic(path string) gin.HandlerFunc {
	data, err := os.ReadFile(path)
	secret := bytes.TrimSpace(data)
	if err != nil || len(secret) < 32 {
		log.Warn("NGM diagnostics disabled: http.pprof-token-file is unreadable or contains fewer than 32 bytes")
	}
	return func(c *gin.Context) {
		host, _, _ := net.SplitHostPort(c.Request.RemoteAddr)
		token, bearer := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
		allowed := err == nil && len(secret) >= 32 && net.ParseIP(host).IsLoopback() &&
			bearer && subtle.ConstantTimeCompare([]byte(token), secret) == 1
		logAdminAudit("NGM diagnostic access", zap.String("route", c.FullPath()), zap.Bool("allowed", allowed), zap.String("peer", host))
		if !allowed {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		c.Next()
	}
}
