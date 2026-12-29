package http

import (
	"net/http"
	"regexp"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/log"
	"go.uber.org/zap"
)

const actorHeader = "X-Ngm-Actor"
const requestHeader = "X-Ngm-Request-Id"

var auditID = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,160}$`)

func clientName(r *http.Request) (string, bool) {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
		return "", false
	}
	return r.TLS.VerifiedChains[0][0].Subject.CommonName, true
}

// Only the configured management client can assert an authenticated actor.
// Neither a client-supplied header nor a generic cluster certificate suffices.
func requireClient(expected string, management bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		name, verified := clientName(c.Request)
		var actor, id, decision string
		var completed bool
		if management {
			decision = "denied"
			c.Set("ngm.config.result", "denied")
			defer func() {
				// The outer recovery handler has not yet sent its 500.
				interrupted := decision == "allowed" && !completed
				status := c.Writer.Status()
				if interrupted && !c.Writer.Written() {
					status = http.StatusInternalServerError
				}
				fields, _ := c.Get("ngm.config.fields")
				log.Info("ngm management", zap.String("client", name), zap.String("actor", actor),
					zap.String("request_id", id), zap.String("route", c.FullPath()), zap.String("method", c.Request.Method),
					zap.String("decision", decision), zap.Int("status", status), zap.Bool("interrupted", interrupted), zap.String("result", c.GetString("ngm.config.result")), zap.Any("fields", fields))
			}()
		}
		if !verified {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		if expected == "" || name != expected {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		if management && c.Request.Method == http.MethodPost && c.FullPath() == "/config" {
			a, r := c.GetHeader(actorHeader), c.GetHeader(requestHeader)
			if len(c.Request.Header.Values(actorHeader)) != 1 || len(c.Request.Header.Values(requestHeader)) != 1 || !auditID.MatchString(a) || !auditID.MatchString(r) {
				c.AbortWithStatus(http.StatusForbidden)
				return
			}
			actor, id = a, r
			c.Set(requestHeader, id)
			if c.ContentType() != "application/json" {
				c.AbortWithStatus(http.StatusUnsupportedMediaType)
				return
			}
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 64<<10)
		}
		if management {
			decision = "allowed"
			c.Set("ngm.config.result", "authorized")
		}
		c.Next()
		completed = true
	}
}
