package topology

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"sync"
	"time"
)

const (
	dashboardAuthRotationInterval = 24 * time.Hour
	dashboardAuthGracePeriod      = 5 * time.Minute
)

// dashboardAuthTokens is shared by topology publication and HTTP authentication.
// The topology keeper is its only writer; HTTP requests validate snapshots under
// the same lock instead of capturing the startup token.
type dashboardAuthTokens struct {
	mu            sync.RWMutex
	current       string
	pending       string
	previous      string
	rotateAt      time.Time
	previousUntil time.Time
}

func newDashboardAuthTokens(token string, now time.Time) *dashboardAuthTokens {
	return &dashboardAuthTokens{current: token, rotateAt: now.Add(dashboardAuthRotationInterval)}
}

func newDashboardAuthToken() (string, error) {
	data := make([]byte, 32)
	if _, err := rand.Read(data); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func (t *dashboardAuthTokens) currentToken() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.current
}

func (t *dashboardAuthTokens) rotationDue(now time.Time) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.pending != "" || !now.Before(t.rotateAt)
}

func (t *dashboardAuthTokens) tokenForPublication(now time.Time) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pending != "" {
		// A failed write may have committed before its acknowledgment was lost.
		// Keep accepting and retrying the same candidate until publication succeeds.
		return t.pending, nil
	}
	if now.Before(t.rotateAt) {
		return t.current, nil
	}
	token, err := newDashboardAuthToken()
	if err != nil {
		return "", err
	}
	// Accept the candidate before publishing it, so readers of the committed
	// etcd value can authenticate even before the publisher gets the response.
	t.pending = token
	return token, nil
}

func (t *dashboardAuthTokens) published(token string, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pending != "" && token == t.pending {
		t.previous = t.current
		t.previousUntil = now.Add(dashboardAuthGracePeriod)
		t.current = t.pending
		t.pending = ""
		t.rotateAt = now.Add(dashboardAuthRotationInterval)
	}
	// Republishing the current token after a topology-session change must not
	// renew the previous token's grace period.
}

func (t *dashboardAuthTokens) valid(token string, now time.Time) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	match := matchDashboardAuthToken(token, t.current) | matchDashboardAuthToken(token, t.pending)
	if now.Before(t.previousUntil) {
		match |= matchDashboardAuthToken(token, t.previous)
	}
	return match == 1
}

func matchDashboardAuthToken(provided, expected string) int {
	if expected == "" {
		return 0
	}
	return subtle.ConstantTimeCompare([]byte(provided), []byte(expected))
}
