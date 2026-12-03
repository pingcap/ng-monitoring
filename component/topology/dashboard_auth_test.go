package topology

import (
	"encoding/base64"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDashboardAuthRotationGrace(t *testing.T) {
	now := time.Unix(1800000000, 0)
	tokens := newDashboardAuthTokens("initial-token", now)
	require.False(t, tokens.rotationDue(now.Add(dashboardAuthRotationInterval-time.Second)))
	current, err := tokens.tokenForPublication(now)
	require.NoError(t, err)
	require.Equal(t, "initial-token", current)

	rotation := now.Add(dashboardAuthRotationInterval)
	require.True(t, tokens.rotationDue(rotation))
	candidate, err := tokens.tokenForPublication(rotation)
	require.NoError(t, err)
	require.NotEqual(t, current, candidate)
	decoded, err := base64.RawURLEncoding.DecodeString(candidate)
	require.NoError(t, err)
	require.Len(t, decoded, 32)
	// Readers can use the candidate as soon as etcd commits, even if its
	// acknowledgment has not reached the publisher yet.
	require.True(t, tokens.valid(candidate, rotation))
	require.True(t, tokens.valid(current, rotation))
	require.Equal(t, current, tokens.currentToken())

	published := rotation.Add(time.Minute)
	tokens.published(candidate, published)
	require.Equal(t, candidate, tokens.currentToken())
	require.False(t, tokens.rotationDue(published))
	require.True(t, tokens.valid(current, published.Add(dashboardAuthGracePeriod-time.Nanosecond)))
	// Topology republishing must not renew the old token's grace period.
	tokens.published(candidate, published.Add(dashboardAuthGracePeriod-time.Second))
	require.False(t, tokens.valid(current, published.Add(dashboardAuthGracePeriod)))
	require.True(t, tokens.valid(candidate, published.Add(dashboardAuthGracePeriod)))
	require.False(t, tokens.valid("", published))
	require.False(t, tokens.valid("wrong-token", published))
	require.True(t, tokens.rotationDue(published.Add(dashboardAuthRotationInterval)))
}

func TestDashboardAuthRetryKeepsCandidate(t *testing.T) {
	now := time.Unix(1800000000, 0)
	tokens := newDashboardAuthTokens("initial-token", now)
	candidate, err := tokens.tokenForPublication(now.Add(dashboardAuthRotationInterval))
	require.NoError(t, err)

	// A failed/ambiguous etcd write may already have exposed this candidate.
	// Retry it rather than generating another credential or rejecting its readers.
	retryAt := now.Add(3 * dashboardAuthRotationInterval)
	retry, err := tokens.tokenForPublication(retryAt)
	require.NoError(t, err)
	require.Equal(t, candidate, retry)
	require.Equal(t, "initial-token", tokens.currentToken())
	require.True(t, tokens.valid(candidate, retryAt))
	require.True(t, tokens.valid("initial-token", retryAt))
	tokens.published(retry, retryAt)
	require.False(t, tokens.valid("initial-token", retryAt.Add(dashboardAuthGracePeriod)))
	require.True(t, tokens.valid(candidate, retryAt.Add(dashboardAuthGracePeriod)))
}

func TestDashboardAuthNextRotationAndRestart(t *testing.T) {
	now := time.Unix(1800000000, 0)
	initial, err := newDashboardAuthToken()
	require.NoError(t, err)
	tokens := newDashboardAuthTokens(initial, now)
	firstAt := now.Add(dashboardAuthRotationInterval)
	first, err := tokens.tokenForPublication(firstAt)
	require.NoError(t, err)
	tokens.published(first, firstAt)
	secondAt := firstAt.Add(dashboardAuthRotationInterval)
	second, err := tokens.tokenForPublication(secondAt)
	require.NoError(t, err)
	tokens.published(second, secondAt)
	require.False(t, tokens.valid(initial, secondAt))
	require.True(t, tokens.valid(first, secondAt))
	require.True(t, tokens.valid(second, secondAt))
	require.False(t, tokens.valid(first, secondAt.Add(dashboardAuthGracePeriod)))

	// A process restart has no grace for any token issued by its predecessor.
	replacement, err := newDashboardAuthToken()
	require.NoError(t, err)
	restarted := newDashboardAuthTokens(replacement, secondAt)
	for _, old := range []string{initial, first, second} {
		require.False(t, restarted.valid(old, secondAt))
	}
	require.True(t, restarted.valid(replacement, secondAt))
	require.False(t, newDashboardAuthTokens("", now).valid("", now))
}

func TestDashboardAuthConcurrentRotation(t *testing.T) {
	now := time.Unix(1800000000, 0)
	tokens := newDashboardAuthTokens("initial-token", now)
	rotation := now.Add(dashboardAuthRotationInterval)
	start := make(chan struct{})
	results := make(chan bool, 32)
	var workers sync.WaitGroup
	for i := 0; i < cap(results); i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			candidate, err := tokens.tokenForPublication(rotation)
			if err != nil {
				results <- false
				return
			}
			acceptedBefore := tokens.valid(candidate, rotation)
			tokens.published(candidate, rotation)
			results <- acceptedBefore && tokens.valid(candidate, rotation) && tokens.valid("initial-token", rotation)
		}()
	}
	close(start)
	workers.Wait()
	close(results)
	for valid := range results {
		require.True(t, valid)
	}
}
