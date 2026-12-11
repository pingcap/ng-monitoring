package pdvariable

import (
	"testing"
	"time"
)

func SetTimingForTest(t *testing.T, retryInterval, loadInterval, watchRetry time.Duration) {
	t.Helper()
	origRetry, origLoad, origWatch := defaultRetryInterval, defaultLoadInterval, defaultWatchRetry
	defaultRetryInterval = retryInterval
	defaultLoadInterval = loadInterval
	defaultWatchRetry = watchRetry
	t.Cleanup(func() {
		defaultRetryInterval = origRetry
		defaultLoadInterval = origLoad
		defaultWatchRetry = origWatch
	})
}
