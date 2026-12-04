package query

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func overrideQueueWaitTimeout(t *testing.T, d time.Duration) {
	prev := summaryQueueWaitTimeout
	summaryQueueWaitTimeout = func() time.Duration { return d }
	t.Cleanup(func() { summaryQueueWaitTimeout = prev })
}

func TestRunBoundedTasksQueueWaitTimeout(t *testing.T) {
	occupy := func() chan struct{} {
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		return slots
	}

	t.Run("times out while every slot is busy", func(t *testing.T) {
		slots := occupy()
		overrideQueueWaitTimeout(t, 30*time.Millisecond)

		ran := make(chan struct{})
		begin := time.Now()
		err := runBoundedTasks(context.Background(), slots, 1, []func(context.Context) error{func(context.Context) error {
			close(ran)
			return nil
		}})
		require.ErrorContains(t, err, "queue wait timeout")
		require.GreaterOrEqual(t, time.Since(begin), 30*time.Millisecond)
		select {
		case <-ran:
			t.Fatal("task must not run")
		default:
		}
		// The timeout is a queue state, not VM contention: it must not be
		// retried as one, nor treated as a scan limit.
		require.False(t, summaryVMContention(err))
		require.False(t, summaryScanLimit(err))
		<-slots
	})

	t.Run("queued request proceeds once a slot frees in time", func(t *testing.T) {
		slots := occupy()
		overrideQueueWaitTimeout(t, 10*time.Second)
		go func() {
			time.Sleep(20 * time.Millisecond)
			<-slots
		}()

		ran := make(chan struct{})
		err := runBoundedTasks(context.Background(), slots, 1, []func(context.Context) error{func(context.Context) error {
			close(ran)
			return nil
		}})
		require.NoError(t, err)
		select {
		case <-ran:
		default:
			t.Fatal("task must run")
		}
		// The acquired slot is released for the next request.
		require.Empty(t, slots)
	})

	t.Run("caller cancellation wins over the queue wait", func(t *testing.T) {
		slots := occupy()
		overrideQueueWaitTimeout(t, 10*time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(20 * time.Millisecond)
			cancel()
		}()

		err := runBoundedTasks(ctx, slots, 1, []func(context.Context) error{func(context.Context) error {
			return nil
		}})
		require.ErrorIs(t, err, context.Canceled)
		<-slots
	})
}

// TestSummaryQueueWaitTimeoutSurfaces checks the end-to-end path: a Summary
// request queued behind occupied slots fails fast with the timeout message
// instead of waiting for a caller deadline that does not exist.
func TestSummaryQueueWaitTimeoutSurfaces(t *testing.T) {
	overrideQueueWaitTimeout(t, 30*time.Millisecond)

	var items []SummaryItem
	done := make(chan error, 1)
	go func() {
		dq := newSummaryQueryFixture(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		}, summaryTestMetaDB{})
		// Occupy both fixture slots so Summary must queue behind them.
		dq.summarySlots <- struct{}{}
		dq.summarySlots <- struct{}{}
		done <- dq.Summary(context.Background(), 100, 100, 6, 5, "instance", "tikv", &items, OrderByCPU)
	}()

	select {
	case err := <-done:
		require.ErrorContains(t, err, "queue wait timeout")
	case <-time.After(5 * time.Second):
		t.Fatal("Summary waited for a slot instead of failing with the queue wait timeout")
	}
}
