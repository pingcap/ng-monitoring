package query

import (
	"context"
	"flag"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	// Registers the search.maxQueueDuration flag so the production lookup
	// below can be verified against flag.CommandLine.
	_ "github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect"
)

// TestSummaryQueueWaitTimeoutReadsCommandLine checks the production read
// path end to end: the wait bound is the value configured on
// flag.CommandLine, which the [tsdb] configuration sets for both the VM
// queue and this lookup. The assertion runs in a re-executed test process so
// the production OnceValue is uncached and both VM flags are controlled from
// the command line; a reader that ignored the flags would fail here.
func TestSummaryQueueWaitTimeoutReadsCommandLine(t *testing.T) {
	if os.Getenv("summaryQueueWaitHelper") == "1" {
		// Queue 7s < query 30s: the untouched production reader must observe
		// the 7s command-line value.
		require.Equal(t, 7*time.Second, summaryQueueWaitTimeout())
		return
	}
	cmd := exec.Command(os.Args[0],
		"-test.run=^TestSummaryQueueWaitTimeoutReadsCommandLine$",
		"-search.maxQueueDuration=7s",
		"-search.maxQueryDuration=30s")
	cmd.Env = append(os.Environ(), "summaryQueueWaitHelper=1")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "helper process failed:\n%s", out)
}

func overrideQueueWaitTimeout(t *testing.T, d time.Duration) {
	prev := summaryQueueWaitTimeout
	summaryQueueWaitTimeout = func() time.Duration { return d }
	t.Cleanup(func() { summaryQueueWaitTimeout = prev })
}

// rawFlagValue simulates a registered flag whose Value.String returns an
// arbitrary stored text, including text that time.ParseDuration rejects — the
// defensive branch newSummaryQueueWaitTimeout guards against.
type rawFlagValue string

func (v rawFlagValue) String() string     { return string(v) }
func (v rawFlagValue) Set(s string) error { return nil }

func TestNewSummaryQueueWaitTimeout(t *testing.T) {
	newFlags := func(values map[string]string) *flag.FlagSet {
		fs := flag.NewFlagSet("test", flag.ContinueOnError)
		for name, v := range values {
			fs.Var(rawFlagValue(v), name, "")
		}
		return fs
	}
	cases := []struct {
		name  string
		flags map[string]string
		want  time.Duration
	}{
		{"absent vm flags fall back to 10s", nil, 10 * time.Second},
		{"queue duration used as-is", map[string]string{"search.maxQueueDuration": "3s"}, 3 * time.Second},
		{"zero queue duration fails fast like vm", map[string]string{"search.maxQueueDuration": "0s"}, 0},
		{"garbage queue duration falls back", map[string]string{"search.maxQueueDuration": "bogus"}, 10 * time.Second},
		{"negative queue duration falls back", map[string]string{"search.maxQueueDuration": "-5s"}, 10 * time.Second},
		{"lower query duration caps the wait", map[string]string{"search.maxQueueDuration": "10s", "search.maxQueryDuration": "1s"}, 1 * time.Second},
		{"larger query duration keeps queue duration", map[string]string{"search.maxQueueDuration": "10s", "search.maxQueryDuration": "30s"}, 10 * time.Second},
		{"garbage query duration is ignored", map[string]string{"search.maxQueueDuration": "10s", "search.maxQueryDuration": "bogus"}, 10 * time.Second},
		{"negative query duration is ignored", map[string]string{"search.maxQueueDuration": "10s", "search.maxQueryDuration": "-1s"}, 10 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, newSummaryQueueWaitTimeout(newFlags(tc.flags)))
		})
	}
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
		// The caller deadline is only a backstop: on the fixed code the queue
		// wait timeout fires first, on the pre-fix code this call fails at the
		// deadline instead of hanging forever.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		ran := make(chan struct{})
		begin := time.Now()
		err := runBoundedTasks(ctx, slots, 1, []func(context.Context) error{func(context.Context) error {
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
		// Nonblocking ownership assertion: a regressed release would fail
		// here immediately instead of blocking until the package timeout.
		require.Len(t, slots, 1)
	})

	t.Run("queued request proceeds once a slot frees in time", func(t *testing.T) {
		slots := occupy()
		overrideQueueWaitTimeout(t, 10*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		go func() {
			time.Sleep(20 * time.Millisecond)
			<-slots
		}()

		ran := make(chan struct{})
		err := runBoundedTasks(ctx, slots, 1, []func(context.Context) error{func(context.Context) error {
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

	t.Run("cancelled caller wins even when the timer already fired", func(t *testing.T) {
		slots := occupy()
		// Each iteration reaches the queue select with both signals ready:
		// the injected timer has already delivered its firing, and the factory
		// cancels that iteration's caller while the timer is being armed (the
		// only window between taking the queue branch and entering the
		// select). select gives neither ready case priority, so without the
		// ctx re-check the caller's cancellation is attributed to the queue
		// timeout about half the time.
		prevTimer := summaryQueueTimer
		t.Cleanup(func() { summaryQueueTimer = prevTimer })

		for i := 0; i < 50; i++ {
			// The 5s deadline is a backstop for a regressed queue branch that
			// never arms the timer or runs the factory: without it, the call
			// below blocks on the slot channel until the package timeout.
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			summaryQueueTimer = func(time.Duration) *time.Timer {
				timer := time.NewTimer(0)
				time.Sleep(2 * time.Millisecond) // let the runtime deliver the zero firing
				cancel()
				return timer
			}
			err := runBoundedTasks(ctx, slots, 1, []func(context.Context) error{func(context.Context) error {
				return nil
			}})
			cancel()
			require.ErrorIs(t, err, context.Canceled)
		}
		// Nonblocking ownership assertion: a regressed release would fail
		// here immediately instead of blocking until the package timeout.
		require.Len(t, slots, 1)
	})

	t.Run("caller cancellation wins over the queue wait", func(t *testing.T) {
		slots := occupy()
		overrideQueueWaitTimeout(t, 10*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		go func() {
			time.Sleep(20 * time.Millisecond)
			cancel()
		}()

		err := runBoundedTasks(ctx, slots, 1, []func(context.Context) error{func(context.Context) error {
			return nil
		}})
		require.ErrorIs(t, err, context.Canceled)
		// Nonblocking ownership assertion: a regressed release would fail
		// here immediately instead of blocking until the package timeout.
		require.Len(t, slots, 1)
	})
}

// TestSummaryQueueWaitTimeoutSurfaces checks the end-to-end path: a Summary
// request queued behind occupied slots fails fast with the timeout message
// instead of waiting for a caller deadline that does not exist. The caller
// deadline is a backstop that fails promptly on pre-fix code.
func TestSummaryQueueWaitTimeoutSurfaces(t *testing.T) {
	overrideQueueWaitTimeout(t, 30*time.Millisecond)

	dq := newSummaryQueryFixture(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}, summaryTestMetaDB{})
	// Occupy both fixture slots so Summary must queue behind them.
	dq.summarySlots <- struct{}{}
	dq.summarySlots <- struct{}{}

	var items []SummaryItem
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := dq.Summary(ctx, 100, 100, 6, 5, "instance", "tikv", &items, OrderByCPU)
	require.ErrorContains(t, err, "queue wait timeout")
}
