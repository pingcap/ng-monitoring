package svg

import (
	"sync"
	"testing"
	"testing/synctest"
)

// HoldSlot reserves the shared slot for a non-parallel test. Create the
// channel in its synctest bubble so Wait can observe blocked senders.
func HoldSlot(t *testing.T) func() {
	original := graphvizSlot
	graphvizSlot = make(chan struct{}, cap(original))
	graphvizSlot <- struct{}{}
	release := sync.OnceFunc(func() { <-graphvizSlot })
	t.Cleanup(func() {
		release()
		synctest.Wait()
		graphvizSlot = original
	})
	return release
}
