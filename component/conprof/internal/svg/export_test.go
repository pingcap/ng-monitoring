package svg

import (
	"sync"
	"testing"
)

// HoldSlot reserves the real slot and reports each attempt to acquire it.
// The caller must join all requests before this non-parallel test ends.
func HoldSlot(t *testing.T) (waiting <-chan struct{}, release func()) {
	graphvizSlot <- struct{}{}
	entered := make(chan struct{}, 1)
	testHookBeforeSlotWait = func() { entered <- struct{}{} }
	t.Cleanup(func() { testHookBeforeSlotWait = nil })
	return entered, sync.OnceFunc(func() { <-graphvizSlot })
}
