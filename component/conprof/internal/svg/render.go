package svg

import (
	"bytes"
	"context"

	"github.com/goccy/go-graphviz"
)

// Graphviz uses process-global state even with separate contexts. Keep all
// native calls, including cleanup, serialized across pprof and jeprof.
var graphvizSlot = make(chan struct{}, 1)

var testHookBeforeSlotWait func()

// Render waits for exclusive access to Graphviz. Once started, native calls
// must run to completion, including cleanup, even if the request is canceled.
func Render(ctx context.Context, dot []byte) ([]byte, error) {
	if testHookBeforeSlotWait != nil {
		testHookBeforeSlotWait()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case graphvizSlot <- struct{}{}:
	}
	defer func() { <-graphvizSlot }()
	// Both cases may have been ready when the slot became available.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	g := graphviz.New()
	defer func() { _ = g.Close() }()
	graph, err := graphviz.ParseBytes(dot)
	if err != nil {
		return nil, err
	}
	defer func() { _ = graph.Close() }()

	var buf bytes.Buffer
	if err := g.Render(graph, graphviz.SVG, &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
