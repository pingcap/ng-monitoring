package svg

import (
	"bytes"
	"sync"

	"github.com/goccy/go-graphviz"
)

// Graphviz uses process-global state even with separate contexts. Keep all
// native calls, including cleanup, serialized across pprof and jeprof.
var graphvizMu sync.Mutex

// Render converts a DOT graph to SVG.
func Render(dot []byte) ([]byte, error) {
	graphvizMu.Lock()
	defer graphvizMu.Unlock()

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
