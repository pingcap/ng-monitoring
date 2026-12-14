package svg

import (
	"context"
	"encoding/xml"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRenderConcurrent(t *testing.T) {
	for i := range 12 {
		name := fmt.Sprintf("profile_%02d", i)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dot := []byte("digraph { root -> " + name + " }")
			for range 4 {
				data, err := Render(t.Context(), dot)
				require.NoError(t, err)
				var graph struct {
					XMLName xml.Name `xml:"http://www.w3.org/2000/svg svg"`
					Titles  []string `xml:"g>g>title"`
				}
				require.NoError(t, xml.Unmarshal(data, &graph))
				require.ElementsMatch(t, []string{"root", name, "root->" + name}, graph.Titles)
			}
		})
	}
}

func TestRenderAlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Both the slot and ctx.Done are ready. Never start a native render
	// or keep the slot when cancellation wins.
	data, err := Render(ctx, []byte("digraph { root -> canceled }"))
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, data)
	require.Empty(t, graphvizSlot)
}
