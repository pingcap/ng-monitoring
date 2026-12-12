package svg

import (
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
				data, err := Render(dot)
				require.NoError(t, err)
				require.Contains(t, string(data), "<svg")
				require.Contains(t, string(data), "<title>"+name+"</title>")
				require.Contains(t, string(data), "</svg>")
			}
		})
	}
}
