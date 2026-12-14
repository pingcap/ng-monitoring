package svg

import (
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
				data, err := Render(dot)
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
