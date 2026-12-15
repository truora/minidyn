//go:build !race

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// Reporting what a search read costs only what the report keeps. A table read keeps the copy it
// returns, so the report adds only its slice. An index read that does not fetch from the table
// keeps the index's projection of the item, never a copy of the stored item as well.
func TestTrackedReadAllocatesOnlyTheReport(t *testing.T) {
	for _, index := range []string{"", "ginc", "lko"} {
		t.Run("index="+index, func(t *testing.T) {
			table := createProjectionTable(t, true)

			input := projectionQuery(index)
			if index == "" {
				input = QueryInput{Scan: true, ScanIndexForward: true}
			}

			read := func(track bool) float64 {
				in := input
				in.TrackRead = track

				return testing.AllocsPerRun(50, func() {
					_, err := table.SearchData(in)
					require.NoError(t, err)
				})
			}

			// the slice of ReadItems, which holds the one item read
			want := 1.0

			if index != "" {
				var stored map[string]*types.Item
				for _, s := range table.Data {
					stored = s
				}

				idx := table.Indexes[index]
				want += testing.AllocsPerRun(50, func() { idx.ProjectItem(stored) })
			}

			require.Equal(t, want, read(true)-read(false))
		})
	}
}
