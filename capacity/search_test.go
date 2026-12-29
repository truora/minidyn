package capacity

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/types"
)

// ForSearch bills a Query or Scan for the items it read (#211, #307).
func TestForSearch(t *testing.T) {
	small := billingItem("a", 10)
	big := billingItem("b", 5000) // two 4 KB blocks

	read := func(items ...map[string]*types.Item) core.SearchResult {
		return core.SearchResult{ReadItems: items}
	}

	tests := []struct {
		name       string
		mode       Mode
		index      string
		kind       string
		res        core.SearchResult
		consistent bool
		total      float64
		table      float64
		indexUnits float64
	}{
		{name: "table sums the sizes before rounding", mode: ModeIndexes, res: read(big, big, big), total: 2, table: 2},
		{name: "consistent doubles", mode: ModeIndexes, res: read(big, big, big), consistent: true, total: 4, table: 4},
		{name: "one small item", mode: ModeTotal, res: read(small), total: 0.5},
		// Reading nothing costs the minimum read, like a GetItem of a missing item (#464).
		{name: "nothing read bills the minimum", mode: ModeIndexes, res: read(), total: 0.5, table: 0.5},
		{name: "nothing read at consistent", mode: ModeIndexes, res: read(), consistent: true, total: 1, table: 1},
		{name: "nothing read at an index", mode: ModeIndexes, index: "i", kind: "GSI", res: read(), total: 0.5, indexUnits: 0.5},
		{name: "gsi bills the entries to the index", mode: ModeIndexes, index: "i", kind: "GSI", res: read(big, big, big), total: 2, indexUnits: 2},
		// Each fetched item rounds up on its own: 3 x 1 unit, on top of the index's 0.5.
		{
			name: "lsi fetch bills the table per item", mode: ModeIndexes, index: "i", kind: "LSI",
			res:   core.SearchResult{ReadItems: []map[string]*types.Item{small, small, small}, FetchedItems: []map[string]*types.Item{big, big, big}},
			total: 3.5, table: 3, indexUnits: 0.5,
		},
		{
			name: "lsi fetch at consistent", mode: ModeIndexes, index: "i", kind: "LSI", consistent: true,
			res:   core.SearchResult{ReadItems: []map[string]*types.Item{small}, FetchedItems: []map[string]*types.Item{big}},
			total: 3, table: 2, indexUnits: 1,
		},
		{
			name: "lsi fetch counts at total", mode: ModeTotal, index: "i", kind: "LSI",
			res:   core.SearchResult{ReadItems: []map[string]*types.Item{small}, FetchedItems: []map[string]*types.Item{small}},
			total: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ForSearch(tt.mode, "t", tt.index, tt.kind, tt.res, tt.consistent)
			require.NotNil(t, got)
			require.Equal(t, "t", got.TableName)
			require.Equal(t, tt.total, got.CapacityUnits)

			if tt.mode != ModeIndexes {
				require.False(t, got.Breakdown)
				return
			}

			require.True(t, got.Breakdown)
			require.Equal(t, tt.table, got.TableUnits)

			if tt.index == "" {
				require.Empty(t, got.Indexes)
				return
			}

			require.Equal(t, []IndexUnits{{Name: "i", Kind: tt.kind, Units: tt.indexUnits}}, got.Indexes)
		})
	}

	require.Nil(t, ForSearch(ModeNone, "t", "", "", read(big), false))
}
