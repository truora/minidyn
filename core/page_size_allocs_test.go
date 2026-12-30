//go:build !race && !tinygo

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Weighing an entry builds nothing. TinyGo is left out, as in the other allocation tests: what it puts
// on the heap changes with the rest of the package.
func TestIndex_entrySizeAllocatesNothing(t *testing.T) {
	item := entrySizeItem()

	for name, idx := range pageSizeTable(t).Indexes {
		require.Zero(t, testing.AllocsPerRun(10, func() { idx.entrySize(item) }), name)
	}
}
