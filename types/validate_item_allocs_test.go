//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A valid value is walked without allocating: the path of an error is built only when there is one.
func TestValidateItemMap_noAllocationsWhenValid(t *testing.T) {
	m := map[string]*Item{
		"a": {L: []*Item{numItem("1"), {M: map[string]*Item{"k": numItem("2.5"), "l": {L: []*Item{numItem("3")}}}}}},
		"b": {M: map[string]*Item{"x": numItem("-4")}},
	}

	allocs := testing.AllocsPerRun(100, func() {
		if err := ValidateItemMap(m); err != nil {
			panic(err)
		}
	})
	require.Zero(t, allocs)
}
