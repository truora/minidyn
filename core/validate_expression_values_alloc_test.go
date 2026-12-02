//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

// A valid request pays nothing for the order in which invalid values would be reported: the
// placeholders of the expressions are listed only once a value is invalid (#296).
func TestValidateExpressionValuesAllocatesNothingWhenValid(t *testing.T) {
	s, n := "x", "1"
	values := map[string]*types.Item{":a": {S: &s}, ":b": {N: &n}}

	allocs := testing.AllocsPerRun(100, func() {
		_ = validateExpressionValues(values, "SET n = :a", "n = :b")
	})

	require.Zero(t, allocs)
}
