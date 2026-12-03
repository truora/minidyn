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

// A placeholder value with a huge exponent is rejected as an overflow before it is sized: sizing
// the number would allocate about 10 MB in about 50 allocations.
func TestValidateExpressionValuesDoesNotSizeAnOverflowingNumber(t *testing.T) {
	values := map[string]*types.Item{":v": {L: []*types.Item{{N: new("1e1000000")}}}}

	allocs := testing.AllocsPerRun(20, func() { _ = validateExpressionValues(values) })
	require.LessOrEqual(t, allocs, 20.0)
}
