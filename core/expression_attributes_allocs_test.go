//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A request with no names or projection costs nothing, and neither does one whose names are all used.
func TestValidateProjectionAttributesAllocationFree(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() {
		_ = ValidateProjectionAttributes(0, nil, "")
	})
	require.Zero(t, allocs)
}

// A valid request costs nothing, the usual one: the checks allocate only to build an error.
func TestUnusedPlaceholdersAllocationFree(t *testing.T) {
	names := map[string]string{"#a": "a"}
	values := map[string]*types.Item{":v": {S: new("x")}}

	allocs := testing.AllocsPerRun(100, func() {
		_ = validateMapsNeedExpression(0, names, values, "#a = :v")
		_ = validatePlaceholderKeys(names, values)
		_ = validateUnusedPlaceholders(names, values, []string{"#a = :v"}, []string{"#a = :v"})
	})
	require.Zero(t, allocs)
}
