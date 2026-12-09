//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A request with no names, values or expression costs nothing.
func TestValidateExpressionAttributesAllocationFree(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() {
		_ = ValidateExpressionAttributes(0, nil, nil, "")
	})
	require.Zero(t, allocs)

	// Several empty expressions are no expression: nothing is joined for them either.
	allocs = testing.AllocsPerRun(100, func() {
		_ = ValidateExpressionAttributes(0, nil, nil, "", "")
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
