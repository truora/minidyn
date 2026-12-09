//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A valid TransactWriteItems with names and values costs nothing to check: the items' keys, values,
// expressions and unused names and values are walked, and the walk allocates only to build an
// error (D6, #243).
func TestValidateWriteValuesAllocationFree(t *testing.T) {
	ops := []WriteValues{
		{
			Operations: 1, Names: map[string]string{"#n": "n"}, Expression: map[string]*types.Item{":v": {S: new("x")}},
			Item:  map[string]*types.Item{"id": {S: new("1")}},
			Sized: LabeledWriteExpressions(nil, new("#n = :v")),
		},
		{
			Operations: 1, Names: map[string]string{"#n": "n"}, Expression: map[string]*types.Item{":v": {S: new("x")}},
			Item:  map[string]*types.Item{"id": {S: new("2")}},
			Sized: LabeledWriteExpressions(new("SET #n = :v"), new("attribute_exists(id)")), Expressions: []string{"SET #n = :v", "attribute_exists(id)"},
			Update: true, UpdateExpression: "SET #n = :v",
		},
	}

	require.NoError(t, ValidateWriteValues(ops))

	allocs := testing.AllocsPerRun(100, func() {
		_ = ValidateWriteValues(ops)
	})
	require.Zero(t, allocs)
}
