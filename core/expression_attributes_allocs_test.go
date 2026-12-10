//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A request with no names or projection costs nothing.
func TestValidateReadProjectionAllocationFree(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = ValidateReadProjection(nil, nil)
	})
	require.Zero(t, allocs)
}

// A valid BatchGetItem of two entries through ReadBatchGet costs what the answer needs and nothing
// for the checks: per entry the storage keys and the items read (D6, #446). It keeps what it checks
// in the entries, so it needs no slice or closure of its own.
func TestReadBatchGetAllocations(t *testing.T) {
	table := newDeleteTestTable(t)
	key := []map[string]*types.Item{{"id": {S: new("025")}}}
	lookup := func(string) (*Table, error) { return table, nil }
	entries := make([]BatchGetEntry, 2)

	allocs := testing.AllocsPerRun(100, func() {
		entries[0] = BatchGetEntry{Table: tableName, Keys: key}
		entries[1] = BatchGetEntry{Table: tableName, Keys: key}

		if err := ReadBatchGet(entries, lookup); err != nil {
			t.Fatal(err)
		}
	})
	require.InDelta(t, 8, allocs, 0)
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
