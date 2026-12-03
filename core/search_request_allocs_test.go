//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The request checks run on every Query and Scan, so a valid request must not allocate in them.
func TestValidateSearchRequest_validRequestDoesNotAllocate(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	id := map[string]*types.Item{":id": {S: new("001")}}

	tests := map[string]*QueryInput{
		"Query": {KeyConditionExpression: "id = :id", ExpressionAttributeValues: id, ScanIndexForward: true},
		"Scan":  {Scan: true, ScanIndexForward: true},
	}

	for name, in := range tests {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, table.validateSearchRequest(in))

			allocs := testing.AllocsPerRun(100, func() {
				_ = table.validateSearchRequest(in)
			})
			require.Zero(t, allocs)
		})
	}
}
