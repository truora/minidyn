//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A switch back to provisioned that gives every kept index its capacity allocates nothing
// checking them (#434).
func TestValidateKeptIndexesAllocatesNothingWhenValid(t *testing.T) {
	table := newTableWithExistingIndex(t)
	in := &types.UpdateTableInput{
		BillingMode:                 new("PROVISIONED"),
		ProvisionedThroughput:       throughput(3, 3),
		GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{gsiThroughputUpdate("existing", throughput(2, 2))},
	}

	allocs := testing.AllocsPerRun(100, func() {
		_ = table.validateKeptIndexes(in, false)
	})

	require.Zero(t, allocs)
}
