//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A full BatchGetItem is back near the cost it had before the duplicate scan: about 45 us on
// main, 1.9 ms with the quadratic scan. The bound is 20x the first and under the second.
func TestValidateBatchGetKeysCostOf100Keys(t *testing.T) {
	requests := benchBatchGetKeys(100)

	// Allocations, not time, so the guard holds on any machine and under -race: the
	// pairwise reflect.DeepEqual scan this replaced made about 9,300 per call, the
	// linear set about 900. BenchmarkValidateBatchGetKeys100 measures the time.
	allocs := testing.AllocsPerRun(20, func() {
		_ = ValidateBatchGetKeys(requests)
	})

	require.Less(t, allocs, 2000.0, "allocs per call: %v", allocs)
}
