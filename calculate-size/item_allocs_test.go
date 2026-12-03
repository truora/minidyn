//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package docsize

import (
	"testing"

	"github.com/truora/minidyn/types"
)

// Sizing an item walks it: it must not copy a large value into a DynamoDB-JSON document (#320),
// or every put of a 400 KB item would allocate the item again.
func TestItemSize_DoesNotAllocate(t *testing.T) {
	big := string(make([]byte, 400*1024))
	item := map[string]*types.Item{
		"s":    {S: &big},
		"b":    {B: make([]byte, 400*1024)},
		"bool": {BOOL: new(true)},
		"null": {NULL: new(true)},
		"ss":   {SS: []*string{&big}},
		"bs":   {BS: [][]byte{make([]byte, 1024)}},
		"l":    {L: []*types.Item{{S: &big}, {B: []byte{1}}}},
		"m":    {M: map[string]*types.Item{"k": {S: &big}}},
	}

	if allocs := testing.AllocsPerRun(20, func() { _ = ItemSize(item) }); allocs > 0 {
		t.Fatalf("ItemSize allocates %v times, want 0", allocs)
	}
}
