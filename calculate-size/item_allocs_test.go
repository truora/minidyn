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

// Sizing a number must not allocate either: every put and update sizes every number of the item
// (#443). Exotic syntax, which the item validation rejects before sizing, may still allocate.
func TestItemSize_NumbersDoNotAllocate(t *testing.T) {
	item := map[string]*types.Item{}
	for i, n := range []string{"0", "-0", "7", "-12.50", "3.14159", "1e5", "-2.5E-7", "0.00012", "1200", "123456789012345678901234567890123456789"} {
		item[string(rune('a'+i))] = &types.Item{N: &n}
	}

	nums := []*string{new("1"), new("22.5"), new("-3e-2")}
	item["ns"] = &types.Item{NS: nums}

	if allocs := testing.AllocsPerRun(20, func() { _ = ItemSize(item) }); allocs > 0 {
		t.Fatalf("ItemSize allocates %v times for numbers, want 0", allocs)
	}
}
