package capacity

import (
	docsize "github.com/truora/minidyn/calculate-size"
	"github.com/truora/minidyn/types"
)

// Size returns the estimated DynamoDB byte size of an item. A nil/empty item is 0.
// docsize returns 0 on any conversion error, so capacity accounting never breaks an operation.
func Size(item map[string]*types.Item) int {
	return docsize.ItemSize(item)
}

// SumSize returns the combined Size of every item (used by Query/Scan/batch accounting).
func SumSize(items []map[string]*types.Item) int {
	total := 0
	for _, item := range items {
		total += Size(item)
	}

	return total
}
