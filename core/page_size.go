package core

import (
	"slices"

	"github.com/truora/minidyn/types"

	docsize "github.com/truora/minidyn/calculate-size"
)

// pageSizeLimit is the bytes a page of a Query or Scan reads before it stops: "1 MB of data" in
// the documentation, 1048576 bytes on DynamoDB Local (#466). The item that reaches it is in the
// page. Real DynamoDB adds an undocumented overhead per item (17 to 87 bytes seen), so its pages
// can stop an item earlier.
const pageSizeLimit = 1024 * 1024

// readSize is what one item a search read adds to its page, before the filter and the projection.
// As real DynamoDB does, and unlike DynamoDB Local, which always weighs the table item, an index
// weighs its entry, and the table item only when a local index Query fetches it (#466).
func readSize(input *QueryInput, idx *index, stored map[string]*types.Item) int {
	if idx == nil || (!input.Scan && idx.fetchesFromTable(*input)) {
		return docsize.ItemSize(stored)
	}

	return idx.entrySize(stored)
}

// entrySize is docsize.ItemSize of what ProjectItem returns, without building it.
func (i *index) entrySize(item map[string]*types.Item) int {
	if i.projectsAll() {
		return docsize.ItemSize(item)
	}

	size := 0

	for name, value := range item {
		if i.holds(name) {
			size += len(name) + docsize.ValueSize(value)
		}
	}

	return size
}

// holds tells whether an index that does not project every attribute has the named one.
func (i *index) holds(name string) bool {
	for _, ks := range []*keySchema{&i.Table.KeySchema, &i.keySchema} {
		if slices.Contains(ks.Hash, name) || slices.Contains(ks.Range, name) {
			return true
		}
	}

	return *i.projection.ProjectionType == "INCLUDE" && slices.ContainsFunc(i.projection.NonKeyAttributes, func(attr *string) bool {
		return attr != nil && *attr == name
	})
}

// itemFollows tells whether the search would read another item from pos on: one of its segment
// that meets the key condition. A page cut by its size returns a LastEvaluatedKey only then, as
// DynamoDB Local does. The filter is left out: DynamoDB does not read that item yet.
func (t *Table) itemFollows(input QueryInput, idx *index, segment *segmentRange, sortedKeys []string, pos int) (bool, error) {
	input.FilterExpression = ""
	input.ConditionExpression = nil

	for ; pos < len(sortedKeys); pos++ {
		pk, ok := getPrimaryKey(idx, GetKeyAt(sortedKeys, int64(len(sortedKeys)), int64(pos), input.ScanIndexForward))
		if !ok || t.outsideSegment(segment, pk) {
			continue
		}

		expressionType, matched, err := t.matchKey(input, t.Data[pk])
		if err != nil {
			return false, types.NewError("ValidationException", err.Error(), nil)
		}

		if shouldCountItem(expressionType, matched) {
			return true, nil
		}
	}

	return false, nil
}
