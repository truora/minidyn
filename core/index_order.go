package core

import (
	"cmp"
	"slices"
)

type listedIndex struct {
	name string
	idx  *index
}

// listedIndexes returns the indexes of a type sorted by name, the order a table description
// lists them in (#454).
//
// Intended divergence (D1 level 3, the same call as the attribute definitions of #341): DynamoDB
// Local keeps the global indexes in one Java HashMap keyed by name and the local ones in another,
// and lists them in the iteration order of those maps (the hash of the name, then the order the
// indexes were added). Neither the API reference nor DynamoDB documents an order, and minidyn does
// not copy an implementation detail of Local: it lists by name, so the order is the same from one
// call to the next and for both front ends. e2e/README.md lists the divergence and
// TestE2E_IndexOrder pins both orders.
func (t *Table) listedIndexes(typ indexType) []listedIndex {
	n := 0

	for _, idx := range t.Indexes {
		if idx.typ == typ {
			n++
		}
	}

	if n == 0 {
		return nil
	}

	out := make([]listedIndex, 0, n)

	for name, idx := range t.Indexes {
		if idx.typ == typ {
			out = append(out, listedIndex{name: name, idx: idx})
		}
	}

	slices.SortFunc(out, func(a, b listedIndex) int { return cmp.Compare(a.name, b.name) })

	return out
}
