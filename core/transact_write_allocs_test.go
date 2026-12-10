//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// quietTransactWrite is a TransactWrite that records nothing, so a test can count what
// ApplyTransactWrite itself allocates.
type quietTransactWrite struct {
	tables  []*Table
	targets []string
}

func (q *quietTransactWrite) Table(i int) (*Table, error)           { return q.tables[i], nil }
func (q *quietTransactWrite) Target(i int, _ *Table) (string, bool) { return q.targets[i], true }

func (q *quietTransactWrite) Apply(int, *Table) (CancellationReason, bool, error) {
	return CancellationReason{}, false, nil
}

func (q *quietTransactWrite) Duplicate(int, *Table) error { return nil }

// The lookup of each item's table and the Watch of the undo log (#450) allocate only for a table
// that is watched for the first time: the record it keeps for rollback, that record's map, and the
// growth of the slice of watched tables. An item, or a table that repeats, adds nothing. The test
// compares calls rather than pinning a number, because the growth of a slice allocates differently
// on 32-bit and 64-bit builds.
func TestApplyTransactWriteAllocations(t *testing.T) {
	a, b := NewTable("a"), NewTable("b")
	targets := []string{"1", "2", "3", "4", "5", "6"}

	measure := func(tables ...*Table) float64 {
		w := &quietTransactWrite{tables: tables, targets: targets}

		return testing.AllocsPerRun(100, func() {
			undo := NewUndo()
			defer undo.Release()

			if _, err := ApplyTransactWrite(len(tables), w, undo); err != nil {
				panic(err)
			}
		})
	}

	require.Equal(t, measure(a), measure(a, a, a, a, a, a), "items on one table")
	require.Equal(t, measure(a, b), measure(a, b, a, b, a, b), "items on two tables")
}
