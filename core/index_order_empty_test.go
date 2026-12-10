package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// a table with no indexes describes empty lists, not nil ones
func TestIndexesDescriptionOfATableWithoutIndexesIsEmptyNotNil(t *testing.T) {
	c := require.New(t)
	table := newDescribedTable(t, "PAY_PER_REQUEST", nil)

	gsi, lsi := table.IndexesDescription()
	c.NotNil(gsi)
	c.Empty(gsi)
	c.NotNil(lsi)
	c.Empty(lsi)
}
