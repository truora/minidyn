package server

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNullEntries(t *testing.T) {
	require.Equal(t, []bool{false, true}, nullEntries([]byte(`{"TransactItems":[{},null]}`), 2))
	require.Nil(t, nullEntries([]byte(`{"TransactItems":[null]}`), 2), "not the entries that were decoded")
	require.Nil(t, nullEntries([]byte(`{"TransactItems":`), 1), "not JSON")
}
