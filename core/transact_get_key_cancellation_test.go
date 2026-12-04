package core

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A TransactGetItems cancels the transaction, with no reasons, for a key attribute of another
// scalar type than the declared one, and for no other key problem (#367).
func TestTransactGetKeyCancellation(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	message, ok := TransactGetKeyCancellation(requireKeyError(t, table, map[string]*types.Item{"id": {N: new("1")}, "name": {S: new("a")}}))
	require.True(t, ok)
	require.Equal(t, "One or more parameter values were invalid: Type mismatch for key | field: id; expected: S; actual: N", message)

	for name, key := range map[string]map[string]*types.Item{
		"a set":             {"id": {SS: []*string{new("a")}}, "name": {S: new("a")}},
		"an empty string":   {"id": {S: new("")}, "name": {S: new("a")}},
		"an invalid number": {"id": {N: new("abc")}, "name": {S: new("a")}},
		"no attribute":      {},
		"another attribute": {"zz": {S: new("a")}, "name": {S: new("a")}},
	} {
		_, cancelled := TransactGetKeyCancellation(requireKeyError(t, table, key))
		require.False(t, cancelled, name)
	}

	// an error that is not a types.Error is the message as it is
	message, ok = TransactGetKeyCancellation(fmt.Errorf("wrapped: %w", ErrKeyTypeMismatch))
	require.True(t, ok)
	require.Equal(t, "wrapped: "+ErrKeyTypeMismatch.Error(), message)

	_, ok = TransactGetKeyCancellation(errors.New("other"))
	require.False(t, ok)
}

func requireKeyError(t *testing.T, table *Table, key map[string]*types.Item) error {
	t.Helper()

	_, err := table.CheckedKeyOf(key)
	require.Error(t, err)

	return err
}
