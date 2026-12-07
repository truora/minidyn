package core

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A TransactGetItems cancels the transaction, with no reasons, for a key attribute of another
// scalar type than the declared one (#367), and for a key with too many or too few attributes or
// without one of the key attributes (#181). The other key problems stay a ValidationException.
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
	} {
		_, cancelled := TransactGetKeyCancellation(requireKeyError(t, table, key))
		require.False(t, cancelled, name)
	}

	for name, tt := range map[string]struct {
		key  map[string]*types.Item
		want string
	}{
		"no attribute":        {map[string]*types.Item{}, "The number of conditions on the keys is invalid | expected keys: 2; got keys: 0"},
		"an extra attribute":  {map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("a")}, "zz": {S: new("a")}}, "The number of conditions on the keys is invalid | expected keys: 2; got keys: 3"},
		"a missing attribute": {map[string]*types.Item{"id": {S: new("a")}}, "The number of conditions on the keys is invalid | expected keys: 2; got keys: 1"},
		"another attribute":   {map[string]*types.Item{"zz": {S: new("a")}, "name": {S: new("a")}}, "One of the required keys was not given a value | missing: hash key"},
	} {
		got, cancelled := TransactGetKeyCancellation(requireKeyError(t, table, tt.key))
		require.True(t, cancelled, name)
		require.Equal(t, tt.want, got, name)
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
