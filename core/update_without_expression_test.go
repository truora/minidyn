package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// An UpdateItem with a Key and no UpdateExpression is valid (#438): it creates the item with only
// its key, or leaves the stored item as it is, and returns what ReturnValues asks for.
func TestUpdateWithoutUpdateExpression(t *testing.T) {
	key := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}

	t.Run("CreatesKeyOnlyItem", func(t *testing.T) {
		table := orderTable(t)

		attrs, err := table.Update(&types.UpdateItemInput{TableName: &table.Name, Key: key, ReturnValues: new("ALL_NEW")})
		require.NoError(t, err)
		require.Equal(t, key, attrs)
		require.Len(t, table.Data, 1)
	})

	t.Run("LeavesStoredItemAsItIs", func(t *testing.T) {
		table := orderTable(t)
		// a non-key attribute, so the test tells an item left alone from one rebuilt from the key
		item := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}, "type": {S: new("grass")}}
		_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: item})
		require.NoError(t, err)

		attrs, err := table.Update(&types.UpdateItemInput{TableName: &table.Name, Key: key, ReturnValues: new("ALL_OLD")})
		require.NoError(t, err)
		require.Equal(t, item, attrs)

		attrs, err = table.Update(&types.UpdateItemInput{TableName: &table.Name, Key: key, ReturnValues: new("UPDATED_NEW")})
		require.NoError(t, err)
		require.Empty(t, attrs)

		got, err := table.GetItem(key, nil, nil)
		require.NoError(t, err)
		require.Equal(t, item, got.Stored)
	})

	t.Run("ConditionIsEvaluated", func(t *testing.T) {
		table := orderTable(t)

		_, err := table.Update(&types.UpdateItemInput{TableName: &table.Name, Key: key, ConditionExpression: new("attribute_exists(id)")})
		require.ErrorContains(t, err, "The conditional request failed")
		require.Empty(t, table.Data)
	})

	t.Run("EmptyExpressionStaysRejected", func(t *testing.T) {
		table := orderTable(t)

		_, err := table.Update(&types.UpdateItemInput{
			TableName: &table.Name, Key: key, EmptyExpressions: types.EmptyOf(new(""), types.UpdateExpr),
		})
		require.ErrorContains(t, err, "The expression can not be empty")
		require.Empty(t, table.Data)
	})
}
