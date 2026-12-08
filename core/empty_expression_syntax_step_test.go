package core

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

// DynamoDB Local reads an expression sent as "" at the syntax step of that expression (#336): after
// the key and the numbers of the request, and in order with the syntax of the others.
func TestEmptyExpressionIsReadAtItsSyntaxStep(t *testing.T) {
	const (
		emptyCondition  = "ValidationException: Invalid ConditionExpression: The expression can not be empty;"
		emptyUpdate     = "ValidationException: Invalid UpdateExpression: The expression can not be empty;"
		emptyProjection = "ValidationException: Invalid ProjectionExpression: The expression can not be empty;"
	)

	table, err := createPokemonTable()
	require.NoError(t, err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	key := primaryKeyFromPokemonItem(item)
	missingRange := map[string]*types.Item{"id": {S: new("001")}}
	empty := new("")

	t.Run("Put", func(t *testing.T) {
		_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: item, ConditionExpression: empty})
		require.ErrorContains(t, err, emptyCondition)

		// The item is read first.
		_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: missingRange, ConditionExpression: empty})
		require.ErrorContains(t, err, "One of the required keys was not given a value")

		// A condition that was not sent is none.
		_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: item})
		require.NoError(t, err)
	})

	t.Run("Delete", func(t *testing.T) {
		_, err := table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key, ConditionExpression: empty})
		require.ErrorContains(t, err, emptyCondition)

		_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: missingRange, ConditionExpression: empty})
		require.ErrorContains(t, err, wrongKeyCountMsg)
	})

	t.Run("Update", func(t *testing.T) {
		in := func() *types.UpdateItemInput {
			return &types.UpdateItemInput{TableName: &table.Name, Key: key, EmptyExpressions: types.UpdateExpr}
		}

		_, err := table.Update(in())
		require.ErrorContains(t, err, emptyUpdate)

		// The update is read before the condition, and its syntax before the next one's.
		withBadCondition := in()
		withBadCondition.ConditionExpression = new("= =")

		_, err = table.Update(withBadCondition)
		require.ErrorContains(t, err, emptyUpdate)

		withBadUpdate := &types.UpdateItemInput{TableName: &table.Name, Key: key, UpdateExpression: "SET =", ConditionExpression: empty}
		_, err = table.Update(withBadUpdate)
		require.ErrorContains(t, err, "Invalid UpdateExpression: Syntax error")

		withEmptyCondition := &types.UpdateItemInput{
			TableName: &table.Name, Key: key, UpdateExpression: "SET a = :a", ConditionExpression: empty,
			ExpressionAttributeValues: map[string]*types.Item{":a": {S: new("x")}},
		}
		_, err = table.Update(withEmptyCondition)
		require.ErrorContains(t, err, emptyCondition)

		// The key is read first.
		badKey := in()
		badKey.Key = missingRange

		_, err = table.Update(badKey)
		require.ErrorContains(t, err, wrongKeyCountMsg)
	})

	t.Run("GetItem", func(t *testing.T) {
		_, err := table.GetItem(key, empty, nil)
		require.ErrorContains(t, err, emptyProjection)

		// The projection is read before the key.
		_, err = table.GetItem(missingRange, empty, nil)
		require.ErrorContains(t, err, emptyProjection)

		_, err = table.GetItem(key, nil, nil)
		require.NoError(t, err)
	})

	t.Run("BatchGetItem", func(t *testing.T) {
		_, err := table.BatchGetItem([]map[string]*types.Item{key}, empty, nil)
		require.ErrorContains(t, err, emptyProjection)

		// The keys are read first.
		_, err = table.BatchGetItem([]map[string]*types.Item{missingRange}, empty, nil)
		require.ErrorContains(t, err, wrongKeyCountMsg)
	})

	t.Run("TransactionItem", func(t *testing.T) {
		// An item that sent "" has an expression, so its placeholder keys are checked first.
		op := WriteValues{Operations: 1, Sized: LabeledWriteExpressions(nil, empty), Names: map[string]string{"bad": "x"}}
		require.ErrorContains(t, ValidateWriteValues([]WriteValues{op}), "ExpressionAttributeNames contains invalid key")

		// Without an expression the keys are not read.
		none := WriteValues{Operations: 1, Names: map[string]string{"bad": "x"}}
		require.NoError(t, ValidateWriteValues([]WriteValues{none}))

		// The "" itself is read when the item is applied.
		_, err := table.PutInTransaction(&types.PutItemInput{TableName: &table.Name, Item: item, ConditionExpression: empty})
		require.ErrorContains(t, err, emptyCondition)
	})
}
