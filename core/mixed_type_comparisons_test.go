package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// Two values of different types in a comparison are false, not an error, as in DynamoDB Local (#389):
// a condition fails with ConditionalCheckFailed and a filter skips the item.
func TestMixedTypeComparisonsAreFalse(t *testing.T) {
	values := map[string]*types.Item{":v": {S: new("x")}, ":w": {N: new("1")}, ":b": {B: []byte("zz")}}

	for _, text := range []string{":w < :v", ":v <= :w", ":b > :w", ":v >= :b", ":v = :w"} {
		table, err := createPokemonTable()
		require.NoError(t, err)

		_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem()})
		require.NoError(t, err)

		cond := text

		used := onlyUsedPlaceholders(QueryInput{ConditionExpression: &cond, ExpressionAttributeValues: values}).ExpressionAttributeValues

		_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem(), ConditionExpression: &cond, ExpressionAttributeValues: used})
		require.Equal(t, "ConditionalCheckFailedException", errorCode(err), text)

		matched, err := table.MatchConditionCheck(text, nil, values, nkwItem())
		require.NoError(t, err, text)
		require.False(t, matched, text)

		out, err := table.SearchData(onlyUsedPlaceholders(QueryInput{Scan: true, ScanIndexForward: true, FilterExpression: text, ExpressionAttributeValues: values}))
		require.NoError(t, err, text)
		require.Empty(t, out.Items, text)
	}

	table, err := createPokemonTable()
	require.NoError(t, err)

	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem()})
	require.NoError(t, err)

	out, err := table.SearchData(onlyUsedPlaceholders(QueryInput{Scan: true, ScanIndexForward: true, FilterExpression: ":v <> :w", ExpressionAttributeValues: values}))
	require.NoError(t, err)
	require.Len(t, out.Items, 1)
}
