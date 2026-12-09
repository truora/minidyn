package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

// The names an item of a TransactWriteItems does not use are reported in the item's turn, ahead of
// the shape of the items after it, as in DynamoDB Local (#243): an unused name in the first item
// and an empty second item is the unused name. An item before it still comes first.
func TestServerTransactWriteUnusedNameInTheItemsTurn(t *testing.T) {
	const unusedText = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"

	ctx := context.Background()
	check := TransactWriteItem{ConditionCheck: &ConditionCheck{
		TableName: aws.String("pokemons"), Key: idKey("1"), ConditionExpression: aws.String("attribute_exists(id)"),
		ExpressionAttributeNames: map[string]string{"#u": "u"},
	}}

	run := func(items ...TransactWriteItem) error {
		_, err := newServerWithPokemonTable(t).TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: items})

		return err
	}

	require.ErrorContains(t, run(check, TransactWriteItem{}), unusedText)
	require.ErrorContains(t, run(TransactWriteItem{}, check), "TransactWriteRequest should contain Delete or Put or Update request")
}
