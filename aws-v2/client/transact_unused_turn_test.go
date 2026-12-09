package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The names an item of a TransactWriteItems does not use are reported in the item's turn, ahead of
// the shape of the items after it, as in DynamoDB Local (#243): an unused name in the first item
// and an empty second item is the unused name. An item before it still comes first.
func TestTransactWriteUnusedNameInTheItemsTurn(t *testing.T) {
	const unusedText = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"

	ctx := context.Background()
	check := dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
		TableName: aws.String("pokemons"), Key: keyID("1"), ConditionExpression: aws.String("attribute_exists(id)"),
		ExpressionAttributeNames: map[string]string{"#u": "u"},
	}}

	run := func(items ...dynamodbtypes.TransactWriteItem) error {
		_, err := pokemonsClient(t).TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})

		return err
	}

	require.ErrorContains(t, run(check, dynamodbtypes.TransactWriteItem{}), unusedText)
	require.ErrorContains(t, run(dynamodbtypes.TransactWriteItem{}, check), "TransactWriteRequest should contain Delete or Put or Update request")
}
