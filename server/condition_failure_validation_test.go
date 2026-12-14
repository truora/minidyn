package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

func putNamedItem(t *testing.T, cli *dynamodb.Client, id, name string) {
	t.Helper()

	_, err := cli.PutItem(context.Background(), &dynamodb.PutItemInput{
		TableName: aws.String("pokemons"),
		Item: map[string]ddbtypes.AttributeValue{
			"id":   &ddbtypes.AttributeValueMemberS{Value: id},
			"name": &ddbtypes.AttributeValueMemberS{Value: name},
		},
	})
	require.NoError(t, err)
}

func newPokemonsClient(t *testing.T) *dynamodb.Client {
	t.Helper()

	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	cli := newTestDynamoClient(t, ts.URL)
	makeBasicTable(t, cli, "pokemons", "id")

	return cli
}

// DynamoDB Local accepts the mode inside a transaction; minidyn follows the API reference
// (Valid Values: ALL_OLD | NONE) and rejects the whole transaction before any write.
func TestServerTransactionInvalidReturnValuesOnConditionCheckFailureIsRejected(t *testing.T) {
	ctx := context.Background()
	key := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "001"}}
	const bogus = ddbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")
	cond := aws.String("attribute_not_exists(id)")

	items := map[string]ddbtypes.TransactWriteItem{
		"Put": {Put: &ddbtypes.Put{
			TableName: aws.String("pokemons"), Item: key, ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: bogus,
		}},
		"Delete": {Delete: &ddbtypes.Delete{
			TableName: aws.String("pokemons"), Key: key, ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: bogus,
		}},
		"Update": {Update: &ddbtypes.Update{
			TableName: aws.String("pokemons"), Key: key, ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: bogus,
			UpdateExpression:          aws.String("SET #n = :v"),
			ExpressionAttributeNames:  map[string]string{"#n": "name"},
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberS{Value: "x"}},
		}},
		"ConditionCheck": {ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: aws.String("pokemons"), Key: key, ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: bogus,
		}},
	}

	shapes := map[string]string{"Put": "put", "Delete": "delete", "Update": "update", "ConditionCheck": "conditionCheck"}

	for name, item := range items {
		t.Run(name, func(t *testing.T) {
			cli := newPokemonsClient(t)

			putNamedItem(t, cli, "001", "Bulbasaur")

			_, err := cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []ddbtypes.TransactWriteItem{item},
			})
			require.Error(t, err)

			_, isCancelled := errors.AsType[*ddbtypes.TransactionCanceledException](err)
			require.False(t, isCancelled, "%v", err)

			var apiErr smithy.APIError

			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, "ValidationException", apiErr.ErrorCode())
			require.Equal(t,
				"1 validation error detected: Value 'BOGUS' at 'transactItems.1.member."+shapes[name]+".returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]",
				apiErr.ErrorMessage())

			// Rejected before any write: the stored item is untouched.
			got, gerr := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("pokemons"), Key: key})
			require.NoError(t, gerr)
			require.Equal(t, "Bulbasaur", got.Item["name"].(*ddbtypes.AttributeValueMemberS).Value)
		})
	}
}
