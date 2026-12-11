package client

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

func putPokemon(t *testing.T, client FakeClient, id, name string) {
	t.Helper()

	_, err := client.PutItem(context.Background(), &dynamodb.PutItemInput{
		TableName: aws.String(tableName),
		Item: map[string]dynamodbtypes.AttributeValue{
			"id":   &dynamodbtypes.AttributeValueMemberS{Value: id},
			"name": &dynamodbtypes.AttributeValueMemberS{Value: name},
		},
	})
	require.NoError(t, err)
}

// DynamoDB Local accepts the mode inside a transaction; minidyn follows the API reference
// (Valid Values: ALL_OLD | NONE) and rejects the whole transaction before any write.
func TestTransactionInvalidReturnValuesOnConditionCheckFailureIsRejected(t *testing.T) {
	ctx := context.Background()
	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}
	const bogus = dynamodbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")
	cond := aws.String("attribute_not_exists(id)")

	items := map[string]dynamodbtypes.TransactWriteItem{
		"Put": {Put: &dynamodbtypes.Put{
			TableName: aws.String(tableName), Item: key, ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: bogus,
		}},
		"Delete": {Delete: &dynamodbtypes.Delete{
			TableName: aws.String(tableName), Key: key, ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: bogus,
		}},
		"Update": {Update: &dynamodbtypes.Update{
			TableName: aws.String(tableName), Key: key, ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: bogus,
			UpdateExpression:          aws.String("SET #n = :v"),
			ExpressionAttributeNames:  map[string]string{"#n": "name"},
			ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberS{Value: "x"}},
		}},
		"ConditionCheck": {ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: aws.String(tableName), Key: key, ConditionExpression: cond, ReturnValuesOnConditionCheckFailure: bogus,
		}},
	}

	shapes := map[string]string{"Put": "put", "Delete": "delete", "Update": "update", "ConditionCheck": "conditionCheck"}

	for name, item := range items {
		t.Run(name, func(t *testing.T) {
			client := setupClient(tableName)

			require.NoError(t, ensurePokemonTable(client))
			putPokemon(t, client, "001", "Bulbasaur")

			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{item},
			})
			require.Error(t, err)

			_, isCancelled := errors.AsType[*dynamodbtypes.TransactionCanceledException](err)
			require.False(t, isCancelled, "%v", err)

			var apiErr smithy.APIError

			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, "ValidationException", apiErr.ErrorCode())
			require.Equal(t,
				"1 validation error detected: Value 'BOGUS' at 'transactItems.1.member."+shapes[name]+".returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]",
				apiErr.ErrorMessage())

			// Rejected before any write: the stored item is untouched.
			got, gerr := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: key})
			require.NoError(t, gerr)
			require.Equal(t, "Bulbasaur", got.Item["name"].(*dynamodbtypes.AttributeValueMemberS).Value)
		})
	}
}
