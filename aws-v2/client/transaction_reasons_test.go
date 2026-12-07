package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// A TransactWriteItems judges every item and answers the reason of each one that fails, as
// DynamoDB Local does (#181). An error of the request wins over the reasons, and an item that
// fails is not a second operation on its target.
func TestTransactWriteItemsReportsEveryFailingItem(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	require.NoError(t, AddTable(ctx, client, tableName, "id", ""))

	s := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
	key := func(id string) map[string]dynamodbtypes.AttributeValue {
		return map[string]dynamodbtypes.AttributeValue{"id": s(id)}
	}
	wrongKey := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}

	for _, id := range []string{"a", "b"} {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: key(id)})
		require.NoError(t, err)
	}

	check := func(id, cond string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: aws.String(tableName), Key: key(id), ConditionExpression: aws.String(cond),
		}}
	}
	del := func(k map[string]dynamodbtypes.AttributeValue) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: aws.String(tableName), Key: k}}
	}
	update := func(id, condition string) dynamodbtypes.TransactWriteItem {
		u := &dynamodbtypes.Update{
			TableName: aws.String(tableName), Key: key(id), UpdateExpression: aws.String("SET x = :v"),
			ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": s("v")},
		}
		if condition != "" {
			u.ConditionExpression = aws.String(condition)
		}

		return dynamodbtypes.TransactWriteItem{Update: u}
	}

	const (
		ccf      = "ConditionalCheckFailed"
		invalid  = "ValidationError"
		mismatch = "One or more parameter values were invalid: Type mismatch for key"
		notThere = "attribute_not_exists(id)"
		there    = "attribute_exists(id)"
	)

	tests := []struct {
		name     string
		items    []dynamodbtypes.TransactWriteItem
		codes    []string
		messages []string
		message  string // of a ValidationException
	}{
		{
			name:     "a failed condition and a key of the wrong type",
			items:    []dynamodbtypes.TransactWriteItem{check("a", notThere), del(wrongKey), check("b", notThere)},
			codes:    []string{ccf, invalid, ccf},
			messages: []string{"The conditional request failed.", mismatch, "The conditional request failed."},
		},
		{
			name:     "the same key of the wrong type in two items",
			items:    []dynamodbtypes.TransactWriteItem{del(wrongKey), del(wrongKey)},
			codes:    []string{invalid, invalid},
			messages: []string{mismatch, mismatch},
		},
		{
			name:     "an item that does not fail between two that do",
			items:    []dynamodbtypes.TransactWriteItem{del(wrongKey), check("a", there), del(wrongKey)},
			codes:    []string{invalid, "None", invalid},
			messages: []string{mismatch, "", mismatch},
		},
		{
			name:     "a failed item is not a second operation on its item",
			items:    []dynamodbtypes.TransactWriteItem{update("a", notThere), update("a", "")},
			codes:    []string{ccf, "None"},
			messages: []string{"The conditional request failed", ""},
		},
		{
			name:     "the second operation is judged by the item before the first",
			items:    []dynamodbtypes.TransactWriteItem{update("a", ""), check("a", notThere)},
			codes:    []string{"None", ccf},
			messages: []string{"", "The conditional request failed."},
		},
		{
			name:    "a second operation on an item wins over the reasons",
			items:   []dynamodbtypes.TransactWriteItem{check("a", notThere), update("b", ""), update("b", "")},
			message: "Transaction request cannot include multiple operations on one item",
		},
		{
			name:    "an error of the request wins over the reasons before it",
			items:   []dynamodbtypes.TransactWriteItem{check("a", notThere), update("b", "attribute_exists(")},
			message: "Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"(\"",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})

			if tt.message != "" {
				var apiErr smithy.APIError

				require.ErrorAs(t, err, &apiErr)
				require.Equal(t, "ValidationException", apiErr.ErrorCode())
				require.Equal(t, tt.message, apiErr.ErrorMessage())

				return
			}

			var tce *dynamodbtypes.TransactionCanceledException

			require.ErrorAs(t, err, &tce)
			require.Len(t, tce.CancellationReasons, len(tt.codes))

			for i, code := range tt.codes {
				require.Equal(t, code, aws.ToString(tce.CancellationReasons[i].Code), i)
				require.Equal(t, tt.messages[i], aws.ToString(tce.CancellationReasons[i].Message), i)
			}
		})
	}
}
