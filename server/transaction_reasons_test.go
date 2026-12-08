package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// A TransactWriteItems judges every item and answers the reason of each one that fails, as
// DynamoDB Local does (#181). An error of the request wins over the reasons, and an item that
// fails is not a second operation on its target.
func TestServerTransactWriteItemsReportsEveryFailingItem(t *testing.T) {
	ctx := context.Background()
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	client := newTestDynamoClient(t, ts.URL)
	makeBasicTable(t, client, "pokemons", "id")

	const table = "pokemons"

	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	key := func(id string) map[string]ddbtypes.AttributeValue {
		return map[string]ddbtypes.AttributeValue{"id": s(id)}
	}
	wrongKey := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberN{Value: "1"}}

	for _, id := range []string{"a", "b"} {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: key(id)})
		require.NoError(t, err)
	}

	check := func(id, cond string) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: aws.String(table), Key: key(id), ConditionExpression: aws.String(cond),
		}}
	}
	del := func(k map[string]ddbtypes.AttributeValue) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{Delete: &ddbtypes.Delete{TableName: aws.String(table), Key: k}}
	}
	update := func(id, condition string) ddbtypes.TransactWriteItem {
		u := &ddbtypes.Update{
			TableName: aws.String(table), Key: key(id), UpdateExpression: aws.String("SET x = :v"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": s("v")},
		}
		if condition != "" {
			u.ConditionExpression = aws.String(condition)
		}

		return ddbtypes.TransactWriteItem{Update: u}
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
		items    []ddbtypes.TransactWriteItem
		codes    []string
		messages []string
		message  string // of a ValidationException
	}{
		{
			name:     "a failed condition and a key of the wrong type",
			items:    []ddbtypes.TransactWriteItem{check("a", notThere), del(wrongKey), check("b", notThere)},
			codes:    []string{ccf, invalid, ccf},
			messages: []string{"The conditional request failed.", mismatch, "The conditional request failed."},
		},
		{
			name:     "the same key of the wrong type in two items",
			items:    []ddbtypes.TransactWriteItem{del(wrongKey), del(wrongKey)},
			codes:    []string{invalid, invalid},
			messages: []string{mismatch, mismatch},
		},
		{
			name:     "an item that does not fail between two that do",
			items:    []ddbtypes.TransactWriteItem{del(wrongKey), check("a", there), del(wrongKey)},
			codes:    []string{invalid, "None", invalid},
			messages: []string{mismatch, "", mismatch},
		},
		{
			name:     "a failed item is not a second operation on its item",
			items:    []ddbtypes.TransactWriteItem{update("a", notThere), update("a", "")},
			codes:    []string{ccf, "None"},
			messages: []string{"The conditional request failed", ""},
		},
		{
			name:     "the second operation is judged by the item before the first",
			items:    []ddbtypes.TransactWriteItem{update("a", ""), check("a", notThere)},
			codes:    []string{"None", ccf},
			messages: []string{"", "The conditional request failed."},
		},
		{
			name:    "a second operation on an item wins over the reasons",
			items:   []ddbtypes.TransactWriteItem{check("a", notThere), update("b", ""), update("b", "")},
			message: "Transaction request cannot include multiple operations on one item",
		},
		{
			name:    "an error of the request wins over the reasons before it",
			items:   []ddbtypes.TransactWriteItem{check("a", notThere), update("b", "attribute_exists(")},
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

			var tce *ddbtypes.TransactionCanceledException

			require.ErrorAs(t, err, &tce)
			require.Len(t, tce.CancellationReasons, len(tt.codes))

			for i, code := range tt.codes {
				require.Equal(t, code, aws.ToString(tce.CancellationReasons[i].Code), i)
				require.Equal(t, tt.messages[i], aws.ToString(tce.CancellationReasons[i].Message), i)
			}
		})
	}
}
