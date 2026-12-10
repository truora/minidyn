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

// An entry of ExpressionAttributeNames that no expression uses is an error of a TransactGetItems
// item, after the syntax of its projection and before its key, in item order, as in DynamoDB Local
// (#181).
func TestTransactGetItemsUnusedNames(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	require.NoError(t, ensurePokemonTable(client))

	s := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
	ok := map[string]dynamodbtypes.AttributeValue{"id": s("1")}
	wrong := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}
	unused := map[string]string{"#u": "x"}
	get := func(key map[string]dynamodbtypes.AttributeValue, projection string, names map[string]string) dynamodbtypes.TransactGetItem {
		g := &dynamodbtypes.Get{TableName: aws.String(tableName), Key: key, ExpressionAttributeNames: names}
		if projection != "" {
			g.ProjectionExpression = aws.String(projection)
		}

		return dynamodbtypes.TransactGetItem{Get: g}
	}

	const unusedMessage = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u} | keys: #u"

	tests := []struct {
		name    string
		items   []dynamodbtypes.TransactGetItem
		message string // of a ValidationException; empty: the transaction is cancelled
	}{
		{"alone", []dynamodbtypes.TransactGetItem{get(ok, "id", unused)}, unusedMessage},
		{"before the key of its item", []dynamodbtypes.TransactGetItem{get(wrong, "id", unused)}, unusedMessage},
		{"before the key of a later item", []dynamodbtypes.TransactGetItem{get(ok, "id", unused), get(wrong, "", nil)}, unusedMessage},
		{"after the key of an earlier item", []dynamodbtypes.TransactGetItem{get(wrong, "", nil), get(ok, "id", unused)}, ""},
		// a name is used when it is a token of the projection, not when its text is part of another
		{
			"a name that starts another",
			[]dynamodbtypes.TransactGetItem{get(ok, "#ab", map[string]string{"#a": "x", "#ab": "y"})},
			"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a} | keys: #a",
		},
		{"after the syntax of its projection", []dynamodbtypes.TransactGetItem{get(ok, "a b", unused)}, `Invalid ProjectionExpression: Syntax error; token: "b", near: "a b"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: tt.items})

			if tt.message == "" {
				var canceled *dynamodbtypes.TransactionCanceledException

				require.ErrorAs(t, err, &canceled)

				return
			}

			var apiErr smithy.APIError

			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, "ValidationException", apiErr.ErrorCode())
			require.Equal(t, tt.message, apiErr.ErrorMessage())
		})
	}
}
