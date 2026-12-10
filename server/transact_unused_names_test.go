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

// An entry of ExpressionAttributeNames that no expression uses is an error of a TransactGetItems
// item, after the syntax of its projection and before its key, in item order, as in DynamoDB Local
// (#181).
func TestServerTransactGetItemsUnusedNames(t *testing.T) {
	ctx := context.Background()
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	client := newTestDynamoClient(t, ts.URL)
	makeBasicTable(t, client, "pokemons", "id")

	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	ok := map[string]ddbtypes.AttributeValue{"id": s("1")}
	wrong := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberN{Value: "1"}}
	unused := map[string]string{"#u": "x"}
	get := func(key map[string]ddbtypes.AttributeValue, projection string, names map[string]string) ddbtypes.TransactGetItem {
		g := &ddbtypes.Get{TableName: aws.String("pokemons"), Key: key, ExpressionAttributeNames: names}
		if projection != "" {
			g.ProjectionExpression = aws.String(projection)
		}

		return ddbtypes.TransactGetItem{Get: g}
	}

	const unusedMessage = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u} | keys: #u"

	tests := []struct {
		name    string
		items   []ddbtypes.TransactGetItem
		message string // of a ValidationException; empty: the transaction is cancelled
	}{
		{"alone", []ddbtypes.TransactGetItem{get(ok, "id", unused)}, unusedMessage},
		{"before the key of its item", []ddbtypes.TransactGetItem{get(wrong, "id", unused)}, unusedMessage},
		{"before the key of a later item", []ddbtypes.TransactGetItem{get(ok, "id", unused), get(wrong, "", nil)}, unusedMessage},
		{"after the key of an earlier item", []ddbtypes.TransactGetItem{get(wrong, "", nil), get(ok, "id", unused)}, ""},
		// a name is used when it is a token of the projection, not when its text is part of another
		{
			"a name that starts another",
			[]ddbtypes.TransactGetItem{get(ok, "#ab", map[string]string{"#a": "x", "#ab": "y"})},
			"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a} | keys: #a",
		},
		{"after the syntax of its projection", []ddbtypes.TransactGetItem{get(ok, "a b", unused)}, `Invalid ProjectionExpression: Syntax error; token: "b", near: "a b"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: tt.items})

			if tt.message == "" {
				var canceled *ddbtypes.TransactionCanceledException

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
