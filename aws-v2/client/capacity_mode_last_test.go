package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func requireStored(t *testing.T, c *Client, id string, want bool) {
	t.Helper()

	out, err := c.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: keyID(id)})
	require.NoError(t, err)
	require.Equal(t, want, len(out.Item) > 0, "item %s", id)
}

// A BatchWriteItem and a TransactWriteItems report an invalid ReturnConsumedCapacity after every
// other check, right before they write (#448), and write nothing when they report it.
func TestBatchWriteReturnConsumedCapacityIsTheLastCheck(t *testing.T) {
	ctx := context.Background()
	put := func(id string) dynamodbtypes.WriteRequest {
		return dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: keyID(id)}}
	}
	del := func(id string) dynamodbtypes.WriteRequest {
		return dynamodbtypes.WriteRequest{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: keyID(id)}}
	}
	noKey := dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: map[string]dynamodbtypes.AttributeValue{}}}

	tests := []struct {
		name  string
		items map[string][]dynamodbtypes.WriteRequest
		want  string
	}{
		{"MissingTable", map[string][]dynamodbtypes.WriteRequest{"missing": {put("1")}}, "non-existent table"},
		{"InvalidItem", map[string][]dynamodbtypes.WriteRequest{tableName: {put("1"), noKey}}, "Item to put in PutItem cannot be null"},
		{"DuplicateKeys", map[string][]dynamodbtypes.WriteRequest{tableName: {put("1"), del("1")}}, "Provided list of item keys contains duplicates"},
		{"Valid", map[string][]dynamodbtypes.WriteRequest{tableName: {put("1")}}, transactInvalidModeMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := pokemonsClient(t)

			_, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: tt.items, ReturnConsumedCapacity: "FOO"})

			require.ErrorContains(t, err, tt.want)
			requireStored(t, c, "1", false)
		})
	}
}

func TestBatchWriteEmulatedFailureBeatsInvalidMode(t *testing.T) {
	c := pokemonsClient(t)
	EmulateFailure(c, FailureConditionInternalServerError)

	_, err := c.BatchWriteItem(context.Background(), &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]dynamodbtypes.WriteRequest{
			tableName: {{PutRequest: &dynamodbtypes.PutRequest{Item: keyID("1")}}},
		},
		ReturnConsumedCapacity: "FOO",
	})

	require.ErrorIs(t, err, &emulatedInternalServeError)
}

func TestTransactWriteReturnConsumedCapacityIsTheLastCheck(t *testing.T) {
	ctx := context.Background()
	failing := func() dynamodbtypes.TransactWriteItem {
		item := putTransactItem(tableName, "1")
		item.Put.ConditionExpression = aws.String("attribute_exists(id)")

		return item
	}

	tests := []struct {
		name  string
		items []dynamodbtypes.TransactWriteItem
		want  string
	}{
		{"MissingTable", []dynamodbtypes.TransactWriteItem{putTransactItem("missing", "1")}, "non-existent table"},
		{"NoOperation", []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "2"), {}}, "should contain Delete or Put or Update request"},
		{"DuplicateTarget", []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "1"), putTransactItem(tableName, "1")}, "multiple operations on one item"},
		{"ConditionFails", []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "2"), failing()}, "Transaction cancelled"},
		{"Valid", []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "1")}, transactInvalidModeMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := pokemonsClient(t)

			_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tt.items, ReturnConsumedCapacity: "FOO"})

			require.ErrorContains(t, err, tt.want)
			requireStored(t, c, "1", false)
			requireStored(t, c, "2", false)
		})
	}

	t.Run("InvalidRVOCCFBeatsInvalidMode", func(t *testing.T) {
		c := pokemonsClient(t)
		item := putTransactItem(tableName, "1")
		item.Put.ReturnValuesOnConditionCheckFailure = "BOGUS"

		_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []dynamodbtypes.TransactWriteItem{item}, ReturnConsumedCapacity: "FOO",
		})

		requireTransactValidation(t, err, transactBogusShapeMessage)
		requireStored(t, c, "1", false)
	})

	t.Run("TokenMismatchBeatsInvalidMode", func(t *testing.T) {
		c := pokemonsClient(t)

		_, err := c.TransactWriteItems(ctx, tokenInput("tok", putTransactItem(tableName, "1")))
		require.NoError(t, err)

		other := tokenInput("tok", putTransactItem(tableName, "2"))
		other.ReturnConsumedCapacity = "FOO"

		_, err = c.TransactWriteItems(ctx, other)
		requireIdempotentMismatch(t, err)
		requireStored(t, c, "2", false)
	})

	// The rejection comes after the writes were evaluated, so it must not remember the token: the
	// same call with a valid mode applies, and then a repeat that asks for an invalid mode is rejected.
	t.Run("RejectedCallDoesNotUseTheToken", func(t *testing.T) {
		c := pokemonsClient(t)
		items := []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "1")}
		token := aws.String("tok")

		_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{ClientRequestToken: token, TransactItems: items, ReturnConsumedCapacity: "FOO"})
		requireTransactValidation(t, err, transactInvalidModeMessage)
		requireStored(t, c, "1", false)

		_, err = c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{ClientRequestToken: token, TransactItems: items})
		require.NoError(t, err)
		requireStored(t, c, "1", true)

		_, err = c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{ClientRequestToken: token, TransactItems: items, ReturnConsumedCapacity: "FOO"})
		requireTransactValidation(t, err, transactInvalidModeMessage)
	})
}
