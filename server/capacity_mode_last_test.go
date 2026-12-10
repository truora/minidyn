package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

func requireStored(t *testing.T, c *Client, id string, want bool) {
	t.Helper()

	out, err := c.GetItem(context.Background(), &GetItemInput{TableName: aws.String("pokemons"), Key: idKey(id)})
	require.NoError(t, err)
	require.Equal(t, want, len(out.Item) > 0, "item %s", id)
}

// A BatchWriteItem and a TransactWriteItems report an invalid ReturnConsumedCapacity after every
// other check, right before they write (#448), and write nothing when they report it.
func TestServerBatchWriteReturnConsumedCapacityIsTheLastCheck(t *testing.T) {
	ctx := context.Background()
	put := func(id string) WriteRequest { return WriteRequest{PutRequest: &PutRequest{Item: idKey(id)}} }
	del := func(id string) WriteRequest { return WriteRequest{DeleteRequest: &DeleteRequest{Key: idKey(id)}} }

	tests := []struct {
		name  string
		items map[string][]WriteRequest
		want  string
	}{
		{"MissingTable", map[string][]WriteRequest{"missing": {put("1")}}, "non-existent table"},
		{
			"InvalidItem",
			map[string][]WriteRequest{"pokemons": {put("1"), {PutRequest: &PutRequest{Item: map[string]*AttributeValue{}}}}},
			"Item to put in PutItem cannot be null",
		},
		{"DuplicateKeys", map[string][]WriteRequest{"pokemons": {put("1"), del("1")}}, "Provided list of item keys contains duplicates"},
		{"Valid", map[string][]WriteRequest{"pokemons": {put("1")}}, invalidModeMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newServerWithPokemonTable(t)

			_, err := c.BatchWriteItem(ctx, &BatchWriteItemInput{RequestItems: tt.items, ReturnConsumedCapacity: "FOO"})

			require.ErrorContains(t, err, tt.want)
			requireStored(t, c, "1", false)
		})
	}
}

func TestServerBatchWriteEmulatedFailureBeatsInvalidMode(t *testing.T) {
	c := newServerWithPokemonTable(t)
	c.setFailureCondition(emulatedInternalServerError)

	_, err := c.BatchWriteItem(context.Background(), &BatchWriteItemInput{
		RequestItems:           map[string][]WriteRequest{"pokemons": {{PutRequest: &PutRequest{Item: idKey("1")}}}},
		ReturnConsumedCapacity: "FOO",
	})

	require.ErrorIs(t, err, emulatedInternalServerError)
}

func TestServerTransactWriteReturnConsumedCapacityIsTheLastCheck(t *testing.T) {
	ctx := context.Background()
	failing := func() TransactWriteItem {
		item := putTransactItem("pokemons", "1")
		item.Put.ConditionExpression = aws.String("attribute_exists(id)")

		return item
	}

	tests := []struct {
		name  string
		items []TransactWriteItem
		want  string
	}{
		{"MissingTable", []TransactWriteItem{putTransactItem("missing", "1")}, "non-existent table"},
		{"NoOperation", []TransactWriteItem{putTransactItem("pokemons", "2"), {}}, "should contain Delete or Put or Update request"},
		{"DuplicateTarget", []TransactWriteItem{putTransactItem("pokemons", "1"), putTransactItem("pokemons", "1")}, "multiple operations on one item"},
		{"ConditionFails", []TransactWriteItem{putTransactItem("pokemons", "2"), failing()}, "Transaction cancelled"},
		{"Valid", []TransactWriteItem{putTransactItem("pokemons", "1")}, invalidModeMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newServerWithPokemonTable(t)

			_, err := c.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: tt.items, ReturnConsumedCapacity: "FOO"})

			require.ErrorContains(t, err, tt.want)
			requireStored(t, c, "1", false)
			requireStored(t, c, "2", false)
		})
	}

	t.Run("InvalidRVOCCFBeatsInvalidMode", func(t *testing.T) {
		c := newServerWithPokemonTable(t)
		item := putTransactItem("pokemons", "1")
		item.Put.ReturnValuesOnConditionCheckFailure = "BOGUS"

		_, err := c.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{item}, ReturnConsumedCapacity: "FOO"})

		requireValidation(t, err, bogusShapeMessage)
		requireStored(t, c, "1", false)
	})

	t.Run("TokenMismatchBeatsInvalidMode", func(t *testing.T) {
		c := newServerWithPokemonTable(t)

		_, err := c.TransactWriteItems(ctx, tokenInput("tok", putTransactItem("pokemons", "1")))
		require.NoError(t, err)

		other := tokenInput("tok", putTransactItem("pokemons", "2"))
		other.ReturnConsumedCapacity = "FOO"

		_, err = c.TransactWriteItems(ctx, other)
		requireIdempotentMismatch(t, err)
		requireStored(t, c, "2", false)
	})

	// The rejection comes after the writes were evaluated, so it must not remember the token: the
	// same call with a valid mode applies, and then a repeat that asks for an invalid mode is rejected.
	t.Run("RejectedCallDoesNotUseTheToken", func(t *testing.T) {
		c := newServerWithPokemonTable(t)
		items := []TransactWriteItem{putTransactItem("pokemons", "1")}
		token := aws.String("tok")

		_, err := c.TransactWriteItems(ctx, &TransactWriteItemsInput{ClientRequestToken: token, TransactItems: items, ReturnConsumedCapacity: "FOO"})
		requireValidation(t, err, invalidModeMessage)
		requireStored(t, c, "1", false)

		_, err = c.TransactWriteItems(ctx, &TransactWriteItemsInput{ClientRequestToken: token, TransactItems: items})
		require.NoError(t, err)
		requireStored(t, c, "1", true)

		_, err = c.TransactWriteItems(ctx, &TransactWriteItemsInput{ClientRequestToken: token, TransactItems: items, ReturnConsumedCapacity: "FOO"})
		requireValidation(t, err, invalidModeMessage)
	})
}
