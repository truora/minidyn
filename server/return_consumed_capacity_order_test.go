package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs say,
// only when nothing else in the request would fail (#243): any other problem is reported first, and a
// request that has none is rejected before it writes (a batch or transaction write reads it first, #448).
func TestServerReturnConsumedCapacityIsTheLastCheck(t *testing.T) {
	const modeText = "'FOO' at 'returnConsumedCapacity'"

	ctx := context.Background()
	item := map[string]*AttributeValue{"id": {S: aws.String("1")}}
	stored := func(c *Client) bool {
		out, err := c.GetItem(ctx, &GetItemInput{TableName: aws.String("pokemons"), Key: idKey("1")})
		require.NoError(t, err)

		return len(out.Item) > 0
	}

	tests := []struct {
		name string
		call func(c *Client) error
		want string
	}{
		{"PutMissingTable", func(c *Client) error {
			_, err := c.PutItem(ctx, &PutItemInput{TableName: aws.String("missing"), Item: item, ReturnConsumedCapacity: "FOO"})
			return err
		}, "non-existent table"},
		{"PutMissingKey", func(c *Client) error {
			_, err := c.PutItem(ctx, &PutItemInput{TableName: aws.String("pokemons"), Item: map[string]*AttributeValue{}, ReturnConsumedCapacity: "FOO"})
			return err
		}, "One of the required keys was not given a value"},
		{"PutUnusedValue", func(c *Client) error {
			_, err := c.PutItem(ctx, &PutItemInput{
				TableName: aws.String("pokemons"), Item: item, ConditionExpression: aws.String("attribute_not_exists(id)"),
				ExpressionAttributeValues: map[string]*AttributeValue{":u": {S: aws.String("y")}}, ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "unused in expressions"},
		{"Put", func(c *Client) error {
			_, err := c.PutItem(ctx, &PutItemInput{TableName: aws.String("pokemons"), Item: item, ReturnConsumedCapacity: "FOO"})
			return err
		}, modeText},
		{"UpdateMissingKey", func(c *Client) error {
			_, err := c.UpdateItem(ctx, &UpdateItemInput{
				TableName: aws.String("pokemons"), Key: map[string]*AttributeValue{}, UpdateExpression: aws.String("REMOVE a"), ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "The number of conditions on the keys is invalid"},
		{"UpdateSyntaxError", func(c *Client) error {
			_, err := c.UpdateItem(ctx, &UpdateItemInput{
				TableName: aws.String("pokemons"), Key: idKey("1"), UpdateExpression: aws.String("SET"), ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "Invalid UpdateExpression"},
		{"Update", func(c *Client) error {
			_, err := c.UpdateItem(ctx, &UpdateItemInput{
				TableName: aws.String("pokemons"), Key: idKey("1"), UpdateExpression: aws.String("REMOVE a"), ReturnConsumedCapacity: "FOO",
			})
			return err
		}, modeText},
		{"DeleteMissingTable", func(c *Client) error {
			_, err := c.DeleteItem(ctx, &DeleteItemInput{TableName: aws.String("missing"), Key: idKey("1"), ReturnConsumedCapacity: "FOO"})
			return err
		}, "non-existent table"},
		{"Delete", func(c *Client) error {
			_, err := c.DeleteItem(ctx, &DeleteItemInput{TableName: aws.String("pokemons"), Key: idKey("1"), ReturnConsumedCapacity: "FOO"})
			return err
		}, modeText},
		{"GetMissingKey", func(c *Client) error {
			_, err := c.GetItem(ctx, &GetItemInput{TableName: aws.String("pokemons"), Key: map[string]*AttributeValue{}, ReturnConsumedCapacity: "FOO"})
			return err
		}, "The number of conditions on the keys is invalid"},
		{"Get", func(c *Client) error {
			_, err := c.GetItem(ctx, &GetItemInput{TableName: aws.String("pokemons"), Key: idKey("1"), ReturnConsumedCapacity: "FOO"})
			return err
		}, modeText},
		{"QueryMissingTable", func(c *Client) error {
			_, err := c.Query(ctx, &QueryInput{
				TableName: aws.String("missing"), KeyConditionExpression: aws.String("id = :i"),
				ExpressionAttributeValues: map[string]*AttributeValue{":i": {S: aws.String("1")}}, ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "non-existent table"},
		{"ScanMissingTable", func(c *Client) error {
			_, err := c.Scan(ctx, &ScanInput{TableName: aws.String("missing"), ReturnConsumedCapacity: "FOO"})
			return err
		}, "non-existent table"},
		{"Scan", func(c *Client) error {
			_, err := c.Scan(ctx, &ScanInput{TableName: aws.String("pokemons"), ReturnConsumedCapacity: "FOO"})
			return err
		}, modeText},
		{"BatchGetMissingTable", func(c *Client) error {
			_, err := c.BatchGetItem(ctx, &BatchGetItemInput{
				RequestItems:           map[string]KeysAndAttributes{"missing": {Keys: []map[string]*AttributeValue{idKey("1")}}},
				ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "non-existent table"},
		{"TransactGetMissingTable", func(c *Client) error {
			_, err := c.TransactGetItems(ctx, &TransactGetItemsInput{
				TransactItems:          []TransactGetItem{getTransactItem("missing", "1")},
				ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "non-existent table"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newServerWithPokemonTable(t)

			require.ErrorContains(t, tt.call(c), tt.want)
			require.False(t, stored(c), "a rejected request writes nothing")
		})
	}
}
