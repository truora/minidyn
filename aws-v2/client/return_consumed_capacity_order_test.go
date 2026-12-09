package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one is rejected, as the docs say,
// only when nothing else in the request would fail (#243): any other problem is reported first, and a
// request that has none is rejected before it writes (a batch or transaction write reads it first, #448).
func TestReturnConsumedCapacityIsTheLastCheck(t *testing.T) {
	const modeText = "'FOO' at 'returnConsumedCapacity'"

	ctx := context.Background()
	table := aws.String("pokemons")
	missing := aws.String("missing")
	item := map[string]dynamodbtypes.AttributeValue{"id": batchStr("1")}
	stored := func(c *Client) bool {
		out, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: keyID("1")})
		require.NoError(t, err)

		return len(out.Item) > 0
	}

	tests := []struct {
		name string
		call func(c *Client) error
		want string
	}{
		{"PutMissingTable", func(c *Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: missing, Item: item, ReturnConsumedCapacity: "FOO"})
			return err
		}, "non-existent table"},
		{"PutMissingKey", func(c *Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: map[string]dynamodbtypes.AttributeValue{}, ReturnConsumedCapacity: "FOO"})
			return err
		}, "One of the required keys was not given a value"},
		{"PutUnusedValue", func(c *Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: table, Item: item, ConditionExpression: aws.String("attribute_not_exists(id)"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":u": batchStr("y")}, ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "unused in expressions"},
		{"Put", func(c *Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: item, ReturnConsumedCapacity: "FOO"})
			return err
		}, modeText},
		{"UpdateMissingKey", func(c *Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: map[string]dynamodbtypes.AttributeValue{}, UpdateExpression: aws.String("REMOVE a"), ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "The number of conditions on the keys is invalid"},
		{"UpdateSyntaxError", func(c *Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: keyID("1"), UpdateExpression: aws.String("SET"), ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "Invalid UpdateExpression"},
		{"Update", func(c *Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: keyID("1"), UpdateExpression: aws.String("REMOVE a"), ReturnConsumedCapacity: "FOO",
			})
			return err
		}, modeText},
		{"DeleteMissingTable", func(c *Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: missing, Key: keyID("1"), ReturnConsumedCapacity: "FOO"})
			return err
		}, "non-existent table"},
		{"Delete", func(c *Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: keyID("1"), ReturnConsumedCapacity: "FOO"})
			return err
		}, modeText},
		{"GetMissingKey", func(c *Client) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: map[string]dynamodbtypes.AttributeValue{}, ReturnConsumedCapacity: "FOO"})
			return err
		}, "The number of conditions on the keys is invalid"},
		{"Get", func(c *Client) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: keyID("1"), ReturnConsumedCapacity: "FOO"})
			return err
		}, modeText},
		{"QueryMissingTable", func(c *Client) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: missing, KeyConditionExpression: aws.String("id = :i"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":i": batchStr("1")}, ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "non-existent table"},
		{"ScanMissingTable", func(c *Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: missing, ReturnConsumedCapacity: "FOO"})
			return err
		}, "non-existent table"},
		{"Scan", func(c *Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: table, ReturnConsumedCapacity: "FOO"})
			return err
		}, modeText},
		{"BatchGetMissingTable", func(c *Client) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
				RequestItems:           map[string]dynamodbtypes.KeysAndAttributes{"missing": {Keys: []batchKey{keyID("1")}}},
				ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "non-existent table"},
		{"TransactGetMissingTable", func(c *Client) error {
			_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{
				TransactItems:          []dynamodbtypes.TransactGetItem{getTransactItem("missing", "1")},
				ReturnConsumedCapacity: "FOO",
			})
			return err
		}, "non-existent table"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := pokemonsClient(t)

			require.ErrorContains(t, tt.call(c), tt.want)
			require.False(t, stored(c), "a rejected request writes nothing")
		})
	}
}
