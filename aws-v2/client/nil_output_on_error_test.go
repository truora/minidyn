package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The AWS SDK v2 client returns a nil output with every error (#509): every generated operation
// does `if err != nil { return nil, err }`. This client must too, so code that reads the output
// before the error fails the same way against it and against DynamoDB.
func TestEveryOperationAnswersAnErrorWithANilOutput(t *testing.T) {
	ctx := context.Background()
	table := aws.String(tableName)
	missing := aws.String("missing")
	noKey := map[string]dynamodbtypes.AttributeValue{"name": &dynamodbtypes.AttributeValueMemberS{Value: "x"}}

	put := func(id string) dynamodbtypes.WriteRequest {
		return dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: pokemonKey(id)}}
	}

	tests := []struct {
		name string
		arm  func(c *Client)
		// call returns whether the output is nil, and the error
		call func(c *Client) (bool, error)
	}{
		{"CreateTable", nil, func(c *Client) (bool, error) {
			out, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{TableName: table})
			return out == nil, err
		}},
		{"DeleteTable", nil, func(c *Client) (bool, error) {
			out, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: missing})
			return out == nil, err
		}},
		{"UpdateTable missing table", nil, func(c *Client) (bool, error) {
			out, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: missing})
			return out == nil, err
		}},
		{"UpdateTable rejected by the table", nil, func(c *Client) (bool, error) {
			// the table rejects an update of an index it does not have
			out, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{
				TableName: table,
				GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{{
					Update: &dynamodbtypes.UpdateGlobalSecondaryIndexAction{
						IndexName:             aws.String("nope"),
						ProvisionedThroughput: &dynamodbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)},
					},
				}},
			})
			return out == nil, err
		}},
		{"DescribeTable", nil, func(c *Client) (bool, error) {
			out, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: missing})
			return out == nil, err
		}},
		{"ListTables", nil, func(c *Client) (bool, error) {
			out, err := c.ListTables(ctx, &dynamodb.ListTablesInput{Limit: aws.Int32(0)})
			return out == nil, err
		}},
		{"PutItem rejected by the table", nil, func(c *Client) (bool, error) {
			out, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: noKey})
			return out == nil, err
		}},
		{"PutItem failed condition", nil, func(c *Client) (bool, error) {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: pokemonKey("1")})
			require.NoError(t, err)

			out, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: table, Item: pokemonKey("1"), ConditionExpression: aws.String("attribute_not_exists(id)"),
			})

			return out == nil, err
		}},
		{"PutItem missing table", nil, func(c *Client) (bool, error) {
			out, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: missing, Item: pokemonKey("1")})
			return out == nil, err
		}},
		{"DeleteItem", nil, func(c *Client) (bool, error) {
			out, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: noKey})
			return out == nil, err
		}},
		{"UpdateItem", nil, func(c *Client) (bool, error) {
			out, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: noKey})
			return out == nil, err
		}},
		{"GetItem", nil, func(c *Client) (bool, error) {
			out, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: noKey})
			return out == nil, err
		}},
		{"Query", nil, func(c *Client) (bool, error) {
			out, err := c.Query(ctx, &dynamodb.QueryInput{TableName: missing})
			return out == nil, err
		}},
		{"Scan", nil, func(c *Client) (bool, error) {
			out, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: missing})
			return out == nil, err
		}},
		{"BatchWriteItem duplicate key", nil, func(c *Client) (bool, error) {
			out, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
				RequestItems: map[string][]dynamodbtypes.WriteRequest{tableName: {put("1"), put("1")}},
			})

			return out == nil, err
		}},
		{"BatchWriteItem emulated failure", func(c *Client) { setFailureForPins(c) }, func(c *Client) (bool, error) {
			out, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
				RequestItems: map[string][]dynamodbtypes.WriteRequest{tableName: {put("1")}},
			})

			return out == nil, err
		}},
		{"BatchGetItem", nil, func(c *Client) (bool, error) {
			out, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
				RequestItems: map[string]dynamodbtypes.KeysAndAttributes{"missing": {Keys: []map[string]dynamodbtypes.AttributeValue{pokemonKey("1")}}},
			})

			return out == nil, err
		}},
		{"TransactWriteItems", nil, func(c *Client) (bool, error) {
			out, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{})
			return out == nil, err
		}},
		{"TransactGetItems", nil, func(c *Client) (bool, error) {
			out, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{
				TransactItems: []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{TableName: missing, Key: pokemonKey("1")}}},
			})

			return out == nil, err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewClient()
			require.NoError(t, ensurePokemonTable(c))

			if tt.arm != nil {
				tt.arm(c)
			}

			isNil, err := tt.call(c)
			require.Error(t, err)
			require.True(t, isNil, "an error comes with a nil output")
		})
	}
}
