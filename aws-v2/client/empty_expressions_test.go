package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An expression sent as "" is not an absent one, and a names or values map sent as {} is an
// error when the request has an expression (#336). The same table of cases runs in the server's
// package (server/empty_expressions_test.go).
func TestEmptyExpressions(t *testing.T) {
	cli := setupClient(tableName)
	require.NoError(t, ensurePokemonTable(cli))
	require.NoError(t, createPokemon(cli, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

	ctx := context.Background()
	table := aws.String(tableName)
	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}
	empty := aws.String("")
	names := map[string]string{}
	values := map[string]dynamodbtypes.AttributeValue{}
	emptyText := func(label string) string { return "Invalid " + label + ": The expression can not be empty;" }

	tests := []struct {
		name string
		call func() error
		want string
	}{
		{"GetItemProjection", func() error {
			_, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ProjectionExpression: empty})
			return err
		}, emptyText("ProjectionExpression")},
		{"GetItemNames", func() error {
			_, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ProjectionExpression: aws.String("id"), ExpressionAttributeNames: names})
			return err
		}, "ExpressionAttributeNames must not be empty"},
		{"GetItemNamesWithoutExpression", func() error {
			_, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ExpressionAttributeNames: names})
			return err
		}, ""},
		{"BatchGetProjection", func() error {
			_, err := cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				tableName: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, ProjectionExpression: empty},
			}})
			return err
		}, emptyText("ProjectionExpression")},
		{"TransactGetProjection", func() error {
			_, err := cli.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{
				Get: &dynamodbtypes.Get{TableName: table, Key: key, ProjectionExpression: empty},
			}}})
			return err
		}, emptyText("ProjectionExpression")},
		{"PutCondition", func() error {
			_, err := cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: key, ConditionExpression: empty})
			return err
		}, emptyText("ConditionExpression")},
		{"DeleteCondition", func() error {
			_, err := cli.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionExpression: empty})
			return err
		}, emptyText("ConditionExpression")},
		{"UpdateExpression", func() error {
			_, err := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: empty})
			return err
		}, emptyText("UpdateExpression")},
		{"UpdateConditionAfterUpdate", func() error {
			_, err := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: empty, ConditionExpression: empty})
			return err
		}, emptyText("UpdateExpression")},
		{"UpdateValues", func() error {
			_, err := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: empty, ExpressionAttributeValues: values})
			return err
		}, "ExpressionAttributeValues must not be empty"},
		{"QueryKeyCondition", func() error {
			_, err := cli.Query(ctx, &dynamodb.QueryInput{TableName: table, KeyConditionExpression: empty})
			return err
		}, emptyText("KeyConditionExpression")},
		{"QueryFilter", func() error {
			_, err := cli.Query(ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String("id = :c"), FilterExpression: empty,
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":c": &dynamodbtypes.AttributeValueMemberS{Value: "001"}},
			})
			return err
		}, emptyText("FilterExpression")},
		{"ScanFilter", func() error {
			_, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: empty})
			return err
		}, emptyText("FilterExpression")},
		{"ScanProjection", func() error {
			_, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: table, ProjectionExpression: empty})
			return err
		}, emptyText("ProjectionExpression")},
		{"ScanNamesWithoutExpression", func() error {
			_, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: table, ExpressionAttributeNames: names})
			return err
		}, ""},
		{"TransactConditionCheck", func() error {
			_, err := cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				ConditionCheck: &dynamodbtypes.ConditionCheck{TableName: table, Key: key, ConditionExpression: empty},
			}}})
			return err
		}, emptyText("ConditionExpression")},
		{"TransactUpdateNames", func() error {
			_, err := cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{TableName: table, Key: key, UpdateExpression: aws.String("REMOVE zz"), ExpressionAttributeNames: names},
			}}})
			return err
		}, "ExpressionAttributeNames must not be empty"},
		{"TransactConditionCheckValues", func() error {
			_, err := cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(id)"), ExpressionAttributeValues: values,
				},
			}}})
			return err
		}, "ExpressionAttributeValues must not be empty"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call()
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.want)
		})
	}
}
