package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An expression that does not parse reads the same in every operation: DynamoDB's label, the token
// it rejects and its context (#188).
func TestClientSyntaxErrorTextOfEveryOperation(t *testing.T) {
	cli := setupClient(tableName)
	ctx := context.Background()

	require.NoError(t, ensurePokemonTable(cli))

	str := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	key := map[string]ddbtypes.AttributeValue{"id": str("a")}
	v := map[string]ddbtypes.AttributeValue{":v": str("x")}

	const (
		cond = `Invalid ConditionExpression: Syntax error; token: "<EOF>", near: "AND"`
		upd  = `Invalid UpdateExpression: Syntax error; token: "=", near: "= ="`
		proj = `Invalid ProjectionExpression: Syntax error; token: "<EOF>", near: ","`
	)

	ops := map[string]struct {
		call func() error
		want string
	}{
		"PutItem": {func() error {
			_, err := cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: key, ConditionExpression: aws.String("id = :v AND"), ExpressionAttributeValues: v})
			return err
		}, cond},
		"DeleteItem": {func() error {
			_, err := cli.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(tableName), Key: key, ConditionExpression: aws.String("id = :v AND"), ExpressionAttributeValues: v})
			return err
		}, cond},
		"UpdateItem update": {func() error {
			_, err := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String("SET n = =")})
			return err
		}, upd},
		"UpdateItem bare SET": {func() error {
			_, err := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String("SET")})
			return err
		}, `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"`},
		"UpdateItem condition": {func() error {
			_, err := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String("REMOVE a"), ConditionExpression: aws.String("id = :v AND"), ExpressionAttributeValues: v})
			return err
		}, cond},
		"Scan filter": {func() error {
			_, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), FilterExpression: aws.String("id = :v AND"), ExpressionAttributeValues: v})
			return err
		}, `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "AND"`},
		"Scan single name filter": {func() error {
			_, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), FilterExpression: aws.String("a")})
			return err
		}, `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "a"`},
		"Scan projection": {func() error {
			_, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), ProjectionExpression: aws.String("a,")})
			return err
		}, proj},
		"Query key condition": {func() error {
			_, err := cli.Query(ctx, &dynamodb.QueryInput{TableName: aws.String(tableName), KeyConditionExpression: aws.String("id = :v id"), ExpressionAttributeValues: v})
			return err
		}, `Invalid KeyConditionExpression: Syntax error; token: "id", near: ":v id"`},
		"Query filter": {func() error {
			_, err := cli.Query(ctx, &dynamodb.QueryInput{TableName: aws.String(tableName), KeyConditionExpression: aws.String("id = :v"), FilterExpression: aws.String("a = = :v"), ExpressionAttributeValues: v})
			return err
		}, `Invalid FilterExpression: Syntax error; token: "=", near: "= = :v"`},
		"GetItem projection": {func() error {
			_, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: key, ProjectionExpression: aws.String("a,")})
			return err
		}, proj},
		"BatchGetItem projection": {func() error {
			_, err := cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
				tableName: {Keys: []map[string]ddbtypes.AttributeValue{key}, ProjectionExpression: aws.String("a,")},
			}})
			return err
		}, proj},
		"TransactWriteItems update": {func() error {
			_, err := cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
				{Update: &ddbtypes.Update{TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String("SET n = =")}},
			}})
			return err
		}, upd},
		"TransactWriteItems condition check": {func() error {
			_, err := cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
				{ConditionCheck: &ddbtypes.ConditionCheck{TableName: aws.String(tableName), Key: key, ConditionExpression: aws.String("id = :v AND"), ExpressionAttributeValues: v}},
			}})
			return err
		}, cond},
		"TransactGetItems projection": {func() error {
			_, err := cli.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{
				{Get: &ddbtypes.Get{TableName: aws.String(tableName), Key: key, ProjectionExpression: aws.String("a,")}},
			}})
			return err
		}, proj},
	}

	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			err := op.call()

			require.Error(t, err)
			require.Contains(t, err.Error(), "ValidationException: "+op.want)
		})
	}
}
