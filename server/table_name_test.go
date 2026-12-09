package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The cases of this file pin the validation of table names (#342, #356) and the limits on the
// number of indexes (#342) as DynamoDB Local applies them.

const (
	invalidTableName = "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'"
	missingTable     = "Cannot do operations on a non-existent table"
	arnOfTable       = "arn:aws:dynamodb:us-east-1:123456789012:table/orders"
)

// tableOperations calls every operation that takes the name of a table with it, against a server
// that has no table, and returns what each one answers. CreateTable goes last.
func tableOperations(cli *dynamodb.Client, name string) map[string]error {
	ctx := context.Background()
	key := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "a"}}
	table := aws.String(name)

	results := map[string]error{}
	record := func(op string, err error) { results[op] = err }

	_, err := cli.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: table})
	record("DescribeTable", err)

	_, err = cli.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: table})
	record("DeleteTable", err)

	_, err = cli.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: table, DeletionProtectionEnabled: aws.Bool(true)})
	record("UpdateTable", err)

	_, err = cli.ListTables(ctx, &dynamodb.ListTablesInput{ExclusiveStartTableName: table})
	record("ListTables", err)

	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: key})
	record("PutItem", err)

	_, err = cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key})
	record("GetItem", err)

	_, err = cli.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key})
	record("DeleteItem", err)

	_, err = cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key})
	record("UpdateItem", err)

	_, err = cli.Query(ctx, &dynamodb.QueryInput{
		TableName:                 table,
		KeyConditionExpression:    aws.String("id = :a"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":a": &ddbtypes.AttributeValueMemberS{Value: "a"}},
	})
	record("Query", err)

	_, err = cli.Scan(ctx, &dynamodb.ScanInput{TableName: table})
	record("Scan", err)

	_, err = cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
		RequestItems: map[string]ddbtypes.KeysAndAttributes{name: {Keys: []map[string]ddbtypes.AttributeValue{key}}},
	})
	record("BatchGetItem", err)

	_, err = cli.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]ddbtypes.WriteRequest{name: {{PutRequest: &ddbtypes.PutRequest{Item: key}}}},
	})
	record("BatchWriteItem", err)

	_, err = cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddbtypes.TransactWriteItem{{Put: &ddbtypes.Put{TableName: table, Item: key}}},
	})
	record("TransactWriteItems", err)

	_, err = cli.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{
		TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{TableName: table, Key: key}}},
	})
	record("TransactGetItems", err)

	// last, so a name that is fine creates its table after the others looked for it
	_, err = cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            table,
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
	})
	record("CreateTable", err)

	return results
}

func TestServerRejectsInvalidTableNames(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)

	for _, name := range []string{"x", "ab", "a b", "a/b", "a:b", "nén", strings.Repeat("a", 256)} {
		for op, err := range tableOperations(cli, name) {
			t.Run(fmt.Sprintf("%s/%d/%s", op, len(name), name[:min(len(name), 8)]), func(t *testing.T) {
				if op == "TransactGetItems" {
					// DynamoDB Local does not check the format of a name in a TransactGetItems
					requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)

					return
				}

				requireServerAPIError(t, err, "ValidationException", invalidTableName)
			})
		}
	}
}

// A well-formed name that no table has is still a missing table.
func TestServerTableNamesThatAreValidAreLookedUp(t *testing.T) {
	for _, name := range []string{"abc", "a.b", "a-_.", strings.Repeat("a", 255)} {
		ts := httptest.NewServer(NewServer())
		t.Cleanup(ts.Close)

		cli := newTestDynamoClient(t, ts.URL)

		for op, err := range tableOperations(cli, name) {
			switch op {
			case "CreateTable", "ListTables":
				require.NoError(t, err, op+" "+name)
			default:
				requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)
			}
		}
	}
}

// A table ARN is no table name for CreateTable and ListTables, and it is left to the lookup
// in the other operations: DynamoDB Local reads it as the table it names (#348).
func TestServerTableARNsAreNotRejectedByTheNameFormat(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)

	for op, err := range tableOperations(cli, arnOfTable) {
		switch op {
		case "CreateTable", "ListTables":
			requireServerAPIError(t, err, "ValidationException", invalidTableName)
		default:
			requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)
		}
	}
}

func TestServerTableNameChecksComeFirst(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()
	makeBasicTable(t, cli, "orders", "id")

	key := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "a"}}
	names := map[string]string{"#a": "b"}

	// the name comes before the placeholders
	_, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("x"), Key: key, ExpressionAttributeNames: names})
	requireServerAPIError(t, err, "ValidationException", invalidTableName)

	// a batch checks the names of its tables before it looks for any of them
	_, err = cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
		"zzz": {Keys: []map[string]ddbtypes.AttributeValue{key}}, "x": {Keys: []map[string]ddbtypes.AttributeValue{key}},
	}})
	requireServerAPIError(t, err, "ValidationException", invalidTableName)

	_, err = cli.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
		"zzz": {{PutRequest: &ddbtypes.PutRequest{Item: key}}}, "x": {{PutRequest: &ddbtypes.PutRequest{Item: key}}},
	}})
	requireServerAPIError(t, err, "ValidationException", invalidTableName)

	// a transaction reads its items in order: a missing table before, or a bad name, as it comes
	put := func(table string) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{TableName: aws.String(table), Item: key}}
	}

	_, err = cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{put("zzz"), put("x")}})
	requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)

	_, err = cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{put("orders"), put("x")}})
	requireServerAPIError(t, err, "ValidationException", invalidTableName)

	// ListTables checks Limit first
	_, err = cli.ListTables(ctx, &dynamodb.ListTablesInput{ExclusiveStartTableName: aws.String("x"), Limit: aws.Int32(0)})
	requireServerAPIError(t, err, "ValidationException", "Limit must be greater than or equal to 1 | limit: 0")
}

func TestServerCreateTableChecksTheNameBeforeTheRest(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)

	_, err := cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{TableName: aws.String("x")}, skipInputValidation)
	requireServerAPIError(t, err, "ValidationException", invalidTableName)

	_, err = cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{}, skipInputValidation)
	requireServerAPIError(t, err, "ValidationException", invalidTableName)

	// a table of 255 characters is fine, a table of 3 too
	makeBasicTable(t, cli, strings.Repeat("a", 255), "id")
	makeBasicTable(t, cli, "abc", "id")
}
