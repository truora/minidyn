package client

import (
	"context"
	"fmt"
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

// tableOperations calls every operation that takes the name of a table with it, against a client
// with no table, and returns what each one answers. CreateTable goes last.
func tableOperations(cli *Client, name string) map[string]error {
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

func TestClientRejectsInvalidTableNames(t *testing.T) {
	cli := NewClient()

	for _, name := range []string{"x", "ab", "a b", "a/b", "a:b", "nén", strings.Repeat("a", 256)} {
		for op, err := range tableOperations(cli, name) {
			t.Run(fmt.Sprintf("%s/%d/%s", op, len(name), name[:min(len(name), 8)]), func(t *testing.T) {
				if op == "TransactGetItems" {
					// DynamoDB Local does not check the format of a name in a TransactGetItems
					requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)

					return
				}

				requireAPIError(t, err, "ValidationException", invalidTableName)
			})
		}
	}
}

// A well-formed name that no table has is still a missing table.
func TestClientTableNamesThatAreValidAreLookedUp(t *testing.T) {
	for _, name := range []string{"abc", "a.b", "a-_.", strings.Repeat("a", 255)} {
		cli := NewClient()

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
func TestClientTableARNsAreNotRejectedByTheNameFormat(t *testing.T) {
	cli := NewClient()

	for op, err := range tableOperations(cli, arnOfTable) {
		switch op {
		case "CreateTable", "ListTables":
			requireAPIError(t, err, "ValidationException", invalidTableName)
		default:
			requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)
		}
	}
}

func TestClientTableNameChecksComeFirst(t *testing.T) {
	cli := NewClient()
	ctx := context.Background()
	createDescribedTable(t, cli, "orders", &dynamodb.CreateTableInput{BillingMode: ddbtypes.BillingModePayPerRequest})

	key := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "a"}}
	names := map[string]string{"#a": "b"}

	// the name comes before the placeholders
	_, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("x"), Key: key, ExpressionAttributeNames: names})
	requireAPIError(t, err, "ValidationException", invalidTableName)

	// a batch checks the names of its tables before it looks for any of them
	_, err = cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
		"zzz": {Keys: []map[string]ddbtypes.AttributeValue{key}}, "x": {Keys: []map[string]ddbtypes.AttributeValue{key}},
	}})
	requireAPIError(t, err, "ValidationException", invalidTableName)

	_, err = cli.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
		"zzz": {{PutRequest: &ddbtypes.PutRequest{Item: key}}}, "x": {{PutRequest: &ddbtypes.PutRequest{Item: key}}},
	}})
	requireAPIError(t, err, "ValidationException", invalidTableName)

	// a transaction reads its items in order: a missing table before, or a bad name, as it comes
	put := func(table string) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{TableName: aws.String(table), Item: key}}
	}

	_, err = cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{put("zzz"), put("x")}})
	requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)

	// the item of the table that exists carries its key: the key of an item is checked in its turn,
	// before the name of the next one (#450)
	orders := ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{
		TableName: aws.String("orders"), Item: map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "a"}},
	}}

	_, err = cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{orders, put("x")}})
	requireAPIError(t, err, "ValidationException", invalidTableName)

	// ListTables checks Limit first
	_, err = cli.ListTables(ctx, &dynamodb.ListTablesInput{ExclusiveStartTableName: aws.String("x"), Limit: aws.Int32(0)})
	requireAPIError(t, err, "ValidationException", "Limit must be greater than or equal to 1 | limit: 0")
}

func TestClientCreateTableChecksTheNameBeforeTheRest(t *testing.T) {
	cli := NewClient()

	_, err := cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{TableName: aws.String("x")})
	requireAPIError(t, err, "ValidationException", invalidTableName)

	_, err = cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{})
	requireAPIError(t, err, "ValidationException", invalidTableName)

	// a table of 255 characters is fine, a table of 3 too
	for _, name := range []string{strings.Repeat("a", 255), "abc"} {
		createDescribedTable(t, cli, name, &dynamodb.CreateTableInput{BillingMode: ddbtypes.BillingModePayPerRequest})
	}
}
