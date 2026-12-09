package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// The cases of this file pin the table ARNs of #348. The AWS API reference says of every TableName
// that "You can also provide the Amazon Resource Name (ARN) of the table in this parameter". DynamoDB
// Local takes the ARN in every operation but the transactions, ignores the region and the account of
// it, and answers with the plain name of the table everywhere: ConsumedCapacity.TableName, the keys
// of Responses, the TableName of a description. minidyn does the same, and follows the
// documentation in the transactions too, which Local answers with a missing table.

const (
	arnOfOrders     = "arn:aws:dynamodb:us-east-1:123456789012:table/orders"
	invalidTableARN = "Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', " +
		"where Resource name must have length less than or equal to 255, Resource name must have length greater than or equal to 3, " +
		"Resource name must satisfyregular expression pattern: [a-zA-Z0-9_.-]+"
)

// tableARNAPI is what the tests of the ARNs call, on the in-memory client and on the server's client.
type tableARNAPI interface {
	DescribeTable(context.Context, *dynamodb.DescribeTableInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	UpdateTable(context.Context, *dynamodb.UpdateTableInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error)
	DeleteTable(context.Context, *dynamodb.DeleteTableInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	DeleteItem(context.Context, *dynamodb.DeleteItemInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(context.Context, *dynamodb.ScanInput, ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	BatchGetItem(context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
	BatchWriteItem(context.Context, *dynamodb.BatchWriteItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)
	TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	TransactGetItems(context.Context, *dynamodb.TransactGetItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
}

func arnKey(id string) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: id}}
}

func arnItem(id string, n string) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{
		"id": &ddbtypes.AttributeValueMemberS{Value: id}, "n": &ddbtypes.AttributeValueMemberN{Value: n},
	}
}

// arnItemOperations runs every item operation with the table named by ref and returns the items it
// leaves. The table has the item "a".
func requireItemOperationsTakeTheARN(t *testing.T, api tableARNAPI, ref string) {
	t.Helper()

	ctx := context.Background()
	table := aws.String(ref)
	total := ddbtypes.ReturnConsumedCapacityTotal

	putB := &dynamodb.PutItemInput{TableName: table, Item: arnItem("b", "1")}
	_, err := api.PutItem(ctx, putB)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(putB.TableName))

	putC := &dynamodb.PutItemInput{TableName: table, Item: arnItem("c", "1"), ReturnConsumedCapacity: total}
	put, err := api.PutItem(ctx, putC)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(putC.TableName))
	require.Equal(t, "orders", aws.ToString(put.ConsumedCapacity.TableName))

	getIn := &dynamodb.GetItemInput{TableName: table, Key: arnKey("b"), ReturnConsumedCapacity: total}
	got, err := api.GetItem(ctx, getIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(getIn.TableName))
	require.Equal(t, arnItem("b", "1"), got.Item)
	require.Equal(t, "orders", aws.ToString(got.ConsumedCapacity.TableName))

	updateIn := &dynamodb.UpdateItemInput{
		TableName: table, Key: arnKey("b"), UpdateExpression: aws.String("SET n = :n"), ReturnConsumedCapacity: total,
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":n": &ddbtypes.AttributeValueMemberN{Value: "2"}},
	}
	updated, err := api.UpdateItem(ctx, updateIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(updateIn.TableName))
	require.Equal(t, "orders", aws.ToString(updated.ConsumedCapacity.TableName))

	queryIn := &dynamodb.QueryInput{
		TableName: table, KeyConditionExpression: aws.String("id = :id"), ReturnConsumedCapacity: total,
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":id": &ddbtypes.AttributeValueMemberS{Value: "b"}},
	}
	queried, err := api.Query(ctx, queryIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(queryIn.TableName))
	require.Equal(t, []map[string]ddbtypes.AttributeValue{arnItem("b", "2")}, queried.Items)
	require.Equal(t, "orders", aws.ToString(queried.ConsumedCapacity.TableName))

	scanIn := &dynamodb.ScanInput{TableName: table, ReturnConsumedCapacity: total}
	scanned, err := api.Scan(ctx, scanIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(scanIn.TableName))
	require.Len(t, scanned.Items, 3)
	require.Equal(t, "orders", aws.ToString(scanned.ConsumedCapacity.TableName))

	deleteIn := &dynamodb.DeleteItemInput{TableName: table, Key: arnKey("c"), ReturnConsumedCapacity: total}
	deleted, err := api.DeleteItem(ctx, deleteIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(deleteIn.TableName))
	require.Equal(t, "orders", aws.ToString(deleted.ConsumedCapacity.TableName))

	// the item is where the plain name finds it
	plain, err := api.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: arnKey("c")})
	require.NoError(t, err)
	require.Empty(t, plain.Item)

	_, err = api.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("orders"), Key: arnKey("b")})
	require.NoError(t, err)
}

func requireBatchesTakeTheARN(t *testing.T, api tableARNAPI, ref string) {
	t.Helper()

	ctx := context.Background()
	total := ddbtypes.ReturnConsumedCapacityTotal

	writeIn := &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]ddbtypes.WriteRequest{ref: {
			{PutRequest: &ddbtypes.PutRequest{Item: arnItem("b", "1")}},
			{PutRequest: &ddbtypes.PutRequest{Item: arnItem("c", "1")}},
		}},
		ReturnConsumedCapacity: total,
	}
	written, err := api.BatchWriteItem(ctx, writeIn)
	require.NoError(t, err)
	require.Equal(t, []string{ref}, mapKeys(writeIn.RequestItems))
	require.Empty(t, written.UnprocessedItems)
	require.Len(t, written.ConsumedCapacity, 1)
	require.Equal(t, "orders", aws.ToString(written.ConsumedCapacity[0].TableName))

	readIn := &dynamodb.BatchGetItemInput{
		RequestItems:           map[string]ddbtypes.KeysAndAttributes{ref: {Keys: []map[string]ddbtypes.AttributeValue{arnKey("b"), arnKey("c")}}},
		ReturnConsumedCapacity: total,
	}
	read, err := api.BatchGetItem(ctx, readIn)
	require.NoError(t, err)
	require.Equal(t, []string{ref}, mapKeys(readIn.RequestItems))
	require.Equal(t, []string{"orders"}, mapKeys(read.Responses))
	require.ElementsMatch(t, []map[string]ddbtypes.AttributeValue{arnItem("b", "1"), arnItem("c", "1")}, read.Responses["orders"])
	require.Len(t, read.ConsumedCapacity, 1)
	require.Equal(t, "orders", aws.ToString(read.ConsumedCapacity[0].TableName))

	deleteBatch := &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]ddbtypes.WriteRequest{ref: {
			{DeleteRequest: &ddbtypes.DeleteRequest{Key: arnKey("b")}},
			{DeleteRequest: &ddbtypes.DeleteRequest{Key: arnKey("c")}},
		}},
	}
	_, err = api.BatchWriteItem(ctx, deleteBatch)
	require.NoError(t, err)
	require.Equal(t, []string{ref}, mapKeys(deleteBatch.RequestItems))
}

func mapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	return keys
}

func requireTransactionsTakeTheARN(t *testing.T, api tableARNAPI, ref string) {
	t.Helper()

	ctx := context.Background()
	table := aws.String(ref)
	total := ddbtypes.ReturnConsumedCapacityTotal

	writeIn := &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddbtypes.TransactWriteItem{
			{Put: &ddbtypes.Put{TableName: table, Item: arnItem("b", "1")}},
			{Update: &ddbtypes.Update{
				TableName: table, Key: arnKey("a"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":n": &ddbtypes.AttributeValueMemberN{Value: "9"}},
			}},
		},
		ReturnConsumedCapacity: total,
	}
	written, err := api.TransactWriteItems(ctx, writeIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(writeIn.TransactItems[0].Put.TableName))
	require.Equal(t, ref, aws.ToString(writeIn.TransactItems[1].Update.TableName))
	require.Len(t, written.ConsumedCapacity, 1)
	require.Equal(t, "orders", aws.ToString(written.ConsumedCapacity[0].TableName))

	checkIn := &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddbtypes.TransactWriteItem{{ConditionCheck: &ddbtypes.ConditionCheck{TableName: table, Key: arnKey("a"), ConditionExpression: aws.String("attribute_exists(id)")}}},
	}
	_, err = api.TransactWriteItems(ctx, checkIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(checkIn.TransactItems[0].ConditionCheck.TableName))

	readIn := &dynamodb.TransactGetItemsInput{
		TransactItems:          []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{TableName: table, Key: arnKey("b")}}, {Get: &ddbtypes.Get{TableName: aws.String("orders"), Key: arnKey("a")}}},
		ReturnConsumedCapacity: total,
	}
	read, err := api.TransactGetItems(ctx, readIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(readIn.TransactItems[0].Get.TableName))
	require.Len(t, read.Responses, 2)
	require.Equal(t, arnItem("b", "1"), read.Responses[0].Item)
	require.Equal(t, arnItem("a", "9"), read.Responses[1].Item)
	require.Len(t, read.ConsumedCapacity, 1)
	require.Equal(t, "orders", aws.ToString(read.ConsumedCapacity[0].TableName))

	deleteIn := &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddbtypes.TransactWriteItem{{Delete: &ddbtypes.Delete{TableName: table, Key: arnKey("b")}}},
	}
	_, err = api.TransactWriteItems(ctx, deleteIn)
	require.NoError(t, err)
	require.Equal(t, ref, aws.ToString(deleteIn.TransactItems[0].Delete.TableName))

	// the ARN and the name are the same table: one item cannot be written twice in a transaction
	_, err = api.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddbtypes.TransactWriteItem{
			{Put: &ddbtypes.Put{TableName: aws.String("orders"), Item: arnItem("d", "1")}},
			{Put: &ddbtypes.Put{TableName: table, Item: arnItem("d", "2")}},
		},
	})
	requireDynamoDBText(t, err, "ValidationException", "Transaction request cannot include multiple operations on one item")

	_, err = api.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{
		{Get: &ddbtypes.Get{TableName: aws.String("orders"), Key: arnKey("a")}},
		{Get: &ddbtypes.Get{TableName: table, Key: arnKey("a")}},
	}})
	requireDynamoDBText(t, err, "ValidationException", "Transaction request cannot include multiple operations on one item")
}

func TestTableARNIsATableNameInEveryOperation(t *testing.T) {
	for _, ref := range []string{
		arnOfOrders,
		"arn:aws:dynamodb:ddblocal:000000000000:table/orders",
		"arn:aws:dynamodb:eu-west-1:1:table/orders",
		"arn:aws:dynamodb::123456789012:table/orders",
		"arn:aws:dynamodb:us-east-1::table/orders",
		"arn:aws:dynamodb:::table/orders",
	} {
		t.Run(ref, func(t *testing.T) {
			api := newARNAPI(t)
			ctx := context.Background()

			_, err := api.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: arnItem("a", "1")})
			require.NoError(t, err)

			requireItemOperationsTakeTheARN(t, api, ref)
			requireBatchesTakeTheARN(t, api, ref)
			requireTransactionsTakeTheARN(t, api, ref)

			describeIn := &dynamodb.DescribeTableInput{TableName: aws.String(ref)}
			desc, err := api.DescribeTable(ctx, describeIn)
			require.NoError(t, err)
			require.Equal(t, ref, aws.ToString(describeIn.TableName))
			require.Equal(t, "orders", aws.ToString(desc.Table.TableName))

			updateIn := &dynamodb.UpdateTableInput{TableName: aws.String(ref), DeletionProtectionEnabled: aws.Bool(true)}
			updated, err := api.UpdateTable(ctx, updateIn)
			require.NoError(t, err)
			require.Equal(t, ref, aws.ToString(updateIn.TableName))
			require.Equal(t, "orders", aws.ToString(updated.TableDescription.TableName))
			require.True(t, aws.ToBool(updated.TableDescription.DeletionProtectionEnabled))

			// the protection of the table is the one set through its name
			_, err = api.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(ref)})
			requireAPIError(t, err, "ValidationException", "Resource cannot be deleted as it is currently protected against deletion. Disable deletion protection first.")

			_, err = api.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("orders"), DeletionProtectionEnabled: aws.Bool(false)})
			require.NoError(t, err)

			deleteIn := &dynamodb.DeleteTableInput{TableName: aws.String(ref)}
			deleted, err := api.DeleteTable(ctx, deleteIn)
			require.NoError(t, err)
			require.Equal(t, ref, aws.ToString(deleteIn.TableName))
			require.Equal(t, "orders", aws.ToString(deleted.TableDescription.TableName))

			_, err = api.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("orders")})
			requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)
		})
	}
}

// What an ARN names is looked up: another table, or one that is not there, is a missing table.
func TestTableARNOfAMissingTableIsAMissingTable(t *testing.T) {
	api := newARNAPI(t)
	ctx := context.Background()
	other := aws.String("arn:aws:dynamodb:us-east-1:123456789012:table/others")

	_, err := api.GetItem(ctx, &dynamodb.GetItemInput{TableName: other, Key: arnKey("a")})
	requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)

	_, err = api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{*other: {Keys: []map[string]ddbtypes.AttributeValue{arnKey("a")}}}})
	requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)

	_, err = api.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{Put: &ddbtypes.Put{TableName: other, Item: arnItem("a", "1")}}}})
	requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)

	// the ARN of a table is not the ARN of its index, nor of its stream
	for _, ref := range []string{arnOfOrders + "/index/idx", arnOfOrders + "/stream/2026-01-01", arnOfOrders + "/"} {
		_, err = api.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(ref), Key: arnKey("a")})
		requireAPIError(t, err, "ValidationException", invalidTableName)
	}
}

// Anything that starts with "arn:" and is not the ARN of a table gets the answer of DynamoDB Local,
// in the operations that take one and in the order of the checks of the table name.
func TestMalformedTableARNsAreRejected(t *testing.T) {
	api := newARNAPI(t)
	ctx := context.Background()

	for ref, message := range map[string]string{
		"arn:foo": invalidTableARN,
		"arn:":    invalidTableARN,
		"arn:aws-cn:dynamodb:us-east-1:1:table/abc": invalidTableARN,
		"arn:aws:s3:us-east-1:1:table/abc":          invalidTableARN,
		"arn:aws:dynamodb:us-east-1:1:index/abc":    invalidTableARN,
		"arn:aws:dynamodb:us-east-1:1:abc":          invalidTableARN,
		"arn:aws:dynamodb:us-east-1:1:table/a:bc":   invalidTableARN,
		"arn:aws:dynamodb:us-east-1:1:table/ab":     invalidTableName,
		"arn:aws:dynamodb:us-east-1:1:table/a b":    invalidTableName,
		"ARN:aws:dynamodb:us-east-1:1:table/abc":    invalidTableName,
	} {
		table := aws.String(ref)

		_, err := api.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: arnKey("a")})
		requireAPIError(t, err, "ValidationException", message)

		_, err = api.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: table})
		requireAPIError(t, err, "ValidationException", message)

		_, err = api.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{ref: {{PutRequest: &ddbtypes.PutRequest{Item: arnItem("a", "1")}}}}})
		requireAPIError(t, err, "ValidationException", message)

		_, err = api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{ref: {Keys: []map[string]ddbtypes.AttributeValue{arnKey("a")}}}})
		requireAPIError(t, err, "ValidationException", message)

		_, err = api.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{Put: &ddbtypes.Put{TableName: table, Item: arnItem("a", "1")}}}})
		requireAPIError(t, err, "ValidationException", message)

		// a TransactGetItems does not check the format of a table name, an ARN included
		_, err = api.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{TableName: table, Key: arnKey("a")}}}})
		requireDynamoDBText(t, err, "ResourceNotFoundException", missingTable)
	}
}

// One table in a batch by its name and by its ARN is one table: the keys of both are read or written,
// and both go in the entry of its name. DynamoDB Local keeps the requests apart and answers only
// one of the two lists in Responses (see e2e/README.md, #348).
func TestBatchWithTheNameAndTheARNOfOneTable(t *testing.T) {
	api := newARNAPI(t)
	ctx := context.Background()

	_, err := api.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
		"orders":    {{PutRequest: &ddbtypes.PutRequest{Item: arnItem("a", "1")}}},
		arnOfOrders: {{PutRequest: &ddbtypes.PutRequest{Item: arnItem("b", "2")}}},
	}})
	require.NoError(t, err)

	read, err := api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
		"orders":    {Keys: []map[string]ddbtypes.AttributeValue{arnKey("a")}},
		arnOfOrders: {Keys: []map[string]ddbtypes.AttributeValue{arnKey("b")}},
	}})
	require.NoError(t, err)
	require.Equal(t, []string{"orders"}, mapKeys(read.Responses))
	require.ElementsMatch(t, []map[string]ddbtypes.AttributeValue{arnItem("a", "1"), arnItem("b", "2")}, read.Responses["orders"])

	// the same key twice is one key named twice
	_, err = api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
		"orders":    {Keys: []map[string]ddbtypes.AttributeValue{arnKey("a")}},
		arnOfOrders: {Keys: []map[string]ddbtypes.AttributeValue{arnKey("a")}},
	}})
	requireAPIErrorStarting(t, err, "ValidationException", "Provided list of item keys contains duplicates")

	_, err = api.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
		"orders":    {{PutRequest: &ddbtypes.PutRequest{Item: arnItem("c", "1")}}},
		arnOfOrders: {{DeleteRequest: &ddbtypes.DeleteRequest{Key: arnKey("c")}}},
	}})
	requireAPIErrorStarting(t, err, "ValidationException", "Provided list of item keys contains duplicates")
}

func newARNAPI(t *testing.T) tableARNAPI {
	t.Helper()

	cli := NewClient()

	_, err := cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName:            aws.String("orders"),
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
	})
	require.NoError(t, err)

	return cli
}

// An emulated failure armed for a table fails the operations that name it by its ARN too.
func TestTableARNHitsTheFailureOfItsTable(t *testing.T) {
	cli := NewClient()
	createDescribedTable(t, cli, "orders", &dynamodb.CreateTableInput{BillingMode: ddbtypes.BillingModePayPerRequest})
	EmulateFailureForTable(cli, "orders", FailureConditionInternalServerError)

	ctx := context.Background()
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "a"}}

	_, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(arnOfOrders), Key: key})
	require.Error(t, err)
	require.ErrorContains(t, err, "InternalServerError")

	_, err = cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{arnOfOrders: {Keys: []map[string]ddbtypes.AttributeValue{key}}}})
	require.ErrorContains(t, err, "InternalServerError")

	_, err = cli.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{TableName: aws.String(arnOfOrders), Key: key}}}})
	require.ErrorContains(t, err, "InternalServerError")

	_, err = cli.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(arnOfOrders)})
	require.ErrorContains(t, err, "InternalServerError")
}

// requireAPIErrorStarting is requireAPIError for an answer that goes on with minidyn's own detail,
// after " | " (D4).
func requireAPIErrorStarting(t *testing.T, err error, code, message string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode())
	require.True(t, apiErr.ErrorMessage() == message || strings.HasPrefix(apiErr.ErrorMessage(), message+" | "), apiErr.ErrorMessage())
}

// A reference that is not there stays not there: resolvedTable does not make a name of nil.
func TestResolvedTableOfNilIsNil(t *testing.T) {
	require.Nil(t, resolvedTable(nil))
	require.Equal(t, "orders", *resolvedTable(aws.String(arnOfOrders)))
	require.Equal(t, "orders", *resolvedTable(aws.String("orders")))
}

// A table named twice in a batch, by its name and by its ARN, is rejected for any of its entries
// that is on its own, as DynamoDB Local does with the reference as the request wrote it: an empty
// list is not merged away into the other.
func TestEmptyListOfOneEntryOfATableNamedTwice(t *testing.T) {
	api := newARNAPI(t)
	ctx := context.Background()

	key := []map[string]ddbtypes.AttributeValue{arnKey("a")}
	put := []ddbtypes.WriteRequest{{PutRequest: &ddbtypes.PutRequest{Item: arnItem("a", "1")}}}

	for _, empty := range []string{"orders", arnOfOrders} {
		other := "orders"
		if empty == "orders" {
			other = arnOfOrders
		}

		_, err := api.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
			empty: {}, other: put,
		}})
		requireAPIError(t, err, "ValidationException", "The batch write request list for a table cannot be null or empty: "+empty)

		_, err = api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
			empty: {Keys: []map[string]ddbtypes.AttributeValue{}}, other: {Keys: key},
		}})
		requireAPIError(t, err, "ValidationException", "The list of keys in RequestItems for BatchGetItem is required: "+empty+" has empty list")
	}

	// alone, the ARN is the reference the answer names
	_, err := api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{arnOfOrders: {Keys: []map[string]ddbtypes.AttributeValue{}}}})
	requireAPIError(t, err, "ValidationException", "The list of keys in RequestItems for BatchGetItem is required: "+arnOfOrders+" has empty list")
}

// A table named twice in a batch, by its name and by its ARN, has the expressions of each entry
// checked, and read with the options of each: the projection and the consistency of one entry do not
// reach the keys of the other. The answer is the one list of the name, and the capacity one entry
// of it (DynamoDB Local answers one entry for each, see e2e/README.md, #348).
func TestOptionsOfEachEntryOfATableNamedTwice(t *testing.T) {
	api := newARNAPI(t)
	ctx := context.Background()

	_, err := api.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
		"orders": {
			{PutRequest: &ddbtypes.PutRequest{Item: arnItem("a", "1")}},
			{PutRequest: &ddbtypes.PutRequest{Item: arnItem("b", "2")}},
		},
	}})
	require.NoError(t, err)

	read := func(byName, byARN ddbtypes.KeysAndAttributes) (*dynamodb.BatchGetItemOutput, error) {
		byName.Keys = []map[string]ddbtypes.AttributeValue{arnKey("a")}
		byARN.Keys = []map[string]ddbtypes.AttributeValue{arnKey("b")}

		return api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
			RequestItems:           map[string]ddbtypes.KeysAndAttributes{"orders": byName, arnOfOrders: byARN},
			ReturnConsumedCapacity: ddbtypes.ReturnConsumedCapacityTotal,
		})
	}

	// the expressions of each entry are checked, whichever comes first
	_, err = read(ddbtypes.KeysAndAttributes{}, ddbtypes.KeysAndAttributes{ProjectionExpression: aws.String("(")})
	requireAPIError(t, err, "ValidationException", `Invalid ProjectionExpression: Syntax error; token: "(", near: "("`)

	_, err = read(ddbtypes.KeysAndAttributes{ProjectionExpression: aws.String("(")}, ddbtypes.KeysAndAttributes{})
	requireAPIError(t, err, "ValidationException", `Invalid ProjectionExpression: Syntax error; token: "(", near: "("`)

	_, err = read(ddbtypes.KeysAndAttributes{}, ddbtypes.KeysAndAttributes{
		ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: map[string]string{"#n": "n", "#x": "n"},
	})
	requireAPIError(t, err, "ValidationException", "Value provided in ExpressionAttributeNames unused in expressions: keys: {#x} | keys: #x")

	// each key is projected as its own entry says, and read as its own entry says
	got, err := read(
		ddbtypes.KeysAndAttributes{ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: map[string]string{"#n": "n"}},
		ddbtypes.KeysAndAttributes{ConsistentRead: aws.Bool(true)},
	)
	require.NoError(t, err)
	require.Equal(t, []string{"orders"}, mapKeys(got.Responses))
	require.ElementsMatch(t, []map[string]ddbtypes.AttributeValue{
		{"n": &ddbtypes.AttributeValueMemberN{Value: "1"}},
		arnItem("b", "2"),
	}, got.Responses["orders"])

	// 0.5 for the eventually consistent read of a, 1 for the consistent read of b
	require.Len(t, got.ConsumedCapacity, 1)
	require.Equal(t, "orders", aws.ToString(got.ConsumedCapacity[0].TableName))
	require.InDelta(t, 1.5, aws.ToFloat64(got.ConsumedCapacity[0].CapacityUnits), 0.001)
}

// The keys of a table named twice that the emulation leaves unprocessed come back together under
// the name, and the emulation counts the keys of the table, not of each entry.
func TestUnprocessedKeysOfATableNamedTwice(t *testing.T) {
	cli := NewClient()
	ctx := context.Background()

	_, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("orders"),
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
	})
	require.NoError(t, err)

	_, err = cli.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
		"orders": {{PutRequest: &ddbtypes.PutRequest{Item: arnItem("a", "1")}}, {PutRequest: &ddbtypes.PutRequest{Item: arnItem("b", "1")}}},
	}})
	require.NoError(t, err)

	var seen []int

	EmulateUnprocessedItems(cli, "orders", func(n int, _ map[string]ddbtypes.AttributeValue) bool {
		seen = append(seen, n)

		return n == 1
	})

	got, err := cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
		"orders":    {Keys: []map[string]ddbtypes.AttributeValue{arnKey("a")}},
		arnOfOrders: {Keys: []map[string]ddbtypes.AttributeValue{arnKey("b")}},
	}})
	require.NoError(t, err)
	require.ElementsMatch(t, []int{0, 1}, seen)
	require.Equal(t, []string{"orders"}, mapKeys(got.UnprocessedKeys))
	require.Len(t, got.UnprocessedKeys["orders"].Keys, 1)
	require.Len(t, got.Responses["orders"], 1)
}
