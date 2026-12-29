package e2e

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The table ARNs of #348. The API reference says of every TableName that "You can also provide the
// Amazon Resource Name (ARN) of the table in this parameter". DynamoDB Local takes the ARN in every
// operation but the two transactions, whatever the region and the account in it, and answers with the
// plain name of the table. The parity tests compare what both take; the divergences are in
// e2e/README.md and asserted engine by engine at the end of this file.

const arnOfOrders = "arn:aws:dynamodb:us-east-1:000000000000:table/orders"

func arnKey(id string) map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}}
}

func arnItem(id string, n string) map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{
		"id": &dynamodbtypes.AttributeValueMemberS{Value: id}, "n": &dynamodbtypes.AttributeValueMemberN{Value: n},
	}
}

// arnIDs lists the ids of items, sorted: the order of a Scan or a batch is not the point.
func arnIDs(items ...[]map[string]dynamodbtypes.AttributeValue) string {
	var ids []string

	for _, list := range items {
		for _, item := range list {
			ids = append(ids, item["id"].(*dynamodbtypes.AttributeValueMemberS).Value+"="+item["n"].(*dynamodbtypes.AttributeValueMemberN).Value)
		}
	}

	slices.Sort(ids)

	return strings.Join(ids, ",")
}

func arnCapacity(ccs ...*dynamodbtypes.ConsumedCapacity) string {
	var names []string

	for _, cc := range ccs {
		names = append(names, aws.ToString(cc.TableName))
	}

	return strings.Join(names, ",")
}

// arnScenario names the table by ref in every operation that takes it, but the transactions, and
// reports what the engine answered.
func arnScenario(ctx context.Context, t *testing.T, client *dynamodb.Client, ref string) []string {
	t.Helper()

	table := aws.String(ref)
	total := dynamodbtypes.ReturnConsumedCapacityTotal

	var out []string

	log := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }

	_, err := client.CreateTable(ctx, tableNameCreate(aws.String("orders")), skipClientValidation)
	require.NoError(t, err)

	put, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: arnItem("a", "1"), ReturnConsumedCapacity: total}, skipClientValidation)
	require.NoError(t, err)
	log("PutItem capacity %s", arnCapacity(put.ConsumedCapacity))

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: arnItem("b", "1")})
	require.NoError(t, err)

	get, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: arnKey("a"), ReturnConsumedCapacity: total}, skipClientValidation)
	require.NoError(t, err)
	log("GetItem %s capacity %s", arnIDs([]map[string]dynamodbtypes.AttributeValue{get.Item}), arnCapacity(get.ConsumedCapacity))

	update, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: table, Key: arnKey("a"), UpdateExpression: aws.String("SET n = :n"), ReturnValues: dynamodbtypes.ReturnValueAllNew,
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":n": &dynamodbtypes.AttributeValueMemberN{Value: "2"}},
		ReturnConsumedCapacity:    total,
	}, skipClientValidation)
	require.NoError(t, err)
	log("UpdateItem %s capacity %s", arnIDs([]map[string]dynamodbtypes.AttributeValue{update.Attributes}), arnCapacity(update.ConsumedCapacity))

	query, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName: table, KeyConditionExpression: aws.String("id = :id"), ReturnConsumedCapacity: total,
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": &dynamodbtypes.AttributeValueMemberS{Value: "a"}},
	}, skipClientValidation)
	require.NoError(t, err)
	log("Query %s capacity %s", arnIDs(query.Items), arnCapacity(query.ConsumedCapacity))

	scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, ReturnConsumedCapacity: total}, skipClientValidation)
	require.NoError(t, err)
	log("Scan %s capacity %s", arnIDs(scan.Items), arnCapacity(scan.ConsumedCapacity))

	written, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]dynamodbtypes.WriteRequest{ref: {
			{PutRequest: &dynamodbtypes.PutRequest{Item: arnItem("c", "1")}},
			{PutRequest: &dynamodbtypes.PutRequest{Item: arnItem("d", "1")}},
		}},
		ReturnConsumedCapacity: total,
	}, skipClientValidation)
	require.NoError(t, err)
	log("BatchWriteItem unprocessed %d capacity %s", len(written.UnprocessedItems), arnCapacity(&written.ConsumedCapacity[0]))

	read, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
		RequestItems: map[string]dynamodbtypes.KeysAndAttributes{ref: {
			Keys: []map[string]dynamodbtypes.AttributeValue{arnKey("a"), arnKey("c"), arnKey("zz")},
		}},
		ReturnConsumedCapacity: total,
	}, skipClientValidation)
	require.NoError(t, err)

	tables := make([]string, 0, len(read.Responses))
	for name := range read.Responses {
		tables = append(tables, name)
	}

	slices.Sort(tables)
	log("BatchGetItem responses %v %s unprocessed %d capacity %s",
		tables, arnIDs(read.Responses["orders"]), len(read.UnprocessedKeys), arnCapacity(&read.ConsumedCapacity[0]))

	_, err = client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]dynamodbtypes.WriteRequest{ref: {{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: arnKey("c")}}}},
	}, skipClientValidation)
	require.NoError(t, err)

	deleted, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: arnKey("d"), ReturnConsumedCapacity: total}, skipClientValidation)
	require.NoError(t, err)
	log("DeleteItem capacity %s", arnCapacity(deleted.ConsumedCapacity))

	// the writes through the ARN are where the plain name finds them
	final, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders")})
	require.NoError(t, err)
	log("Scan by name %s", arnIDs(final.Items))

	described, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: table}, skipClientValidation)
	require.NoError(t, err)
	log("DescribeTable %s items %d", aws.ToString(described.Table.TableName), aws.ToInt64(described.Table.ItemCount))

	updated, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: table, DeletionProtectionEnabled: aws.Bool(true)}, skipClientValidation)
	require.NoError(t, err)
	log("UpdateTable %s protected %t", aws.ToString(updated.TableDescription.TableName), aws.ToBool(updated.TableDescription.DeletionProtectionEnabled))

	_, err = client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: table}, skipClientValidation)
	log("DeleteTable protected %s", answer(err))

	_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("orders"), DeletionProtectionEnabled: aws.Bool(false)})
	require.NoError(t, err)

	dropped, err := client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: table}, skipClientValidation)
	require.NoError(t, err)
	log("DeleteTable %s", aws.ToString(dropped.TableDescription.TableName))

	_, err = client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("orders")})
	log("DescribeTable by name %s", answer(err))

	return out
}

// TestE2E_TableARNs pins every operation that takes a table ARN on Local, and what they answer: the
// plain name of the table, in the capacity, in the keys of Responses and in the description. Any
// region and account are taken, but for an empty one on minidyn.
func TestE2E_TableARNs(t *testing.T) {
	refs := map[string]string{
		"RegionAndAccountOfTheSDK": arnOfOrders,
		"ARNOfLocal":               "arn:aws:dynamodb:ddblocal:000000000000:table/orders",
		"OtherRegionAndAccount":    "arn:aws:dynamodb:eu-west-1:123456789012:table/orders",
		"RegionWithSpaces":         "arn:aws:dynamodb:a b:c/d:table/orders",
	}

	for label, ref := range refs {
		t.Run(label, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
				t.Helper()

				return arnScenario(context.Background(), t, client, ref)
			})
		})
	}

	// Local takes an empty region or account too; minidyn refuses it, as real DynamoDB does whoever
	// calls (#470).
	empty := map[string]struct{ ref, constraint string }{
		"EmptyRegion":           {"arn:aws:dynamodb::000000000000:table/orders", arnE2EFormatConstraint},
		"EmptyAccount":          {"arn:aws:dynamodb:us-east-1::table/orders", "Invalid subscriber ID"},
		"EmptyRegionAndAccount": {"arn:aws:dynamodb:::table/orders", arnE2EFormatConstraint},
	}

	for label, tt := range empty {
		t.Run(label, func(t *testing.T) {
			arnRefusedOnMinidyn(t, tt.ref, tt.constraint)

			t.Run("dynamodb-local-accepts", func(t *testing.T) {
				ctx := context.Background()
				client := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})

				require.Equal(t, arnScenario(ctx, t, client, arnOfOrders), arnScenario(ctx, t, client, tt.ref))
			})
		})
	}
}

// TestE2E_TableARNQuery pins the ARN with an index: it names the table, and Local reads the
// IndexName as a name.
func TestE2E_TableARNQuery(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := context.Background()
		in := tableNameCreate(aws.String("orders"))
		in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String("g"), AttributeType: dynamodbtypes.ScalarAttributeTypeS})
		in.GlobalSecondaryIndexes = []dynamodbtypes.GlobalSecondaryIndex{{
			IndexName:  aws.String("by-g"),
			KeySchema:  []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: dynamodbtypes.KeyTypeHash}},
			Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
		}}

		_, err := client.CreateTable(ctx, in, skipClientValidation)
		require.NoError(t, err)

		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(arnOfOrders), Item: map[string]dynamodbtypes.AttributeValue{
			"id": &dynamodbtypes.AttributeValueMemberS{Value: "a"}, "g": &dynamodbtypes.AttributeValueMemberS{Value: "x"},
		}}, skipClientValidation)
		require.NoError(t, err)

		var out []string

		for _, index := range []string{"by-g", "nope", arnOfOrders + "/index/by-g"} {
			res, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: aws.String(arnOfOrders), IndexName: aws.String(index), KeyConditionExpression: aws.String("g = :g"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":g": &dynamodbtypes.AttributeValueMemberS{Value: "x"}},
				ReturnConsumedCapacity:    dynamodbtypes.ReturnConsumedCapacityIndexes,
			}, skipClientValidation)
			if err != nil {
				out = append(out, answer(err))

				continue
			}

			indexes := make([]string, 0, len(res.ConsumedCapacity.GlobalSecondaryIndexes))
			for name := range res.ConsumedCapacity.GlobalSecondaryIndexes {
				indexes = append(indexes, name)
			}

			out = append(out, fmt.Sprintf("OK %d table %s indexes %v", res.Count, aws.ToString(res.ConsumedCapacity.TableName), indexes))
		}

		return out
	})
}

// TestE2E_TableARNMalformed pins what a name that starts with "arn:" and is not the ARN of a table
// answers, operation by operation: Local's ARN format error, or the table name error when the name
// inside the ARN is not one, on a database with no table.
func TestE2E_TableARNMalformed(t *testing.T) {
	refs := map[string]string{
		"JustThePrefix":     "arn:",
		"Foo":               "arn:foo",
		"OtherService":      "arn:aws:s3:us-east-1:000000000000:table/orders",
		"UpperCaseService":  "arn:aws:DynamoDB:us-east-1:000000000000:table/orders",
		"IndexResource":     "arn:aws:dynamodb:us-east-1:000000000000:index/orders",
		"UpperCaseResource": "arn:aws:dynamodb:us-east-1:000000000000:TABLE/orders",
		"NoResourceType":    "arn:aws:dynamodb:us-east-1:000000000000:orders",
		"NoAccount":         "arn:aws:dynamodb:us-east-1:000000000000",
		"TooManyColons":     "arn:aws:dynamodb:a:b:c:table/orders",
		"ColonInName":       "arn:aws:dynamodb:us-east-1:000000000000:table/ord:ers",
		"NameTooShort":      "arn:aws:dynamodb:us-east-1:000000000000:table/ab",
		"EmptyName":         "arn:aws:dynamodb:us-east-1:000000000000:table/",
		"SpaceInName":       "arn:aws:dynamodb:us-east-1:000000000000:table/or ders",
		"TrailingSpace":     "arn:aws:dynamodb:us-east-1:000000000000:table/orders ",
		"NameTooLong":       "arn:aws:dynamodb:us-east-1:000000000000:table/" + strings.Repeat("a", 256),
		"LongestName":       "arn:aws:dynamodb:us-east-1:000000000000:table/" + strings.Repeat("a", 255),
		"LeadingSpace":      " arn:aws:dynamodb:us-east-1:000000000000:table/orders",
		"UpperCasePrefix":   "ARN:aws:dynamodb:us-east-1:000000000000:table/orders",
	}

	for label, ref := range refs {
		t.Run(label, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) map[string]string {
				t.Helper()

				return tableNameOperations(context.Background(), client, ref)
			})
		})
	}

	// The ARNs real DynamoDB refuses whoever calls, which minidyn follows (#470) and Local does not.
	refused := map[string]struct{ ref, constraint string }{
		"OtherPartition": {"arn:aws-cn:dynamodb:us-east-1:000000000000:table/orders", "Invalid AWS partition"},
		"IndexOfATable":  {"arn:aws:dynamodb:us-east-1:000000000000:table/orders/index/by-g", arnE2EFormatConstraint},
		"StreamOfATable": {"arn:aws:dynamodb:us-east-1:000000000000:table/orders/stream/2026", arnE2EFormatConstraint},
	}

	for label, tt := range refused {
		t.Run(label, func(t *testing.T) { arnRefusedOnMinidyn(t, tt.ref, tt.constraint) })
	}
}

const arnE2EFormatConstraint = "Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', " +
	"where Resource name must have length less than or equal to 255, Resource name must have length greater than or equal to 3, " +
	"Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"

// arnRefusedOnMinidyn asserts that every operation that takes a table answers real DynamoDB's refusal
// of ref on minidyn, and that Local, on a database with no table, never says it. CreateTable and
// ListTables take no ARN, so they are not asked.
func arnRefusedOnMinidyn(t *testing.T, ref, constraint string) {
	t.Helper()

	operations := func(endpoint string) map[string]string {
		got := tableNameOperations(context.Background(), newTracedSDKClient(t, endpoint, &traceRecorder{}), ref)
		delete(got, "CreateTable")
		delete(got, "ListTables")

		return got
	}

	t.Run("minidyn", func(t *testing.T) {
		paths := map[string]string{
			"TransactWriteItems": "transactItems.1.member.put.tableName",
			"TransactGetItems":   "transactItems.1.member.get.tableName",
		}

		for op, got := range operations(setupMinidynEndpoint(t)) {
			path, ok := paths[op]
			if !ok {
				path = "tableName"
			}

			require.Contains(t, got, "1 validation error detected: Value '"+ref+"' at '"+path+"' failed to satisfy constraint: "+constraint, op)
		}
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		for op, got := range operations(setupDynamoDBLocalEndpoint(t)) {
			require.NotContains(t, got, "failed to satisfy constraint: "+constraint, op)
		}
	})
}

// arnAnswer is answer without the operation and the status the SDK puts before the error.
func arnAnswer(err error) string {
	got := answer(err)
	_, after, found := strings.Cut(got, "RequestID: , ")
	if found {
		return after
	}

	return got
}

// arnOneOf checks that what an engine answered is one of the answers.
func arnOneOf(want ...string) func(t *testing.T, got string) {
	return func(t *testing.T, got string) {
		t.Helper()
		require.Contains(t, want, got)
	}
}

// arnOrdersWithAnItem creates the table orders with the item a.
func arnOrdersWithAnItem(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	_, err := client.CreateTable(ctx, tableNameCreate(aws.String("orders")), skipClientValidation)
	require.NoError(t, err)

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: arnItem("a", "1")})
	require.NoError(t, err)
}

// The divergences of #348, in e2e/README.md. Each test asserts what each engine answers, as it can't
// compare them.

// DynamoDB Local answers a missing table to the ARN of an existing table in TransactWriteItems and
// TransactGetItems (awslabs/amazon-dynamodb-local-samples#34). The API reference takes the ARN in
// every TableName, so minidyn takes it.
func TestE2E_TableARNInTransactions(t *testing.T) {
	const missing = "ResourceNotFoundException: Cannot do operations on a non-existent table"

	write := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		arnOrdersWithAnItem(ctx, t, client)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
			{Put: &dynamodbtypes.Put{TableName: aws.String(arnOfOrders), Item: arnItem("b", "1")}},
			{Update: &dynamodbtypes.Update{
				TableName: aws.String(arnOfOrders), Key: arnKey("a"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":n": &dynamodbtypes.AttributeValueMemberN{Value: "2"}},
			}},
		}}, skipClientValidation)

		scan, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders")})
		require.NoError(t, scanErr)

		return arnAnswer(err) + " | " + arnIDs(scan.Items)
	}

	check := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		arnOrdersWithAnItem(ctx, t, client)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
			{ConditionCheck: &dynamodbtypes.ConditionCheck{TableName: aws.String(arnOfOrders), Key: arnKey("a"), ConditionExpression: aws.String("attribute_exists(id)")}},
		}}, skipClientValidation)

		return arnAnswer(err)
	}

	del := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		arnOrdersWithAnItem(ctx, t, client)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
			{Delete: &dynamodbtypes.Delete{TableName: aws.String(arnOfOrders), Key: arnKey("a")}},
		}}, skipClientValidation)

		return arnAnswer(err)
	}

	read := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		arnOrdersWithAnItem(ctx, t, client)

		got, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
			{Get: &dynamodbtypes.Get{TableName: aws.String(arnOfOrders), Key: arnKey("a")}},
		}}, skipClientValidation)
		if err != nil {
			return arnAnswer(err)
		}

		return "OK " + arnIDs([]map[string]dynamodbtypes.AttributeValue{got.Responses[0].Item})
	}

	// one item named by the name and by the ARN is one item: it is a duplicate for minidyn
	duplicate := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		arnOrdersWithAnItem(ctx, t, client)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
			{Put: &dynamodbtypes.Put{TableName: aws.String("orders"), Item: arnItem("d", "1")}},
			{Put: &dynamodbtypes.Put{TableName: aws.String(arnOfOrders), Item: arnItem("d", "2")}},
		}}, skipClientValidation)

		return arnAnswer(err)
	}

	defOnEach(t, nil, write, equals("OK | a=2,b=1"), equals(missing+" | a=1"))
	defOnEach(t, nil, check, equals("OK"), equals(missing))
	defOnEach(t, nil, del, equals("OK"), equals(missing))
	defOnEach(t, nil, read, equals("OK a=1"), equals(missing))
	defOnEach(t, nil, duplicate, contains("Transaction request cannot include multiple operations on one item"), equals(missing))
}

// DynamoDB Local reads a batch that names one table twice, by its name and by an ARN, as two tables
// with the same answer: it keeps one list in Responses, the one of one of the two entries, and it
// does not compare the keys of both. minidyn reads it as one table: the keys of both are read, and a key named twice
// is a duplicate.
func TestE2E_TableARNAndNameOfOneTableInABatch(t *testing.T) {
	read := func(keys ...[]string) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()
			arnOrdersWithAnItem(ctx, t, client)

			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: arnItem("b", "1")})
			require.NoError(t, err)

			toKeys := func(ids []string) []map[string]dynamodbtypes.AttributeValue {
				out := make([]map[string]dynamodbtypes.AttributeValue, len(ids))
				for i, id := range ids {
					out[i] = arnKey(id)
				}

				return out
			}

			got, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				"orders":    {Keys: toKeys(keys[0])},
				arnOfOrders: {Keys: toKeys(keys[1])},
			}}, skipClientValidation)
			if err != nil {
				return answer(err)
			}

			return fmt.Sprintf("OK %s", arnIDs(got.Responses["orders"]))
		}
	}

	// Local keeps one of the two lists, the one that comes last in the request, which the SDK writes
	// in the order of a Go map, and minidyn has both
	defOnEach(t, nil, read([]string{"a"}, []string{"b"}), equals("OK a=1,b=1"), arnOneOf("OK a=1", "OK b=1"))

	const duplicate = "Provided list of item keys contains duplicates"

	defOnEach(t, nil, read([]string{"a"}, []string{"a"}), contains(duplicate), equals("OK a=1"))

	write := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		arnOrdersWithAnItem(ctx, t, client)

		_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
			"orders":    {{PutRequest: &dynamodbtypes.PutRequest{Item: arnItem("d", "1")}}},
			arnOfOrders: {{PutRequest: &dynamodbtypes.PutRequest{Item: arnItem("d", "2")}}},
		}}, skipClientValidation)

		return answer(err)
	}

	defOnEach(t, nil, write, contains(duplicate), equals("OK"))
}

// An entry of a batch that names a table by its name and by its ARN is checked on its own, as the
// request wrote it, in both engines: an empty list is not merged away into the other entry, and the
// expressions of each entry are validated.
func TestE2E_TableARNAndNameOfOneTableInABatchValidatesEachEntry(t *testing.T) {
	keys := func(ids ...string) []map[string]dynamodbtypes.AttributeValue {
		out := make([]map[string]dynamodbtypes.AttributeValue, len(ids))
		for i, id := range ids {
			out[i] = arnKey(id)
		}

		return out
	}

	get := func(byName, byARN dynamodbtypes.KeysAndAttributes) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()
			arnOrdersWithAnItem(ctx, t, client)

			// the keys of each entry are its own, unless the case gives none
			if byName.Keys == nil {
				byName.Keys = keys("a")
			}

			if byARN.Keys == nil {
				byARN.Keys = keys("b")
			}

			_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				"orders": byName, arnOfOrders: byARN,
			}}, skipClientValidation)

			return arnAnswer(err)
		}
	}

	same := func(want string) (func(*testing.T, string), func(*testing.T, string)) {
		return equals(want), equals(want)
	}

	emptyKeys := dynamodbtypes.KeysAndAttributes{Keys: keys()}
	oneKey := dynamodbtypes.KeysAndAttributes{}
	badProjection := dynamodbtypes.KeysAndAttributes{ProjectionExpression: aws.String("(")}
	unusedName := dynamodbtypes.KeysAndAttributes{
		ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: map[string]string{"#n": "n", "#x": "n"},
	}

	const (
		emptyGet     = "The list of keys in RequestItems for BatchGetItem is required: %s has empty list"
		syntaxError  = `Invalid ProjectionExpression: Syntax error; token: "(", near: "("`
		unusedPrefix = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#x}"
	)

	minidyn, local := same("api error ValidationException: " + fmt.Sprintf(emptyGet, "orders"))
	defOnEach(t, nil, get(emptyKeys, oneKey), minidyn, local)

	minidyn, local = same("api error ValidationException: " + fmt.Sprintf(emptyGet, arnOfOrders))
	defOnEach(t, nil, get(oneKey, emptyKeys), minidyn, local)

	minidyn, local = same("api error ValidationException: " + syntaxError)
	defOnEach(t, nil, get(oneKey, badProjection), minidyn, local)
	defOnEach(t, nil, get(badProjection, oneKey), minidyn, local)

	defOnEach(t, nil, get(unusedName, oneKey), contains(unusedPrefix), contains(unusedPrefix))
	defOnEach(t, nil, get(oneKey, unusedName), contains(unusedPrefix), contains(unusedPrefix))

	write := func(byName, byARN []dynamodbtypes.WriteRequest) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()
			arnOrdersWithAnItem(ctx, t, client)

			_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				"orders": byName, arnOfOrders: byARN,
			}}, skipClientValidation)

			return arnAnswer(err)
		}
	}

	put := []dynamodbtypes.WriteRequest{{PutRequest: &dynamodbtypes.PutRequest{Item: arnItem("d", "1")}}}
	emptyWrite := "api error ValidationException: The batch write request list for a table cannot be null or empty: "

	minidyn, local = same(emptyWrite + "orders")
	defOnEach(t, nil, write([]dynamodbtypes.WriteRequest{}, put), minidyn, local)

	minidyn, local = same(emptyWrite + arnOfOrders)
	defOnEach(t, nil, write(put, []dynamodbtypes.WriteRequest{}), minidyn, local)
}

// DynamoDB Local reads each entry of a batch that names a table twice with its own options and
// answers the capacity of each in an entry of its own, where minidyn answers one list and one
// capacity entry for the table: the reads of both entries, each with its projection and its
// consistency (#348).
func TestE2E_TableARNAndNameOfOneTableInABatchKeepsTheOptionsOfEachEntry(t *testing.T) {
	read := func(byName, byARN dynamodbtypes.KeysAndAttributes) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()
			arnOrdersWithAnItem(ctx, t, client)

			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: arnItem("b", "1")})
			require.NoError(t, err)

			byName.Keys = []map[string]dynamodbtypes.AttributeValue{arnKey("a")}
			byARN.Keys = []map[string]dynamodbtypes.AttributeValue{arnKey("b")}

			got, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
				RequestItems:           map[string]dynamodbtypes.KeysAndAttributes{"orders": byName, arnOfOrders: byARN},
				ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityTotal,
			}, skipClientValidation)
			if err != nil {
				return arnAnswer(err)
			}

			units := make([]string, len(got.ConsumedCapacity))
			for i, cc := range got.ConsumedCapacity {
				units[i] = fmt.Sprintf("%s=%v", aws.ToString(cc.TableName), aws.ToFloat64(cc.CapacityUnits))
			}

			slices.Sort(units)

			return fmt.Sprintf("OK %v | %s", slices.Sorted(maps.Keys(got.Responses)), strings.Join(units, ","))
		}
	}

	// a is read eventually consistent, b strongly: 0.5 and 1 RCU
	consistency := read(dynamodbtypes.KeysAndAttributes{}, dynamodbtypes.KeysAndAttributes{ConsistentRead: aws.Bool(true)})

	defOnEach(t, nil, consistency, equals("OK [orders] | orders=1.5"), equals("OK [orders] | orders=0.5,orders=1"))
}
