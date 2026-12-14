//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package client_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/aws-v2/client"
)

// These tests measure what the aws-v2 client allocates for each operation, with the request
// already built. The growth tests assert invariants that hold on every platform; the exact
// counts are in testdata/allocs.golden (see allocs_golden_test.go). They are the baseline for
// sharing code between the front ends (#456): an engine in the middle must not add an allocation
// to a call. The same measures of server.Client are in server/allocs_test.go.

const (
	allocTable    = "items"
	allocRuns     = 50
	allocSmall    = 50
	allocLarge    = 1000
	allocBatchMax = 20
)

func str(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func num(i int) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.Itoa(i)}
}

func allocKey(i int) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("p" + strconv.Itoa(i/10)), "sk": str("s" + strconv.Itoa(i%10))}
}

func allocItem(i int) map[string]types.AttributeValue {
	it := allocKey(i)
	it["n"] = num(i)
	it["info"] = &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"name": str("item " + strconv.Itoa(i))}}

	return it
}

// allocWideValues is an ExpressionAttributeValues of n entries, ":v0" to ":v<n-1>".
func allocWideValues(n int) map[string]types.AttributeValue {
	values := make(map[string]types.AttributeValue, n)

	for i := range n {
		values[":v"+strconv.Itoa(i)] = num(i)
	}

	return values
}

func awsClient(t *testing.T, size int) *client.Client {
	t.Helper()

	ctx := context.Background()
	c := client.NewClient()

	_, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(allocTable),
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
		},
		BillingMode: types.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	for i := range size {
		_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(allocTable), Item: allocItem(i)})
		require.NoError(t, err)
	}

	return c
}

// allocOp is one operation measured on the aws-v2 client. call builds the request once, outside
// the measured function, from n items (n only matters to the batch and the transaction).
type allocOp struct {
	name string
	call func(t *testing.T, c *client.Client, n int) func()
}

func ok[T any](t *testing.T) func(T, error) {
	return func(_ T, err error) { require.NoError(t, err) }
}

// fails is ok for a call that the client rejects: the error paths cost allocations too (the error,
// its message, and what a rejected request had mapped).
func fails[T any](t *testing.T) func(T, error) {
	return func(_ T, err error) { require.Error(t, err) }
}

var allocOps = []allocOp{
	{"PutItemConditionFailed", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.PutItemInput{
			TableName:           aws.String(allocTable),
			Item:                allocItem(3),
			ConditionExpression: aws.String("attribute_not_exists(pk)"),
		}

		return func() { fails[*dynamodb.PutItemOutput](t)(c.PutItem(context.Background(), in)) }
	}},
	{"PutItemWithoutKey", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.PutItemInput{TableName: aws.String(allocTable), Item: map[string]types.AttributeValue{"n": num(3)}}

		return func() { fails[*dynamodb.PutItemOutput](t)(c.PutItem(context.Background(), in)) }
	}},
	{"UpdateItemConditionFailed", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.UpdateItemInput{
			TableName:                 aws.String(allocTable),
			Key:                       allocKey(3),
			UpdateExpression:          aws.String("SET n = n + :one"),
			ConditionExpression:       aws.String("attribute_not_exists(pk)"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":one": num(1)},
		}

		return func() { fails[*dynamodb.UpdateItemOutput](t)(c.UpdateItem(context.Background(), in)) }
	}},
	{"DeleteItemConditionFailed", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.DeleteItemInput{
			TableName:           aws.String(allocTable),
			Key:                 allocKey(3),
			ConditionExpression: aws.String("attribute_not_exists(pk)"),
		}

		return func() { fails[*dynamodb.DeleteItemOutput](t)(c.DeleteItem(context.Background(), in)) }
	}},
	{"GetItemMissingTable", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.GetItemInput{TableName: aws.String("missing"), Key: allocKey(3)}

		return func() { fails[*dynamodb.GetItemOutput](t)(c.GetItem(context.Background(), in)) }
	}},
	{"PutItem", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.PutItemInput{TableName: aws.String(allocTable), Item: allocItem(3)}

		return func() { ok[*dynamodb.PutItemOutput](t)(c.PutItem(context.Background(), in)) }
	}},
	{"GetItem", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.GetItemInput{TableName: aws.String(allocTable), Key: allocKey(3)}

		return func() { ok[*dynamodb.GetItemOutput](t)(c.GetItem(context.Background(), in)) }
	}},
	{"UpdateItem", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.UpdateItemInput{
			TableName:                 aws.String(allocTable),
			Key:                       allocKey(3),
			UpdateExpression:          aws.String("SET n = n + :one"),
			ConditionExpression:       aws.String("attribute_exists(pk)"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":one": num(1)},
		}

		return func() { ok[*dynamodb.UpdateItemOutput](t)(c.UpdateItem(context.Background(), in)) }
	}},
	{"DeleteItem", func(t *testing.T, c *client.Client, _ int) func() {
		del := &dynamodb.DeleteItemInput{TableName: aws.String(allocTable), Key: allocKey(3)}
		put := &dynamodb.PutItemInput{TableName: aws.String(allocTable), Item: allocItem(3)}

		// the item is put back so every run deletes an existing one; the Put is measured too
		return func() {
			ok[*dynamodb.DeleteItemOutput](t)(c.DeleteItem(context.Background(), del))
			ok[*dynamodb.PutItemOutput](t)(c.PutItem(context.Background(), put))
		}
	}},
	{"Query", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.QueryInput{
			TableName:                 aws.String(allocTable),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":p": str("p0")},
		}

		return func() { ok[*dynamodb.QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryConsumedCapacity", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.QueryInput{
			TableName:                 aws.String(allocTable),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":p": str("p0")},
			ReturnConsumedCapacity:    types.ReturnConsumedCapacityTotal,
		}

		return func() { ok[*dynamodb.QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryFilterLimit", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.QueryInput{
			TableName:              aws.String(allocTable),
			KeyConditionExpression: aws.String("pk = :p"),
			FilterExpression:       aws.String("n > :n"),
			Limit:                  aws.Int32(5),
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":p": str("p0"),
				":n": num(2),
			},
		}

		return func() { ok[*dynamodb.QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryMissingTable", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.QueryInput{
			TableName:                 aws.String("missing"),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":p": str("p0")},
		}

		return func() { fails[*dynamodb.QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryInvalidKeyCondition", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.QueryInput{
			TableName:                 aws.String(allocTable),
			KeyConditionExpression:    aws.String("pk ="),
			ExpressionAttributeValues: map[string]types.AttributeValue{":p": str("p0")},
		}

		return func() { fails[*dynamodb.QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	// The table is missing, so the values and the start key of the request are never mapped: the
	// count must not grow with them. The next two fail at the Limit and at the index, which come
	// after the table and before the mapping.
	{"QueryFirstFailure", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.QueryInput{
			TableName:                 aws.String("missing"),
			KeyConditionExpression:    aws.String("pk = :v0"),
			ExpressionAttributeValues: allocWideValues(10),
			ExclusiveStartKey:         allocKey(3),
		}

		return func() { fails[*dynamodb.QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryLimitFirstFailure", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.QueryInput{
			TableName:                 aws.String(allocTable),
			KeyConditionExpression:    aws.String("pk = :v0"),
			Limit:                     aws.Int32(0),
			ExpressionAttributeValues: allocWideValues(10),
			ExclusiveStartKey:         allocKey(3),
		}

		return func() { fails[*dynamodb.QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"ScanFirstFailure", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.ScanInput{
			TableName:                 aws.String(allocTable),
			IndexName:                 aws.String("missing"),
			FilterExpression:          aws.String("n > :v0"),
			ExpressionAttributeValues: allocWideValues(10),
			ExclusiveStartKey:         allocKey(3),
		}

		return func() { fails[*dynamodb.ScanOutput](t)(c.Scan(context.Background(), in)) }
	}},
	// A page of ten, so that the count does not depend on the size of the table.
	{"Scan", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.ScanInput{TableName: aws.String(allocTable), Limit: aws.Int32(10)}

		return func() { ok[*dynamodb.ScanOutput](t)(c.Scan(context.Background(), in)) }
	}},
	{"ScanExclusiveStartKey", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.ScanInput{TableName: aws.String(allocTable), Limit: aws.Int32(10), ExclusiveStartKey: allocKey(3)}

		return func() { ok[*dynamodb.ScanOutput](t)(c.Scan(context.Background(), in)) }
	}},
	{"BatchWriteItem", func(t *testing.T, c *client.Client, n int) func() {
		reqs := make([]types.WriteRequest, n)
		for i := range reqs {
			reqs[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: allocItem(i)}}
		}

		in := &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{allocTable: reqs}}

		return func() { ok[*dynamodb.BatchWriteItemOutput](t)(c.BatchWriteItem(context.Background(), in)) }
	}},
	// Every other put of the batch is left unprocessed by the emulation.
	{"BatchWriteItemUnprocessed", func(t *testing.T, c *client.Client, n int) func() {
		reqs := make([]types.WriteRequest, n)
		for i := range reqs {
			reqs[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: allocItem(i)}}
		}

		in := &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{allocTable: reqs}}

		client.EmulateUnprocessedItems(c, allocTable, func(n int, _ map[string]types.AttributeValue) bool { return n%2 == 0 })

		return func() { ok[*dynamodb.BatchWriteItemOutput](t)(c.BatchWriteItem(context.Background(), in)) }
	}},
	// The requests after the first that fails are never applied, but the whole batch is mapped to
	// be validated: the count must not grow with them.
	{"BatchWriteItemFirstEntryFails", func(t *testing.T, c *client.Client, _ int) func() {
		reqs := make([]types.WriteRequest, 10)
		for i := range reqs {
			reqs[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: allocItem(i)}}
		}

		reqs[0] = types.WriteRequest{PutRequest: &types.PutRequest{Item: map[string]types.AttributeValue{"n": num(0)}}}

		in := &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{allocTable: reqs}}

		return func() { fails[*dynamodb.BatchWriteItemOutput](t)(c.BatchWriteItem(context.Background(), in)) }
	}},
	{"BatchWriteItemDuplicate", func(t *testing.T, c *client.Client, _ int) func() {
		reqs := make([]types.WriteRequest, 10)
		for i := range reqs {
			reqs[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: allocItem(i)}}
		}

		reqs[9] = types.WriteRequest{DeleteRequest: &types.DeleteRequest{Key: allocKey(3)}}

		in := &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{allocTable: reqs}}

		return func() { fails[*dynamodb.BatchWriteItemOutput](t)(c.BatchWriteItem(context.Background(), in)) }
	}},
	{"BatchGetItem", func(t *testing.T, c *client.Client, n int) func() {
		keys := make([]map[string]types.AttributeValue, n)
		for i := range keys {
			keys[i] = allocKey(i)
		}

		in := &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{allocTable: {Keys: keys}}}

		return func() { ok[*dynamodb.BatchGetItemOutput](t)(c.BatchGetItem(context.Background(), in)) }
	}},
	// Every other key of the batch is left unprocessed by the emulation.
	{"BatchGetItemUnprocessed", func(t *testing.T, c *client.Client, n int) func() {
		keys := make([]map[string]types.AttributeValue, n)
		for i := range keys {
			keys[i] = allocKey(i)
		}

		in := &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{allocTable: {Keys: keys}}}

		client.EmulateUnprocessedItems(c, allocTable, func(n int, _ map[string]types.AttributeValue) bool { return n%2 == 0 })

		return func() { ok[*dynamodb.BatchGetItemOutput](t)(c.BatchGetItem(context.Background(), in)) }
	}},
	// The tables are looked up in order, and the first is missing: the keys of the others are not
	// read, but the keys of the whole batch are checked before any table is looked up.
	{"BatchGetItemFirstEntryFails", func(t *testing.T, c *client.Client, _ int) func() {
		requests := make(map[string]types.KeysAndAttributes, 10)

		for i := range 10 {
			requests["missing-"+strconv.Itoa(i)] = types.KeysAndAttributes{Keys: []map[string]types.AttributeValue{allocKey(i)}}
		}

		in := &dynamodb.BatchGetItemInput{RequestItems: requests}

		return func() { fails[*dynamodb.BatchGetItemOutput](t)(c.BatchGetItem(context.Background(), in)) }
	}},
	{"TransactWriteItems", func(t *testing.T, c *client.Client, n int) func() {
		items := make([]types.TransactWriteItem, n)
		for i := range items {
			items[i] = types.TransactWriteItem{Put: &types.Put{TableName: aws.String(allocTable), Item: allocItem(i)}}
		}

		in := &dynamodb.TransactWriteItemsInput{TransactItems: items}

		return func() { ok[*dynamodb.TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in)) }
	}},
	{"TransactWriteItemsCancelled", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: aws.String(allocTable), Item: allocItem(3), ConditionExpression: aws.String("attribute_not_exists(pk)")}},
			{Put: &types.Put{TableName: aws.String(allocTable), Item: allocItem(4)}},
		}}

		return func() { fails[*dynamodb.TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in)) }
	}},
	{"TransactWriteItemsDuplicate", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: aws.String(allocTable), Item: allocItem(3)}},
			{Delete: &types.Delete{TableName: aws.String(allocTable), Key: allocKey(3)}},
		}}

		return func() { fails[*dynamodb.TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in)) }
	}},
	{"TransactWriteItemsReplay", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: aws.String("alloc-token"),
			TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(allocTable), Item: allocItem(3)}},
				{Put: &types.Put{TableName: aws.String(allocTable), Item: allocItem(4)}},
			},
		}

		// the first call applies and remembers the token: every measured call replays it
		ok[*dynamodb.TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in))

		return func() { ok[*dynamodb.TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in)) }
	}},
	{"TransactGetItems", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
			{Get: &types.Get{TableName: aws.String(allocTable), Key: allocKey(3)}},
			{Get: &types.Get{TableName: aws.String(allocTable), Key: allocKey(4)}},
		}}

		return func() { ok[*dynamodb.TransactGetItemsOutput](t)(c.TransactGetItems(context.Background(), in)) }
	}},
	{"TransactGetItemsDuplicate", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
			{Get: &types.Get{TableName: aws.String(allocTable), Key: allocKey(3)}},
			{Get: &types.Get{TableName: aws.String(allocTable), Key: allocKey(3)}},
		}}

		return func() { fails[*dynamodb.TransactGetItemsOutput](t)(c.TransactGetItems(context.Background(), in)) }
	}},
	// The keys of the entries after the first that fails are never mapped: the count must not grow with them.
	{"TransactGetItemsFirstEntryFails", func(t *testing.T, c *client.Client, _ int) func() {
		in := &dynamodb.TransactGetItemsInput{TransactItems: make([]types.TransactGetItem, 10)}

		for i := range in.TransactItems {
			table := allocTable
			if i == 0 {
				table = "missing"
			}

			in.TransactItems[i] = types.TransactGetItem{Get: &types.Get{TableName: aws.String(table), Key: allocKey(i)}}
		}

		return func() { fails[*dynamodb.TransactGetItemsOutput](t)(c.TransactGetItems(context.Background(), in)) }
	}},
}

func (op allocOp) measure(t *testing.T, size, n int) float64 {
	t.Helper()

	return testing.AllocsPerRun(allocRuns, op.call(t, awsClient(t, size), n))
}

// batched are the operations whose request carries a list of items.
var batched = map[string]bool{
	"BatchWriteItem": true, "BatchWriteItemUnprocessed": true, "BatchGetItem": true, "BatchGetItemUnprocessed": true,
	"TransactWriteItems": true,
}

// TestAllocationsDoNotGrow asserts, for every operation, that the client's cost depends on the
// request and not on the table: a table twenty times larger allocates the same (the tolerance is
// for the growth of a slice and a map). For the operations that take a list of items it also
// asserts the cost per item does not climb with the list: the allocations added by the second
// half of the list are at most those of the first half, plus a small slack.
func TestAllocationsDoNotGrow(t *testing.T) {
	for _, op := range allocOps {
		t.Run(op.name, func(t *testing.T) {
			n := 2

			if batched[op.name] {
				n = allocBatchMax
			}

			small, large := op.measure(t, allocSmall, n), op.measure(t, allocLarge, n)
			require.LessOrEqual(t, large, small*1.2+5,
				"%s allocates %.0f on %d items and %.0f on %d: the cost grows with the table", op.name, small, allocSmall, large, allocLarge)

			if !batched[op.name] {
				return
			}

			quarter, half, full := op.measure(t, allocSmall, n/4), op.measure(t, allocSmall, n/2), op.measure(t, allocSmall, n)
			require.Greater(t, half, quarter, "%s: a longer list must allocate more, or the measure is blind", op.name)
			require.LessOrEqual(t, full-half, 2*(half-quarter)+10,
				"%s allocates %.0f, %.0f and %.0f for %d, %d and %d items: the cost per item climbs", op.name, quarter, half, full, n/4, n/2, n)
		})
	}
}

// TestAllocationsOfAnUpdateAreAboveAPut pins an order of the operations that does not depend on
// the platform: an update (it parses and evaluates two expressions) allocates more than a put of
// the same item. A read no longer allocates less than a put since numbers are sized without
// allocating (#443); the golden file pins each count.
func TestAllocationsOfAnUpdateAreAboveAPut(t *testing.T) {
	byName := map[string]float64{}

	for _, name := range []string{"PutItem", "UpdateItem"} {
		found := false

		for _, op := range allocOps {
			if op.name == name {
				byName[name] = op.measure(t, allocSmall, 2)
				found = true
			}
		}

		require.True(t, found, "allocOps has no operation named %s", name)
	}

	require.Less(t, byName["PutItem"], byName["UpdateItem"])
}
