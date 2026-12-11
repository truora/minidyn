//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package server

import (
	"context"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// These tests measure what server.Client allocates for each operation, with the request already
// built. The tests of this file assert invariants: a cost that grows with the table or with the
// items of a request does not depend on the architecture or the Go version. The exact counts are
// in allocs_golden_test.go, compared per toolchain against testdata/allocs.golden. They are the
// baseline for sharing code between the front ends (#456), where an engine in the middle must
// not add an allocation to a call.

const (
	allocTable    = "items"
	allocRuns     = 50
	allocSmall    = 50
	allocLarge    = 1000
	allocBatchMax = 20
)

func allocStr(v string) *AttributeValue { return &AttributeValue{S: aws.String(v)} }
func allocNum(i int) *AttributeValue    { return &AttributeValue{N: aws.String(strconv.Itoa(i))} }

func allocKey(i int) map[string]*AttributeValue {
	return map[string]*AttributeValue{"pk": allocStr("p" + strconv.Itoa(i/10)), "sk": allocStr("s" + strconv.Itoa(i%10))}
}

func allocItem(i int) map[string]*AttributeValue {
	it := allocKey(i)
	it["n"] = allocNum(i)
	it["info"] = &AttributeValue{M: map[string]*AttributeValue{"name": allocStr("item " + strconv.Itoa(i))}}

	return it
}

// allocWideValues is an ExpressionAttributeValues of n entries, ":v0" to ":v<n-1>".
func allocWideValues(n int) map[string]*AttributeValue {
	values := make(map[string]*AttributeValue, n)

	for i := range n {
		values[":v"+strconv.Itoa(i)] = allocNum(i)
	}

	return values
}

// allocClient returns a client with a pk/sk table of size items.
func allocClient(t *testing.T, size int) *Client {
	t.Helper()

	ctx := context.Background()
	c := NewClient()

	_, err := c.CreateTable(ctx, &CreateTableInput{
		TableName: aws.String(allocTable),
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	for i := range size {
		_, err := c.PutItem(ctx, &PutItemInput{TableName: aws.String(allocTable), Item: allocItem(i)})
		require.NoError(t, err)
	}

	return c
}

// allocOp builds the call to measure on a client with a table of size items, from a request of n
// items (n only matters to the batch and the transaction). The request is built once, outside the
// measured call, so only the front end's own work is counted.
type allocOp struct {
	name string
	call func(t *testing.T, c *Client, n int) func()
}

func mustDo[T any](t *testing.T) func(T, error) {
	return func(_ T, err error) { require.NoError(t, err) }
}

// mustFail is mustDo for a call that the front end rejects: the error paths cost allocations too
// (the error, its message, and what a rejected request had mapped).
func mustFail[T any](t *testing.T) func(T, error) {
	return func(_ T, err error) { require.Error(t, err) }
}

var allocOps = []allocOp{
	{"PutItemConditionFailed", func(t *testing.T, c *Client, _ int) func() {
		in := &PutItemInput{
			TableName:           aws.String(allocTable),
			Item:                allocItem(3),
			ConditionExpression: aws.String("attribute_not_exists(pk)"),
		}

		return func() { mustFail[*PutItemOutput](t)(c.PutItem(context.Background(), in)) }
	}},
	{"PutItemWithoutKey", func(t *testing.T, c *Client, _ int) func() {
		in := &PutItemInput{TableName: aws.String(allocTable), Item: map[string]*AttributeValue{"n": allocNum(3)}}

		return func() { mustFail[*PutItemOutput](t)(c.PutItem(context.Background(), in)) }
	}},
	{"UpdateItemConditionFailed", func(t *testing.T, c *Client, _ int) func() {
		in := &UpdateItemInput{
			TableName:                 aws.String(allocTable),
			Key:                       allocKey(3),
			UpdateExpression:          aws.String("SET n = n + :one"),
			ConditionExpression:       aws.String("attribute_not_exists(pk)"),
			ExpressionAttributeValues: map[string]*AttributeValue{":one": allocNum(1)},
		}

		return func() { mustFail[*UpdateItemOutput](t)(c.UpdateItem(context.Background(), in)) }
	}},
	{"DeleteItemConditionFailed", func(t *testing.T, c *Client, _ int) func() {
		in := &DeleteItemInput{
			TableName:           aws.String(allocTable),
			Key:                 allocKey(3),
			ConditionExpression: aws.String("attribute_not_exists(pk)"),
		}

		return func() { mustFail[*DeleteItemOutput](t)(c.DeleteItem(context.Background(), in)) }
	}},
	{"GetItemMissingTable", func(t *testing.T, c *Client, _ int) func() {
		in := &GetItemInput{TableName: aws.String("missing"), Key: allocKey(3)}

		return func() { mustFail[*GetItemOutput](t)(c.GetItem(context.Background(), in)) }
	}},
	{"PutItem", func(t *testing.T, c *Client, _ int) func() {
		in := &PutItemInput{TableName: aws.String(allocTable), Item: allocItem(3)}

		return func() { mustDo[*PutItemOutput](t)(c.PutItem(context.Background(), in)) }
	}},
	{"GetItem", func(t *testing.T, c *Client, _ int) func() {
		in := &GetItemInput{TableName: aws.String(allocTable), Key: allocKey(3)}

		return func() { mustDo[*GetItemOutput](t)(c.GetItem(context.Background(), in)) }
	}},
	{"UpdateItem", func(t *testing.T, c *Client, _ int) func() {
		in := &UpdateItemInput{
			TableName:                 aws.String(allocTable),
			Key:                       allocKey(3),
			UpdateExpression:          aws.String("SET n = n + :one"),
			ConditionExpression:       aws.String("attribute_exists(pk)"),
			ExpressionAttributeValues: map[string]*AttributeValue{":one": allocNum(1)},
		}

		return func() { mustDo[*UpdateItemOutput](t)(c.UpdateItem(context.Background(), in)) }
	}},
	{"DeleteItem", func(t *testing.T, c *Client, _ int) func() {
		del := &DeleteItemInput{TableName: aws.String(allocTable), Key: allocKey(3)}
		put := &PutItemInput{TableName: aws.String(allocTable), Item: allocItem(3)}

		// the item is put back so every run deletes an existing one; the Put is measured too
		return func() {
			mustDo[*DeleteItemOutput](t)(c.DeleteItem(context.Background(), del))
			mustDo[*PutItemOutput](t)(c.PutItem(context.Background(), put))
		}
	}},
	{"Query", func(t *testing.T, c *Client, _ int) func() {
		in := &QueryInput{
			TableName:                 aws.String(allocTable),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]*AttributeValue{":p": allocStr("p0")},
		}

		return func() { mustDo[*QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryConsumedCapacity", func(t *testing.T, c *Client, _ int) func() {
		in := &QueryInput{
			TableName:                 aws.String(allocTable),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]*AttributeValue{":p": allocStr("p0")},
			ReturnConsumedCapacity:    ddbtypes.ReturnConsumedCapacityTotal,
		}

		return func() { mustDo[*QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryFilterLimit", func(t *testing.T, c *Client, _ int) func() {
		in := &QueryInput{
			TableName:              aws.String(allocTable),
			KeyConditionExpression: aws.String("pk = :p"),
			FilterExpression:       aws.String("n > :n"),
			Limit:                  aws.Int32(5),
			ExpressionAttributeValues: map[string]*AttributeValue{
				":p": allocStr("p0"),
				":n": allocNum(2),
			},
		}

		return func() { mustDo[*QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryMissingTable", func(t *testing.T, c *Client, _ int) func() {
		in := &QueryInput{
			TableName:                 aws.String("missing"),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]*AttributeValue{":p": allocStr("p0")},
		}

		return func() { mustFail[*QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryInvalidKeyCondition", func(t *testing.T, c *Client, _ int) func() {
		in := &QueryInput{
			TableName:                 aws.String(allocTable),
			KeyConditionExpression:    aws.String("pk ="),
			ExpressionAttributeValues: map[string]*AttributeValue{":p": allocStr("p0")},
		}

		return func() { mustFail[*QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	// The table is missing, so the values and the start key of the request are never mapped: the
	// count must not grow with them. The next two fail at the Limit and at the index, which come
	// after the table and before the mapping.
	{"QueryFirstFailure", func(t *testing.T, c *Client, _ int) func() {
		in := &QueryInput{
			TableName:                 aws.String("missing"),
			KeyConditionExpression:    aws.String("pk = :v0"),
			ExpressionAttributeValues: allocWideValues(10),
			ExclusiveStartKey:         allocKey(3),
		}

		return func() { mustFail[*QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"QueryLimitFirstFailure", func(t *testing.T, c *Client, _ int) func() {
		in := &QueryInput{
			TableName:                 aws.String(allocTable),
			KeyConditionExpression:    aws.String("pk = :v0"),
			Limit:                     aws.Int32(0),
			ExpressionAttributeValues: allocWideValues(10),
			ExclusiveStartKey:         allocKey(3),
		}

		return func() { mustFail[*QueryOutput](t)(c.Query(context.Background(), in)) }
	}},
	{"ScanFirstFailure", func(t *testing.T, c *Client, _ int) func() {
		in := &ScanInput{
			TableName:                 aws.String(allocTable),
			IndexName:                 aws.String("missing"),
			FilterExpression:          aws.String("n > :v0"),
			ExpressionAttributeValues: allocWideValues(10),
			ExclusiveStartKey:         allocKey(3),
		}

		return func() { mustFail[*ScanOutput](t)(c.Scan(context.Background(), in)) }
	}},
	// A page of ten, so that the count does not depend on the size of the table.
	{"Scan", func(t *testing.T, c *Client, _ int) func() {
		in := &ScanInput{TableName: aws.String(allocTable), Limit: aws.Int32(10)}

		return func() { mustDo[*ScanOutput](t)(c.Scan(context.Background(), in)) }
	}},
	{"ScanExclusiveStartKey", func(t *testing.T, c *Client, _ int) func() {
		in := &ScanInput{TableName: aws.String(allocTable), Limit: aws.Int32(10), ExclusiveStartKey: allocKey(3)}

		return func() { mustDo[*ScanOutput](t)(c.Scan(context.Background(), in)) }
	}},
	{"BatchWriteItem", func(t *testing.T, c *Client, n int) func() {
		reqs := make([]WriteRequest, n)
		for i := range reqs {
			reqs[i] = WriteRequest{PutRequest: &PutRequest{Item: allocItem(i)}}
		}

		in := &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{allocTable: reqs}}

		return func() { mustDo[*BatchWriteItemOutput](t)(c.BatchWriteItem(context.Background(), in)) }
	}},
	// Every other put of the batch is left unprocessed by the emulation.
	{"BatchWriteItemUnprocessed", func(t *testing.T, c *Client, n int) func() {
		reqs := make([]WriteRequest, n)
		for i := range reqs {
			reqs[i] = WriteRequest{PutRequest: &PutRequest{Item: allocItem(i)}}
		}

		in := &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{allocTable: reqs}}

		c.setUnprocessedMatcher(allocTable, func(n int, _ map[string]*AttributeValue) bool { return n%2 == 0 })

		return func() { mustDo[*BatchWriteItemOutput](t)(c.BatchWriteItem(context.Background(), in)) }
	}},
	// The requests after the first that fails are never applied, but the whole batch is mapped to
	// be validated: the count must not grow with them.
	{"BatchWriteItemFirstEntryFails", func(t *testing.T, c *Client, _ int) func() {
		reqs := make([]WriteRequest, 10)
		for i := range reqs {
			reqs[i] = WriteRequest{PutRequest: &PutRequest{Item: allocItem(i)}}
		}

		reqs[0] = WriteRequest{PutRequest: &PutRequest{Item: map[string]*AttributeValue{"n": allocNum(0)}}}

		in := &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{allocTable: reqs}}

		return func() { mustFail[*BatchWriteItemOutput](t)(c.BatchWriteItem(context.Background(), in)) }
	}},
	{"BatchWriteItemDuplicate", func(t *testing.T, c *Client, _ int) func() {
		reqs := make([]WriteRequest, 10)
		for i := range reqs {
			reqs[i] = WriteRequest{PutRequest: &PutRequest{Item: allocItem(i)}}
		}

		reqs[9] = WriteRequest{DeleteRequest: &DeleteRequest{Key: allocKey(3)}}

		in := &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{allocTable: reqs}}

		return func() { mustFail[*BatchWriteItemOutput](t)(c.BatchWriteItem(context.Background(), in)) }
	}},
	{"BatchGetItem", func(t *testing.T, c *Client, n int) func() {
		keys := make([]map[string]*AttributeValue, n)
		for i := range keys {
			keys[i] = allocKey(i)
		}

		in := &BatchGetItemInput{RequestItems: map[string]KeysAndAttributes{allocTable: {Keys: keys}}}

		return func() { mustDo[*BatchGetItemOutput](t)(c.BatchGetItem(context.Background(), in)) }
	}},
	// Every other key of the batch is left unprocessed by the emulation.
	{"BatchGetItemUnprocessed", func(t *testing.T, c *Client, n int) func() {
		keys := make([]map[string]*AttributeValue, n)
		for i := range keys {
			keys[i] = allocKey(i)
		}

		in := &BatchGetItemInput{RequestItems: map[string]KeysAndAttributes{allocTable: {Keys: keys}}}

		c.setUnprocessedMatcher(allocTable, func(n int, _ map[string]*AttributeValue) bool { return n%2 == 0 })

		return func() { mustDo[*BatchGetItemOutput](t)(c.BatchGetItem(context.Background(), in)) }
	}},
	// The tables are looked up in order, and the first is missing: the keys of the others are not
	// read, but the keys of the whole batch are checked before any table is looked up.
	{"BatchGetItemFirstEntryFails", func(t *testing.T, c *Client, _ int) func() {
		requests := make(map[string]KeysAndAttributes, 10)

		for i := range 10 {
			requests["missing-"+strconv.Itoa(i)] = KeysAndAttributes{Keys: []map[string]*AttributeValue{allocKey(i)}}
		}

		in := &BatchGetItemInput{RequestItems: requests}

		return func() { mustFail[*BatchGetItemOutput](t)(c.BatchGetItem(context.Background(), in)) }
	}},
	{"TransactWriteItems", func(t *testing.T, c *Client, n int) func() {
		items := make([]TransactWriteItem, n)
		for i := range items {
			items[i] = TransactWriteItem{Put: &Put{TableName: aws.String(allocTable), Item: allocItem(i)}}
		}

		in := &TransactWriteItemsInput{TransactItems: items}

		return func() { mustDo[*TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in)) }
	}},
	{"TransactWriteItemsCancelled", func(t *testing.T, c *Client, _ int) func() {
		in := &TransactWriteItemsInput{TransactItems: []TransactWriteItem{
			{Put: &Put{TableName: aws.String(allocTable), Item: allocItem(3), ConditionExpression: aws.String("attribute_not_exists(pk)")}},
			{Put: &Put{TableName: aws.String(allocTable), Item: allocItem(4)}},
		}}

		return func() { mustFail[*TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in)) }
	}},
	{"TransactWriteItemsDuplicate", func(t *testing.T, c *Client, _ int) func() {
		in := &TransactWriteItemsInput{TransactItems: []TransactWriteItem{
			{Put: &Put{TableName: aws.String(allocTable), Item: allocItem(3)}},
			{Delete: &Delete{TableName: aws.String(allocTable), Key: allocKey(3)}},
		}}

		return func() { mustFail[*TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in)) }
	}},
	{"TransactWriteItemsReplay", func(t *testing.T, c *Client, _ int) func() {
		in := &TransactWriteItemsInput{
			ClientRequestToken: aws.String("alloc-token"),
			TransactItems: []TransactWriteItem{
				{Put: &Put{TableName: aws.String(allocTable), Item: allocItem(3)}},
				{Put: &Put{TableName: aws.String(allocTable), Item: allocItem(4)}},
			},
		}

		// the first call applies and remembers the token: every measured call replays it
		mustDo[*TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in))

		return func() { mustDo[*TransactWriteItemsOutput](t)(c.TransactWriteItems(context.Background(), in)) }
	}},
	{"TransactGetItems", func(t *testing.T, c *Client, _ int) func() {
		in := &TransactGetItemsInput{TransactItems: []TransactGetItem{
			{Get: &Get{TableName: aws.String(allocTable), Key: allocKey(3)}},
			{Get: &Get{TableName: aws.String(allocTable), Key: allocKey(4)}},
		}}

		return func() { mustDo[*TransactGetItemsOutput](t)(c.TransactGetItems(context.Background(), in)) }
	}},
	{"TransactGetItemsDuplicate", func(t *testing.T, c *Client, _ int) func() {
		in := &TransactGetItemsInput{TransactItems: []TransactGetItem{
			{Get: &Get{TableName: aws.String(allocTable), Key: allocKey(3)}},
			{Get: &Get{TableName: aws.String(allocTable), Key: allocKey(3)}},
		}}

		return func() { mustFail[*TransactGetItemsOutput](t)(c.TransactGetItems(context.Background(), in)) }
	}},
	// The keys of the entries after the first that fails are never mapped: the count must not grow with them.
	{"TransactGetItemsFirstEntryFails", func(t *testing.T, c *Client, _ int) func() {
		in := &TransactGetItemsInput{TransactItems: make([]TransactGetItem, 10)}

		for i := range in.TransactItems {
			table := allocTable
			if i == 0 {
				table = "missing"
			}

			in.TransactItems[i] = TransactGetItem{Get: &Get{TableName: aws.String(table), Key: allocKey(i)}}
		}

		return func() { mustFail[*TransactGetItemsOutput](t)(c.TransactGetItems(context.Background(), in)) }
	}},
}

// measure counts the allocations of op on a table of size items and a request of n items.
func (op allocOp) measure(t *testing.T, size, n int) float64 {
	t.Helper()

	call := op.call(t, allocClient(t, size), n)

	return testing.AllocsPerRun(allocRuns, call)
}

// batched are the operations whose request carries a list of items.
var batched = map[string]bool{
	"BatchWriteItem": true, "BatchWriteItemUnprocessed": true, "BatchGetItem": true, "BatchGetItemUnprocessed": true,
	"TransactWriteItems": true,
}

// TestAllocationsDoNotGrow asserts, for every operation, that the front end's cost depends on
// the request and not on the table: a table twenty times larger allocates the same (the tolerance
// is for the growth of a slice and a map). For the operations that take a list of items it also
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

// TestAllocationsOfAReadAreBelowAWrite pins the order of the operations, which does not depend on
// the platform: a read allocates less than the write of the same item, and an update (it parses
// and evaluates two expressions) allocates more than a put.
func TestAllocationsOfAReadAreBelowAWrite(t *testing.T) {
	byName := map[string]float64{}

	for _, name := range []string{"GetItem", "PutItem", "UpdateItem"} {
		found := false

		for _, op := range allocOps {
			if op.name == name {
				byName[name] = op.measure(t, allocSmall, 2)
				found = true
			}
		}

		require.True(t, found, "allocOps has no operation named %s", name)
	}

	require.Less(t, byName["GetItem"], byName["PutItem"])
	require.Less(t, byName["PutItem"], byName["UpdateItem"])
}
