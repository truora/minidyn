package benchmarks

import (
	"context"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/truora/minidyn/server"
)

// The benchmarks below measure server.Client, the engine behind the HTTP server, called
// directly: no HTTP and no JSON, so they show what the front end itself costs next to the
// aws-v2 client measured by BenchmarkOps. They are the baseline for sharing code between the
// two front ends (#456): allocs/op and B/op of a change must not rise. A sub-benchmark has the
// name of its BenchmarkOps counterpart where there is one, so benchstat can pair them (see
// README.md); BatchWriteItem25 and TransactGet have none.
//
//	go test ./benchmarks -run '^$' -bench ServerOps -benchmem -count 10

func ss(v string) *server.AttributeValue { return &server.AttributeValue{S: aws.String(v)} }

func sn(v int) *server.AttributeValue {
	return &server.AttributeValue{N: aws.String(strconv.Itoa(v))}
}

func serverKey(i int) map[string]*server.AttributeValue {
	return map[string]*server.AttributeValue{"pk": ss(pkOf(i)), "sk": ss(skOf(i))}
}

func serverItem(i int) map[string]*server.AttributeValue {
	it := serverKey(i)
	it["g"] = ss(gOf(i))
	it["n"] = sn(i)
	it["status"] = ss([]string{"active", "inactive"}[i%2])
	it["tags"] = &server.AttributeValue{SS: []*string{aws.String("a"), aws.String("b")}}
	it["info"] = &server.AttributeValue{M: map[string]*server.AttributeValue{
		"name": ss("item " + strconv.Itoa(i)),
		"size": sn(i % 7),
	}}

	return it
}

// newServerTable returns a server client with the same table as newTable: pk/sk keys, a GSI
// on g/sk, and size items.
func newServerTable(tb testing.TB, size int) *server.Client {
	tb.Helper()

	ctx := context.Background()
	c := server.NewClient()

	_, err := c.CreateTable(ctx, &server.CreateTableInput{
		TableName: aws.String(benchTable),
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("g"), AttributeType: types.ScalarAttributeTypeS},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String(benchGSI),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String("g"), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
		}},
		BillingMode: types.BillingModePayPerRequest,
	})
	if err != nil {
		tb.Fatal(err)
	}

	for i := range size {
		if _, err := c.PutItem(ctx, &server.PutItemInput{TableName: aws.String(benchTable), Item: serverItem(i)}); err != nil {
			tb.Fatal(err)
		}
	}

	return c
}

// serverBenchOp is one server.Client operation to measure, for iteration i on a table of size.
type serverBenchOp struct {
	name string
	run  func(ctx context.Context, c *server.Client, size, i int) error
}

var serverBenchOps = []serverBenchOp{
	{"PutItemOverwrite", func(ctx context.Context, c *server.Client, size, i int) error {
		_, err := c.PutItem(ctx, &server.PutItemInput{TableName: aws.String(benchTable), Item: serverItem(spread(i, size))})

		return err
	}},
	{"GetItem", func(ctx context.Context, c *server.Client, size, i int) error {
		_, err := c.GetItem(ctx, &server.GetItemInput{TableName: aws.String(benchTable), Key: serverKey(spread(i, size))})

		return err
	}},
	{"UpdateItemCounter", func(ctx context.Context, c *server.Client, size, i int) error {
		_, err := c.UpdateItem(ctx, &server.UpdateItemInput{
			TableName:                 aws.String(benchTable),
			Key:                       serverKey(spread(i, size)),
			UpdateExpression:          aws.String("SET n = n + :one"),
			ConditionExpression:       aws.String("attribute_exists(pk)"),
			ExpressionAttributeValues: map[string]*server.AttributeValue{":one": sn(1)},
		})

		return err
	}},
	{"PutItemNewThenDelete", func(ctx context.Context, c *server.Client, size, i int) error {
		// Insert a new key and delete it, so the table size stays constant.
		it := serverItem(size + i%itemsPerPartition)
		if _, err := c.PutItem(ctx, &server.PutItemInput{TableName: aws.String(benchTable), Item: it}); err != nil {
			return err
		}

		_, err := c.DeleteItem(ctx, &server.DeleteItemInput{
			TableName: aws.String(benchTable),
			Key:       map[string]*server.AttributeValue{"pk": it["pk"], "sk": it["sk"]},
		})

		return err
	}},
	{"QueryGSI", func(ctx context.Context, c *server.Client, size, i int) error {
		_, err := c.Query(ctx, &server.QueryInput{
			TableName:                 aws.String(benchTable),
			IndexName:                 aws.String(benchGSI),
			KeyConditionExpression:    aws.String("g = :g"),
			ExpressionAttributeValues: map[string]*server.AttributeValue{":g": ss(gOf(spread(i, size)))},
		})

		return err
	}},
	{"ScanFilterFullTable", func(ctx context.Context, c *server.Client, _, _ int) error {
		_, err := c.Scan(ctx, &server.ScanInput{
			TableName:                 aws.String(benchTable),
			FilterExpression:          aws.String("#st = :st"),
			ExpressionAttributeNames:  map[string]string{"#st": "status"},
			ExpressionAttributeValues: map[string]*server.AttributeValue{":st": ss("active")},
		})

		return err
	}},
	{"BatchGetItem25", func(ctx context.Context, c *server.Client, size, i int) error {
		keys := make([]map[string]*server.AttributeValue, 25)
		for j := range keys {
			keys[j] = serverKey(spread(i*25+j, size))
		}

		_, err := c.BatchGetItem(ctx, &server.BatchGetItemInput{
			RequestItems: map[string]server.KeysAndAttributes{benchTable: {Keys: keys}},
		})

		return err
	}},
	{"TransactGet", func(ctx context.Context, c *server.Client, size, i int) error {
		// Two reads; BenchmarkOps has no counterpart.
		_, err := c.TransactGetItems(ctx, &server.TransactGetItemsInput{
			TransactItems: []server.TransactGetItem{
				{Get: &server.Get{TableName: aws.String(benchTable), Key: serverKey(spread(i, size))}},
				{Get: &server.Get{TableName: aws.String(benchTable), Key: serverKey(spread(i+1, size))}},
			},
		})

		return err
	}},
	{"QueryPartition", func(ctx context.Context, c *server.Client, size, i int) error {
		_, err := c.Query(ctx, &server.QueryInput{
			TableName:                 aws.String(benchTable),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]*server.AttributeValue{":p": ss(pkOf(spread(i, size)))},
		})

		return err
	}},
	{"BatchWriteItem25", func(ctx context.Context, c *server.Client, size, i int) error {
		// Overwrites 25 existing items, so the table size stays constant.
		reqs := make([]server.WriteRequest, 25)
		for j := range reqs {
			reqs[j] = server.WriteRequest{PutRequest: &server.PutRequest{Item: serverItem(spread(i*25+j, size))}}
		}

		_, err := c.BatchWriteItem(ctx, &server.BatchWriteItemInput{
			RequestItems: map[string][]server.WriteRequest{benchTable: reqs},
		})

		return err
	}},
	{"TransactWritePutUpdate", func(ctx context.Context, c *server.Client, size, i int) error {
		_, err := c.TransactWriteItems(ctx, &server.TransactWriteItemsInput{
			TransactItems: []server.TransactWriteItem{
				{Put: &server.Put{TableName: aws.String(benchTable), Item: serverItem(spread(i, size))}},
				{Update: &server.Update{
					TableName:                 aws.String(benchTable),
					Key:                       serverKey(spread(i+1, size)),
					UpdateExpression:          aws.String("SET n = n + :one"),
					ExpressionAttributeValues: map[string]*server.AttributeValue{":one": sn(1)},
				}},
			},
		})

		return err
	}},
}

func BenchmarkServerOps(b *testing.B) {
	for _, op := range serverBenchOps {
		b.Run(op.name, func(b *testing.B) {
			for _, size := range benchSizes {
				b.Run("items="+strconv.Itoa(size), func(b *testing.B) {
					c := newServerTable(b, size)
					ctx := context.Background()

					b.ReportAllocs()

					for i := 0; b.Loop(); i++ {
						if err := op.run(ctx, c, size, i); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

// TestServerOpsRun keeps the server benchmarks working in the normal test suite: each
// operation must succeed on a small table.
func TestServerOpsRun(t *testing.T) {
	const size = 50

	for _, op := range serverBenchOps {
		t.Run(op.name, func(t *testing.T) {
			c := newServerTable(t, size)

			for i := range 3 {
				if err := op.run(context.Background(), c, size, i); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
