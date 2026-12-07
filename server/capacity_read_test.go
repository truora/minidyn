package server

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Query and Scan are billed for the items they read, before the FilterExpression and the
// projection (#211, #307).

// readCapacityClient has the table rc (pk, sk) with a KEYS_ONLY GSI gko on g and a KEYS_ONLY LSI
// lko on l, and the items p/s1..s3 of about 5 KB each (4 KB blocks: three of them are 2 units
// eventually consistent).
func readCapacityClient(t *testing.T, items bool) *Client {
	t.Helper()

	client := NewClient()
	ctx := context.Background()

	s := func(n string) ddbtypes.AttributeDefinition {
		return ddbtypes.AttributeDefinition{AttributeName: aws.String(n), AttributeType: ddbtypes.ScalarAttributeTypeS}
	}
	ks := func(n string, k ddbtypes.KeyType) ddbtypes.KeySchemaElement {
		return ddbtypes.KeySchemaElement{AttributeName: aws.String(n), KeyType: k}
	}
	keysOnly := &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeKeysOnly}

	_, err := client.CreateTable(ctx, &CreateTableInput{
		TableName:            aws.String("rcap"),
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []ddbtypes.AttributeDefinition{s("pk"), s("sk"), s("g"), s("l")},
		KeySchema:            []ddbtypes.KeySchemaElement{ks("pk", ddbtypes.KeyTypeHash), ks("sk", ddbtypes.KeyTypeRange)},
		GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{
			{IndexName: aws.String("gko"), KeySchema: []ddbtypes.KeySchemaElement{ks("g", ddbtypes.KeyTypeHash)}, Projection: keysOnly},
		},
		LocalSecondaryIndexes: []ddbtypes.LocalSecondaryIndex{{
			IndexName: aws.String("lko"), Projection: keysOnly,
			KeySchema: []ddbtypes.KeySchemaElement{ks("pk", ddbtypes.KeyTypeHash), ks("l", ddbtypes.KeyTypeRange)},
		}},
	})
	require.NoError(t, err)

	if !items {
		return client
	}

	str := func(v string) *AttributeValue { return &AttributeValue{S: aws.String(v)} }

	for _, n := range []string{"1", "2", "3"} {
		_, err = client.PutItem(ctx, &PutItemInput{TableName: aws.String("rcap"), Item: map[string]*AttributeValue{
			"pk": str("p"), "sk": str("s" + n), "g": str("g"), "l": str("l" + n), "a": str("a" + n),
			"big": str(strings.Repeat("x", 5000)),
		}})
		require.NoError(t, err)
	}

	return client
}

type readResult struct{ total, table, index float64 }

type readCase struct {
	name       string
	items      bool
	index      string
	key        string // partition key of a Query; empty for a Scan
	filter     bool
	projection bool
	selectAll  ddbtypes.Select
	limit      int32
	consistent bool
	want       readResult
}

// run sends the case as a Query when it has a key, as a Scan otherwise, at the INDEXES level.
func (tt readCase) run(t *testing.T, client *Client) *ConsumedCapacity {
	t.Helper()

	ctx := context.Background()
	names := map[string]string{}
	values := map[string]*AttributeValue{}

	var filter, projection, index *string

	if tt.filter {
		filter = aws.String("#a = :a")
		names["#a"] = "a"
		values[":a"] = &AttributeValue{S: aws.String("a1")}
	}

	if tt.projection {
		projection = aws.String("#a")
		names["#a"] = "a"
	}

	if tt.index != "" {
		index = aws.String(tt.index)
	}

	var limit *int32
	if tt.limit > 0 {
		limit = aws.Int32(tt.limit)
	}

	if tt.key == "" {
		// An empty map is rejected when the request has an expression (#336): leave it out.
		if len(values) == 0 {
			values = nil
		}

		if len(names) == 0 {
			names = nil
		}

		out, err := client.Scan(ctx, &ScanInput{
			TableName: aws.String("rcap"), IndexName: index,
			FilterExpression: filter, ProjectionExpression: projection,
			ExpressionAttributeNames: names, ExpressionAttributeValues: values,
			Select: tt.selectAll, Limit: limit, ConsistentRead: aws.Bool(tt.consistent),
			ReturnConsumedCapacity: ddbtypes.ReturnConsumedCapacityIndexes,
		})
		require.NoError(t, err)

		return out.ConsumedCapacity
	}

	names["#k"] = "pk"
	values[":k"] = &AttributeValue{S: aws.String(tt.key)}

	out, err := client.Query(ctx, &QueryInput{
		TableName: aws.String("rcap"), IndexName: index, KeyConditionExpression: aws.String("#k = :k"),
		FilterExpression: filter, ProjectionExpression: projection,
		ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		Select: tt.selectAll, Limit: limit, ConsistentRead: aws.Bool(tt.consistent),
		ReturnConsumedCapacity: ddbtypes.ReturnConsumedCapacityIndexes,
	})
	require.NoError(t, err)

	return out.ConsumedCapacity
}

func TestServerQueryAndScanConsumedCapacityBillsTheItemsRead(t *testing.T) {
	tests := []readCase{
		{name: "QueryFilter", items: true, key: "p", filter: true, want: readResult{2, 2, 0}},
		{name: "QueryProjection", items: true, key: "p", projection: true, want: readResult{2, 2, 0}},
		{name: "QueryCountFilter", items: true, key: "p", filter: true, selectAll: ddbtypes.SelectCount, want: readResult{2, 2, 0}},
		{name: "QueryLimitFilter", items: true, key: "p", filter: true, limit: 2, want: readResult{1.5, 1.5, 0}},
		{name: "QueryConsistentFilter", items: true, key: "p", filter: true, consistent: true, want: readResult{4, 4, 0}},
		{name: "ScanFilter", items: true, filter: true, want: readResult{2, 2, 0}},
		{name: "ScanProjection", items: true, projection: true, want: readResult{2, 2, 0}},
		// A Scan of a KEYS_ONLY index is billed by its entries. DynamoDB Local bills the table items.
		{name: "ScanKeysOnlyGSI", items: true, index: "gko", want: readResult{0.5, 0, 0.5}},
		{name: "ScanKeysOnlyLSI", items: true, index: "lko", want: readResult{0.5, 0, 0.5}},
		// An LSI Query that fetches from the table bills each item fetched to the table.
		{name: "QueryLSIProjectionFetches", items: true, index: "lko", key: "p", projection: true, want: readResult{3.5, 3, 0.5}},
		{name: "QueryLSIAllAttributesFetches", items: true, index: "lko", key: "p", selectAll: ddbtypes.SelectAllAttributes, want: readResult{3.5, 3, 0.5}},
		{name: "QueryLSIDefaultDoesNotFetch", items: true, index: "lko", key: "p", want: readResult{0.5, 0, 0.5}},
		// Reading nothing is free.
		{name: "QueryEmptyTable", key: "p", want: readResult{}},
		{name: "ScanEmptyTable", want: readResult{}},
		{name: "QueryOtherKey", items: true, key: "zz", want: readResult{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cc := tt.run(t, readCapacityClient(t, tt.items))
			require.NotNil(t, cc)

			got := readResult{total: aws.ToFloat64(cc.CapacityUnits), table: aws.ToFloat64(cc.Table.CapacityUnits)}
			for _, c := range cc.GlobalSecondaryIndexes {
				got.index += aws.ToFloat64(c.CapacityUnits)
			}

			for _, c := range cc.LocalSecondaryIndexes {
				got.index += aws.ToFloat64(c.CapacityUnits)
			}

			require.Equal(t, tt.want, got)
		})
	}
}
