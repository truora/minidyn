package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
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

	s := func(n string) dynamodbtypes.AttributeDefinition {
		return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(n), AttributeType: dynamodbtypes.ScalarAttributeTypeS}
	}
	ks := func(n string, k dynamodbtypes.KeyType) dynamodbtypes.KeySchemaElement {
		return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(n), KeyType: k}
	}
	keysOnly := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeKeysOnly}

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("rc"),
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{s("pk"), s("sk"), s("g"), s("l")},
		KeySchema:            []dynamodbtypes.KeySchemaElement{ks("pk", dynamodbtypes.KeyTypeHash), ks("sk", dynamodbtypes.KeyTypeRange)},
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
			{IndexName: aws.String("gko"), KeySchema: []dynamodbtypes.KeySchemaElement{ks("g", dynamodbtypes.KeyTypeHash)}, Projection: keysOnly},
		},
		LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{{
			IndexName: aws.String("lko"), Projection: keysOnly,
			KeySchema: []dynamodbtypes.KeySchemaElement{ks("pk", dynamodbtypes.KeyTypeHash), ks("l", dynamodbtypes.KeyTypeRange)},
		}},
	})
	require.NoError(t, err)

	if !items {
		return client
	}

	str := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }

	for _, n := range []string{"1", "2", "3"} {
		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("rc"), Item: map[string]dynamodbtypes.AttributeValue{
			"pk": str("p"), "sk": str("s" + n), "g": str("g"), "l": str("l" + n), "a": str("a" + n),
			"big": str(strings.Repeat("x", 5000)),
		}})
		require.NoError(t, err)
	}

	return client
}

type readResult struct{ total, table, index float64 }

type readCase struct {
	name  string
	items bool
	query *dynamodb.QueryInput
	scan  *dynamodb.ScanInput
	want  readResult
}

func (c readCase) filter() *string {
	if c.query != nil {
		return c.query.FilterExpression
	}

	return c.scan.FilterExpression
}

func (c readCase) projection() *string {
	if c.query != nil {
		return c.query.ProjectionExpression
	}

	return c.scan.ProjectionExpression
}

func TestQueryAndScanConsumedCapacityBillsTheItemsRead(t *testing.T) {
	tests := []readCase{
		{
			name: "QueryFilter", items: true, want: readResult{2, 2, 0},
			query: &dynamodb.QueryInput{FilterExpression: aws.String("#a = :a")},
		},
		{
			name: "QueryProjection", items: true, want: readResult{2, 2, 0},
			query: &dynamodb.QueryInput{ProjectionExpression: aws.String("#a")},
		},
		{
			name: "QueryCountFilter", items: true, want: readResult{2, 2, 0},
			query: &dynamodb.QueryInput{FilterExpression: aws.String("#a = :a"), Select: dynamodbtypes.SelectCount},
		},
		{
			name: "QueryLimitFilter", items: true, want: readResult{1.5, 1.5, 0},
			query: &dynamodb.QueryInput{FilterExpression: aws.String("#a = :a"), Limit: aws.Int32(2)},
		},
		{
			name: "QueryConsistentFilter", items: true, want: readResult{4, 4, 0},
			query: &dynamodb.QueryInput{FilterExpression: aws.String("#a = :a"), ConsistentRead: aws.Bool(true)},
		},
		{
			name: "ScanFilter", items: true, want: readResult{2, 2, 0},
			scan: &dynamodb.ScanInput{FilterExpression: aws.String("#a = :a")},
		},
		{
			name: "ScanProjection", items: true, want: readResult{2, 2, 0},
			scan: &dynamodb.ScanInput{ProjectionExpression: aws.String("#a")},
		},
		// A Scan of a KEYS_ONLY index is billed by its entries. DynamoDB Local bills the table items.
		{
			name: "ScanKeysOnlyGSI", items: true, want: readResult{0.5, 0, 0.5},
			scan: &dynamodb.ScanInput{IndexName: aws.String("gko")},
		},
		{
			name: "ScanKeysOnlyLSI", items: true, want: readResult{0.5, 0, 0.5},
			scan: &dynamodb.ScanInput{IndexName: aws.String("lko")},
		},
		// An LSI Query that fetches from the table bills each item fetched to the table.
		{
			name: "QueryLSIProjectionFetches", items: true, want: readResult{3.5, 3, 0.5},
			query: &dynamodb.QueryInput{IndexName: aws.String("lko"), ProjectionExpression: aws.String("#a")},
		},
		{
			name: "QueryLSIAllAttributesFetches", items: true, want: readResult{3.5, 3, 0.5},
			query: &dynamodb.QueryInput{IndexName: aws.String("lko"), Select: dynamodbtypes.SelectAllAttributes},
		},
		{
			name: "QueryLSIDefaultDoesNotFetch", items: true, want: readResult{0.5, 0, 0.5},
			query: &dynamodb.QueryInput{IndexName: aws.String("lko")},
		},
		// Reading nothing is free.
		{name: "QueryEmptyTable", want: readResult{0, 0, 0}, query: &dynamodb.QueryInput{}},
		{name: "ScanEmptyTable", want: readResult{0, 0, 0}, scan: &dynamodb.ScanInput{}},
		{
			name: "QueryOtherKey", items: true, want: readResult{0, 0, 0},
			query: &dynamodb.QueryInput{ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{
				":k": &dynamodbtypes.AttributeValueMemberS{Value: "zz"},
			}},
		},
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

// run sends the case as a Query or a Scan at the INDEXES level.
func (c readCase) run(t *testing.T, client *Client) *dynamodbtypes.ConsumedCapacity {
	t.Helper()

	ctx := context.Background()
	names := map[string]string{}
	vals := map[string]dynamodbtypes.AttributeValue{}

	if c.filter() != nil {
		vals[":a"] = &dynamodbtypes.AttributeValueMemberS{Value: "a1"}
	}

	if c.filter() != nil || c.projection() != nil {
		names["#a"] = "a"
	}

	if c.scan != nil {
		in := c.scan
		in.TableName = aws.String("rc")

		if len(names) > 0 {
			in.ExpressionAttributeNames = names
		}

		if len(vals) > 0 {
			in.ExpressionAttributeValues = vals
		}

		in.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityIndexes

		out, err := client.Scan(ctx, in)
		require.NoError(t, err)

		return out.ConsumedCapacity
	}

	key := "p"
	if c.name == "QueryOtherKey" {
		key = "zz"
	}

	names["#k"] = "pk"
	vals[":k"] = &dynamodbtypes.AttributeValueMemberS{Value: key}

	in := c.query
	in.TableName = aws.String("rc")
	in.KeyConditionExpression = aws.String("#k = :k")
	in.ExpressionAttributeNames, in.ExpressionAttributeValues = names, vals
	in.ReturnConsumedCapacity = dynamodbtypes.ReturnConsumedCapacityIndexes

	out, err := client.Query(ctx, in)
	require.NoError(t, err)

	return out.ConsumedCapacity
}
