package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

func requireValidationContains(t *testing.T, err error, want string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, "ValidationException", apiErr.ErrorCode())
	require.Contains(t, apiErr.ErrorMessage(), want)
}

// Every request error of a Query or Scan is reported before an item is read, in DynamoDB Local's
// order, so it comes back the same from an empty table and from one with an item (#242).
func TestServerQueryAndScanRequestErrorsComeBeforeAnyItemIsRead(t *testing.T) {
	const (
		limit     = "Limit must be greater than or equal to 1"
		filterSyn = "Invalid FilterExpression: Syntax error"
		noKeyCond = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
	)

	vals := func(kv ...string) map[string]ddbtypes.AttributeValue {
		out := map[string]ddbtypes.AttributeValue{}

		for i := 0; i < len(kv); i += 2 {
			out[kv[i]] = &ddbtypes.AttributeValueMemberS{Value: kv[i+1]}
		}

		return out
	}

	queries := []struct {
		name string
		mod  func(*dynamodb.QueryInput)
		want string
	}{
		{"Limit0", func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(0) }, limit},
		{"LimitNegative", func(in *dynamodb.QueryInput) { in.Limit = aws.Int32(-1) }, limit},
		{"NoKeyCondition", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = nil
			in.ExpressionAttributeValues = nil
		}, noKeyCond},
		{"KeyConditionSyntax", func(in *dynamodb.QueryInput) { in.KeyConditionExpression = aws.String("customer = = :c") }, "Invalid KeyConditionExpression: Syntax error"},
		{"KeyConditionSyntaxBeforeFilterKeyAttribute", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("customer = = :c")
			in.FilterExpression = aws.String("customer = :c")
		}, "Invalid KeyConditionExpression: Syntax error"},
		{"FilterSyntax", func(in *dynamodb.QueryInput) { in.FilterExpression = aws.String("x = = :c") }, filterSyn},
		{"FilterSyntaxBeforeUnusedValue", func(in *dynamodb.QueryInput) {
			in.FilterExpression = aws.String("x = = :c")
			in.ExpressionAttributeValues[":u"] = vals(":u", "x")[":u"]
		}, filterSyn},
		{"InvalidNameKeyBeforeUnusedName", func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
		}, `ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`},
		{"ValuesWithoutExpression", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = nil
		}, "ExpressionAttributeValues can only be specified when using expressions: FilterExpression and KeyConditionExpression are null"},
	}

	scans := []struct {
		name string
		mod  func(*dynamodb.ScanInput)
		want string
	}{
		{"FilterSyntax", func(in *dynamodb.ScanInput) { in.FilterExpression = aws.String("x = = :v") }, filterSyn},
		{"ProjectionSyntax", func(in *dynamodb.ScanInput) { in.ProjectionExpression = aws.String("(") }, "Invalid ProjectionExpression: Syntax error"},
		{"Limit0", func(in *dynamodb.ScanInput) { in.Limit = aws.Int32(0) }, limit},
		{"LimitNegative", func(in *dynamodb.ScanInput) { in.Limit = aws.Int32(-1) }, limit},
		{"FilterSyntaxBeforeUnusedValue", func(in *dynamodb.ScanInput) {
			in.FilterExpression = aws.String("x = = :v")
			in.ExpressionAttributeValues = vals(":v", "x", ":u", "x")
		}, filterSyn},
		{"NamesWithoutExpressionBeforeLimit0", func(in *dynamodb.ScanInput) {
			in.Limit = aws.Int32(0)
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}, "ExpressionAttributeNames can only be specified when using expressions"},
	}

	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	for _, withItem := range []bool{false, true} {
		table, suffix := "empty", "EmptyTable"
		if withItem {
			table, suffix = "full", "TableWithItem"
		}

		_, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName:            aws.String(table),
			KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("customer"), KeyType: ddbtypes.KeyTypeHash}},
			AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("customer"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
			BillingMode:          ddbtypes.BillingModePayPerRequest,
		})
		require.NoError(t, err)

		if withItem {
			_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: vals("customer", "alice")})
			require.NoError(t, err)
		}

		for _, tc := range queries {
			t.Run("Query"+tc.name+suffix, func(t *testing.T) {
				in := &dynamodb.QueryInput{
					TableName:                 aws.String(table),
					KeyConditionExpression:    aws.String("customer = :c"),
					ExpressionAttributeValues: vals(":c", "alice"),
				}
				tc.mod(in)

				_, err := cli.Query(ctx, in)
				requireValidationContains(t, err, tc.want)
			})
		}

		for _, tc := range scans {
			t.Run("Scan"+tc.name+suffix, func(t *testing.T) {
				in := &dynamodb.ScanInput{TableName: aws.String(table)}
				tc.mod(in)

				_, err := cli.Scan(ctx, in)
				requireValidationContains(t, err, tc.want)
			})
		}
	}
}

// A request that sends no Limit, or a positive one, still works.
func TestServerQueryAndScanAcceptAnAbsentOrPositiveLimit(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	_, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("orders"),
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("customer"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("customer"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	alice := map[string]ddbtypes.AttributeValue{"customer": &ddbtypes.AttributeValueMemberS{Value: "alice"}}

	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: alice})
	require.NoError(t, err)

	for _, limit := range []*int32{nil, aws.Int32(1)} {
		q, err := cli.Query(ctx, &dynamodb.QueryInput{
			TableName:                 aws.String("orders"),
			KeyConditionExpression:    aws.String("customer = :c"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":c": alice["customer"]},
			Limit:                     limit,
		})
		require.NoError(t, err)
		require.Len(t, q.Items, 1)

		s, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders"), Limit: limit})
		require.NoError(t, err)
		require.Len(t, s.Items, 1)
	}
}
