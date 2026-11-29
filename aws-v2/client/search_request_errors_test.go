package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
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
func TestQueryAndScanRequestErrorsComeBeforeAnyItemIsRead(t *testing.T) {
	const (
		limit     = "Limit must be greater than or equal to 1"
		filterSyn = "Invalid FilterExpression: Syntax error"
		noKeyCond = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
	)

	id := func(kv ...string) map[string]dynamodbtypes.AttributeValue {
		out := map[string]dynamodbtypes.AttributeValue{}

		for i := 0; i < len(kv); i += 2 {
			out[kv[i]] = &dynamodbtypes.AttributeValueMemberS{Value: kv[i+1]}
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
		{"KeyConditionSyntax", func(in *dynamodb.QueryInput) { in.KeyConditionExpression = aws.String("id = = :id") }, "Invalid KeyConditionExpression: Syntax error"},
		{"KeyConditionSyntaxBeforeFilterKeyAttribute", func(in *dynamodb.QueryInput) {
			in.KeyConditionExpression = aws.String("id = = :id")
			in.FilterExpression = aws.String("name = :id")
		}, "Invalid KeyConditionExpression: Syntax error"},
		{"FilterSyntax", func(in *dynamodb.QueryInput) { in.FilterExpression = aws.String("x = = :id") }, filterSyn},
		{"FilterSyntaxBeforeUnusedValue", func(in *dynamodb.QueryInput) {
			in.FilterExpression = aws.String("x = = :id")
			in.ExpressionAttributeValues[":u"] = id(":u", "x")[":u"]
		}, filterSyn},
		{"InvalidNameKeyBeforeUnusedName", func(in *dynamodb.QueryInput) {
			in.ExpressionAttributeNames = map[string]string{"#a-b": "x"}
		}, `ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`},
		{
			"UnusedValue", func(in *dynamodb.QueryInput) { in.ExpressionAttributeValues[":u"] = id(":u", "x")[":u"] },
			"Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}",
		},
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
			in.ExpressionAttributeValues = id(":v", "x", ":u", "x")
		}, filterSyn},
		{"NamesWithoutExpressionBeforeLimit0", func(in *dynamodb.ScanInput) {
			in.Limit = aws.Int32(0)
			in.ExpressionAttributeNames = map[string]string{"#u": "x"}
		}, "ExpressionAttributeNames can only be specified when using expressions"},
	}

	for _, withItem := range []bool{false, true} {
		suffix := "EmptyTable"
		if withItem {
			suffix = "TableWithItem"
		}

		client := setupClient(tableName)
		require.NoError(t, ensurePokemonTable(client))

		if withItem {
			require.NoError(t, createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))
		}

		for _, tc := range queries {
			t.Run("Query"+tc.name+suffix, func(t *testing.T) {
				in := &dynamodb.QueryInput{
					TableName:                 aws.String(tableName),
					KeyConditionExpression:    aws.String("id = :id"),
					ExpressionAttributeValues: id(":id", "001"),
				}
				tc.mod(in)

				_, err := client.Query(context.Background(), in)
				requireValidationContains(t, err, tc.want)
			})
		}

		for _, tc := range scans {
			t.Run("Scan"+tc.name+suffix, func(t *testing.T) {
				in := &dynamodb.ScanInput{TableName: aws.String(tableName)}
				tc.mod(in)

				_, err := client.Scan(context.Background(), in)
				requireValidationContains(t, err, tc.want)
			})
		}
	}
}

// A request that sends no Limit, or a positive one, still works.
func TestQueryAndScanAcceptAnAbsentOrPositiveLimit(t *testing.T) {
	client := setupClient(tableName)
	ctx := context.Background()

	require.NoError(t, ensurePokemonTable(client))
	require.NoError(t, createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

	for _, limit := range []*int32{nil, aws.Int32(1)} {
		q, err := client.Query(ctx, &dynamodb.QueryInput{
			TableName:                 aws.String(tableName),
			KeyConditionExpression:    aws.String("id = :id"),
			ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}},
			Limit:                     limit,
		})
		require.NoError(t, err)
		require.Len(t, q.Items, 1)

		s, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), Limit: limit})
		require.NoError(t, err)
		require.Len(t, s.Items, 1)
	}
}
