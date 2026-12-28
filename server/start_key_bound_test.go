package server

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A Query on a table rejects an ExclusiveStartKey equal to the inclusive end of its sort key
// range in the direction of the walk, as DynamoDB Local and real DynamoDB do (#153, #466). An
// index accepts it and gives an empty page.
func TestQueryStartKeyAtRangeEnd(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	client := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()
	str := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	attr := func(name string) ddbtypes.AttributeDefinition {
		return ddbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: ddbtypes.ScalarAttributeTypeS}
	}
	key := func(name string, typ ddbtypes.KeyType) ddbtypes.KeySchemaElement {
		return ddbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: typ}
	}

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("bounds"),
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		KeySchema:            []ddbtypes.KeySchemaElement{key("pk", ddbtypes.KeyTypeHash), key("sk", ddbtypes.KeyTypeRange)},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{attr("pk"), attr("sk"), attr("g"), attr("gr")},
		GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{{
			IndexName:  aws.String("by-g"),
			KeySchema:  []ddbtypes.KeySchemaElement{key("g", ddbtypes.KeyTypeHash), key("gr", ddbtypes.KeyTypeRange)},
			Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
		}},
	})
	require.NoError(t, err)

	for _, sk := range []string{"a", "b", "c"} {
		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("bounds"), Item: map[string]ddbtypes.AttributeValue{
			"pk": str("p"), "sk": str(sk), "g": str("g"), "gr": str(sk),
		}})
		require.NoError(t, err)
	}

	const predicate = "The provided starting key does not match the range key predicate"

	cases := []struct {
		name    string
		index   string
		cond    string
		start   string
		forward bool
		reject  bool
	}{
		{"<= going forward", "", "sk <= :s", "b", true, true},
		{"<= going backward", "", "sk <= :s", "b", false, false},
		{">= going backward", "", "sk >= :s", "b", false, true},
		{">= going forward", "", "sk >= :s", "b", true, false},
		{"BETWEEN upper bound forward", "", "sk BETWEEN :s AND :t", "c", true, true},
		{"BETWEEN lower bound backward", "", "sk BETWEEN :s AND :t", "b", false, true},
		{"BETWEEN lower bound forward", "", "sk BETWEEN :s AND :t", "b", true, false},
		{"index <= going forward", "by-g", "gr <= :s", "b", true, false},
		{"index >= going backward", "by-g", "gr >= :s", "b", false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hash := "pk"
			start := map[string]ddbtypes.AttributeValue{"pk": str("p"), "sk": str(tc.start)}

			in := &dynamodb.QueryInput{
				TableName:                 aws.String("bounds"),
				ScanIndexForward:          aws.Bool(tc.forward),
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":h": str("p"), ":s": str("b")},
			}

			if strings.Contains(tc.cond, ":t") {
				in.ExpressionAttributeValues[":t"] = str("c")
			}

			if tc.index != "" {
				hash = "g"
				in.IndexName = aws.String(tc.index)
				in.ExpressionAttributeValues[":h"] = str("g")
				start = map[string]ddbtypes.AttributeValue{"pk": str("p"), "sk": str("b"), "g": str("g"), "gr": str(tc.start)}
			}

			in.KeyConditionExpression = aws.String(hash + " = :h AND " + tc.cond)
			in.ExclusiveStartKey = start

			out, err := client.Query(ctx, in)
			if tc.reject {
				require.ErrorContains(t, err, predicate)

				return
			}

			require.NoError(t, err)

			if tc.index != "" {
				require.Empty(t, out.Items)
			}
		})
	}
}
