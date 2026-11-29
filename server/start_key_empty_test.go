package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An empty ExclusiveStartKey ({} on the wire) is not an absent one: core rejects it, as
// DynamoDB Local does (#277), so the server must hand it over (D2: the client does too).
func TestServerEmptyExclusiveStartKeyIsRejected(t *testing.T) {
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

	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String("orders"),
		Item:      map[string]ddbtypes.AttributeValue{"customer": &ddbtypes.AttributeValueMemberS{Value: "alice"}},
	})
	require.NoError(t, err)

	empty := map[string]ddbtypes.AttributeValue{}

	_, err = cli.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders"), ExclusiveStartKey: empty})
	require.ErrorContains(t, err, "The provided starting key is invalid")

	_, err = cli.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String("orders"),
		KeyConditionExpression:    aws.String("customer = :c"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":c": &ddbtypes.AttributeValueMemberS{Value: "alice"}},
		ExclusiveStartKey:         empty,
	})
	require.ErrorContains(t, err, "The provided starting key is invalid")

	// A nil map is no start key.
	scan, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders")})
	require.NoError(t, err)
	require.Len(t, scan.Items, 1)
}

// The last page has no LastEvaluatedKey (absent, not {}), so a paginator that feeds it back
// stops instead of failing on an empty start key (#277).
func TestServerLastPageHasNoLastEvaluatedKey(t *testing.T) {
	cli := newSegmentTestClient(t)
	ctx := context.Background()

	for _, c := range []string{"a", "b", "c"} {
		_, err := cli.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String("orders"),
			Item:      map[string]ddbtypes.AttributeValue{"customer": &ddbtypes.AttributeValueMemberS{Value: c}},
		})
		require.NoError(t, err)
	}

	scan := dynamodb.NewScanPaginator(cli, &dynamodb.ScanInput{TableName: aws.String("orders"), Limit: aws.Int32(2)})
	total := 0

	for scan.HasMorePages() {
		out, err := scan.NextPage(ctx)
		require.NoError(t, err)

		total += len(out.Items)
	}

	require.Equal(t, 3, total)

	out, err := cli.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders")})
	require.NoError(t, err)
	require.Nil(t, out.LastEvaluatedKey)

	q := dynamodb.NewQueryPaginator(cli, &dynamodb.QueryInput{
		TableName:                 aws.String("orders"),
		Limit:                     aws.Int32(1),
		KeyConditionExpression:    aws.String("customer = :c"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":c": &ddbtypes.AttributeValueMemberS{Value: "a"}},
	})

	for q.HasMorePages() {
		out, err := q.NextPage(ctx)
		require.NoError(t, err)

		if !q.HasMorePages() {
			require.Nil(t, out.LastEvaluatedKey)
		}
	}
}
