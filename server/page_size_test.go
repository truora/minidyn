package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A page of a Query or Scan stops once it read 1 MiB, before the filter and the projection. An
// index weighs its entries, as on real DynamoDB (#466).
func TestPageStopsAt1MiB(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	client := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()
	key := func(name string, typ ddbtypes.KeyType) ddbtypes.KeySchemaElement {
		return ddbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: typ}
	}

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String("pages"),
		BillingMode: ddbtypes.BillingModePayPerRequest,
		KeySchema:   []ddbtypes.KeySchemaElement{key("pk", ddbtypes.KeyTypeHash), key("sk", ddbtypes.KeyTypeRange)},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{{
			IndexName:  aws.String("keys"),
			KeySchema:  []ddbtypes.KeySchemaElement{key("sk", ddbtypes.KeyTypeHash), key("pk", ddbtypes.KeyTypeRange)},
			Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeKeysOnly},
		}},
	})
	require.NoError(t, err)

	for i := 1; i <= 4; i++ {
		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("pages"), Item: map[string]ddbtypes.AttributeValue{
			"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: fmt.Sprint(i)},
			"pad": &ddbtypes.AttributeValueMemberS{Value: strings.Repeat("x", 350000)},
		}})
		require.NoError(t, err)
	}

	query := &dynamodb.QueryInput{
		TableName: aws.String("pages"), KeyConditionExpression: aws.String("pk = :p"), Select: ddbtypes.SelectCount,
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":p": &ddbtypes.AttributeValueMemberS{Value: "p"}},
	}

	var pages []int32

	paginator := dynamodb.NewQueryPaginator(client, query)
	for paginator.HasMorePages() {
		page, perr := paginator.NextPage(ctx)
		require.NoError(t, perr)

		pages = append(pages, page.Count)
	}

	require.Equal(t, []int32{3, 1}, pages)

	scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("pages"), FilterExpression: aws.String("attribute_not_exists(pk)")})
	require.NoError(t, err)
	require.EqualValues(t, 0, scan.Count)
	require.EqualValues(t, 3, scan.ScannedCount)
	require.NotEmpty(t, scan.LastEvaluatedKey)

	index, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("pages"), IndexName: aws.String("keys")})
	require.NoError(t, err)
	require.Len(t, index.Items, 4)
	require.Empty(t, index.LastEvaluatedKey)
}
