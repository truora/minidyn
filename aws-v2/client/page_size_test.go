package client

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A page of a Query or Scan stops once it read 1 MiB, before the filter and the projection. An
// index weighs its entries, as on real DynamoDB (#466).
func TestPageStopsAt1MiB(t *testing.T) {
	client := setupClient(tableName)
	ctx := context.Background()
	key := func(name string, typ dynamodbtypes.KeyType) dynamodbtypes.KeySchemaElement {
		return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: typ}
	}

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String("pages"),
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
		KeySchema:   []dynamodbtypes.KeySchemaElement{key("pk", dynamodbtypes.KeyTypeHash), key("sk", dynamodbtypes.KeyTypeRange)},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
		},
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{
			IndexName:  aws.String("keys"),
			KeySchema:  []dynamodbtypes.KeySchemaElement{key("sk", dynamodbtypes.KeyTypeHash), key("pk", dynamodbtypes.KeyTypeRange)},
			Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeKeysOnly},
		}},
	})
	require.NoError(t, err)

	for i := 1; i <= 4; i++ {
		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("pages"), Item: map[string]dynamodbtypes.AttributeValue{
			"pk": &dynamodbtypes.AttributeValueMemberS{Value: "p"}, "sk": &dynamodbtypes.AttributeValueMemberS{Value: fmt.Sprint(i)},
			"pad": &dynamodbtypes.AttributeValueMemberS{Value: strings.Repeat("x", 350000)},
		}})
		require.NoError(t, err)
	}

	query := &dynamodb.QueryInput{
		TableName: aws.String("pages"), KeyConditionExpression: aws.String("pk = :p"), Select: dynamodbtypes.SelectCount,
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": &dynamodbtypes.AttributeValueMemberS{Value: "p"}},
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
