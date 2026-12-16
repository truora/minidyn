package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A local secondary index reports its ItemCount, the number of items it holds, as DynamoDB Local
// does (#507).
func TestLocalSecondaryIndexItemCount(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	str := dynamodbtypes.ScalarAttributeTypeS
	created, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String("lsi-count"),
		KeySchema: []dynamodbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: dynamodbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: str},
			{AttributeName: aws.String("sk"), AttributeType: str},
			{AttributeName: aws.String("lk"), AttributeType: str},
		},
		LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{{
			IndexName: aws.String("by-lk"),
			KeySchema: []dynamodbtypes.KeySchemaElement{
				{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
				{AttributeName: aws.String("lk"), KeyType: dynamodbtypes.KeyTypeRange},
			},
			Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
		}},
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)
	require.Len(t, created.TableDescription.LocalSecondaryIndexes, 1)
	require.NotNil(t, created.TableDescription.LocalSecondaryIndexes[0].ItemCount)
	require.Equal(t, int64(0), *created.TableDescription.LocalSecondaryIndexes[0].ItemCount)

	s := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }

	for _, item := range []map[string]dynamodbtypes.AttributeValue{
		{"pk": s("a"), "sk": s("1"), "lk": s("x")},
		{"pk": s("a"), "sk": s("2"), "lk": s("y")},
		{"pk": s("a"), "sk": s("3"), "lk": s("z")},
		{"pk": s("a"), "sk": s("4")},
	} {
		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("lsi-count"), Item: item})
		require.NoError(t, err)
	}

	desc, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("lsi-count")})
	require.NoError(t, err)
	require.Equal(t, int64(4), aws.ToInt64(desc.Table.ItemCount))
	require.Len(t, desc.Table.LocalSecondaryIndexes, 1)
	require.NotNil(t, desc.Table.LocalSecondaryIndexes[0].ItemCount)
	require.Equal(t, int64(3), *desc.Table.LocalSecondaryIndexes[0].ItemCount, "only the items with the index sort key")
}
