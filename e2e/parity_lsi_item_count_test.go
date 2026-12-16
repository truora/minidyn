package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A local secondary index reports its ItemCount in a table description (#507): DynamoDB Local
// counts the items that carry the index sort key, so an item without it is not counted.
func TestE2E_LocalSecondaryIndexItemCount(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		created, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName:             aws.String(parityPokemonTable),
			KeySchema:             maKS("pk:H sk:R"),
			AttributeDefinitions:  maDefs("pk sk lk"),
			LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{{IndexName: aws.String("by-lk"), KeySchema: maKS("pk:H lk:R"), Projection: gsiAll()}},
			BillingMode:           dynamodbtypes.BillingModePayPerRequest,
		})
		require.NoError(t, err)
		require.Len(t, created.TableDescription.LocalSecondaryIndexes, 1)
		require.NotNil(t, created.TableDescription.LocalSecondaryIndexes[0].ItemCount)

		s := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
		counts := []any{aws.ToInt64(created.TableDescription.LocalSecondaryIndexes[0].ItemCount)}

		for _, item := range []map[string]dynamodbtypes.AttributeValue{
			{"pk": s("a"), "sk": s("1"), "lk": s("x")},
			{"pk": s("a"), "sk": s("2"), "lk": s("y")},
			{"pk": s("a"), "sk": s("3"), "lk": s("z")},
			{"pk": s("a"), "sk": s("4")},
		} {
			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(parityPokemonTable), Item: item})
			require.NoError(t, err)
		}

		out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
		require.NoError(t, err)
		require.Len(t, out.Table.LocalSecondaryIndexes, 1)
		require.NotNil(t, out.Table.LocalSecondaryIndexes[0].ItemCount)

		return append(counts, aws.ToInt64(out.Table.LocalSecondaryIndexes[0].ItemCount))
	})
}
