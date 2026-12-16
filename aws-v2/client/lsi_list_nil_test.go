package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func lsiListInput(name string, withLSI bool) *dynamodb.CreateTableInput {
	input := &dynamodb.CreateTableInput{
		TableName: aws.String(name),
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("alt"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
		},
		KeySchema: []dynamodbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: dynamodbtypes.KeyTypeRange},
		},
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
	}

	if withLSI {
		input.LocalSecondaryIndexes = []dynamodbtypes.LocalSecondaryIndex{{
			IndexName: aws.String("by-alt"),
			KeySchema: []dynamodbtypes.KeySchemaElement{
				{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
				{AttributeName: aws.String("alt"), KeyType: dynamodbtypes.KeyTypeRange},
			},
			Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
		}}
	} else {
		input.AttributeDefinitions = input.AttributeDefinitions[:2]
	}

	return input
}

// DynamoDB Local leaves LocalSecondaryIndexes out of a description of a table without one, so the
// SDK reads nil, as server does (#510). The lists of GlobalSecondaryIndexes follow the same rule.
func TestTableDescriptionsOfATableWithoutLSIHaveNilLists(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	created, err := c.CreateTable(ctx, lsiListInput("plain", false))
	require.NoError(t, err)
	require.Nil(t, created.TableDescription.LocalSecondaryIndexes)
	require.Nil(t, created.TableDescription.GlobalSecondaryIndexes)

	described, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("plain")})
	require.NoError(t, err)
	require.Nil(t, described.Table.LocalSecondaryIndexes)
	require.Nil(t, described.Table.GlobalSecondaryIndexes)

	updated, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("plain"), DeletionProtectionEnabled: aws.Bool(false)})
	require.NoError(t, err)
	require.Nil(t, updated.TableDescription.LocalSecondaryIndexes)

	deleted, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("plain")})
	require.NoError(t, err)
	require.Nil(t, deleted.TableDescription.LocalSecondaryIndexes)
}

func TestTableDescriptionsOfATableWithLSIListIt(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	created, err := c.CreateTable(ctx, lsiListInput("indexed", true))
	require.NoError(t, err)
	require.Len(t, created.TableDescription.LocalSecondaryIndexes, 1)

	described, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("indexed")})
	require.NoError(t, err)
	require.Len(t, described.Table.LocalSecondaryIndexes, 1)
	require.Equal(t, "by-alt", aws.ToString(described.Table.LocalSecondaryIndexes[0].IndexName))
}
