package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	unusedAttributesMessage = "The number of attributes in key schema must match the number of attributes defined in attribute definitions."
	duplicateAttributeError = "Cannot have two attributes with the same name"
)

func stringAttr(name string) dynamodbtypes.AttributeDefinition {
	return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: dynamodbtypes.ScalarAttributeTypeS}
}

func TestCreateTableRejectsUnusedAttributeDefinitions(t *testing.T) {
	client := NewClient()
	input := func(attrs ...dynamodbtypes.AttributeDefinition) *dynamodb.CreateTableInput {
		return &dynamodb.CreateTableInput{
			TableName:            aws.String("tbl"),
			BillingMode:          dynamodbtypes.BillingModePayPerRequest,
			KeySchema:            []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash}},
			AttributeDefinitions: attrs,
		}
	}

	_, err := client.CreateTable(context.Background(), input(stringAttr("pk"), stringAttr("zz"), stringAttr("aa")))
	requireAPIError(t, err, "ValidationException", unusedAttributesMessage+" | table: tbl; unused: aa, zz")

	_, err = client.CreateTable(context.Background(), input(stringAttr("pk"), stringAttr("pk")))
	requireAPIError(t, err, "ValidationException", duplicateAttributeError+" | attribute: pk; table: tbl")

	// nothing was created
	_, err = client.CreateTable(context.Background(), input(stringAttr("pk")))
	require.NoError(t, err)
}

func TestCreateTableAcceptsAttributesUsedByIndexes(t *testing.T) {
	client := NewClient()
	all := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll}

	_, err := client.CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName:   aws.String("tbl"),
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
		KeySchema: []dynamodbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: dynamodbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{stringAttr("pk"), stringAttr("sk"), stringAttr("lk"), stringAttr("gk")},
		LocalSecondaryIndexes: []dynamodbtypes.LocalSecondaryIndex{{
			IndexName: aws.String("by-lk"), Projection: all,
			KeySchema: []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash}, {AttributeName: aws.String("lk"), KeyType: dynamodbtypes.KeyTypeRange}},
		}},
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{
			IndexName: aws.String("by-gk"), Projection: all,
			KeySchema: []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("gk"), KeyType: dynamodbtypes.KeyTypeHash}},
		}},
	})
	require.NoError(t, err)
}

// UpdateTable takes AttributeDefinitions no index uses: DynamoDB Local does.
func TestUpdateTableAcceptsUnusedAttributeDefinitions(t *testing.T) {
	client := NewClient()
	createDescribedTable(t, client, "tbl", &dynamodb.CreateTableInput{BillingMode: dynamodbtypes.BillingModePayPerRequest})

	_, err := client.UpdateTable(context.Background(), &dynamodb.UpdateTableInput{
		TableName:                 aws.String("tbl"),
		AttributeDefinitions:      []dynamodbtypes.AttributeDefinition{stringAttr("pk"), stringAttr("pk"), stringAttr("extra")},
		DeletionProtectionEnabled: aws.Bool(true),
	})
	require.NoError(t, err)
}
