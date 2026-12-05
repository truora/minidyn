package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// DynamoDB Local accepts a capacity for a global index of an on-demand table, so minidyn's own
// rejection of it (#388) comes after every check Local makes.
func TestOnDemandIndexCapacityComesLast(t *testing.T) {
	client := NewClient()

	str := dynamodbtypes.ScalarAttributeTypeS
	gsi := func(name string, keys ...dynamodbtypes.KeySchemaElement) dynamodbtypes.GlobalSecondaryIndex {
		return dynamodbtypes.GlobalSecondaryIndex{
			IndexName: aws.String(name), KeySchema: keys, Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
			ProvisionedThroughput: &dynamodbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)},
		}
	}
	hash := func(name string) dynamodbtypes.KeySchemaElement {
		return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: dynamodbtypes.KeyTypeHash}
	}
	create := func(name string, attrs []string, gsis ...dynamodbtypes.GlobalSecondaryIndex) error {
		in := &dynamodb.CreateTableInput{
			TableName:              aws.String(name),
			BillingMode:            dynamodbtypes.BillingModePayPerRequest,
			KeySchema:              []dynamodbtypes.KeySchemaElement{hash("pk")},
			GlobalSecondaryIndexes: gsis,
		}
		for _, a := range attrs {
			in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String(a), AttributeType: str})
		}

		_, err := client.CreateTable(context.Background(), in)

		return err
	}

	const capacity = "ProvisionedThroughput should not be specified for index: "

	// CreateTable
	require.ErrorContains(t, create("tbl-a", []string{"pk", "gk"}, gsi("by-gk", hash("gk"))), capacity+"by-gk")
	require.ErrorContains(t, create("tbl-b", []string{"pk", "gk"}, gsi("ab", hash("gk"))), "Invalid table/index name.")
	require.ErrorContains(t, create("tbl-c", []string{"pk", "gk", "unused"}, gsi("by-gk", hash("gk"))),
		"The number of attributes in key schema must match the number of attributes defined in attribute definitions.")
	require.ErrorContains(t, create("tbl-d", []string{"pk", "gk"}, gsi("by-gk", hash("gk")), gsi("by-gk", hash("gk"))),
		"Two global secondary indices have the same name")
	require.NoError(t, create("tbl-e", []string{"pk"}))

	// UpdateTable
	update := func(attrs []string, change dynamodbtypes.GlobalSecondaryIndex) error {
		in := &dynamodb.UpdateTableInput{TableName: aws.String("tbl-e")}
		for _, a := range attrs {
			in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String(a), AttributeType: str})
		}

		in.GlobalSecondaryIndexUpdates = []dynamodbtypes.GlobalSecondaryIndexUpdate{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: change.IndexName, KeySchema: change.KeySchema, Projection: change.Projection, ProvisionedThroughput: change.ProvisionedThroughput,
		}}}

		_, err := client.UpdateTable(context.Background(), in)

		return err
	}

	require.ErrorContains(t, update([]string{"gk"}, gsi("ab", hash("gk"))), "Invalid table/index name.")
	require.ErrorContains(t, update([]string{"gk"}, gsi("by-gk", hash("w"))), "Attribute w is not defined in AttributeDefinitions")
	require.ErrorContains(t, update([]string{"gk"}, gsi("by-gk", hash("gk"))), capacity+"by-gk")

	require.Empty(t, describeSettings(t, client, "tbl-e").GlobalSecondaryIndexes)
}
