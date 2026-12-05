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

// DynamoDB Local accepts a capacity for a global index of an on-demand table, so minidyn's own
// rejection of it (#388) comes after every check Local makes.
func TestServerOnDemandIndexCapacityComesLast(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)

	str := ddbtypes.ScalarAttributeTypeS
	gsi := func(name string, keys ...ddbtypes.KeySchemaElement) ddbtypes.GlobalSecondaryIndex {
		return ddbtypes.GlobalSecondaryIndex{
			IndexName: aws.String(name), KeySchema: keys, Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
			ProvisionedThroughput: &ddbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)},
		}
	}
	hash := func(name string) ddbtypes.KeySchemaElement {
		return ddbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: ddbtypes.KeyTypeHash}
	}
	create := func(name string, attrs []string, gsis ...ddbtypes.GlobalSecondaryIndex) error {
		in := &dynamodb.CreateTableInput{
			TableName:              aws.String(name),
			BillingMode:            ddbtypes.BillingModePayPerRequest,
			KeySchema:              []ddbtypes.KeySchemaElement{hash("pk")},
			GlobalSecondaryIndexes: gsis,
		}
		for _, a := range attrs {
			in.AttributeDefinitions = append(in.AttributeDefinitions, ddbtypes.AttributeDefinition{AttributeName: aws.String(a), AttributeType: str})
		}

		_, err := cli.CreateTable(context.Background(), in)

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
	update := func(attrs []string, change ddbtypes.GlobalSecondaryIndex) error {
		in := &dynamodb.UpdateTableInput{TableName: aws.String("tbl-e")}
		for _, a := range attrs {
			in.AttributeDefinitions = append(in.AttributeDefinitions, ddbtypes.AttributeDefinition{AttributeName: aws.String(a), AttributeType: str})
		}

		in.GlobalSecondaryIndexUpdates = []ddbtypes.GlobalSecondaryIndexUpdate{{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: change.IndexName, KeySchema: change.KeySchema, Projection: change.Projection, ProvisionedThroughput: change.ProvisionedThroughput,
		}}}

		_, err := cli.UpdateTable(context.Background(), in)

		return err
	}

	require.ErrorContains(t, update([]string{"gk"}, gsi("ab", hash("gk"))), "Invalid table/index name.")
	require.ErrorContains(t, update([]string{"gk"}, gsi("by-gk", hash("w"))), "Attribute w is not defined in AttributeDefinitions")
	require.ErrorContains(t, update([]string{"gk"}, gsi("by-gk", hash("gk"))), capacity+"by-gk")

	require.Empty(t, describeSettings(t, cli, "tbl-e").GlobalSecondaryIndexes)
}
