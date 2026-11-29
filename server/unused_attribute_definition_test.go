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

const (
	unusedAttributesMessage = "The number of attributes in key schema must match the number of attributes defined in attribute definitions."
	duplicateAttributeError = "Cannot have two attributes with the same name"
)

func serverStringAttr(name string) ddbtypes.AttributeDefinition {
	return ddbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: ddbtypes.ScalarAttributeTypeS}
}

func TestServerCreateTableRejectsUnusedAttributeDefinitions(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	input := func(attrs ...ddbtypes.AttributeDefinition) *dynamodb.CreateTableInput {
		return &dynamodb.CreateTableInput{
			TableName:            aws.String("tbl"),
			BillingMode:          ddbtypes.BillingModePayPerRequest,
			KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
			AttributeDefinitions: attrs,
		}
	}

	_, err := cli.CreateTable(context.Background(), input(serverStringAttr("id"), serverStringAttr("zz"), serverStringAttr("aa")), skipInputValidation)
	requireServerAPIError(t, err, "ValidationException", unusedAttributesMessage+" | table: tbl; unused: aa, zz")

	_, err = cli.CreateTable(context.Background(), input(serverStringAttr("id"), serverStringAttr("id")), skipInputValidation)
	requireServerAPIError(t, err, "ValidationException", duplicateAttributeError+" | attribute: id; table: tbl")

	// nothing was created
	_, err = cli.CreateTable(context.Background(), input(serverStringAttr("id")), skipInputValidation)
	require.NoError(t, err)
}

func TestServerCreateTableAcceptsAttributesUsedByIndexes(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	all := &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll}

	_, err := cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName:   aws.String("tbl"),
		BillingMode: ddbtypes.BillingModePayPerRequest,
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{serverStringAttr("id"), serverStringAttr("sk"), serverStringAttr("lk"), serverStringAttr("gk")},
		LocalSecondaryIndexes: []ddbtypes.LocalSecondaryIndex{{
			IndexName: aws.String("by-lk"), Projection: all,
			KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}, {AttributeName: aws.String("lk"), KeyType: ddbtypes.KeyTypeRange}},
		}},
		GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{{
			IndexName: aws.String("by-gk"), Projection: all,
			KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: aws.String("gk"), KeyType: ddbtypes.KeyTypeHash}},
		}},
	}, skipInputValidation)
	require.NoError(t, err)
}

// UpdateTable takes AttributeDefinitions no index uses: DynamoDB Local does.
func TestServerUpdateTableAcceptsUnusedAttributeDefinitions(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	makeBasicTable(t, cli, "pokemons", "id")

	_, err := cli.UpdateTable(context.Background(), &dynamodb.UpdateTableInput{
		TableName:                 aws.String("pokemons"),
		AttributeDefinitions:      []ddbtypes.AttributeDefinition{serverStringAttr("id"), serverStringAttr("id"), serverStringAttr("extra")},
		DeletionProtectionEnabled: aws.Bool(true),
	}, skipInputValidation)
	require.NoError(t, err)
}
