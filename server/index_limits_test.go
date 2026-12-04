package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The cases of this file pin the limits on the number of indexes of a table (#342): 5 local and
// 20 global secondary indexes, as DynamoDB Local counts them.

const (
	tooManyLocals  = "Cannot have more than 5 local secondary indexes per table | table: limits"
	tooManyGlobals = "GlobalSecondaryIndex count exceeds the per-table limit | table: limits"
)

func limitsTable(globals, locals int) *dynamodb.CreateTableInput {
	in := &dynamodb.CreateTableInput{
		TableName:   aws.String("limits"),
		BillingMode: ddbtypes.BillingModePayPerRequest,
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
	}

	for i := range globals {
		attr := fmt.Sprintf("g%d", i)
		in.AttributeDefinitions = append(in.AttributeDefinitions, ddbtypes.AttributeDefinition{AttributeName: aws.String(attr), AttributeType: ddbtypes.ScalarAttributeTypeS})
		in.GlobalSecondaryIndexes = append(in.GlobalSecondaryIndexes, ddbtypes.GlobalSecondaryIndex{
			IndexName:  aws.String("by-" + attr),
			KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String(attr), KeyType: ddbtypes.KeyTypeHash}},
			Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
		})
	}

	for i := range locals {
		attr := fmt.Sprintf("l%d", i)
		in.AttributeDefinitions = append(in.AttributeDefinitions, ddbtypes.AttributeDefinition{AttributeName: aws.String(attr), AttributeType: ddbtypes.ScalarAttributeTypeS})
		in.LocalSecondaryIndexes = append(in.LocalSecondaryIndexes, ddbtypes.LocalSecondaryIndex{
			IndexName: aws.String("by-" + attr),
			KeySchema: []ddbtypes.KeySchemaElement{
				{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash},
				{AttributeName: aws.String(attr), KeyType: ddbtypes.KeyTypeRange},
			},
			Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
		})
	}

	return in
}

func TestServerCreateTableIndexLimits(t *testing.T) {
	ctx := context.Background()

	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	_, err := newTestDynamoClient(t, ts.URL).CreateTable(ctx, limitsTable(20, 5))
	require.NoError(t, err)

	tests := []struct {
		name    string
		globals int
		locals  int
		message string
	}{
		{"SixLocal", 0, 6, tooManyLocals},
		{"TwentyOneGlobal", 21, 0, tooManyGlobals},
		{"BothTooMany", 21, 6, tooManyLocals},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts := httptest.NewServer(NewServer())
			defer ts.Close()

			_, err := newTestDynamoClient(t, ts.URL).CreateTable(ctx, limitsTable(tt.globals, tt.locals))
			requireServerAPIError(t, err, "ValidationException", tt.message)
		})
	}
}

func TestServerUpdateTableIndexLimit(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	_, err := cli.CreateTable(ctx, limitsTable(19, 0))
	require.NoError(t, err)

	create := func(name string) *dynamodb.UpdateTableInput {
		return &dynamodb.UpdateTableInput{
			TableName: aws.String("limits"),
			AttributeDefinitions: []ddbtypes.AttributeDefinition{
				{AttributeName: aws.String("n1"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			},
			GlobalSecondaryIndexUpdates: []ddbtypes.GlobalSecondaryIndexUpdate{{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
				IndexName:  aws.String(name),
				KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String("n1"), KeyType: ddbtypes.KeyTypeHash}},
				Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
			}}},
		}
	}

	// the twentieth is allowed, the twenty-first is a LimitExceededException, before its name
	_, err = cli.UpdateTable(ctx, create("by-n1"))
	require.NoError(t, err)

	_, err = cli.UpdateTable(ctx, create("by-n2"))
	requireServerAPIError(t, err, "LimitExceededException", "Number of global secondary indexes exceeds per-table limit | table: limits; limit: 20")

	_, err = cli.UpdateTable(ctx, create("ab"))
	requireServerAPIError(t, err, "LimitExceededException", "Number of global secondary indexes exceeds per-table limit | table: limits; limit: 20")
}
