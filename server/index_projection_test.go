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

// The cases of this file pin the projection rules of an index (#369) through the HTTP front end.

const (
	nonKeyNotInclude  = "No attributes should be specified to be projected unless projection type is INCLUDE | index: %s"
	includeNeedsNames = "If Projection type INCLUDE is specified, some non-key attributes to include in the projection must be specified as well | index: %s"
	repeatedProjected = "Cannot have two attributes with the same name | index: %s"
	emptyProjected    = "Names of key attributes and attributes projected into an index must be between 1 and 255 characters, inclusive | index: %s"
	tooManyProjected  = "No more than 20 attributes per table can be projected into Local Secondary Indices | index: %s; limit: 100"
)

func projected(typ ddbtypes.ProjectionType, names ...string) *ddbtypes.Projection {
	return &ddbtypes.Projection{ProjectionType: typ, NonKeyAttributes: names}
}

func projectedNames(n int) []string {
	names := make([]string, n)

	for i := range names {
		names[i] = fmt.Sprintf("a%d", i)
	}

	return names
}

var projectionRuleCases = []struct {
	name       string
	projection *ddbtypes.Projection
	message    string
}{
	{"AllWithNames", projected(ddbtypes.ProjectionTypeAll, "a"), nonKeyNotInclude},
	{"KeysOnlyWithNames", projected(ddbtypes.ProjectionTypeKeysOnly, "a"), nonKeyNotInclude},
	{"IncludeWithoutNames", projected(ddbtypes.ProjectionTypeInclude), includeNeedsNames},
	{"IncludeWithARepeatedName", projected(ddbtypes.ProjectionTypeInclude, "a", "a"), repeatedProjected},
	{"IncludeWithAnEmptyName", projected(ddbtypes.ProjectionTypeInclude, "a", ""), emptyProjected},
	{"TooMany", projected(ddbtypes.ProjectionTypeInclude, projectedNames(101)...), tooManyProjected},
}

func TestServerCreateTableProjectionRules(t *testing.T) {
	for _, tt := range projectionRuleCases {
		t.Run("Global"+tt.name, func(t *testing.T) {
			ts := httptest.NewServer(NewServer())
			defer ts.Close()

			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = tt.projection

			_, err := newTestDynamoClient(t, ts.URL).CreateTable(context.Background(), in)
			requireServerAPIError(t, err, "ValidationException", fmt.Sprintf(tt.message, "by-g0"))
		})

		t.Run("Local"+tt.name, func(t *testing.T) {
			ts := httptest.NewServer(NewServer())
			defer ts.Close()

			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].Projection = tt.projection

			_, err := newTestDynamoClient(t, ts.URL).CreateTable(context.Background(), in)
			requireServerAPIError(t, err, "ValidationException", fmt.Sprintf(tt.message, "by-l0"))
		})
	}

	t.Run("CountedAcrossIndexes", func(t *testing.T) {
		create := func(first, second int) error {
			ts := httptest.NewServer(NewServer())
			defer ts.Close()

			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = projected(ddbtypes.ProjectionTypeInclude, projectedNames(first)...)
			in.GlobalSecondaryIndexes[1].Projection = projected(ddbtypes.ProjectionTypeInclude, projectedNames(second)...)

			_, err := newTestDynamoClient(t, ts.URL).CreateTable(context.Background(), in)

			return err
		}

		require.NoError(t, create(50, 50))
		requireServerAPIError(t, create(50, 51), "ValidationException", fmt.Sprintf(tooManyProjected, "by-g1"))
	})
}

func TestServerUpdateTableProjectionRules(t *testing.T) {
	for _, tt := range projectionRuleCases {
		t.Run(tt.name, func(t *testing.T) {
			ts := httptest.NewServer(NewServer())
			defer ts.Close()

			cli := newTestDynamoClient(t, ts.URL)
			_, err := cli.CreateTable(context.Background(), limitsTable(1, 0))
			require.NoError(t, err)

			_, err = cli.UpdateTable(context.Background(), &dynamodb.UpdateTableInput{
				TableName: aws.String("limits"),
				AttributeDefinitions: []ddbtypes.AttributeDefinition{
					{AttributeName: aws.String("n1"), AttributeType: ddbtypes.ScalarAttributeTypeS},
				},
				GlobalSecondaryIndexUpdates: []ddbtypes.GlobalSecondaryIndexUpdate{{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
					IndexName:  aws.String("by-n1"),
					KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String("n1"), KeyType: ddbtypes.KeyTypeHash}},
					Projection: tt.projection,
				}}},
			})
			requireServerAPIError(t, err, "ValidationException", fmt.Sprintf(tt.message, "by-n1"))
		})
	}
}
