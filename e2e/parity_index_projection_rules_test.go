package e2e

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

// include is an INCLUDE projection of the given attribute names.
func include(names ...string) *dynamodbtypes.Projection {
	return &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeInclude, NonKeyAttributes: names}
}

// withType is a projection of the given type that lists names, which only INCLUDE accepts.
func withType(typ dynamodbtypes.ProjectionType, names ...string) *dynamodbtypes.Projection {
	return &dynamodbtypes.Projection{ProjectionType: typ, NonKeyAttributes: names}
}

// projectedNamesOf lists n attribute names that start with prefix.
func projectedNamesOf(prefix string, n int) []string {
	names := make([]string, n)

	for i := range names {
		names[i] = fmt.Sprintf("%s%d", prefix, i)
	}

	return names
}

// TestE2E_CreateTableProjectionRules pins the rules of the projection of an index (#369) in the
// texts and the order of CreateTable: NonKeyAttributes only with INCLUDE, and then at least one,
// none repeated; at most 100 of them across all the indexes of the table (Local counts what each
// index lists, a repeated name and a key attribute included); and where each check falls: after the
// capacity and the name of the index, before its key schema and its key attributes' definitions,
// each index in full before the next, the local ones before the global ones.
func TestE2E_CreateTableProjectionRules(t *testing.T) {
	long := strings.Repeat("x", 256)

	tests := []struct {
		name  string
		build func() *dynamodb.CreateTableInput
	}{
		{"IncludeWithNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.GlobalSecondaryIndexes[0].Projection = include("a", "b")
			in.LocalSecondaryIndexes[0].Projection = include("a", "b")

			return in
		}},
		{"IncludeOfKeyAttributes", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include("pk", "sk", "g0")

			return in
		}},
		{"AllWithEmptyList", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll)
			in.GlobalSecondaryIndexes[0].Projection.NonKeyAttributes = []string{}

			return in
		}},
		{"GlobalAllWithNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"GlobalKeysOnlyWithNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeKeysOnly, "a")

			return in
		}},
		{"LocalAllWithNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"LocalKeysOnlyWithNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeKeysOnly, "a")

			return in
		}},
		{"AllWithRepeatedNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a", "a")

			return in
		}},
		{"AllWithAnEmptyName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "")

			return in
		}},
		{"AllWithATooLongName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, long)

			return in
		}},
		{"GlobalIncludeWithoutNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeInclude)

			return in
		}},
		{"GlobalIncludeWithAnEmptyList", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeInclude)
			in.GlobalSecondaryIndexes[0].Projection.NonKeyAttributes = []string{}

			return in
		}},
		{"LocalIncludeWithoutNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeInclude)

			return in
		}},
		{"GlobalIncludeWithARepeatedName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include("a", "b", "a")

			return in
		}},
		{"LocalIncludeWithARepeatedName", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].Projection = include("a", "b", "a")

			return in
		}},
		{"RepeatedBeforeEmptyName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include("a", "a", "")

			return in
		}},
		{"EmptyBeforeRepeatedName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include("a", "", "a")

			return in
		}},
		{"RepeatedBeforeTooLongName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include("a", "a", long)

			return in
		}},
		{"TooLongBeforeRepeatedName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include("a", long, "a")

			return in
		}},
		{"RepeatedNameBeforeTheCount", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(append([]string{"a", "a"}, projectedNamesOf("b", 100)...)...)

			return in
		}},
		{"UnknownType", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType("BOGUS")

			return in
		}},
		{"UnknownTypeWithNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType("BOGUS", "a")

			return in
		}},
		{"LowerCaseIncludeWithNames", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType("include", "a")

			return in
		}},

		// the count
		{"TheMostOnOneGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 100)...)

			return in
		}},
		{"OneOverOnOneGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"TheMostOnOneLocal", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 100)...)

			return in
		}},
		{"OneOverOnOneLocal", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"TheMostOverTwoGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 50)...)
			in.GlobalSecondaryIndexes[1].Projection = include(projectedNamesOf("b", 50)...)

			return in
		}},
		{"OneOverOverTwoGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 50)...)
			in.GlobalSecondaryIndexes[1].Projection = include(projectedNamesOf("b", 51)...)

			return in
		}},
		{"TheMostWithTheSameNamesInTwoGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 50)...)
			in.GlobalSecondaryIndexes[1].Projection = include(projectedNamesOf("a", 50)...)

			return in
		}},
		{"OverWithTheSameNamesInTwoGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 60)...)
			in.GlobalSecondaryIndexes[1].Projection = include(projectedNamesOf("a", 60)...)

			return in
		}},
		{"KeyAttributesCount", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(append([]string{"pk", "sk", "g0"}, projectedNamesOf("a", 98)...)...)

			return in
		}},
		{"TheMostOverGlobalAndLocal", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 60)...)
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("b", 40)...)

			return in
		}},
		{"OneOverOverGlobalAndLocal", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 60)...)
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("b", 41)...)

			return in
		}},
		{"TheMostOverFiveLocal", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 5)
			for i := range in.LocalSecondaryIndexes {
				in.LocalSecondaryIndexes[i].Projection = include(projectedNamesOf(fmt.Sprintf("a%d_", i), 20)...)
			}

			return in
		}},
		{"OneOverOverFiveLocal", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 5)
			for i := range in.LocalSecondaryIndexes {
				in.LocalSecondaryIndexes[i].Projection = include(projectedNamesOf(fmt.Sprintf("a%d_", i), 20)...)
			}

			in.LocalSecondaryIndexes[4].Projection = include(projectedNamesOf("e", 21)...)

			return in
		}},
		{"OverTwentyGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(20, 0)
			for i := range in.GlobalSecondaryIndexes {
				in.GlobalSecondaryIndexes[i].Projection = include(projectedNamesOf(fmt.Sprintf("a%d_", i), 6)...)
			}

			return in
		}},
		{"AnIndexWithoutNamesCountsNone", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 100)...)

			return in
		}},

		// the order
		{"BadNameBeforeTheRules", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].IndexName = aws.String("x")
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"BadNameBeforeTheCount", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].IndexName = aws.String("x")
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"RulesBeforeTheKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].KeySchema = nil
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"RulesBeforeAnUndefinedKey", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.AttributeDefinitions = in.AttributeDefinitions[:2]
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"RulesBeforeAnUnusedDefinition", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String("extra"), AttributeType: dynamodbtypes.ScalarAttributeTypeS})
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"CountBeforeTheKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].KeySchema = nil
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"CountBeforeAnUndefinedKey", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.AttributeDefinitions = in.AttributeDefinitions[:2]
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"CountBeforeAnUnusedDefinition", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String("extra"), AttributeType: dynamodbtypes.ScalarAttributeTypeS})
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"LocalCountBeforeTheKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].KeySchema = in.LocalSecondaryIndexes[0].KeySchema[:1]
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"LocalRulesBeforeTheKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].KeySchema = in.LocalSecondaryIndexes[0].KeySchema[:1]
			in.LocalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"LocalRulesBeforeAMismatchedHashKey", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.LocalSecondaryIndexes[0].KeySchema[0].AttributeName = aws.String("sk")
			in.LocalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"LocalCountBeforeAnUndefinedRangeKey", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.AttributeDefinitions = in.AttributeDefinitions[:2]
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"RepeatedIndexNameBeforeTheCount", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 50)...)
			in.GlobalSecondaryIndexes[1].Projection = include(projectedNamesOf("b", 51)...)
			in.GlobalSecondaryIndexes[1].IndexName = in.GlobalSecondaryIndexes[0].IndexName

			return in
		}},
		{"CountBeforeTheNextIndexIsRead", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)
			in.GlobalSecondaryIndexes[1].IndexName = aws.String("x")

			return in
		}},
		{"CountBeforeTheNextIndexKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)
			in.GlobalSecondaryIndexes[1].KeySchema = nil

			return in
		}},
		{"NextIndexNameBeforeItsCount", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[1].IndexName = aws.String("x")
			in.GlobalSecondaryIndexes[1].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"CountOfAnEarlierIndexBeforeTheRulesOfALaterOne", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)
			in.GlobalSecondaryIndexes[1].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"RulesOfAnEarlierIndexBeforeTheCountOfALaterOne", func() *dynamodb.CreateTableInput {
			in := limitsTable(2, 0)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")
			in.GlobalSecondaryIndexes[1].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"LocalCountBeforeTheRulesOfAGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"LocalRulesBeforeTheCountOfAGlobal", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.LocalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"LocalIndexCountBeforeTheRules", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 101)...)

			return in
		}},
		{"GlobalIndexCountBeforeTheRules", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.GlobalSecondaryIndexes[20].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"HashTableBeforeTheRules", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 1)
			in.KeySchema = in.KeySchema[:1]
			in.LocalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"CapacityBeforeTheRules", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.BillingMode = dynamodbtypes.BillingModeProvisioned
			in.ProvisionedThroughput = &dynamodbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)}
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"LocalNameClashBeforeTheRules", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.GlobalSecondaryIndexes[0].IndexName = in.LocalSecondaryIndexes[0].IndexName
			in.GlobalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"LocalRepeatedNameBeforeTheRules", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 2)
			in.LocalSecondaryIndexes[1].IndexName = in.LocalSecondaryIndexes[0].IndexName
			in.LocalSecondaryIndexes[1].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")

			return in
		}},
		{"LocalRulesBeforeARepeatedGlobalName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.LocalSecondaryIndexes[0].Projection = withType(dynamodbtypes.ProjectionTypeAll, "a")
			in.GlobalSecondaryIndexes[0].IndexName = in.LocalSecondaryIndexes[0].IndexName

			return in
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				_, err := client.CreateTable(context.Background(), tt.build(), skipClientValidation)

				return answer(err)
			})
		})
	}
}

// updateWithProjection is an UpdateTable that creates the global index by-n1 on n1 with the
// projection, on the table the case's existing creates (limitsTable(0, 0) when nil).
func updateWithProjection(p *dynamodbtypes.Projection) *dynamodb.UpdateTableInput {
	in := limitsUpdate("by-n1")
	in.GlobalSecondaryIndexUpdates[0].Create.Projection = p

	return in
}

// TestE2E_UpdateTableProjectionRules pins the same rules for the index an UpdateTable creates
// (#369). The count includes the indexes the table has: Local counts what each of them lists.
func TestE2E_UpdateTableProjectionRules(t *testing.T) {
	tests := []struct {
		name     string
		existing func() *dynamodb.CreateTableInput
		build    func() *dynamodb.UpdateTableInput
	}{
		{"IncludeWithNames", nil, func() *dynamodb.UpdateTableInput { return updateWithProjection(include("a", "b")) }},
		{"AllWithNames", nil, func() *dynamodb.UpdateTableInput {
			return updateWithProjection(withType(dynamodbtypes.ProjectionTypeAll, "a"))
		}},
		{"KeysOnlyWithNames", nil, func() *dynamodb.UpdateTableInput {
			return updateWithProjection(withType(dynamodbtypes.ProjectionTypeKeysOnly, "a"))
		}},
		{"IncludeWithoutNames", nil, func() *dynamodb.UpdateTableInput {
			return updateWithProjection(withType(dynamodbtypes.ProjectionTypeInclude))
		}},
		{"IncludeWithARepeatedName", nil, func() *dynamodb.UpdateTableInput { return updateWithProjection(include("a", "a")) }},
		{"UnknownTypeWithNames", nil, func() *dynamodb.UpdateTableInput {
			return updateWithProjection(withType("BOGUS", "a"))
		}},
		{"TheMost", nil, func() *dynamodb.UpdateTableInput { return updateWithProjection(include(projectedNamesOf("a", 100)...)) }},
		{"OneOver", nil, func() *dynamodb.UpdateTableInput { return updateWithProjection(include(projectedNamesOf("a", 101)...)) }},
		{"TheMostWithTheIndexesTheTableHas", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("g", 30)...)
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("l", 30)...)

			return in
		}, func() *dynamodb.UpdateTableInput { return updateWithProjection(include(projectedNamesOf("a", 40)...)) }},
		{"OneOverWithTheIndexesTheTableHas", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 1)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("g", 30)...)
			in.LocalSecondaryIndexes[0].Projection = include(projectedNamesOf("l", 30)...)

			return in
		}, func() *dynamodb.UpdateTableInput { return updateWithProjection(include(projectedNamesOf("a", 41)...)) }},
		{"TheSameNamesAsTheIndexesTheTableHas", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("a", 60)...)

			return in
		}, func() *dynamodb.UpdateTableInput { return updateWithProjection(include(projectedNamesOf("a", 41)...)) }},
		{"AnIndexWithoutNamesTheTableHasCountsNone", func() *dynamodb.CreateTableInput {
			return limitsTable(1, 0)
		}, func() *dynamodb.UpdateTableInput { return updateWithProjection(include(projectedNamesOf("a", 100)...)) }},

		// the order
		{"BadNameBeforeTheRules", nil, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(withType(dynamodbtypes.ProjectionTypeAll, "a"))
			in.GlobalSecondaryIndexUpdates[0].Create.IndexName = aws.String("x")

			return in
		}},
		{"BadNameBeforeTheCount", nil, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(include(projectedNamesOf("a", 101)...))
			in.GlobalSecondaryIndexUpdates[0].Create.IndexName = aws.String("x")

			return in
		}},
		{"ExistingNameBeforeTheRules", func() *dynamodb.CreateTableInput { return limitsTable(1, 0) }, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(withType(dynamodbtypes.ProjectionTypeAll, "a"))
			in.GlobalSecondaryIndexUpdates[0].Create.IndexName = aws.String("by-g0")

			return in
		}},
		{"MissingDefinitionsBeforeTheRules", nil, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(withType(dynamodbtypes.ProjectionTypeAll, "a"))
			in.AttributeDefinitions = nil

			return in
		}},
		{"MissingProjection", nil, func() *dynamodb.UpdateTableInput { return updateWithProjection(nil) }},
		{"RulesBeforeTheKeySchema", nil, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(withType(dynamodbtypes.ProjectionTypeAll, "a"))
			in.GlobalSecondaryIndexUpdates[0].Create.KeySchema = nil

			return in
		}},
		{"RulesBeforeAnUndefinedKey", nil, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(withType(dynamodbtypes.ProjectionTypeAll, "a"))
			in.AttributeDefinitions = []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("zzz"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}}

			return in
		}},
		{"CountBeforeTheKeySchema", nil, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(include(projectedNamesOf("a", 101)...))
			in.GlobalSecondaryIndexUpdates[0].Create.KeySchema = nil

			return in
		}},
		{"CountBeforeAnUndefinedKey", nil, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(include(projectedNamesOf("a", 101)...))
			in.AttributeDefinitions = []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("zzz"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}}

			return in
		}},
		{"CountWithTheIndexesTheTableHasBeforeTheKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 0)
			in.GlobalSecondaryIndexes[0].Projection = include(projectedNamesOf("g", 60)...)

			return in
		}, func() *dynamodb.UpdateTableInput {
			in := updateWithProjection(include(projectedNamesOf("a", 41)...))
			in.GlobalSecondaryIndexUpdates[0].Create.KeySchema = nil

			return in
		}},
		{"IndexLimitBeforeTheRules", func() *dynamodb.CreateTableInput { return limitsTable(20, 0) }, func() *dynamodb.UpdateTableInput {
			return updateWithProjection(withType(dynamodbtypes.ProjectionTypeAll, "a"))
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				ctx := context.Background()
				table := limitsTable(0, 0)

				if tt.existing != nil {
					table = tt.existing()
				}

				_, err := client.CreateTable(ctx, table, skipClientValidation)
				require.NoError(t, err)

				_, err = client.UpdateTable(ctx, tt.build(), skipClientValidation)

				return answer(err)
			})
		})
	}
}
