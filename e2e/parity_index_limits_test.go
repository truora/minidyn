package e2e

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// limitsTable builds the CreateTable request of a table with a sort key, the given number of
// global indexes (by-g0, on the attribute g0, ...) and of local ones (by-l0, on l0, ...).
func limitsTable(globals, locals int) *dynamodb.CreateTableInput {
	str := dynamodbtypes.ScalarAttributeTypeS
	in := &dynamodb.CreateTableInput{
		TableName:   aws.String("limits"),
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
		KeySchema: []dynamodbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: dynamodbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: str},
			{AttributeName: aws.String("sk"), AttributeType: str},
		},
	}

	for i := range globals {
		attr := fmt.Sprintf("g%d", i)
		in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String(attr), AttributeType: str})
		in.GlobalSecondaryIndexes = append(in.GlobalSecondaryIndexes, dynamodbtypes.GlobalSecondaryIndex{
			IndexName:  aws.String("by-" + attr),
			KeySchema:  []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String(attr), KeyType: dynamodbtypes.KeyTypeHash}},
			Projection: gsiAll(),
		})
	}

	for i := range locals {
		attr := fmt.Sprintf("l%d", i)
		in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String(attr), AttributeType: str})
		in.LocalSecondaryIndexes = append(in.LocalSecondaryIndexes, dynamodbtypes.LocalSecondaryIndex{
			IndexName: aws.String("by-" + attr),
			KeySchema: []dynamodbtypes.KeySchemaElement{
				{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
				{AttributeName: aws.String(attr), KeyType: dynamodbtypes.KeyTypeRange},
			},
			Projection: gsiAll(),
		})
	}

	return in
}

// TestE2E_CreateTableIndexLimits pins the limits on the indexes of a table (#342): at most 5
// local and 20 global secondary indexes, and where they are checked in the order of CreateTable:
// after the key schema and the attribute definitions of the table, the local count first, then
// every local index in full, then the global count, then every global index.
func TestE2E_CreateTableIndexLimits(t *testing.T) {
	tests := []struct {
		name  string
		build func() *dynamodb.CreateTableInput
	}{
		{"TheMostAllowed", func() *dynamodb.CreateTableInput { return limitsTable(20, 5) }},
		{"SixLocal", func() *dynamodb.CreateTableInput { return limitsTable(0, 6) }},
		{"TenLocal", func() *dynamodb.CreateTableInput { return limitsTable(0, 10) }},
		{"TwentyOneGlobal", func() *dynamodb.CreateTableInput { return limitsTable(21, 0) }},
		{"TwentyFiveGlobal", func() *dynamodb.CreateTableInput { return limitsTable(25, 0) }},
		{"BothTooMany", func() *dynamodb.CreateTableInput { return limitsTable(21, 6) }},
		{"GlobalTooManyWithTheMostLocal", func() *dynamodb.CreateTableInput { return limitsTable(21, 5) }},

		// the local count
		{"SixLocalFirstWithBadName", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.LocalSecondaryIndexes[0].IndexName = aws.String("x")

			return in
		}},
		{"SixLocalLastWithDuplicateName", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.LocalSecondaryIndexes[5].IndexName = in.LocalSecondaryIndexes[0].IndexName

			return in
		}},
		{"SixLocalLastWithoutProjection", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.LocalSecondaryIndexes[5].Projection = nil

			return in
		}},
		{"SixLocalFirstWithoutRangeKey", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.LocalSecondaryIndexes[0].KeySchema = in.LocalSecondaryIndexes[0].KeySchema[:1]

			return in
		}},
		{"SixLocalOnATableWithoutSortKey", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.KeySchema = in.KeySchema[:1]

			return in
		}},
		{"SixLocalWithoutKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.KeySchema = nil

			return in
		}},
		{"SixLocalWithoutAttributeDefinitions", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.AttributeDefinitions = nil

			return in
		}},
		{"SixLocalWithTableSortKeyUndefined", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.AttributeDefinitions = append(in.AttributeDefinitions[:1], in.AttributeDefinitions[2:]...)

			return in
		}},
		{"SixLocalWithLastRangeKeyUndefined", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.AttributeDefinitions = in.AttributeDefinitions[:len(in.AttributeDefinitions)-1]

			return in
		}},
		{"SixLocalWithUnusedAttribute", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String("extra"), AttributeType: dynamodbtypes.ScalarAttributeTypeS})

			return in
		}},
		{"SixLocalOnAProvisionedTableWithoutCapacity", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.BillingMode = dynamodbtypes.BillingModeProvisioned

			return in
		}},
		{"SixLocalWithEmptyGlobalList", func() *dynamodb.CreateTableInput {
			in := limitsTable(0, 6)
			in.GlobalSecondaryIndexes = []dynamodbtypes.GlobalSecondaryIndex{}

			return in
		}},
		{"SixLocalWithBadGlobalName", func() *dynamodb.CreateTableInput {
			in := limitsTable(1, 6)
			in.GlobalSecondaryIndexes[0].IndexName = aws.String("x")

			return in
		}},

		// the global count
		{"TwentyOneGlobalFirstWithBadName", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.GlobalSecondaryIndexes[0].IndexName = aws.String("x")

			return in
		}},
		{"TwentyOneGlobalLastWithBadName", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.GlobalSecondaryIndexes[20].IndexName = aws.String("x")

			return in
		}},
		{"TwentyOneGlobalLastWithoutProjection", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.GlobalSecondaryIndexes[20].Projection = nil

			return in
		}},
		{"TwentyOneGlobalLastWithDuplicateName", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.GlobalSecondaryIndexes[20].IndexName = in.GlobalSecondaryIndexes[0].IndexName

			return in
		}},
		{"TwentyOneGlobalAllWithTheSameName", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			for i := range in.GlobalSecondaryIndexes {
				in.GlobalSecondaryIndexes[i].IndexName = aws.String("same")
			}

			return in
		}},
		{"TwentyOneGlobalLastWithoutKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.GlobalSecondaryIndexes[20].KeySchema = nil

			return in
		}},
		{"TwentyOneGlobalOnAProvisionedTableWithoutCapacity", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.BillingMode = dynamodbtypes.BillingModeProvisioned

			return in
		}},
		{"TwentyOneGlobalWithCapacityOnAnOnDemandTable", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.GlobalSecondaryIndexes[3].ProvisionedThroughput = &dynamodbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)}

			return in
		}},
		{"TwentyOneGlobalWithBadOnDemandLimits", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.OnDemandThroughput = &dynamodbtypes.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(0), MaxWriteRequestUnits: aws.Int64(0)}

			return in
		}},
		{"TwentyOneGlobalWithoutKeySchema", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.KeySchema = nil

			return in
		}},
		{"TwentyOneGlobalWithoutAttributeDefinitions", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.AttributeDefinitions = nil

			return in
		}},
		{"TwentyOneGlobalWithTableHashKeyUndefined", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.AttributeDefinitions = in.AttributeDefinitions[1:]

			return in
		}},
		{"TwentyOneGlobalWithLastKeyUndefined", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.AttributeDefinitions = in.AttributeDefinitions[:len(in.AttributeDefinitions)-1]

			return in
		}},
		{"TwentyOneGlobalWithUnusedAttribute", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.AttributeDefinitions = append(in.AttributeDefinitions, dynamodbtypes.AttributeDefinition{AttributeName: aws.String("extra"), AttributeType: dynamodbtypes.ScalarAttributeTypeS})

			return in
		}},
		{"TwentyOneGlobalWithGlobalNamedAsLocal", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 1)
			in.GlobalSecondaryIndexes[0].IndexName = in.LocalSecondaryIndexes[0].IndexName

			return in
		}},
		{"TwentyOneGlobalAfterLocalWithBadName", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 1)
			in.LocalSecondaryIndexes[0].IndexName = aws.String("x")

			return in
		}},
		{"TwentyOneGlobalAfterLocalWithoutRangeKey", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 5)
			in.LocalSecondaryIndexes[4].KeySchema = in.LocalSecondaryIndexes[4].KeySchema[:1]

			return in
		}},
		{"TwentyOneGlobalAfterLocalWithDuplicateName", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 5)
			in.LocalSecondaryIndexes[4].IndexName = in.LocalSecondaryIndexes[0].IndexName

			return in
		}},
		{"TwentyOneGlobalAndSixLocalFirstWithBadName", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 6)
			in.LocalSecondaryIndexes[0].IndexName = aws.String("x")

			return in
		}},
		{"TwentyOneGlobalWithBadTableName", func() *dynamodb.CreateTableInput {
			in := limitsTable(21, 0)
			in.TableName = aws.String("x")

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

// limitsUpdate is an UpdateTable that creates the global index idx on the attribute n1.
func limitsUpdate(idx string) *dynamodb.UpdateTableInput {
	return &dynamodb.UpdateTableInput{
		TableName: aws.String("limits"),
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
			{AttributeName: aws.String("n1"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
		},
		GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName:  aws.String(idx),
			KeySchema:  []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("n1"), KeyType: dynamodbtypes.KeyTypeHash}},
			Projection: gsiAll(),
		}}},
	}
}

// TestE2E_UpdateTableIndexLimit pins the limit on the global indexes of a table in UpdateTable
// (#342): a LimitExceededException when the table has 20 already, with a text of its own, read
// after the index to create is known to be new and the definitions are there, and before its
// capacity, name, projection and key schema.
func TestE2E_UpdateTableIndexLimit(t *testing.T) {
	tests := []struct {
		name   string
		global int
		build  func() *dynamodb.UpdateTableInput
	}{
		{"TheTwentieth", 19, func() *dynamodb.UpdateTableInput { return limitsUpdate("by-n1") }},
		{"TheTwentyFirst", 20, func() *dynamodb.UpdateTableInput { return limitsUpdate("by-n1") }},
		{"BeforeBadName", 20, func() *dynamodb.UpdateTableInput { return limitsUpdate("x") }},
		{"AfterExistingName", 20, func() *dynamodb.UpdateTableInput { return limitsUpdate("by-g0") }},
		{"AfterMissingDefinitions", 20, func() *dynamodb.UpdateTableInput {
			in := limitsUpdate("by-n1")
			in.AttributeDefinitions = nil

			return in
		}},
		{"BeforeUndefinedKey", 20, func() *dynamodb.UpdateTableInput {
			in := limitsUpdate("by-n1")
			in.AttributeDefinitions = []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("zzz"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}}

			return in
		}},
		{"BeforeMissingProjection", 20, func() *dynamodb.UpdateTableInput {
			in := limitsUpdate("by-n1")
			in.GlobalSecondaryIndexUpdates[0].Create.Projection = nil

			return in
		}},
		{"BeforeMissingKeySchema", 20, func() *dynamodb.UpdateTableInput {
			in := limitsUpdate("by-n1")
			in.GlobalSecondaryIndexUpdates[0].Create.KeySchema = nil

			return in
		}},
		{"BeforeCapacityOnAnOnDemandTable", 20, func() *dynamodb.UpdateTableInput {
			in := limitsUpdate("by-n1")
			in.GlobalSecondaryIndexUpdates[0].Create.ProvisionedThroughput = &dynamodbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)}

			return in
		}},
		{"BeforeBadTableSettings", 20, func() *dynamodb.UpdateTableInput {
			in := limitsUpdate("by-n1")
			in.OnDemandThroughput = &dynamodbtypes.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(0), MaxWriteRequestUnits: aws.Int64(0)}

			return in
		}},
		{"AfterTheOnlineChangesLimitWithTwoCreates", 20, func() *dynamodb.UpdateTableInput {
			in := limitsUpdate("by-n1")
			in.GlobalSecondaryIndexUpdates = append(in.GlobalSecondaryIndexUpdates, limitsUpdate("by-n2").GlobalSecondaryIndexUpdates[0])

			return in
		}},
		{"AfterTheOnlineChangesLimitWithCreateAndDelete", 20, func() *dynamodb.UpdateTableInput {
			in := limitsUpdate("by-n1")
			in.GlobalSecondaryIndexUpdates = append(in.GlobalSecondaryIndexUpdates, dynamodbtypes.GlobalSecondaryIndexUpdate{Delete: gsiDeleteAction("by-g0")})

			return in
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				ctx := context.Background()
				_, err := client.CreateTable(ctx, limitsTable(tt.global, 0), skipClientValidation)
				require.NoError(t, err)

				_, err = client.UpdateTable(ctx, tt.build(), skipClientValidation)

				return answer(err)
			})
		})
	}
}
