package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An UpdateTable passes the table it names, by name or by ARN, to the engine. The differential
// test cannot see both front ends stop doing it, as the two then fail the same way, so these cases
// run an UpdateTable that changes the table on both and assert the description it answers.
func TestBothFrontEndsUpdateATableByNameAndByARNWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()

			// Each subtest has its own table, so it runs alone, and turns deletion protection from
			// false, as a new table has it, to true: an answer without the field fails.
			t.Run("by name", func(t *testing.T) {
				createWritesReadsTable(t, f, "users-name")

				out, err := f.UpdateTable(bg, &dynamodb.UpdateTableInput{TableName: aws.String("users-name"), DeletionProtectionEnabled: aws.Bool(true)})
				require.NoError(t, err)
				require.Equal(t, "users-name", aws.ToString(out.TableDescription.TableName))
				require.Equal(t, aws.Bool(true), out.TableDescription.DeletionProtectionEnabled)
			})

			t.Run("by ARN", func(t *testing.T) {
				// The description carries no ARN: a caller writes it.
				const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/users-arn"

				createWritesReadsTable(t, f, "users-arn")

				out, err := f.UpdateTable(bg, &dynamodb.UpdateTableInput{TableName: aws.String(arn), DeletionProtectionEnabled: aws.Bool(true)})
				require.NoError(t, err)
				require.Equal(t, "users-arn", aws.ToString(out.TableDescription.TableName))
				require.Equal(t, aws.Bool(true), out.TableDescription.DeletionProtectionEnabled)
			})

			t.Run("a new global secondary index", func(t *testing.T) {
				createWritesReadsTable(t, f, "users-gsi")

				out, err := f.UpdateTable(bg, &dynamodb.UpdateTableInput{
					TableName: aws.String("users-gsi"),
					AttributeDefinitions: []ddbtypes.AttributeDefinition{
						{AttributeName: aws.String("status"), AttributeType: ddbtypes.ScalarAttributeTypeS},
					},
					GlobalSecondaryIndexUpdates: []ddbtypes.GlobalSecondaryIndexUpdate{{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
						IndexName:  aws.String("by-status"),
						KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String("status"), KeyType: ddbtypes.KeyTypeHash}},
						Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
					}}},
				})
				require.NoError(t, err)
				require.Len(t, out.TableDescription.GlobalSecondaryIndexes, 1)
				require.Equal(t, "by-status", aws.ToString(out.TableDescription.GlobalSecondaryIndexes[0].IndexName))
			})

			t.Run("a table that does not exist", func(t *testing.T) {
				_, err := f.UpdateTable(bg, &dynamodb.UpdateTableInput{TableName: aws.String("nope"), DeletionProtectionEnabled: aws.Bool(true)})
				requireServerAPIError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table | table: nope")
			})
		})
	}
}
