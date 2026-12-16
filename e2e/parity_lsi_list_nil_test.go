package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A table without a local secondary index has no LocalSecondaryIndexes in the descriptions of
// CreateTable and DescribeTable: the SDK reads nil, not an empty list (#510). Each case returns
// whether the list is nil, so both engines are compared on it.
func TestE2E_NoLocalSecondaryIndexesIsNil(t *testing.T) {
	tests := []struct {
		name string
		fn   func(t *testing.T, client *dynamodb.Client) []bool
	}{
		{
			name: "CreateAndDescribeWithoutLSI",
			fn: func(t *testing.T, client *dynamodb.Client) []bool {
				t.Helper()

				ctx := context.Background()

				created, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
					TableName: aws.String(parityPokemonTable), KeySchema: maKS("pk:H sk:R"),
					AttributeDefinitions: maDefs("pk sk"), BillingMode: dynamodbtypes.BillingModePayPerRequest,
				})
				require.NoError(t, err)

				described, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
				require.NoError(t, err)

				return []bool{created.TableDescription.LocalSecondaryIndexes == nil, described.Table.LocalSecondaryIndexes == nil}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, tt.fn)
		})
	}
}
