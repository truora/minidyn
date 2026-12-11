package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const legacyMessage = "minidyn does not support the legacy parameter "

// An empty map or list is no parameter, as in DynamoDB; the parameters do not change the
// position of the other errors of a request that has none (#156).
func TestLegacyParametersEmptyAreNotRejected(t *testing.T) {
	c := require.New(t)
	client := setupClient(tableName)
	ctx := context.Background()

	c.NoError(ensurePokemonTable(client))

	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName),
		Item:      key,
		Expected:  map[string]dynamodbtypes.ExpectedAttributeValue{},
	})
	c.NoError(err)

	_, err = client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: key, AttributesToGet: []string{}})
	c.NoError(err)

	_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), ScanFilter: map[string]dynamodbtypes.Condition{}})
	c.NoError(err)
}

// A BatchGetItem reports a legacy parameter before ReturnConsumedCapacity, as Local reports the
// mixed-parameter error ahead of everything, and before an emulated failure, which comes after the
// validation of the input (D13).
func TestBatchGetItemLegacyParametersComeFirst(t *testing.T) {
	ctx := context.Background()
	legacy := map[string]dynamodbtypes.KeysAndAttributes{
		"pokemons": {Keys: []batchKey{keyID("1")}, AttributesToGet: []string{"name"}},
	}

	t.Run("an invalid ReturnConsumedCapacity", func(t *testing.T) {
		_, err := pokemonsClient(t).BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: legacy, ReturnConsumedCapacity: "FOO"})
		require.ErrorContains(t, err, legacyMessage+"AttributesToGet")
	})

	t.Run("an emulated failure", func(t *testing.T) {
		client := pokemonsClient(t)
		EmulateFailure(client, FailureConditionInternalServerError)

		_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: legacy})
		require.ErrorContains(t, err, legacyMessage+"AttributesToGet")
	})
}
