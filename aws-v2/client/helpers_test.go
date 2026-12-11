package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

func requireAPIError(t *testing.T, err error, code, message string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode())
	require.Equal(t, message, apiErr.ErrorMessage())
}

func createDescribedTable(t *testing.T, client FakeClient, name string, in *dynamodb.CreateTableInput) *dynamodb.CreateTableOutput {
	t.Helper()

	in.TableName = aws.String(name)
	in.KeySchema = []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash}}

	if in.AttributeDefinitions == nil {
		in.AttributeDefinitions = []dynamodbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
		}
	}

	out, err := client.CreateTable(context.Background(), in)
	require.NoError(t, err)

	return out
}

const (
	transactBogusShapeMessage  = "returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
	transactInvalidModeMessage = "1 validation error detected: Value 'FOO' at 'returnConsumedCapacity' failed to " +
		"satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
)

type batchKey = map[string]dynamodbtypes.AttributeValue

func batchStr(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberS{Value: v}
}

func pokemonsClient(t *testing.T) *Client {
	t.Helper()

	client := NewClient()
	require.NoError(t, AddTable(context.Background(), client, "pokemons", "id", ""))

	return client
}

func requireTransactValidation(t *testing.T, err error, message string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, "ValidationException", apiErr.ErrorCode())
	require.Contains(t, apiErr.ErrorMessage(), message)
}

func putTransactItem(table, id string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(table), Item: keyID(id)}}
}

func getTransactItem(table, id string) dynamodbtypes.TransactGetItem {
	return dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{TableName: aws.String(table), Key: keyID(id)}}
}
