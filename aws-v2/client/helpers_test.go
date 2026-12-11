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

func pokemonsClient(t *testing.T) *Client {
	t.Helper()

	client := NewClient()
	require.NoError(t, AddTable(context.Background(), client, "pokemons", "id", ""))

	return client
}

func putTransactItem(table, id string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(table), Item: keyID(id)}}
}
