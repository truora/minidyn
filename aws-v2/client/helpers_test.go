package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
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

func pokemonsClient(t *testing.T) *Client {
	t.Helper()

	client := NewClient()
	require.NoError(t, AddTable(context.Background(), client, "pokemons", "id", ""))

	return client
}

func putTransactItem(table, id string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(table), Item: keyID(id)}}
}

// idItem is an item with the key id and a type attribute.
func idItem(id string) map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{
		"id":   &dynamodbtypes.AttributeValueMemberS{Value: id},
		"type": &dynamodbtypes.AttributeValueMemberS{Value: "t"},
	}
}
