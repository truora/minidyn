package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An unprocessed predicate stored by another front end has a type this one cannot call: BatchGetItem
// leaves nothing unprocessed for it and reads every key.
func TestBatchGetItemIgnoresAnUnprocessedPredicateOfAnotherType(t *testing.T) {
	client := pokemonsClient(t)

	_, err := client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String("pokemons"), Item: keyID("1")})
	require.NoError(t, err)

	client.engine.SetUnprocessedMatcher("pokemons", true)

	out, err := client.BatchGetItem(context.Background(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]dynamodbtypes.KeysAndAttributes{"pokemons": {Keys: []map[string]dynamodbtypes.AttributeValue{keyID("1")}}},
	})
	require.NoError(t, err)
	require.Empty(t, out.UnprocessedKeys)
	require.Len(t, out.Responses["pokemons"], 1)
}
