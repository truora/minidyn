package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

// An unprocessed predicate stored by another front end has a type this one cannot call: BatchGetItem
// leaves nothing unprocessed for it and reads every key.
func TestBatchGetItemIgnoresAnUnprocessedPredicateOfAnotherType(t *testing.T) {
	client := newServerWithPokemonTable(t)

	_, err := client.PutItem(context.Background(), &PutItemInput{TableName: aws.String("pokemons"), Item: idKey("1")})
	require.NoError(t, err)

	client.engine.SetUnprocessedMatcher("pokemons", true)

	out, err := client.BatchGetItem(context.Background(), &BatchGetItemInput{
		RequestItems: map[string]KeysAndAttributes{"pokemons": {Keys: []map[string]*AttributeValue{idKey("1")}}},
	})
	require.NoError(t, err)
	require.Empty(t, out.UnprocessedKeys)
	require.Len(t, out.Responses["pokemons"], 1)
}
