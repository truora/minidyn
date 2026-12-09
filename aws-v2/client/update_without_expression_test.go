package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An UpdateItem with a Key and no UpdateExpression creates the key-only item or leaves the stored
// one as it is, honors ReturnValues, and bills the write (#438).
func TestUpdateWithoutUpdateExpression(t *testing.T) {
	ctx := context.Background()
	client := pokemonsClient(t)

	out, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String("pokemons"), Key: keyID("1"), ReturnValues: dynamodbtypes.ReturnValueAllNew,
		ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityTotal,
	})
	require.NoError(t, err)
	require.Equal(t, keyID("1"), out.Attributes)
	require.NotNil(t, out.ConsumedCapacity)
	require.InDelta(t, 1.0, aws.ToFloat64(out.ConsumedCapacity.CapacityUnits), 0)

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String("pokemons"),
		Item: map[string]dynamodbtypes.AttributeValue{
			"id": &dynamodbtypes.AttributeValueMemberS{Value: "2"}, "name": &dynamodbtypes.AttributeValueMemberS{Value: "x"},
		},
	})
	require.NoError(t, err)

	out, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String("pokemons"), Key: keyID("2"), ReturnValues: dynamodbtypes.ReturnValueAllOld})
	require.NoError(t, err)
	require.Equal(t, &dynamodbtypes.AttributeValueMemberS{Value: "x"}, out.Attributes["name"])

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String("pokemons"), Key: keyID("3"), UpdateExpression: aws.String("")})
	require.ErrorContains(t, err, "The expression can not be empty")
}
