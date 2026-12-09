package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An UpdateItem with a Key and no UpdateExpression creates the key-only item or leaves the stored
// one as it is, honors ReturnValues, and bills the write (#438).
func TestServerUpdateWithoutUpdateExpression(t *testing.T) {
	ctx := context.Background()
	client := newServerWithPokemonTable(t)

	out, err := client.UpdateItem(ctx, &UpdateItemInput{
		TableName: aws.String("pokemons"), Key: idKey("1"), ReturnValues: ddbtypes.ReturnValueAllNew,
		ReturnConsumedCapacity: ddbtypes.ReturnConsumedCapacityTotal,
	})
	require.NoError(t, err)
	require.Equal(t, idKey("1"), out.Attributes)
	require.NotNil(t, out.ConsumedCapacity)
	require.InDelta(t, 1.0, aws.ToFloat64(out.ConsumedCapacity.CapacityUnits), 0)

	_, err = client.PutItem(ctx, &PutItemInput{
		TableName: aws.String("pokemons"),
		Item:      map[string]*AttributeValue{"id": {S: aws.String("2")}, "name": {S: aws.String("x")}},
	})
	require.NoError(t, err)

	out, err = client.UpdateItem(ctx, &UpdateItemInput{TableName: aws.String("pokemons"), Key: idKey("2"), ReturnValues: ddbtypes.ReturnValueAllOld})
	require.NoError(t, err)
	require.Equal(t, "x", aws.ToString(out.Attributes["name"].S))

	_, err = client.UpdateItem(ctx, &UpdateItemInput{TableName: aws.String("pokemons"), Key: idKey("3"), UpdateExpression: aws.String("")})
	require.ErrorContains(t, err, "The expression can not be empty")
}
