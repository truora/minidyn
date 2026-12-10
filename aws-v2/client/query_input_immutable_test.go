package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The AWS SDK never changes a request it is given, so Query must read the
// default of ScanIndexForward without writing it into the caller's input.
func TestQueryLeavesScanIndexForwardUnset(t *testing.T) {
	c := require.New(t)
	client := setupClient(tableName)
	ctx := context.Background()

	c.NoError(ensurePokemonTable(client))
	c.NoError(ensurePokemonTypeIndex(client))

	for _, id := range []string{"001", "002", "003"} {
		c.NoError(createPokemon(client, pokemon{ID: id, Type: "fire", Name: "Charmander " + id}))
	}

	input := &dynamodb.QueryInput{
		TableName:              aws.String(tableName),
		IndexName:              aws.String("by-type"),
		KeyConditionExpression: aws.String("#type = :type"),
		ExpressionAttributeNames: map[string]string{
			"#type": "type",
		},
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{
			":type": &dynamodbtypes.AttributeValueMemberS{Value: "fire"},
		},
	}

	out, err := client.Query(ctx, input)
	c.NoError(err)
	c.Nil(input.ScanIndexForward, "Query wrote the default into the caller's input")

	// A nil ScanIndexForward still reads the index in ascending order.
	c.Len(out.Items, 3)
	c.Equal("001", out.Items[0]["id"].(*dynamodbtypes.AttributeValueMemberS).Value)
	c.Equal("003", out.Items[2]["id"].(*dynamodbtypes.AttributeValueMemberS).Value)
}
