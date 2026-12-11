package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/capacity"
)

func TestToWireConsumedBreakdowns(t *testing.T) {
	c := require.New(t)

	c.Nil(toWireConsumed(nil))

	// An index read: the Table sub-object is always reported (DynamoDB includes it even when an
	// index served the request) alongside the index entry.
	gsi := toWireConsumed(&capacity.Consumed{
		TableName: "t", CapacityUnits: 1, Breakdown: true,
		Indexes: []capacity.IndexUnits{{Name: "i", Kind: "GSI", Units: 1}},
	})
	c.Contains(gsi.GlobalSecondaryIndexes, "i")
	c.NotNil(gsi.Table)

	lsi := toWireConsumed(&capacity.Consumed{
		TableName: "t", CapacityUnits: 1, Breakdown: true, TableUnits: 1,
		Indexes: []capacity.IndexUnits{{Name: "i", Kind: "LSI", Units: 1}},
	})
	c.Contains(lsi.LocalSecondaryIndexes, "i")
	c.NotNil(lsi.Table)

	tbl := toWireConsumed(&capacity.Consumed{TableName: "t", CapacityUnits: 1, Breakdown: true, TableUnits: 1})
	c.NotNil(tbl.Table)
	c.Empty(tbl.GlobalSecondaryIndexes)
}

func TestWireConsumedSlice(t *testing.T) {
	c := require.New(t)

	c.Nil(wireConsumedList(capacity.ConsumedByTable(capacity.ModeNone, map[string]float64{"t": 1})))
	c.Nil(wireConsumedList(capacity.ConsumedByTable(capacity.ModeTotal, map[string]float64{})))
	c.Nil(wireConsumedList(capacity.ConsumedByTable(capacity.ModeTotal, map[string]float64{"t": 0})))

	out := wireConsumedList(capacity.ConsumedByTable(capacity.ModeTotal, map[string]float64{"t": 3}))
	c.Len(out, 1)
	c.Equal(3.0, aws.ToFloat64(out[0].CapacityUnits))
}

func newServerWithPokemonTable(t *testing.T) *Client {
	t.Helper()

	c := NewClient()

	_, err := c.CreateTable(context.Background(), &CreateTableInput{
		TableName: aws.String("pokemons"),
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash},
		},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	return c
}
