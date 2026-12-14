package client

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/capacity"
)

func keyID(id string) map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{
		"id": &dynamodbtypes.AttributeValueMemberS{Value: id},
	}
}

func TestToSDKConsumedBreakdowns(t *testing.T) {
	c := require.New(t)

	c.Nil(toSDKConsumed(nil))

	// An index read: the Table sub-object is always reported (DynamoDB includes it even when an
	// index served the request) alongside the index entry.
	gsi := toSDKConsumed(&capacity.Consumed{
		TableName: "t", CapacityUnits: 1, Breakdown: true,
		Indexes: []capacity.IndexUnits{{Name: "i", Kind: "GSI", Units: 1}},
	})
	c.Contains(gsi.GlobalSecondaryIndexes, "i")
	c.NotNil(gsi.Table)

	lsi := toSDKConsumed(&capacity.Consumed{
		TableName: "t", CapacityUnits: 1, Breakdown: true, TableUnits: 1,
		Indexes: []capacity.IndexUnits{{Name: "i", Kind: "LSI", Units: 1}},
	})
	c.Contains(lsi.LocalSecondaryIndexes, "i")
	c.NotNil(lsi.Table)

	tbl := toSDKConsumed(&capacity.Consumed{TableName: "t", CapacityUnits: 1, Breakdown: true, TableUnits: 1})
	c.NotNil(tbl.Table)
	c.Empty(tbl.GlobalSecondaryIndexes)
}

func TestSDKConsumedSlice(t *testing.T) {
	c := require.New(t)

	c.Nil(sdkConsumedList(capacity.ConsumedByTable(capacity.ModeNone, map[string]float64{"t": 1})))
	c.Nil(sdkConsumedList(capacity.ConsumedByTable(capacity.ModeTotal, map[string]float64{})))
	c.Nil(sdkConsumedList(capacity.ConsumedByTable(capacity.ModeTotal, map[string]float64{"t": 0}))) // zero-unit table skipped

	out := sdkConsumedList(capacity.ConsumedByTable(capacity.ModeTotal, map[string]float64{"t": 2}))
	c.Len(out, 1)
	c.Equal(2.0, aws.ToFloat64(out[0].CapacityUnits))
}
