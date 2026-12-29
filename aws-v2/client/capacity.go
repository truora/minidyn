package client

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/internal/sdkmap"
)

// toSDKConsumed maps a capacity.Consumed into the AWS SDK ConsumedCapacity shape.
// It returns nil for a nil input (ReturnConsumedCapacity=NONE/unset), so callers can
// assign the result directly and leave the field omitted.
func toSDKConsumed(c *capacity.Consumed) *types.ConsumedCapacity {
	if c == nil {
		return nil
	}

	cc := &types.ConsumedCapacity{
		TableName:     aws.String(c.TableName),
		CapacityUnits: aws.Float64(c.CapacityUnits),
	}
	cc.ReadCapacityUnits, cc.WriteCapacityUnits = sdkmap.SideUnits(c.CapacityUnits, c.Side)

	if c.Breakdown {
		applySDKBreakdown(cc, c)
	}

	return cc
}

// applySDKBreakdown renders the INDEXES-level per-table/index breakdown. DynamoDB always reports
// the Table sub-object (even when an index served the request) plus an entry per affected index.
func applySDKBreakdown(cc *types.ConsumedCapacity, c *capacity.Consumed) {
	table, gsi, lsi := sdkmap.Breakdown(c, func(units float64) types.Capacity { return sdkCapacityEntry(units, c.Side) })
	cc.Table = &table
	cc.GlobalSecondaryIndexes = gsi
	cc.LocalSecondaryIndexes = lsi
}

// sdkCapacityEntry builds a single Capacity sub-object carrying the given units, which side repeats as
// read or write units.
func sdkCapacityEntry(units float64, side capacity.Side) types.Capacity {
	read, write := sdkmap.SideUnits(units, side)

	return types.Capacity{CapacityUnits: aws.Float64(units), ReadCapacityUnits: read, WriteCapacityUnits: write}
}

// sdkConsumedList maps a per-table Consumed list (e.g. a WriteAccumulator's output) into the SDK
// ConsumedCapacity slice. Returns nil when nothing is reported.
func sdkConsumedList(cs []*capacity.Consumed) []types.ConsumedCapacity {
	return sdkmap.ConsumedList(cs, toSDKConsumed)
}
