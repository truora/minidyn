package server

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/internal/sdkmap"
)

// wireConsumedList maps a per-table Consumed list (e.g. a WriteAccumulator's output) into the
// server's JSON ConsumedCapacity slice. Returns nil when nothing is reported.
func wireConsumedList(cs []*capacity.Consumed) []ConsumedCapacity {
	return sdkmap.ConsumedList(cs, toWireConsumed)
}

// toWireConsumed maps a capacity.Consumed into the server's JSON ConsumedCapacity shape.
// It returns nil for a nil input so callers can assign it directly and omit the field.
func toWireConsumed(c *capacity.Consumed) *ConsumedCapacity {
	if c == nil {
		return nil
	}

	cc := &ConsumedCapacity{
		TableName:     c.TableName,
		CapacityUnits: aws.Float64(c.CapacityUnits),
	}
	cc.ReadCapacityUnits, cc.WriteCapacityUnits = sdkmap.SideUnits(c.CapacityUnits, c.Side)

	if c.Breakdown {
		applyWireBreakdown(cc, c)
	}

	return cc
}

// applyWireBreakdown renders the INDEXES-level per-table/index breakdown. DynamoDB always reports
// the Table sub-object (even when an index served the request) plus an entry per affected index.
func applyWireBreakdown(cc *ConsumedCapacity, c *capacity.Consumed) {
	table, gsi, lsi := sdkmap.Breakdown(c, func(units float64) Capacity { return wireCapacityEntry(units, c.Side) })
	cc.Table = &table
	cc.GlobalSecondaryIndexes = gsi
	cc.LocalSecondaryIndexes = lsi
}

// wireCapacityEntry builds a single Capacity sub-object carrying the given units, which side repeats as
// read or write units.
func wireCapacityEntry(units float64, side capacity.Side) Capacity {
	read, write := sdkmap.SideUnits(units, side)

	return Capacity{CapacityUnits: aws.Float64(units), ReadCapacityUnits: read, WriteCapacityUnits: write}
}
