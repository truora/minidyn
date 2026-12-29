package sdkmap

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/truora/minidyn/capacity"
)

// ConsumedList maps a per-table Consumed list (e.g. a WriteAccumulator's output) into a front
// end's ConsumedCapacity slice, with one for each Consumed. Returns nil when nothing is reported.
func ConsumedList[T any](cs []*capacity.Consumed, one func(*capacity.Consumed) *T) []T {
	if len(cs) == 0 {
		return nil
	}

	out := make([]T, 0, len(cs))
	for _, c := range cs {
		if cc := one(c); cc != nil {
			out = append(out, *cc)
		}
	}

	if len(out) == 0 {
		return nil
	}

	return out
}

// Breakdown renders the INDEXES-level per-table/index breakdown. DynamoDB always reports the Table
// sub-object (even when an index served the request) plus an entry per affected index. entry
// builds the front end's Capacity sub-object carrying the given units. The maps are nil when no
// index of that kind is affected. c must not be nil.
func Breakdown[C any](c *capacity.Consumed, entry func(units float64) C) (table C, gsi, lsi map[string]C) {
	table = entry(c.TableUnits)

	for _, idx := range c.Indexes {
		e := entry(idx.Units)

		switch idx.Kind {
		case "GSI":
			if gsi == nil {
				gsi = map[string]C{}
			}

			gsi[idx.Name] = e
		case "LSI":
			if lsi == nil {
				lsi = map[string]C{}
			}

			lsi[idx.Name] = e
		}
	}

	return table, gsi, lsi
}

// SideUnits returns the ReadCapacityUnits and WriteCapacityUnits to report next to units, nil for a
// field that is left out. DynamoDB repeats the units in one of them for the transactional
// operations only (#464).
func SideUnits(units float64, side capacity.Side) (read, write *float64) {
	switch side {
	case capacity.SideRead:
		return aws.Float64(units), nil
	case capacity.SideWrite:
		return nil, aws.Float64(units)
	case capacity.SideNone:
	}

	return nil, nil
}
