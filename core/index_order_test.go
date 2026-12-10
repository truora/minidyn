package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func orderGSIs(names ...string) []*types.GlobalSecondaryIndex {
	out := make([]*types.GlobalSecondaryIndex, 0, len(names))

	for _, n := range names {
		out = append(out, &types.GlobalSecondaryIndex{
			IndexName:  new(n),
			KeySchema:  []*types.KeySchemaElement{{AttributeName: "gk", KeyType: "HASH"}},
			Projection: &types.Projection{ProjectionType: new("ALL")},
		})
	}

	return out
}

func orderLSIs(names ...string) []*types.LocalSecondaryIndex {
	out := make([]*types.LocalSecondaryIndex, 0, len(names))

	for _, n := range names {
		out = append(out, &types.LocalSecondaryIndex{
			IndexName:  new(n),
			KeySchema:  []*types.KeySchemaElement{{AttributeName: "pk", KeyType: "HASH"}, {AttributeName: "gk", KeyType: "RANGE"}},
			Projection: &types.Projection{ProjectionType: new("ALL")},
		})
	}

	return out
}

func listedNames(d *types.TableDescription) []string {
	out := []string{}

	for _, g := range d.GlobalSecondaryIndexes {
		name := *g.IndexName
		if *g.IndexStatus == "DELETING" {
			name += ":DELETING"
		}

		out = append(out, name)
	}

	for _, l := range d.LocalSecondaryIndexes {
		out = append(out, "L:"+*l.IndexName)
	}

	return out
}

func TestIndexesDescriptionListsGlobalThenLocalSortedByName(t *testing.T) {
	c := require.New(t)
	table := newDescribedRangeTable(t, "PAY_PER_REQUEST", nil)

	c.NoError(table.AddIndexes(orderGSIs("zeta", "alpha", "mid", "beta"), orderLSIs("zloc", "aloc", "mloc")))

	// a map ranged over gives another order from call to call
	for range 20 {
		c.Equal(
			[]string{"alpha", "beta", "mid", "zeta", "L:aloc", "L:mloc", "L:zloc"},
			listedNames(table.Description("described")),
		)
	}
}

func TestApplyIndexChangesListsAnAddedIndexByName(t *testing.T) {
	c := require.New(t)
	table := newDescribedTable(t, "PAY_PER_REQUEST", nil)
	c.NoError(table.AddGlobalIndexes(orderGSIs("zeta", "mid")))

	d, err := table.ApplyIndexChanges("described", []*types.GlobalSecondaryIndexUpdate{gsiUpdateCreate("alpha", "gk")})
	c.NoError(err)
	c.Equal([]string{"alpha", "mid", "zeta"}, listedNames(d))
}

func TestApplyIndexChangesListsADeletedIndexInPlace(t *testing.T) {
	c := require.New(t)
	table := newDescribedTable(t, "PAY_PER_REQUEST", nil)
	c.NoError(table.AddGlobalIndexes(orderGSIs("zeta", "alpha", "mid", "beta")))

	d, err := table.ApplyIndexChanges("described", []*types.GlobalSecondaryIndexUpdate{{
		Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: new("beta")},
	}})
	c.NoError(err)
	c.Equal([]string{"alpha", "beta:DELETING", "mid", "zeta"}, listedNames(d))
	c.Equal([]string{"alpha", "mid", "zeta"}, listedNames(table.Description("described")))
}
