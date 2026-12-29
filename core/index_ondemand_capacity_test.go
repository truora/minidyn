package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// DynamoDB Local accepts a capacity for a global index of an on-demand table, so minidyn's own
// rejection of it (#388) comes after every check Local makes: a request Local rejects gets
// Local's error, and only one Local accepts gets this one.

const (
	onDemandCapacityText = "ProvisionedThroughput should not be specified for index: "
	// updateCapacityText is the text of an UpdateTable that creates the index (#472).
	updateCapacityText  = "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified for index: "
	localInvalidName    = "Invalid table/index name."
	localSameGSIName    = "Two global secondary indices have the same name"
	localNoProjection   = "Indexes must have a projection specified"
	localProjectionRule = "No attributes should be specified to be projected unless projection type is INCLUDE"
	localNoKeySchema    = "No defined key schema."
	localTwoKeys        = "Two keys can not have the same name"
	localUndefinedAttr  = "Attribute w is not defined in AttributeDefinitions"
	localLimitRange     = "outside of valid range"
)

func withCapacity(gsi *types.GlobalSecondaryIndex) *types.GlobalSecondaryIndex {
	gsi.ProvisionedThroughput = throughput(1, 1)

	return gsi
}

func TestCreateTableOnDemandIndexCapacityComesLast(t *testing.T) {
	withName := func(g *types.GlobalSecondaryIndex, name string) *types.GlobalSecondaryIndex {
		g.IndexName = new(name)

		return g
	}

	tests := []struct {
		name string
		req  func() createRequest
		want string
	}{
		{"CapacityAlone", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withCapacity(r.gsis[0])

			return r
		}, onDemandCapacityText + "by-g0"},
		{"CapacityOnTheSecondIndex", func() createRequest {
			r := limitRequest(2, 0)
			r.gsis[1] = withCapacity(r.gsis[1])

			return r
		}, onDemandCapacityText + "by-g1"},
		{"FirstOfTwoCapacities", func() createRequest {
			r := limitRequest(2, 0)
			r.gsis[0], r.gsis[1] = withCapacity(r.gsis[0]), withCapacity(r.gsis[1])

			return r
		}, onDemandCapacityText + "by-g0"},
		{"ZeroCapacity", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0].ProvisionedThroughput = throughput(0, 0)

			return r
		}, onDemandCapacityText + "by-g0"},
		{"BadName", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withName(withCapacity(r.gsis[0]), "ab")

			return r
		}, localInvalidName},
		{"RepeatedName", func() createRequest {
			r := limitRequest(2, 0)
			r.gsis[1] = withName(withCapacity(r.gsis[1]), "by-g0")

			return r
		}, localSameGSIName},
		{"NoProjection", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.gsis[0].Projection = nil

			return r
		}, localNoProjection},
		{"ProjectionRules", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.gsis[0].Projection = projection("ALL", "a")

			return r
		}, localProjectionRule},
		{"NoKeySchema", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.gsis[0].KeySchema = nil

			return r
		}, localNoKeySchema},
		{"TwoHashKeys", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.gsis[0].KeySchema = schema(keyEl("g0", "HASH"), keyEl("g0", "HASH"))

			return r
		}, localTwoKeys},
		{"UndefinedAttribute", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.gsis[0].KeySchema = schema(keyEl("w", "HASH"))

			return r
		}, localUndefinedAttr},
		{"LaterIndexProblem", func() createRequest {
			r := limitRequest(2, 0)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.gsis[1] = withName(r.gsis[1], "ab")

			return r
		}, localInvalidName},
		{"LocalIndexProblem", func() createRequest {
			r := limitRequest(1, 1)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.lsis[0].IndexName = new("ab")

			return r
		}, localInvalidName},
		{"UnusedAttribute", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.attrs = append(r.attrs, attrDef("extra", "S"))

			return r
		}, testMsgUnusedAttributes},
		{"BadTableLimits", func() createRequest {
			r := limitRequest(1, 0)
			r.gsis[0] = withCapacity(r.gsis[0])
			r.input.OnDemandThroughput = onDemand(0, 0)

			return r
		}, localLimitRange},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.req().run()
			require.ErrorContains(t, err, tt.want)

			if tt.want != onDemandCapacityText+"by-g0" && tt.want != onDemandCapacityText+"by-g1" {
				require.NotContains(t, err.Error(), onDemandCapacityText)
			}
		})
	}
}

func TestUpdateTableOnDemandIndexCapacityComesLast(t *testing.T) {
	create := func(mutate func(c *types.CreateGlobalSecondaryIndexAction)) *types.GlobalSecondaryIndexUpdate {
		c := gsiCreate(new("by-gk"), gsiHashKey(), gsiAllProjection())
		c.Create.ProvisionedThroughput = throughput(1, 1)

		if mutate != nil {
			mutate(c.Create)
		}

		return c
	}

	tests := []struct {
		name   string
		change *types.GlobalSecondaryIndexUpdate
		limits *types.OnDemandThroughput
		want   string
	}{
		{"CapacityAlone", create(nil), nil, updateCapacityText + "by-gk"},
		{"BadName", create(func(c *types.CreateGlobalSecondaryIndexAction) { c.IndexName = new("ab") }), nil, localInvalidName},
		{"NoProjection", create(func(c *types.CreateGlobalSecondaryIndexAction) { c.Projection = nil }), nil, localNoProjection},
		{"ProjectionRules", create(func(c *types.CreateGlobalSecondaryIndexAction) { c.Projection = projection("ALL", "a") }), nil, localProjectionRule},
		{"NoKeySchema", create(func(c *types.CreateGlobalSecondaryIndexAction) { c.KeySchema = nil }), nil, localNoKeySchema},
		{"TwoHashKeys", create(func(c *types.CreateGlobalSecondaryIndexAction) {
			c.KeySchema = schema(keyEl("gk", "HASH"), keyEl("gk", "HASH"))
		}), nil, localTwoKeys},
		{"UndefinedAttribute", create(func(c *types.CreateGlobalSecondaryIndexAction) { c.KeySchema = schema(keyEl("w", "HASH")) }), nil, localUndefinedAttr},
		{"BadTableLimits", create(nil), onDemand(0, 0), localLimitRange},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := newDescribedTable(t, "PAY_PER_REQUEST", nil)

			_, err := table.UpdateTable("described", &types.UpdateTableInput{
				AttributeDefinitions:        []*types.AttributeDefinition{attrDef("gk", "N")},
				GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{tt.change},
				OnDemandThroughput:          tt.limits,
			})
			require.ErrorContains(t, err, tt.want)

			if tt.want != updateCapacityText+"by-gk" {
				require.NotContains(t, err.Error(), updateCapacityText)
			}

			require.Empty(t, table.Indexes["by-gk"])
		})
	}
}

// onDemandRangeTable is an on-demand table with a sort key, ready for AddIndexes.
func onDemandRangeTable(t *testing.T, input *types.CreateTableInput, globals, locals int) *Table {
	t.Helper()

	table := NewTable("described")
	require.NoError(t, table.SetCreateAttributeDefinitions(limitAttrs(globals, locals)))

	table.BillingMode = new("PAY_PER_REQUEST")
	require.NoError(t, table.CreatePrimaryIndex(input))

	return table
}

func TestAddIndexesKeepsTheOnDemandCapacityOfAnEarlierCall(t *testing.T) {
	input := &types.CreateTableInput{KeySchema: hashRangeKeySchema("pk", "sk")}
	table := onDemandRangeTable(t, input, 1, 1)

	require.NoError(t, table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{withCapacity(limitGSIs(1)[0])}))
	require.NoError(t, table.AddLocalIndexes(limitLSIs(1)))

	require.ErrorContains(t, table.ValidateCreate(input), onDemandCapacityText+"by-g0")
}

func TestAddIndexesLeavesNoCapacityBehindWhenItFails(t *testing.T) {
	input := &types.CreateTableInput{KeySchema: hashRangeKeySchema("pk", "sk")}
	table := onDemandRangeTable(t, input, 0, 0)

	// both indexes use the table's own key attributes, so the definitions are all used
	bad := []*types.GlobalSecondaryIndex{
		withCapacity(gsiOn("by-sk", keyEl("sk", "HASH"))),
		gsiOn("ab", keyEl("sk", "HASH")),
	}

	require.ErrorContains(t, table.AddGlobalIndexes(bad), localInvalidName)
	require.NoError(t, table.ValidateCreate(input))
}

func TestUpdateTableResolvesTheBillingModeOfACreatedIndexCapacity(t *testing.T) {
	create := func() []*types.GlobalSecondaryIndexUpdate {
		c := gsiCreate(new("by-gk"), gsiHashKey(), gsiAllProjection())
		c.Create.ProvisionedThroughput = throughput(1, 1)

		return []*types.GlobalSecondaryIndexUpdate{c}
	}

	attrs := []*types.AttributeDefinition{attrDef("gk", "N")}

	t.Run("ToPayPerRequestRejectsItLast", func(t *testing.T) {
		table := newDescribedTable(t, "PROVISIONED", throughput(5, 5))

		_, err := table.UpdateTable("described", &types.UpdateTableInput{
			BillingMode: new("PAY_PER_REQUEST"), AttributeDefinitions: attrs, GlobalSecondaryIndexUpdates: create(),
		})
		require.ErrorContains(t, err, updateCapacityText+"by-gk")
		requireDescribed(t, table, "", 5, 5)
		require.Empty(t, table.Indexes["by-gk"])
	})

	t.Run("ToPayPerRequestReportsOtherProblemsFirst", func(t *testing.T) {
		table := newDescribedTable(t, "PROVISIONED", throughput(5, 5))

		_, err := table.UpdateTable("described", &types.UpdateTableInput{
			BillingMode: new("PAY_PER_REQUEST"), AttributeDefinitions: attrs, GlobalSecondaryIndexUpdates: create(),
			OnDemandThroughput: onDemand(0, 0),
		})
		require.ErrorContains(t, err, localLimitRange)
		require.NotContains(t, err.Error(), updateCapacityText)
	})

	t.Run("ToProvisionedFollowsTheProvisionedRules", func(t *testing.T) {
		table := newDescribedTable(t, "PAY_PER_REQUEST", nil)

		_, err := table.UpdateTable("described", &types.UpdateTableInput{
			BillingMode: new("PROVISIONED"), ProvisionedThroughput: throughput(7, 8),
			AttributeDefinitions: attrs, GlobalSecondaryIndexUpdates: create(),
		})
		require.NoError(t, err)
		requireDescribed(t, table, "PROVISIONED", 7, 8)
		require.NotEmpty(t, table.Indexes["by-gk"])
	})

	t.Run("ToProvisionedStillNeedsTheCapacityOfTheIndex", func(t *testing.T) {
		table := newDescribedTable(t, "PAY_PER_REQUEST", nil)

		c := create()
		c[0].Create.ProvisionedThroughput = nil

		_, err := table.UpdateTable("described", &types.UpdateTableInput{
			BillingMode: new("PROVISIONED"), ProvisionedThroughput: throughput(7, 8),
			AttributeDefinitions: attrs, GlobalSecondaryIndexUpdates: c,
		})
		require.Error(t, err)
		requireDescribed(t, table, "PAY_PER_REQUEST", 0, 0)
		require.Empty(t, table.Indexes["by-gk"])
	})
}
