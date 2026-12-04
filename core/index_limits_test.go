package core

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The cases of this file pin the index count limits (#342) in the texts and the order of
// DynamoDB Local: at most 5 local and 20 global secondary indexes, in CreateTable and in
// UpdateTable.

// limitAttrs defines the key attributes of a table with a sort key, n global indexes (g0..) and n
// local ones (l0..).
func limitAttrs(globals, locals int) []*types.AttributeDefinition {
	attrs := []*types.AttributeDefinition{attrDef("pk", "S"), attrDef("sk", "S")}

	for i := range globals {
		attrs = append(attrs, attrDef(fmt.Sprintf("g%d", i), "S"))
	}

	for i := range locals {
		attrs = append(attrs, attrDef(fmt.Sprintf("l%d", i), "S"))
	}

	return attrs
}

func limitGSIs(n int) []*types.GlobalSecondaryIndex {
	var gsis []*types.GlobalSecondaryIndex

	for i := range n {
		gsis = append(gsis, gsiOn(fmt.Sprintf("by-g%d", i), keyEl(fmt.Sprintf("g%d", i), "HASH")))
	}

	return gsis
}

func limitLSIs(n int) []*types.LocalSecondaryIndex {
	var lsis []*types.LocalSecondaryIndex

	for i := range n {
		lsis = append(lsis, lsiOn(fmt.Sprintf("by-l%d", i), hashRangeKeySchema("pk", fmt.Sprintf("l%d", i))))
	}

	return lsis
}

func limitRequest(globals, locals int) createRequest {
	return createRequest{
		attrs:   limitAttrs(globals, locals),
		input:   types.CreateTableInput{KeySchema: hashRangeKeySchema("pk", "sk")},
		billing: "PAY_PER_REQUEST",
		gsis:    limitGSIs(globals),
		lsis:    limitLSIs(locals),
	}
}

func TestCreateTableAcceptsTheMostIndexesItAllows(t *testing.T) {
	require.NoError(t, limitRequest(20, 5).run())
}

func TestCreateTableRejectsMoreIndexesThanTheLimits(t *testing.T) {
	tests := []struct {
		name string
		req  func() createRequest
		want string
	}{
		{"SixLocal", func() createRequest { return limitRequest(0, 6) }, types.WithDetail(msgTooManyLSIs, "table", "described")},
		{"TwentyOneGlobal", func() createRequest { return limitRequest(21, 0) }, types.WithDetail(msgTooManyGSIs, "table", "described")},
		{"BothTooMany", func() createRequest { return limitRequest(21, 6) }, types.WithDetail(msgTooManyLSIs, "table", "described")},
		{
			"LocalCountBeforeLocalName",
			func() createRequest {
				r := limitRequest(0, 6)
				r.lsis[0] = lsiOn("ab", hashRangeKeySchema("pk", "l0"))

				return r
			},
			types.WithDetail(msgTooManyLSIs, "table", "described"),
		},
		{
			"LocalCountBeforeLaterLocalProblem",
			func() createRequest {
				r := limitRequest(0, 6)
				r.lsis[5] = lsiOn("by-l0", hashRangeKeySchema("pk", "l5"))

				return r
			},
			types.WithDetail(msgTooManyLSIs, "table", "described"),
		},
		{
			"LocalCountBeforeUnusedAttribute",
			func() createRequest {
				r := limitRequest(0, 6)
				r.attrs = append(r.attrs, attrDef("extra", "S"))

				return r
			},
			types.WithDetail(msgTooManyLSIs, "table", "described"),
		},
		{
			"LocalOnHashTableBeforeLocalCount",
			func() createRequest {
				r := limitRequest(0, 6)
				r.input.KeySchema = hashKeySchema("pk")

				return r
			},
			types.WithDetail(msgLSIOnHashTable, "table", "described"),
		},
		{
			"GlobalCountBeforeGlobalName",
			func() createRequest {
				r := limitRequest(21, 0)
				r.gsis[0] = gsiOn("ab", keyEl("g0", "HASH"))

				return r
			},
			types.WithDetail(msgTooManyGSIs, "table", "described"),
		},
		{
			"GlobalCountBeforeLaterGlobalProblem",
			func() createRequest {
				r := limitRequest(21, 0)
				r.gsis[20] = &types.GlobalSecondaryIndex{IndexName: new("by-g20")}

				return r
			},
			types.WithDetail(msgTooManyGSIs, "table", "described"),
		},
		{
			"GlobalCountBeforeUndefinedAttribute",
			func() createRequest {
				r := limitRequest(21, 0)
				r.attrs = r.attrs[:len(r.attrs)-1]

				return r
			},
			types.WithDetail(msgTooManyGSIs, "table", "described"),
		},
		{
			"GlobalCountBeforeNameOfAGlobalClashingWithALocal",
			func() createRequest {
				r := limitRequest(21, 1)
				r.gsis[0] = gsiOn("by-l0", keyEl("g0", "HASH"))

				return r
			},
			types.WithDetail(msgTooManyGSIs, "table", "described"),
		},
		{
			"LocalProblemBeforeGlobalCount",
			func() createRequest {
				r := limitRequest(21, 1)
				r.lsis[0] = lsiOn("ab", hashRangeKeySchema("pk", "l0"))

				return r
			},
			msgInvalidIndexName,
		},
		{
			"GlobalCountBeforeTableCapacity",
			func() createRequest {
				r := limitRequest(21, 0)
				r.billing = "PROVISIONED"

				return r
			},
			types.WithDetail(msgTooManyGSIs, "table", "described"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireValidation(t, tt.req().run(), "ValidationException", tt.want)
		})
	}
}

// limitTable is a table with a sort key and the given number of global indexes.
func limitTable(t *testing.T, globals int) *Table {
	t.Helper()

	table := NewTable("described")
	require.NoError(t, table.ValidateCreateKeySchema(hashRangeKeySchema("pk", "sk")))
	require.NoError(t, table.SetCreateAttributeDefinitions(limitAttrs(globals, 0)))

	table.BillingMode = new("PAY_PER_REQUEST")

	require.NoError(t, table.CreatePrimaryIndex(&types.CreateTableInput{KeySchema: hashRangeKeySchema("pk", "sk")}))
	require.NoError(t, table.AddIndexes(limitGSIs(globals), nil))

	return table
}

func limitUpdate(table *Table, changes ...*types.GlobalSecondaryIndexUpdate) error {
	_, err := table.UpdateTable("described", &types.UpdateTableInput{
		AttributeDefinitions:        append(limitAttrs(21, 0), attrDef("n1", "S")),
		GlobalSecondaryIndexUpdates: changes,
	})

	return err
}

func TestUpdateTableCountsTheIndexesTheTableHas(t *testing.T) {
	// the twentieth index is allowed
	require.NoError(t, limitUpdate(limitTable(t, 19), gsiUpdateCreate("by-n1", "n1")))

	// the twenty-first is not, and it is a LimitExceededException, not a ValidationException
	requireValidation(t, limitUpdate(limitTable(t, 20), gsiUpdateCreate("by-n1", "n1")), "LimitExceededException",
		types.WithDetail(msgGSILimit, "table", "described", "limit", "20"))

	// an index built by a request counts for the next one
	table := limitTable(t, 19)
	require.NoError(t, limitUpdate(table, gsiUpdateCreate("by-n1", "n1")))
	requireValidation(t, limitUpdate(table, gsiUpdateCreate("by-n2", "n1")), "LimitExceededException",
		types.WithDetail(msgGSILimit, "table", "described", "limit", "20"))
}

func TestUpdateTableIndexLimitOrder(t *testing.T) {
	full := func() *Table { return limitTable(t, 20) }
	limit := types.WithDetail(msgGSILimit, "table", "described", "limit", "20")
	provisionedGSI := func(name string) *types.GlobalSecondaryIndexUpdate {
		c := gsiUpdateCreate(name, "n1")
		c.Create.ProvisionedThroughput = throughput(1, 1)

		return c
	}

	tests := []struct {
		name    string
		changes []*types.GlobalSecondaryIndexUpdate
		code    string
		want    string
	}{
		{"BeforeBadName", []*types.GlobalSecondaryIndexUpdate{gsiUpdateCreate("ab", "n1")}, "LimitExceededException", limit},
		{"BeforeOnDemandCapacity", []*types.GlobalSecondaryIndexUpdate{provisionedGSI("by-n1")}, "LimitExceededException", limit},
		{
			"BeforeKeySchema",
			[]*types.GlobalSecondaryIndexUpdate{gsiCreate(new("by-n1"), nil, gsiAllProjection())},
			"LimitExceededException", limit,
		},
		{
			"AfterExistingName",
			[]*types.GlobalSecondaryIndexUpdate{gsiUpdateCreate("by-g0", "n1")},
			"ValidationException", types.WithDetail(msgIndexExists, "index", "by-g0", "table", "described"),
		},
		{
			"AfterOneOnlineChange",
			[]*types.GlobalSecondaryIndexUpdate{gsiUpdateCreate("by-n1", "n1"), gsiUpdateCreate("by-n2", "n1")},
			"LimitExceededException", types.WithDetail(msgIndexLimit, "table", "described", "changes", "2"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireValidation(t, limitUpdate(full(), tt.changes...), tt.code, tt.want)
		})
	}

	t.Run("AfterAttributeDefinitions", func(t *testing.T) {
		_, err := full().UpdateTable("described", &types.UpdateTableInput{
			GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{gsiUpdateCreate("by-n1", "n1")},
		})
		requireValidation(t, err, "ValidationException", types.WithDetail(msgNoAttributeSchema, "table", "described"))
	})

	t.Run("DeleteNeverCounts", func(t *testing.T) {
		require.NoError(t, limitUpdate(full(), gsiDelete(new("by-g0"))))
	})
}
