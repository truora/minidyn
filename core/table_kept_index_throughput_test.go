package core

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// When an on-demand table goes back to provisioned and the request changes indexes, the indexes
// the table keeps without capacity are read after the capacity of the index updates and before
// the capacity of an index to create and the one of the table (#434), as DynamoDB Local does.
func TestUpdateTableKeptIndexesComeBeforeTheCapacityOfTheTable(t *testing.T) {
	keptMessage := func(index string) string {
		return types.WithDetail("One or more parameter values were invalid: ProvisionedThroughput must be specified for index: existing",
			"reason", "the table goes back to provisioned and the index has no capacity", "index", index, "table", "described")
	}
	created := func(pt *types.ProvisionedThroughput) *types.GlobalSecondaryIndexUpdate {
		change := gsiCreate(new("fresh"), gsiHashKey(), gsiAllProjection())
		change.Create.ProvisionedThroughput = pt

		return change
	}

	tests := []struct {
		name    string
		table   *types.ProvisionedThroughput
		changes []*types.GlobalSecondaryIndexUpdate
		message string
	}{
		{"CreateTableMissing", nil, []*types.GlobalSecondaryIndexUpdate{created(throughput(5, 5))}, keptMessage("existing")},
		{"CreateTableZero", throughput(0, 0), []*types.GlobalSecondaryIndexUpdate{created(throughput(5, 5))}, keptMessage("existing")},
		{"CreateShortTableFine", throughput(5, 5), []*types.GlobalSecondaryIndexUpdate{created(throughput(0, 5))}, keptMessage("existing")},
		{"CreateShortTableMissing", nil, []*types.GlobalSecondaryIndexUpdate{created(throughput(0, 5))}, keptMessage("existing")},
		{
			"UpdateShortBeforeKept", nil,
			[]*types.GlobalSecondaryIndexUpdate{gsiThroughputUpdate("other", throughput(0, 5))},
			types.WithDetail(testMsgGSIThroughput, "index", "other", "table", "described"),
		},
		{"UpdateOtherTableMissing", nil, []*types.GlobalSecondaryIndexUpdate{gsiThroughputUpdate("other", throughput(5, 5))}, keptMessage("existing")},
		{"UpdateOtherTableZero", throughput(0, 0), []*types.GlobalSecondaryIndexUpdate{gsiThroughputUpdate("other", throughput(5, 5))}, keptMessage("existing")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := newTableWithExistingIndex(t)
			_, err := table.ApplyIndexChanges("described", []*types.GlobalSecondaryIndexUpdate{gsiCreate(new("other"), gsiHashKey(), gsiAllProjection())})
			require.NoError(t, err)

			_, err = table.UpdateTable("described", &types.UpdateTableInput{
				BillingMode: new("PROVISIONED"), ProvisionedThroughput: tt.table, GlobalSecondaryIndexUpdates: tt.changes,
				AttributeDefinitions: []*types.AttributeDefinition{{AttributeName: new("pk"), AttributeType: new("S")}, {AttributeName: new("gk"), AttributeType: new("N")}},
			})
			requireValidation(t, err, "ValidationException", tt.message)
			requireDescribed(t, table, "PAY_PER_REQUEST", 0, 0)
		})
	}
}

// The attribute definitions of the request come before the kept indexes: a create with none is
// reported as such.
func TestUpdateTableAttributeDefinitionsComeBeforeKeptIndexes(t *testing.T) {
	table := newTableWithExistingIndex(t)
	change := gsiCreate(new("fresh"), gsiHashKey(), gsiAllProjection())
	change.Create.ProvisionedThroughput = throughput(5, 5)

	_, err := table.UpdateTable("described", &types.UpdateTableInput{
		BillingMode: new("PROVISIONED"), GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{change},
	})
	requireValidation(t, err, "ValidationException", types.WithDetail(msgNoAttributeSchema, "table", "described"))
}

// The limit of 20 global indexes comes before the kept indexes.
func TestUpdateTableIndexLimitComesBeforeKeptIndexes(t *testing.T) {
	table := newDescribedTable(t, "PAY_PER_REQUEST", nil)

	for i := range 20 {
		_, err := table.ApplyIndexChanges("described", []*types.GlobalSecondaryIndexUpdate{
			gsiCreate(new(fmt.Sprintf("existing-%02d", i)), gsiHashKey(), gsiAllProjection()),
		})
		require.NoError(t, err)
	}

	change := gsiCreate(new("fresh"), gsiHashKey(), gsiAllProjection())
	change.Create.ProvisionedThroughput = throughput(5, 5)

	_, err := table.UpdateTable("described", &types.UpdateTableInput{
		BillingMode: new("PROVISIONED"), GlobalSecondaryIndexUpdates: []*types.GlobalSecondaryIndexUpdate{change},
		AttributeDefinitions: []*types.AttributeDefinition{{AttributeName: new("gk"), AttributeType: new("N")}},
	})
	requireValidation(t, err, "LimitExceededException", types.WithDetail(msgGSILimit, "table", "described", "limit", "20"))
}

// Without index changes there is no kept index to read first: the table's capacity is checked
// before minidyn's own check of the kept indexes.
func TestUpdateTableKeptIndexesComeAfterTheTableWithoutIndexChanges(t *testing.T) {
	table := newTableWithExistingIndex(t)

	_, err := table.UpdateTable("described", &types.UpdateTableInput{BillingMode: new("PROVISIONED")})
	requireValidation(t, err, "ValidationException", testMsgNoTableThruput)

	_, err = table.UpdateTable("described", &types.UpdateTableInput{BillingMode: new("PROVISIONED"), ProvisionedThroughput: throughput(0, 0)})
	requireValidation(t, err, "ValidationException", testMsgTableThroughput)
}
