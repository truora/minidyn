package e2e

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// throughputOrderUpdate creates an on-demand table with a key "id" and a global secondary index
// on each attribute named in existing (the index has the attribute's name), sends the UpdateTable
// request and returns OK or the error text, then what DescribeTable lists.
func throughputOrderUpdate(t *testing.T, client *dynamodb.Client, existing []string, in *dynamodb.UpdateTableInput) string {
	t.Helper()

	ctx := context.Background()
	attrs := unusedAttrs3(append([]string{"id"}, existing...)...)
	gsis := defGSIs()

	for _, name := range existing {
		gsis = append(gsis, defGSI(name, defHash(name)))
	}

	create := &dynamodb.CreateTableInput{
		TableName: aws.String(parityPokemonTable), BillingMode: dynamodbtypes.BillingModePayPerRequest,
		KeySchema: defKeys2(defHash("id")), AttributeDefinitions: attrs,
	}
	if len(gsis) > 0 {
		create.GlobalSecondaryIndexes = gsis
	}

	_, err := client.CreateTable(ctx, create)
	require.NoError(t, err)

	for _, name := range existing {
		parityWaitUntilGSIActive(ctx, t, client, parityPokemonTable, name)
	}

	in.TableName = aws.String(parityPokemonTable)

	return defSendUpdate(ctx, t, client, in)
}

// TestE2E_UpdateTableProvisionedThroughputOrder pins what an UpdateTable that switches an
// on-demand table to PROVISIONED answers when the capacity of the table is missing or wrong and
// the one of an index is too (#434): DynamoDB Local reads the capacity an index update or a new
// index carries before the one of the table. The capacity of the table, missing or below 1, only
// shows when every index the request touches is fine. For the indexes the table keeps without
// capacity, see TestE2E_UpdateTableProvisionedKeptIndexes.
func TestE2E_UpdateTableProvisionedThroughputOrder(t *testing.T) {
	type updates = []dynamodbtypes.GlobalSecondaryIndexUpdate

	attrs := unusedAttrs3("id", "gk1", "gk2", "q")
	create := func(p *dynamodbtypes.ProvisionedThroughput) dynamodbtypes.GlobalSecondaryIndexUpdate {
		return dynamodbtypes.GlobalSecondaryIndexUpdate{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String("fresh"), KeySchema: defKeys2(defHash("q")), Projection: gsiAll(), ProvisionedThroughput: p,
		}}
	}
	update := func(name string, p *dynamodbtypes.ProvisionedThroughput) dynamodbtypes.GlobalSecondaryIndexUpdate {
		return dynamodbtypes.GlobalSecondaryIndexUpdate{Update: &dynamodbtypes.UpdateGlobalSecondaryIndexAction{
			IndexName: aws.String(name), ProvisionedThroughput: p,
		}}
	}

	tests := []struct {
		name     string
		existing []string
		attrs    defAttrs
		table    *dynamodbtypes.ProvisionedThroughput
		ups      updates
	}{
		{name: "NoTableCapacityNoIndexChange"},
		{name: "NoTableCapacityNewIndexCapacity", attrs: attrs, ups: updates{create(settingsThroughput(5, 5))}},
		{name: "NoTableCapacityNewIndexZeroCapacity", attrs: attrs, ups: updates{create(settingsThroughput(0, 5))}},
		{name: "ZeroTableCapacityNewIndexCapacity", attrs: attrs, table: settingsThroughput(0, 0), ups: updates{create(settingsThroughput(5, 5))}},
		{name: "ZeroTableCapacityNewIndexZeroCapacity", attrs: attrs, table: settingsThroughput(0, 0), ups: updates{create(settingsThroughput(0, 0))}},
		{name: "HalfZeroTableCapacityNewIndexZeroCapacity", attrs: attrs, table: settingsThroughput(5, 0), ups: updates{create(settingsThroughput(0, 5))}},
		{name: "TableCapacityNewIndexZeroCapacity", attrs: attrs, table: settingsThroughput(5, 5), ups: updates{create(settingsThroughput(0, 5))}},
		{name: "TableCapacityNewIndexCapacity", attrs: attrs, table: settingsThroughput(5, 5), ups: updates{create(settingsThroughput(5, 5))}},
		{name: "NoTableCapacityExistingIndexCapacity", existing: []string{"gk1"}, ups: updates{update("gk1", settingsThroughput(5, 5))}},
		{name: "NoTableCapacityExistingIndexZeroCapacity", existing: []string{"gk1"}, ups: updates{update("gk1", settingsThroughput(0, 5))}},
		{name: "NoTableCapacityExistingIndexNoCapacity", existing: []string{"gk1"}, ups: updates{update("gk1", nil)}},
		{name: "ZeroTableCapacityExistingIndexCapacity", existing: []string{"gk1"}, table: settingsThroughput(0, 0), ups: updates{update("gk1", settingsThroughput(5, 5))}},
		{name: "ZeroTableCapacityExistingIndexZeroCapacity", existing: []string{"gk1"}, table: settingsThroughput(0, 0), ups: updates{update("gk1", settingsThroughput(0, 0))}},
		{name: "ZeroTableCapacityExistingIndexNoCapacity", existing: []string{"gk1"}, table: settingsThroughput(0, 0), ups: updates{update("gk1", nil)}},
		{name: "TableCapacityExistingIndexZeroCapacity", existing: []string{"gk1"}, table: settingsThroughput(5, 5), ups: updates{update("gk1", settingsThroughput(0, 5))}},
		{name: "TableCapacityExistingIndexNoCapacity", existing: []string{"gk1"}, table: settingsThroughput(5, 5), ups: updates{update("gk1", nil)}},
		{name: "TableCapacityExistingIndexCapacity", existing: []string{"gk1"}, table: settingsThroughput(5, 5), ups: updates{update("gk1", settingsThroughput(5, 5))}},
		{name: "NoTableCapacitySeveralIndexes", existing: []string{"gk1", "gk2"}, ups: updates{update("gk1", settingsThroughput(5, 5)), update("gk2", settingsThroughput(5, 5))}},
		{name: "NoTableCapacitySeveralIndexesFirstZero", existing: []string{"gk1", "gk2"}, ups: updates{update("gk1", settingsThroughput(0, 5)), update("gk2", settingsThroughput(5, 5))}},
		{name: "NoTableCapacitySeveralIndexesLastZero", existing: []string{"gk1", "gk2"}, ups: updates{update("gk1", settingsThroughput(5, 5)), update("gk2", settingsThroughput(0, 5))}},
		{name: "NoTableCapacitySeveralIndexesLastNoCapacity", existing: []string{"gk1", "gk2"}, ups: updates{update("gk1", settingsThroughput(5, 5)), update("gk2", nil)}},
		{name: "NoTableCapacityExistingAndNewIndex", existing: []string{"gk1"}, attrs: attrs, ups: updates{update("gk1", settingsThroughput(5, 5)), create(settingsThroughput(5, 5))}},
		{name: "NoTableCapacityExistingZeroAndNewIndex", existing: []string{"gk1"}, attrs: attrs, ups: updates{update("gk1", settingsThroughput(0, 5)), create(settingsThroughput(5, 5))}},
		{name: "NoTableCapacityExistingAndNewZeroIndex", existing: []string{"gk1"}, attrs: attrs, ups: updates{update("gk1", settingsThroughput(5, 5)), create(settingsThroughput(0, 5))}},
		{name: "ZeroTableCapacitySeveralIndexesZero", existing: []string{"gk1", "gk2"}, table: settingsThroughput(0, 0), ups: updates{update("gk1", settingsThroughput(0, 5)), update("gk2", settingsThroughput(0, 5))}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return throughputOrderUpdate(t, client, tt.existing, &dynamodb.UpdateTableInput{
					BillingMode: dynamodbtypes.BillingModeProvisioned, AttributeDefinitions: tt.attrs,
					ProvisionedThroughput: tt.table, GlobalSecondaryIndexUpdates: tt.ups,
				})
			})
		})
	}
}

// TestE2E_UpdateTableProvisionedKeptIndexes pins where DynamoDB Local reports an index the table
// keeps without capacity when the table goes back to provisioned (#434). Local reads it when
// the request changes indexes: after the capacity the index updates give, the attribute
// definitions (each entry, the types, and a create having some) and the limit of 20 global
// indexes, before the capacity of an index to create and before the one of the table. A request
// with no index changes goes straight to the table checks. Local answers a 500, out of parity,
// for a kept index with no index changes and a fine table capacity, for a created index with no
// capacity at all, for the delete of the only kept index with a fine table capacity, and for the
// delete of one index with the update of the other with a fine table capacity, which minidyn
// accepts.
func TestE2E_UpdateTableProvisionedKeptIndexes(t *testing.T) {
	type updates = []dynamodbtypes.GlobalSecondaryIndexUpdate

	attrs := unusedAttrs3("id", "gk1", "gk2", "q")
	create := func(p *dynamodbtypes.ProvisionedThroughput) dynamodbtypes.GlobalSecondaryIndexUpdate {
		return dynamodbtypes.GlobalSecondaryIndexUpdate{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String("fresh"), KeySchema: defKeys2(defHash("q")), Projection: gsiAll(), ProvisionedThroughput: p,
		}}
	}
	update := func(name string, p *dynamodbtypes.ProvisionedThroughput) dynamodbtypes.GlobalSecondaryIndexUpdate {
		return dynamodbtypes.GlobalSecondaryIndexUpdate{Update: &dynamodbtypes.UpdateGlobalSecondaryIndexAction{
			IndexName: aws.String(name), ProvisionedThroughput: p,
		}}
	}
	good, short := settingsThroughput(5, 5), settingsThroughput(0, 5)
	one, two := []string{"gk1"}, []string{"gk1", "gk2"}

	twenty, twentyNames := []string{}, []string{"id", "q"}
	for i := range 20 {
		twenty = append(twenty, fmt.Sprintf("gk%02d", i))
	}

	twentyAttrs := unusedAttrs3(append(twentyNames, twenty...)...)

	tests := []struct {
		name     string
		existing []string
		attrs    defAttrs
		table    *dynamodbtypes.ProvisionedThroughput
		ups      updates
	}{
		{name: "CreateTableMissing", existing: one, attrs: attrs, ups: updates{create(good)}},
		{name: "CreateTableZero", existing: one, attrs: attrs, table: settingsThroughput(0, 0), ups: updates{create(good)}},
		{name: "CreateShortTableMissing", existing: one, attrs: attrs, ups: updates{create(short)}},
		{name: "CreateShortTableZero", existing: one, attrs: attrs, table: settingsThroughput(0, 0), ups: updates{create(short)}},
		{name: "CreateShortTableFine", existing: one, attrs: attrs, table: good, ups: updates{create(short)}},
		{name: "CreateTableFine", existing: one, attrs: attrs, table: good, ups: updates{create(good)}},
		{name: "UpdateOtherTableMissing", existing: two, ups: updates{update("gk1", good)}},
		{name: "UpdateOtherTableZero", existing: two, table: settingsThroughput(0, 0), ups: updates{update("gk1", good)}},
		{name: "UpdateOtherTableFine", existing: two, table: good, ups: updates{update("gk1", good)}},
		{name: "UpdateOtherSwappedTableMissing", existing: two, ups: updates{update("gk2", good)}},
		{name: "UpdateOtherAndCreateTableMissing", existing: two, attrs: attrs, ups: updates{update("gk1", good), create(good)}},
		{name: "UpdateOtherAndCreateTableZero", existing: two, attrs: attrs, table: settingsThroughput(0, 0), ups: updates{update("gk1", good), create(good)}},
		{name: "UpdateOtherAndCreateSwapped", existing: two, attrs: attrs, ups: updates{update("gk2", good), create(good)}},
		{name: "UpdateOtherAndCreateShort", existing: two, attrs: attrs, ups: updates{update("gk1", good), create(short)}},
		{name: "UpdateOtherAndCreateShortTableFine", existing: two, attrs: attrs, table: good, ups: updates{update("gk1", good), create(short)}},
		{name: "UpdateOtherAndCreateShortSwapped", existing: two, attrs: attrs, table: good, ups: updates{update("gk2", good), create(short)}},
		{name: "UpdateShortBeforeKept", existing: two, ups: updates{update("gk1", short)}},
		{name: "UpdateShortBeforeKeptTableFine", existing: two, table: good, ups: updates{update("gk1", short)}},
		{name: "UpdateNoCapacityBeforeKept", existing: two, ups: updates{update("gk1", nil)}},
		{name: "BadAttributeEntryBeforeKept", existing: one, attrs: defAttrs{{AttributeType: dynamodbtypes.ScalarAttributeTypeS}}, ups: updates{create(good)}},
		{name: "NoDefinitionsCreateBeforeKept", existing: one, ups: updates{create(good)}},
		{name: "TypeChangeBeforeKept", existing: one, attrs: defAttrs{{AttributeName: aws.String("gk1"), AttributeType: dynamodbtypes.ScalarAttributeTypeN}}, ups: updates{create(good)}},
		{name: "BadTypeBeforeKept", existing: one, attrs: defAttrs{{AttributeName: aws.String("q"), AttributeType: "X"}}, ups: updates{create(good)}},
		{name: "KeptBeforeUndefinedAttribute", existing: one, attrs: attrs[:2], ups: updates{create(good)}},
		{name: "KeptBeforeBadName", existing: one, attrs: attrs, ups: updates{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String("ab"), KeySchema: defKeys2(defHash("q")), Projection: gsiAll(), ProvisionedThroughput: good,
		}}}},
		{name: "ExistingNameBeforeKept", existing: one, attrs: attrs, ups: updates{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String("gk1"), KeySchema: defKeys2(defHash("q")), Projection: gsiAll(), ProvisionedThroughput: good,
		}}}},
		{name: "KeptBeforeDelete", existing: two, ups: updates{{Delete: &dynamodbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("gk1")}}}},
		{name: "DeleteKeptTableMissing", existing: one, ups: updates{{Delete: &dynamodbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("gk1")}}}},
		{name: "KeptAndTwentyIndexLimitTableMissing", existing: twenty, attrs: twentyAttrs, ups: updates{create(good)}},
		{name: "KeptAndTwentyIndexLimitTableZero", existing: twenty, attrs: twentyAttrs, table: settingsThroughput(0, 0), ups: updates{create(good)}},
		{name: "NoIndexChangesTableMissing", existing: one},
		{name: "NoIndexChangesTableZero", existing: one, table: settingsThroughput(0, 0)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return throughputOrderUpdate(t, client, tt.existing, &dynamodb.UpdateTableInput{
					BillingMode: dynamodbtypes.BillingModeProvisioned, AttributeDefinitions: tt.attrs,
					ProvisionedThroughput: tt.table, GlobalSecondaryIndexUpdates: tt.ups,
				})
			}
			// this one answers Local's text on minidyn too; the others have real DynamoDB's (#472)
			if tt.name != "UpdateNoCapacityBeforeKept" {
				run = recordedTexts(run)
			}

			RunE2E(t, run)
		})
	}
}
