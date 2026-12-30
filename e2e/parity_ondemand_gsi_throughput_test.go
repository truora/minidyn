package e2e

import (
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// onDemandCapacity gives a global index the capacity an on-demand table takes none of.
func onDemandCapacity(gsi dynamodbtypes.GlobalSecondaryIndex) dynamodbtypes.GlobalSecondaryIndex {
	gsi.ProvisionedThroughput = settingsThroughput(1, 1)

	return gsi
}

// TestE2E_CreateTableOnDemandIndexCapacityOrder pins where a global index that carries a capacity
// on an on-demand table is rejected (#388). DynamoDB Local accepts such a capacity, so minidyn's
// own rejection comes after every check Local makes, and each case here expects Local's error
// from both engines: the index name, whether it came before, the projection, the key schema,
// whether the key attributes have a definition, the unused definitions and the table limits.
// A provisioned table reads the capacity first (see TestE2E_CreateTableIndexNames).
func TestE2E_CreateTableOnDemandIndexCapacityOrder(t *testing.T) {
	attrs := unusedAttrs3("id", "sk", "gk", "lk")
	table := defKeys2(defHash("id"), defRange("sk"))
	noProjection := dynamodbtypes.GlobalSecondaryIndex{IndexName: aws.String("by-gk"), KeySchema: defKeys2(defHash("gk"))}
	noKeySchema := dynamodbtypes.GlobalSecondaryIndex{IndexName: aws.String("by-gk"), Projection: gsiAll()}
	badRules := dynamodbtypes.GlobalSecondaryIndex{
		IndexName: aws.String("by-gk"), KeySchema: defKeys2(defHash("gk")),
		Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll, NonKeyAttributes: []string{"a"}},
	}

	tests := []struct {
		name string
		in   dynamodb.CreateTableInput
	}{
		{name: "BadNameBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("ab", defHash("gk")))),
		}},
		{name: "RepeatedNameBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), onDemandCapacity(defGSI("by-gk", defHash("gk")))),
		}},
		{name: "LocalNameClashBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes:  defLSIs(defLSI("by-lk", defHash("id"), defRange("lk"))),
			GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("by-lk", defHash("gk")))),
		}},
		{name: "NoProjectionBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(onDemandCapacity(noProjection)),
		}},
		{name: "ProjectionRulesBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(onDemandCapacity(badRules)),
		}},
		{name: "NoKeySchemaBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(onDemandCapacity(noKeySchema)),
		}},
		{name: "KeySchemaShapeBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("by-gk", defHash("gk"), defHash("gk")))),
		}},
		{name: "UndefinedAttributeBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table, GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("by-w", defHash("w")))),
		}},
		{name: "EarlierIndexProblemBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("ab", defHash("gk")), onDemandCapacity(defGSI("by-lk", defHash("lk")))),
		}},
		{name: "LaterIndexProblemBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("by-gk", defHash("gk"))), defGSI("ab", defHash("lk"))),
		}},
		{name: "LocalIndexProblemBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			LocalSecondaryIndexes:  defLSIs(defLSI("ab", defHash("id"), defRange("lk"))),
			GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("by-gk", defHash("gk")))),
		}},
		{name: "UnusedAttributeBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("id", "sk", "gk", "lk"), KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("by-gk", defHash("gk")))),
		}},
		{name: "TableLimitsBeforeCapacity", in: dynamodb.CreateTableInput{
			AttributeDefinitions: unusedAttrs3("id", "sk", "gk"), KeySchema: table,
			OnDemandThroughput:     settingsLimits(0, 0),
			GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("by-gk", defHash("gk")))),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defCreate(t, client, &tt.in)
			})
		})
	}
}

// TestE2E_UpdateTableOnDemandIndexCapacityOrder is the same for an index an UpdateTable request
// creates on an on-demand table: Local's error from both engines, minidyn's capacity error last.
func TestE2E_UpdateTableOnDemandIndexCapacityOrder(t *testing.T) {
	type updates = []dynamodbtypes.GlobalSecondaryIndexUpdate

	attrs := unusedAttrs3("id", "gk", "q")
	create := func(name string, projection *dynamodbtypes.Projection, keys ...dynamodbtypes.KeySchemaElement) updates {
		return updates{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String(name), KeySchema: keys, Projection: projection, ProvisionedThroughput: settingsThroughput(1, 1),
		}}}
	}
	badRules := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll, NonKeyAttributes: []string{"a"}}

	tests := []struct {
		name  string
		attrs defAttrs
		ups   updates
	}{
		{name: "BadNameBeforeCapacity", attrs: attrs, ups: create("ab", gsiAll(), defHash("q"))},
		{name: "ExistingNameBeforeCapacity", attrs: attrs, ups: create("existing", gsiAll(), defHash("q"))},
		{name: "NoProjectionBeforeCapacity", attrs: attrs, ups: create("fresh", nil, defHash("q"))},
		{name: "ProjectionRulesBeforeCapacity", attrs: attrs, ups: create("fresh", badRules, defHash("q"))},
		{name: "NoKeySchemaBeforeCapacity", attrs: attrs, ups: create("fresh", gsiAll())},
		{name: "KeySchemaShapeBeforeCapacity", attrs: attrs, ups: create("fresh", gsiAll(), defHash("q"), defHash("q"))},
		{name: "UndefinedAttributeBeforeCapacity", attrs: attrs, ups: create("fresh", gsiAll(), defHash("w"))},
		{name: "NoAttributesBeforeCapacity", ups: create("fresh", gsiAll(), defHash("q"))},
		{name: "BadAttributeEntryBeforeCapacity", attrs: defAttrs{{AttributeType: dynamodbtypes.ScalarAttributeTypeS}}, ups: create("fresh", gsiAll(), defHash("q"))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defUpdate(t, client, false, &dynamodb.UpdateTableInput{AttributeDefinitions: tt.attrs, GlobalSecondaryIndexUpdates: tt.ups})
			})
		})
	}
}

// TestE2E_OnDemandIndexCapacityRejectedLast covers the requests whose only problem is the
// capacity of a global index of an on-demand table, which DynamoDB Local accepts (#388): minidyn
// rejects them, with nothing left behind. Each engine's answer is asserted separately.
func TestE2E_OnDemandIndexCapacityRejectedLast(t *testing.T) {
	const rejected = "operation error DynamoDB: %s, https response error StatusCode: 400, RequestID: , api error ValidationException: " +
		"One or more parameter values were invalid: ProvisionedThroughput should not be specified for index: %s when BillingMode is PAY_PER_REQUEST"

	attrs := unusedAttrs3("id", "sk", "gk", "lk")
	table := defKeys2(defHash("id"), defRange("sk"))
	zero := defGSI("by-gk", defHash("gk"))
	zero.ProvisionedThroughput = settingsThroughput(0, 0)

	creates := []struct {
		name, index, local string
		in                 dynamodb.CreateTableInput
	}{
		{"Capacity", "by-gk", "OK attributes: id:S,sk:S,gk:S | indexes: G:by-gk", dynamodb.CreateTableInput{
			AttributeDefinitions: attrs[:3], KeySchema: table, GlobalSecondaryIndexes: defGSIs(onDemandCapacity(defGSI("by-gk", defHash("gk")))),
		}},
		{"ZeroCapacity", "by-gk", "OK attributes: id:S,sk:S,gk:S | indexes: G:by-gk", dynamodb.CreateTableInput{
			AttributeDefinitions: attrs[:3], KeySchema: table, GlobalSecondaryIndexes: defGSIs(zero),
		}},
		{"CapacityOnTheSecondIndex", "by-lk", "OK attributes: id:S,sk:S,gk:S,lk:S | indexes: G:by-gk,G:by-lk", dynamodb.CreateTableInput{
			AttributeDefinitions: attrs, KeySchema: table,
			GlobalSecondaryIndexes: defGSIs(defGSI("by-gk", defHash("gk")), onDemandCapacity(defGSI("by-lk", defHash("lk")))),
		}},
	}

	for _, tt := range creates {
		t.Run("CreateTable"+tt.name, func(t *testing.T) {
			run := func(t *testing.T, endpoint string) string {
				t.Helper()

				in := tt.in

				return defCreate(t, newTracedSDKClient(t, endpoint, &traceRecorder{}), &in)
			}

			t.Run("minidyn", func(t *testing.T) {
				require.Equal(t, fmt.Sprintf(rejected, "CreateTable", tt.index), run(t, setupMinidynEndpoint(t)))
			})

			t.Run("dynamodb-local", func(t *testing.T) {
				require.Equal(t, tt.local, run(t, setupDynamoDBLocalEndpoint(t)))
			})
		})
	}

	t.Run("UpdateTable", func(t *testing.T) {
		run := func(t *testing.T, endpoint string) string {
			t.Helper()

			create := dynamodbtypes.GlobalSecondaryIndexUpdate{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
				IndexName: aws.String("fresh"), KeySchema: defKeys2(defHash("q")), Projection: gsiAll(), ProvisionedThroughput: settingsThroughput(1, 1),
			}}

			return defUpdate(t, newTracedSDKClient(t, endpoint, &traceRecorder{}), false, &dynamodb.UpdateTableInput{
				AttributeDefinitions: unusedAttrs3("id", "gk", "q"), GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{create},
			})
		}

		t.Run("minidyn", func(t *testing.T) {
			// UpdateTable words it apart from CreateTable, as real DynamoDB does (#472)
			require.Equal(t, "operation error DynamoDB: UpdateTable, https response error StatusCode: 400, RequestID: , api error ValidationException: "+
				"One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified for index: fresh when BillingMode is PAY_PER_REQUEST"+
				" | attributes: gk:S,id:S | indexes: existing", run(t, setupMinidynEndpoint(t)))
		})

		t.Run("dynamodb-local", func(t *testing.T) {
			require.Equal(t, "OK | attributes: gk:S,id:S,q:S | indexes: existing,fresh", run(t, setupDynamoDBLocalEndpoint(t)))
		})
	})
}
