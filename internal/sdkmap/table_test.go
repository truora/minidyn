package sdkmap_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

func TestFromSDKAttributeDefinitions(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.FromSDKAttributeDefinitions(nil))
	require.Nil(t, sdkmap.FromSDKAttributeDefinitions([]ddbtypes.AttributeDefinition{}))

	out := sdkmap.FromSDKAttributeDefinitions([]ddbtypes.AttributeDefinition{
		{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		{AttributeName: aws.String("sk")},
	})
	require.Len(t, out, 2)
	require.Equal(t, "S", aws.ToString(out[0].AttributeType))
	// a definition without a type is a pointer to "", not nil
	require.NotNil(t, out[1].AttributeType)
	require.Empty(t, *out[1].AttributeType)
}

func TestFromSDKKeySchemaAndThroughput(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.FromSDKKeySchema(nil))
	require.Nil(t, sdkmap.FromSDKKeySchema([]ddbtypes.KeySchemaElement{}))

	ks := sdkmap.FromSDKKeySchema([]ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}})
	require.Equal(t, []*types.KeySchemaElement{{AttributeName: "pk", KeyType: "HASH"}}, ks)

	require.Nil(t, sdkmap.FromSDKProvisionedThroughput(nil))
	require.Equal(t, &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 2},
		sdkmap.FromSDKProvisionedThroughput(&ddbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(2)}))

	// units that are not sent are 0
	require.Equal(t, &types.ProvisionedThroughput{},
		sdkmap.FromSDKProvisionedThroughput(&ddbtypes.ProvisionedThroughput{}))

	require.Nil(t, sdkmap.FromSDKOnDemandThroughput(nil))
	require.Equal(t, &types.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(3)},
		sdkmap.FromSDKOnDemandThroughput(&ddbtypes.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(3)}))
}

// The projection keeps every name, an empty one too (#369), and has no type when none is sent.
func TestFromSDKProjection(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.FromSDKProjection(nil))

	out := sdkmap.FromSDKProjection(&ddbtypes.Projection{})
	require.NotNil(t, out)
	require.Nil(t, out.ProjectionType)
	require.Nil(t, out.NonKeyAttributes)

	out = sdkmap.FromSDKProjection(&ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeInclude, NonKeyAttributes: []string{"", "z"}})
	require.Equal(t, "INCLUDE", aws.ToString(out.ProjectionType))
	require.Len(t, out.NonKeyAttributes, 2)
	require.NotNil(t, out.NonKeyAttributes[0])
	require.Empty(t, *out.NonKeyAttributes[0])
}

func TestFromSDKStringSlice(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.FromSDKStringSlice(nil))
	require.Nil(t, sdkmap.FromSDKStringSlice([]string{}))

	out := sdkmap.FromSDKStringSlice([]string{"", "z"})
	require.Len(t, out, 2)
	require.NotNil(t, out[0])
	require.Equal(t, "z", aws.ToString(out[1]))
}

// An empty list of indexes stays apart from a missing one: CreateTable rejects the first.
func TestFromSDKSecondaryIndexes(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.FromSDKGlobalSecondaryIndexes(nil))
	require.NotNil(t, sdkmap.FromSDKGlobalSecondaryIndexes([]ddbtypes.GlobalSecondaryIndex{}))
	require.Nil(t, sdkmap.FromSDKLocalSecondaryIndexes(nil))
	require.NotNil(t, sdkmap.FromSDKLocalSecondaryIndexes([]ddbtypes.LocalSecondaryIndex{}))

	ks := []ddbtypes.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: ddbtypes.KeyTypeHash}}
	proj := &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll}

	gsis := sdkmap.FromSDKGlobalSecondaryIndexes([]ddbtypes.GlobalSecondaryIndex{{
		IndexName: aws.String("by-g"), KeySchema: ks, Projection: proj,
		ProvisionedThroughput: &ddbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)},
	}})
	require.Len(t, gsis, 1)
	require.Equal(t, "by-g", aws.ToString(gsis[0].IndexName))
	require.Len(t, gsis[0].KeySchema, 1)
	require.Equal(t, "ALL", aws.ToString(gsis[0].Projection.ProjectionType))
	require.Equal(t, int64(1), gsis[0].ProvisionedThroughput.ReadCapacityUnits)

	lsis := sdkmap.FromSDKLocalSecondaryIndexes([]ddbtypes.LocalSecondaryIndex{{IndexName: aws.String("by-l"), KeySchema: ks, Projection: proj}})
	require.Len(t, lsis, 1)
	require.Equal(t, "by-l", aws.ToString(lsis[0].IndexName))
	require.Equal(t, "ALL", aws.ToString(lsis[0].Projection.ProjectionType))
}

// No updates, or an empty list, is nil: core does not tell them apart.
func TestFromSDKGlobalSecondaryIndexUpdates(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.FromSDKGlobalSecondaryIndexUpdates(nil))
	require.Nil(t, sdkmap.FromSDKGlobalSecondaryIndexUpdates([]ddbtypes.GlobalSecondaryIndexUpdate{}))

	out := sdkmap.FromSDKGlobalSecondaryIndexUpdates([]ddbtypes.GlobalSecondaryIndexUpdate{
		{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String("c"), KeySchema: []ddbtypes.KeySchemaElement{{AttributeName: aws.String("g")}},
			Projection:            &ddbtypes.Projection{},
			ProvisionedThroughput: &ddbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1)},
		}},
		{Delete: &ddbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("d")}},
		{Update: &ddbtypes.UpdateGlobalSecondaryIndexAction{
			IndexName: aws.String("u"), ProvisionedThroughput: &ddbtypes.ProvisionedThroughput{WriteCapacityUnits: aws.Int64(2)},
		}},
		{},
	})
	require.Len(t, out, 4)
	require.Equal(t, "c", aws.ToString(out[0].Create.IndexName))
	require.Len(t, out[0].Create.KeySchema, 1)
	require.NotNil(t, out[0].Create.Projection)
	require.Equal(t, int64(1), out[0].Create.ProvisionedThroughput.ReadCapacityUnits)
	require.Equal(t, "d", aws.ToString(out[1].Delete.IndexName))
	require.Equal(t, int64(2), out[2].Update.ProvisionedThroughput.WriteCapacityUnits)
	require.Nil(t, out[3].Create)
	require.Nil(t, out[3].Delete)
	require.Nil(t, out[3].Update)

	require.Nil(t, sdkmap.FromSDKCreateGSI(nil))
	require.Nil(t, sdkmap.FromSDKDeleteGSI(nil))
	require.Nil(t, sdkmap.FromSDKUpdateGSI(nil))
}

func TestToSDKTableDescription(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.ToSDKTableDescription(nil))

	status := "ACTIVE"
	proj := &types.Projection{ProjectionType: aws.String("INCLUDE"), NonKeyAttributes: []*string{aws.String("a")}}
	ks := []types.KeySchemaElement{{AttributeName: "pk", KeyType: "HASH"}}

	out := sdkmap.ToSDKTableDescription(&types.TableDescription{
		TableName:                 "users",
		TableStatus:               "ACTIVE",
		ItemCount:                 3,
		AttributeDefinitions:      []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: aws.String("S")}},
		BillingModeSummary:        &types.BillingModeSummary{BillingMode: "PROVISIONED"},
		ProvisionedThroughput:     &types.ProvisionedThroughput{ReadCapacityUnits: 5, WriteCapacityUnits: 6},
		DeletionProtectionEnabled: aws.Bool(true),
		OnDemandThroughput:        &types.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(7)},
		KeySchema:                 ks,
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndexDescription{{
			IndexName: aws.String("by-g"), IndexStatus: &status,
			ItemCount: 2, KeySchema: ks, Backfilling: aws.Bool(false), Projection: proj,
			OnDemandThroughput:    &types.OnDemandThroughput{MaxWriteRequestUnits: aws.Int64(8)},
			ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
		}},
		LocalSecondaryIndexes: []types.LocalSecondaryIndexDescription{{
			IndexName: aws.String("by-l"), ItemCount: 4, KeySchema: ks, Projection: proj,
		}},
	})

	require.Equal(t, "users", aws.ToString(out.TableName))
	require.Equal(t, ddbtypes.TableStatusActive, out.TableStatus)
	require.Equal(t, int64(3), aws.ToInt64(out.ItemCount))
	require.Equal(t, ddbtypes.ScalarAttributeTypeS, out.AttributeDefinitions[0].AttributeType)
	require.Equal(t, ddbtypes.BillingModeProvisioned, out.BillingModeSummary.BillingMode)
	require.Equal(t, int64(0), aws.ToInt64(out.ProvisionedThroughput.NumberOfDecreasesToday))
	require.Equal(t, int64(6), aws.ToInt64(out.ProvisionedThroughput.WriteCapacityUnits))
	require.True(t, aws.ToBool(out.DeletionProtectionEnabled))
	require.Equal(t, int64(7), aws.ToInt64(out.OnDemandThroughput.MaxReadRequestUnits))
	require.Equal(t, "pk", aws.ToString(out.KeySchema[0].AttributeName))
	require.Equal(t, ddbtypes.KeyTypeHash, out.KeySchema[0].KeyType)

	require.Len(t, out.GlobalSecondaryIndexes, 1)

	gsi := out.GlobalSecondaryIndexes[0]
	require.Equal(t, "by-g", aws.ToString(gsi.IndexName))
	require.Equal(t, ddbtypes.IndexStatusActive, gsi.IndexStatus)
	require.Equal(t, int64(2), aws.ToInt64(gsi.ItemCount))
	require.False(t, aws.ToBool(gsi.Backfilling))
	require.Equal(t, []string{"a"}, gsi.Projection.NonKeyAttributes)
	require.Equal(t, ddbtypes.ProjectionTypeInclude, gsi.Projection.ProjectionType)
	require.Equal(t, int64(8), aws.ToInt64(gsi.OnDemandThroughput.MaxWriteRequestUnits))
	require.Nil(t, gsi.ProvisionedThroughput.NumberOfDecreasesToday)

	require.Len(t, out.LocalSecondaryIndexes, 1)
	require.Equal(t, int64(4), aws.ToInt64(out.LocalSecondaryIndexes[0].ItemCount))
	require.Equal(t, "by-l", aws.ToString(out.LocalSecondaryIndexes[0].IndexName))
}

// Without indexes the lists are nil, and an index without a projection has none (nothing panics).
func TestToSDKTableDescriptionWithoutIndexes(t *testing.T) {
	t.Parallel()

	out := sdkmap.ToSDKTableDescription(&types.TableDescription{TableName: "users"})
	require.Nil(t, out.GlobalSecondaryIndexes)
	require.Nil(t, out.LocalSecondaryIndexes)
	require.Nil(t, out.AttributeDefinitions)
	require.Nil(t, out.KeySchema)
	require.Nil(t, out.ProvisionedThroughput)

	out = sdkmap.ToSDKTableDescription(&types.TableDescription{
		TableName:              "users",
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndexDescription{{IndexName: aws.String("g")}},
	})
	require.Nil(t, out.GlobalSecondaryIndexes[0].Projection)
}

func TestToSDKElementsOfNilAndEmpty(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.ToSDKTableThroughput(nil))
	require.Nil(t, sdkmap.ToSDKProvisionedThroughput(nil))
	require.Nil(t, sdkmap.ToSDKBillingModeSummary(nil))
	require.Nil(t, sdkmap.ToSDKOnDemandThroughput(nil))
	require.Nil(t, sdkmap.ToSDKAttributeDefinitions(nil))
	require.Nil(t, sdkmap.ToSDKProjection(nil))

	proj := sdkmap.ToSDKProjection(&types.Projection{})
	require.NotNil(t, proj)
	require.Empty(t, proj.ProjectionType)
	require.Nil(t, proj.NonKeyAttributes)
}
