package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

func TestMapTypesMapToDDBAttributeValue(t *testing.T) {
	t.Parallel()

	t.Run("empty", func(t *testing.T) {
		t.Parallel()
		require.Nil(t, sdkmap.ToSDKItemMap(map[string]*types.Item{}, sdkmap.EmptyAsNil))
	})

	t.Run("non_empty", func(t *testing.T) {
		t.Parallel()
		in := map[string]*types.Item{
			"id": {S: aws.String("1")},
		}
		got := sdkmap.ToSDKItemMap(in, sdkmap.EmptyAsNil)
		require.Len(t, got, 1)
		require.Equal(t, &ddbtypes.AttributeValueMemberS{Value: "1"}, got["id"])
	})
}

func TestMapAttributeValueToTypes_nil(t *testing.T) {
	t.Parallel()
	require.Nil(t, mapAttributeValueToTypes(nil))
}

func TestMapTypesToAttributeValue_nil(t *testing.T) {
	t.Parallel()
	require.Nil(t, mapTypesToAttributeValue(nil))
}

func TestMapGSIUpdateBranches(t *testing.T) {
	t.Parallel()

	out := sdkmap.FromSDKGlobalSecondaryIndexUpdates([]ddbtypes.GlobalSecondaryIndexUpdate{
		{Create: nil, Delete: nil, Update: nil},
	})
	require.Len(t, out, 1)
	require.Nil(t, out[0].Create)
	require.Nil(t, out[0].Delete)
	require.Nil(t, out[0].Update)
}

// The nil and empty inputs of the sdkmap helpers that step 3 of #456 unexported (the tests that
// called them directly were deleted). Each goes through the exported mapper that calls the helper,
// with the same input and the same expected value.
func TestMapNilAndEmptyInputsOfTheUnexportedSDKMapHelpers(t *testing.T) {
	t.Parallel()

	// FromSDKProjection(nil), FromSDKStringSlice(nil) and FromSDKStringSlice([]string{}).
	gsis := sdkmap.FromSDKGlobalSecondaryIndexes([]ddbtypes.GlobalSecondaryIndex{
		{IndexName: aws.String("none")},
		{IndexName: aws.String("nil-names"), Projection: &ddbtypes.Projection{}},
		{IndexName: aws.String("empty-names"), Projection: &ddbtypes.Projection{NonKeyAttributes: []string{}}},
		{IndexName: aws.String("empty-string"), Projection: &ddbtypes.Projection{NonKeyAttributes: []string{"", "z"}}},
	})
	require.Len(t, gsis, 4)
	require.Nil(t, gsis[0].Projection)
	require.Nil(t, gsis[1].Projection.NonKeyAttributes)
	require.Nil(t, gsis[2].Projection.NonKeyAttributes)
	require.Len(t, gsis[3].Projection.NonKeyAttributes, 2)
	require.NotNil(t, gsis[3].Projection.NonKeyAttributes[0])
	require.Equal(t, "", aws.ToString(gsis[3].Projection.NonKeyAttributes[0]))
	require.Equal(t, "z", aws.ToString(gsis[3].Projection.NonKeyAttributes[1]))

	// FromSDKProvisionedThroughput(nil) stays exported.
	require.Nil(t, sdkmap.FromSDKProvisionedThroughput(nil))

	// FromSDKCreateGSI(nil), FromSDKDeleteGSI(nil) and FromSDKUpdateGSI(nil) are asserted by
	// TestMapGSIUpdateBranches above.

	// ToSDKTableThroughput(nil), ToSDKBillingModeSummary(nil), ToSDKOnDemandThroughput(nil) and
	// ToSDKAttributeDefinitions(nil).
	desc := sdkmap.ToSDKTableDescription(&types.TableDescription{})
	require.Nil(t, desc.ProvisionedThroughput)
	require.Nil(t, desc.BillingModeSummary)
	require.Nil(t, desc.OnDemandThroughput)
	require.Nil(t, desc.AttributeDefinitions)

	// ToSDKItem(nil), and ToSDKStringSlice(nil), ToSDKStringSlice([]*string{}) and a nil entry.
	items := sdkmap.ToSDKItemMap(map[string]*types.Item{
		"nil":      nil,
		"nilEntry": {SS: []*string{nil, aws.String("a")}},
	}, sdkmap.EmptyAsNil)
	require.Nil(t, items["nil"])
	require.Equal(t, &ddbtypes.AttributeValueMemberSS{Value: []string{"", "a"}}, items["nilEntry"])

	described := sdkmap.ToSDKTableDescription(&types.TableDescription{
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndexDescription{
			{IndexName: aws.String("nil-names"), Projection: &types.Projection{}},
			{IndexName: aws.String("empty-names"), Projection: &types.Projection{NonKeyAttributes: []*string{}}},
		},
	})
	require.Nil(t, described.GlobalSecondaryIndexes[0].Projection.NonKeyAttributes)
	require.Nil(t, described.GlobalSecondaryIndexes[1].Projection.NonKeyAttributes)
}

func TestMapTableDescriptionToDDB_nil(t *testing.T) {
	t.Parallel()
	require.Nil(t, sdkmap.ToSDKTableDescription(nil))
}

func TestMapProvisionedThroughput_nonNil(t *testing.T) {
	t.Parallel()
	out := sdkmap.FromSDKProvisionedThroughput(&ddbtypes.ProvisionedThroughput{
		ReadCapacityUnits:  aws.Int64(10),
		WriteCapacityUnits: aws.Int64(20),
	})
	require.NotNil(t, out)
	require.Equal(t, int64(10), out.ReadCapacityUnits)
	require.Equal(t, int64(20), out.WriteCapacityUnits)
}

func TestMapDDBAttributeValueToWire_allMembers(t *testing.T) {
	t.Parallel()

	t.Run("nil", func(t *testing.T) {
		t.Parallel()
		require.Nil(t, mapDDBAttributeValueToWire(nil))
	})

	t.Run("scalars_and_sets", func(t *testing.T) {
		t.Parallel()

		got := mapDDBAttributeValueToWire(&ddbtypes.AttributeValueMemberS{Value: "s"})
		require.Equal(t, aws.String("s"), got.S)

		got = mapDDBAttributeValueToWire(&ddbtypes.AttributeValueMemberN{Value: "9"})
		require.Equal(t, aws.String("9"), got.N)

		got = mapDDBAttributeValueToWire(&ddbtypes.AttributeValueMemberB{Value: []byte{1, 2}})
		require.Equal(t, []byte{1, 2}, got.B)

		got = mapDDBAttributeValueToWire(&ddbtypes.AttributeValueMemberBOOL{Value: true})
		require.Equal(t, aws.Bool(true), got.BOOL)

		got = mapDDBAttributeValueToWire(&ddbtypes.AttributeValueMemberBS{Value: [][]byte{{3}}})
		require.Equal(t, [][]byte{{3}}, got.BS)

		got = mapDDBAttributeValueToWire(&ddbtypes.AttributeValueMemberNS{Value: []string{"1", "2"}})
		require.Len(t, got.NS, 2)
		require.Equal(t, "1", aws.ToString(got.NS[0]))

		got = mapDDBAttributeValueToWire(&ddbtypes.AttributeValueMemberSS{Value: []string{"a", "b"}})
		require.Len(t, got.SS, 2)
		require.Equal(t, "a", aws.ToString(got.SS[0]))

		got = mapDDBAttributeValueToWire(&ddbtypes.AttributeValueMemberNULL{Value: true})
		require.Equal(t, aws.Bool(true), got.NULL)
	})

	t.Run("map_and_list_nested", func(t *testing.T) {
		t.Parallel()

		in := &ddbtypes.AttributeValueMemberM{
			Value: map[string]ddbtypes.AttributeValue{
				"k": &ddbtypes.AttributeValueMemberS{Value: "v"},
				"l": &ddbtypes.AttributeValueMemberL{
					Value: []ddbtypes.AttributeValue{
						&ddbtypes.AttributeValueMemberNULL{Value: false},
					},
				},
			},
		}

		got := mapDDBAttributeValueToWire(in)
		require.NotNil(t, got.M)
		require.Equal(t, aws.String("v"), got.M["k"].S)
		require.Len(t, got.M["l"].L, 1)
		require.Equal(t, aws.Bool(false), got.M["l"].L[0].NULL)
	})

	t.Run("attribute_map_roundtrip_key", func(t *testing.T) {
		t.Parallel()

		in := map[string]ddbtypes.AttributeValue{
			"x": &ddbtypes.AttributeValueMemberS{Value: "z"},
		}

		out := mapDDBAttributeMapToWire(in)
		require.Len(t, out, 1)
		require.Equal(t, aws.String("z"), out["x"].S)
	})
}
