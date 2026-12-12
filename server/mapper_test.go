package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

func TestMapTypesToDDBAttributeValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		it   *types.Item
		want ddbtypes.AttributeValue
	}{
		{
			name: "nil",
			it:   nil,
			want: nil,
		},
		{
			name: "binary",
			it:   &types.Item{B: []byte{0xab, 0xcd}},
			want: &ddbtypes.AttributeValueMemberB{Value: []byte{0xab, 0xcd}},
		},
		{
			name: "bool",
			it:   &types.Item{BOOL: aws.Bool(true)},
			want: &ddbtypes.AttributeValueMemberBOOL{Value: true},
		},
		{
			name: "binary_set",
			it:   &types.Item{BS: [][]byte{{1}, {2}}},
			want: &ddbtypes.AttributeValueMemberBS{Value: [][]byte{{1}, {2}}},
		},
		{
			name: "number",
			it:   &types.Item{N: aws.String("42")},
			want: &ddbtypes.AttributeValueMemberN{Value: "42"},
		},
		{
			name: "number_set",
			it:   &types.Item{NS: []*string{aws.String("1"), aws.String("2")}},
			want: &ddbtypes.AttributeValueMemberNS{Value: []string{"1", "2"}},
		},
		{
			name: "string",
			it:   &types.Item{S: aws.String("hello")},
			want: &ddbtypes.AttributeValueMemberS{Value: "hello"},
		},
		{
			name: "string_set",
			it:   &types.Item{SS: []*string{aws.String("a"), aws.String("b")}},
			want: &ddbtypes.AttributeValueMemberSS{Value: []string{"a", "b"}},
		},
		{
			name: "list_nested",
			it: &types.Item{L: []*types.Item{
				{S: aws.String("x")},
				{N: aws.String("0")},
			}},
			want: &ddbtypes.AttributeValueMemberL{Value: []ddbtypes.AttributeValue{
				&ddbtypes.AttributeValueMemberS{Value: "x"},
				&ddbtypes.AttributeValueMemberN{Value: "0"},
			}},
		},
		{
			name: "map_nested",
			it: &types.Item{M: map[string]*types.Item{
				"k": {BOOL: aws.Bool(false)},
			}},
			want: &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{
				"k": &ddbtypes.AttributeValueMemberBOOL{Value: false},
			}},
		},
		{
			name: "empty_list",
			it:   &types.Item{L: []*types.Item{}},
			want: &ddbtypes.AttributeValueMemberL{Value: []ddbtypes.AttributeValue{}},
		},
		{
			name: "empty_map",
			it:   &types.Item{M: map[string]*types.Item{}},
			want: &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{}},
		},
		{
			name: "empty_map_inside_list",
			it:   &types.Item{L: []*types.Item{{M: map[string]*types.Item{}}}},
			want: &ddbtypes.AttributeValueMemberL{Value: []ddbtypes.AttributeValue{
				&ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{}},
			}},
		},
		{
			name: "default_null",
			it:   &types.Item{},
			want: &ddbtypes.AttributeValueMemberNULL{Value: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := sdkmap.ToSDKItem(tt.it)
			require.Equal(t, tt.want, got)
		})
	}
}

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

func TestToStringPtrsAndFromStringPtrs(t *testing.T) {
	t.Parallel()

	t.Run("toStringPtrs_empty", func(t *testing.T) {
		t.Parallel()
		require.Nil(t, sdkmap.FromSDKStringSlice(nil))
		require.Nil(t, sdkmap.FromSDKStringSlice([]string{}))
	})

	t.Run("toStringPtrs_keeps_empty_strings", func(t *testing.T) {
		// an empty name an index projects is DynamoDB's to reject (#369), not a missing one
		t.Parallel()
		out := sdkmap.FromSDKStringSlice([]string{"", "z"})
		require.Len(t, out, 2)
		require.Equal(t, "", aws.ToString(out[0]))
		require.NotNil(t, out[0])
		require.Equal(t, "z", aws.ToString(out[1]))
	})

	t.Run("fromStringPtrs_empty", func(t *testing.T) {
		t.Parallel()
		require.Nil(t, sdkmap.ToSDKStringSlice(nil))
		require.Nil(t, sdkmap.ToSDKStringSlice([]*string{}))
	})

	t.Run("fromStringPtrs_with_nil_element", func(t *testing.T) {
		t.Parallel()
		out := sdkmap.ToSDKStringSlice([]*string{nil, aws.String("a")})
		require.Equal(t, []string{"", "a"}, out)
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

func TestMapProjectionAndProvisionedThroughput_nil(t *testing.T) {
	t.Parallel()
	require.Nil(t, sdkmap.FromSDKProjection(nil))
	require.Nil(t, sdkmap.FromSDKProvisionedThroughput(nil))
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

func TestMapCreateDeleteUpdateGSI_nil(t *testing.T) {
	t.Parallel()
	require.Nil(t, sdkmap.FromSDKCreateGSI(nil))
	require.Nil(t, sdkmap.FromSDKDeleteGSI(nil))
	require.Nil(t, sdkmap.FromSDKUpdateGSI(nil))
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

func TestMapDeleteAndUpdateGSI_nonNil(t *testing.T) {
	t.Parallel()

	del := sdkmap.FromSDKDeleteGSI(&ddbtypes.DeleteGlobalSecondaryIndexAction{
		IndexName: aws.String("missing-gsi"),
	})
	require.NotNil(t, del)
	require.Equal(t, "missing-gsi", aws.ToString(del.IndexName))

	upd := sdkmap.FromSDKUpdateGSI(&ddbtypes.UpdateGlobalSecondaryIndexAction{
		IndexName: aws.String("some-gsi"),
		ProvisionedThroughput: &ddbtypes.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(1),
			WriteCapacityUnits: aws.Int64(2),
		},
	})
	require.NotNil(t, upd)
	require.Equal(t, "some-gsi", aws.ToString(upd.IndexName))
	require.NotNil(t, upd.ProvisionedThroughput)
	require.Equal(t, int64(1), upd.ProvisionedThroughput.ReadCapacityUnits)
	require.Equal(t, int64(2), upd.ProvisionedThroughput.WriteCapacityUnits)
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

func TestMapTypesTableThroughputNil(t *testing.T) {
	t.Parallel()
	require.Nil(t, sdkmap.ToSDKTableThroughput(nil))
	require.Nil(t, sdkmap.ToSDKBillingModeSummary(nil))
	require.Nil(t, sdkmap.ToSDKOnDemandThroughput(nil))
	require.Nil(t, sdkmap.ToSDKAttributeDefinitions(nil))
}
