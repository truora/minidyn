package sdkmap_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

func TestToSDKItem(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   *types.Item
		want ddbtypes.AttributeValue
	}{
		{"nil", nil, nil},
		{"binary", &types.Item{B: []byte{1, 2}}, &ddbtypes.AttributeValueMemberB{Value: []byte{1, 2}}},
		{"empty binary", &types.Item{B: []byte{}}, &ddbtypes.AttributeValueMemberB{Value: []byte{}}},
		{"bool", &types.Item{BOOL: aws.Bool(false)}, &ddbtypes.AttributeValueMemberBOOL{Value: false}},
		{"binary set", &types.Item{BS: [][]byte{{1}, {2}}}, &ddbtypes.AttributeValueMemberBS{Value: [][]byte{{1}, {2}}}},
		{"number", &types.Item{N: aws.String("42")}, &ddbtypes.AttributeValueMemberN{Value: "42"}},
		{"number set", &types.Item{NS: []*string{aws.String("1"), aws.String("2")}}, &ddbtypes.AttributeValueMemberNS{Value: []string{"1", "2"}}},
		{"string", &types.Item{S: aws.String("")}, &ddbtypes.AttributeValueMemberS{Value: ""}},
		{"string set", &types.Item{SS: []*string{aws.String("a")}}, &ddbtypes.AttributeValueMemberSS{Value: []string{"a"}}},
		{
			"list", &types.Item{L: []*types.Item{{S: aws.String("x")}, nil}},
			&ddbtypes.AttributeValueMemberL{Value: []ddbtypes.AttributeValue{&ddbtypes.AttributeValueMemberS{Value: "x"}, nil}},
		},
		{"empty list", &types.Item{L: []*types.Item{}}, &ddbtypes.AttributeValueMemberL{Value: []ddbtypes.AttributeValue{}}},
		{
			"map", &types.Item{M: map[string]*types.Item{"k": {BOOL: aws.Bool(true)}}},
			&ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{"k": &ddbtypes.AttributeValueMemberBOOL{Value: true}}},
		},
		{"empty map", &types.Item{M: map[string]*types.Item{}}, &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{}}},
		{"null", &types.Item{NULL: aws.Bool(true)}, &ddbtypes.AttributeValueMemberNULL{Value: true}},
		{"nothing set is null", &types.Item{}, &ddbtypes.AttributeValueMemberNULL{Value: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, sdkmap.ToSDKItem(tt.in))
		})
	}
}

// With EmptyAsNil, which the error mappers use, an empty map goes out as nil; with EmptyAsMap,
// which aws-v2/client uses on its success paths, it stays an empty map. A nil map is nil for both.
func TestToSDKItemMapEmpty(t *testing.T) {
	t.Parallel()

	for _, empty := range []sdkmap.Empty{sdkmap.EmptyAsNil, sdkmap.EmptyAsMap} {
		require.Nil(t, sdkmap.ToSDKItemMap(nil, empty))
	}

	require.Nil(t, sdkmap.ToSDKItemMap(map[string]*types.Item{}, sdkmap.EmptyAsNil))

	kept := sdkmap.ToSDKItemMap(map[string]*types.Item{}, sdkmap.EmptyAsMap)
	require.NotNil(t, kept)
	require.Empty(t, kept)

	for _, empty := range []sdkmap.Empty{sdkmap.EmptyAsNil, sdkmap.EmptyAsMap} {
		out := sdkmap.ToSDKItemMap(map[string]*types.Item{"id": {S: aws.String("1")}}, empty)
		require.Equal(t, map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "1"}}, out)
	}
}

func TestToSDKStringSlice(t *testing.T) {
	t.Parallel()

	require.Nil(t, sdkmap.ToSDKStringSlice(nil))
	require.Nil(t, sdkmap.ToSDKStringSlice([]*string{}))
	require.Equal(t, []string{"", "a"}, sdkmap.ToSDKStringSlice([]*string{nil, aws.String("a")}))
}
