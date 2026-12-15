package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// These tests pin how server's mappers treat an empty map and a few other shapes, as the code does
// today. Sharing code between the two front ends (#456) must not change what a caller sees, and
// aws-v2/client shows its callers a different result for an empty map of items, and
// aws-v2/client/mapper_pins_test.go pins that side; the other shapes here are shared with it
// through sdkmap. A change here is a decision, not a cleanup.

// An ExpressionAttributeValues, Item or Key sent as {} stays an empty non-nil map all the way to
// core, so core tells it from one that was not sent: this is the mapping of every request.
func TestMapAttributeValueMapToTypesKeepsAnEmptyMap(t *testing.T) {
	require.Nil(t, mapAttributeValueMapToTypes(nil))

	out := mapAttributeValueMapToTypes(map[string]*AttributeValue{})
	require.NotNil(t, out)
	require.Empty(t, out)
}

// The other direction, for the SDK: with EmptyAsNil, which the error mappers use for both front
// ends, an empty map is nil; aws-v2 asks for EmptyAsMap on its success paths and keeps it empty;
// a missing item of GetItem and TransactGetItems is nil from core, and the empty map that aws-v2
// returns for it comes from its itemOrEmpty.
func TestMapTypesMapToDDBAttributeValueTurnsAnEmptyMapIntoNil(t *testing.T) {
	require.Nil(t, sdkmap.ToSDKItemMap(nil, sdkmap.EmptyAsNil))
	require.Nil(t, sdkmap.ToSDKItemMap(map[string]*types.Item{}, sdkmap.EmptyAsNil))

	out := sdkmap.ToSDKItemMap(map[string]*types.Item{"a": {S: aws.String("x")}}, sdkmap.EmptyAsNil)
	require.Len(t, out, 1)
}

// An attribute definition without a type maps to a pointer to "", in both front ends: they share
// this mapper through sdkmap (aws-v2 mapped it to nil before #456).
func TestAttributeDefinitionWithoutATypeMapsToAPointerToEmpty(t *testing.T) {
	defs := sdkmap.FromSDKAttributeDefinitions([]ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk")}})
	require.Len(t, defs, 1)
	require.NotNil(t, defs[0].AttributeType)
	require.Empty(t, *defs[0].AttributeType)

	typed := sdkmap.FromSDKAttributeDefinitions([]ddbtypes.AttributeDefinition{
		{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
	})
	require.Equal(t, "S", aws.ToString(typed[0].AttributeType))
}

// GlobalSecondaryIndexUpdates maps to nil when the request has none or an empty list, in both
// front ends: they share this mapper through sdkmap (aws-v2 mapped both to an empty non-nil slice
// before #456).
func TestGSIUpdateMapsNoUpdatesToNil(t *testing.T) {
	require.Nil(t, sdkmap.FromSDKGlobalSecondaryIndexUpdates(nil))
	require.Nil(t, sdkmap.FromSDKGlobalSecondaryIndexUpdates([]ddbtypes.GlobalSecondaryIndexUpdate{}))

	one := sdkmap.FromSDKGlobalSecondaryIndexUpdates([]ddbtypes.GlobalSecondaryIndexUpdate{{Delete: &ddbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("i")}}})
	require.Len(t, one, 1)
}
