package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// These tests pin how server's mappers treat an empty map and a few other shapes, as the code does
// today. Sharing code between the two front ends (#456) must not change what a caller sees, and
// the mappers of aws-v2/client do some of these differently: aws-v2/client/mapper_pins_test.go
// pins that side. A change here is a decision, not a cleanup.

// An ExpressionAttributeValues, Item or Key sent as {} stays an empty non-nil map all the way to
// core, so core tells it from one that was not sent: this is the mapping of every request.
func TestMapAttributeValueMapToTypesKeepsAnEmptyMap(t *testing.T) {
	require.Nil(t, mapAttributeValueMapToTypes(nil))

	out := mapAttributeValueMapToTypes(map[string]*AttributeValue{})
	require.NotNil(t, out)
	require.Empty(t, out)
}

// The other direction, for the SDK: an empty map is nil. This mapper is for the items of an error
// only; a missing item of GetItem and TransactGetItems goes through mapTypesMapToAttributeValue,
// and the empty map that aws-v2 returns for it comes from its copyItem.
func TestMapTypesMapToDDBAttributeValueTurnsAnEmptyMapIntoNil(t *testing.T) {
	require.Nil(t, mapTypesMapToDDBAttributeValue(nil))
	require.Nil(t, mapTypesMapToDDBAttributeValue(map[string]*types.Item{}))

	out := mapTypesMapToDDBAttributeValue(map[string]*types.Item{"a": {S: aws.String("x")}})
	require.Len(t, out, 1)
}

// An attribute definition without a type maps to a pointer to "", where aws-v2 maps it to nil.
func TestAttributeDefinitionWithoutATypeMapsToAPointerToEmpty(t *testing.T) {
	defs := mapAttributeDefinitions([]ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk")}})
	require.Len(t, defs, 1)
	require.NotNil(t, defs[0].AttributeType)
	require.Empty(t, *defs[0].AttributeType)

	typed := mapAttributeDefinitions([]ddbtypes.AttributeDefinition{
		{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
	})
	require.Equal(t, "S", aws.ToString(typed[0].AttributeType))
}

// GlobalSecondaryIndexUpdates maps to nil when the request has none or an empty list, where
// aws-v2 maps both to an empty non-nil slice.
func TestGSIUpdateMapsNoUpdatesToNil(t *testing.T) {
	require.Nil(t, mapGSIUpdate(nil))
	require.Nil(t, mapGSIUpdate([]ddbtypes.GlobalSecondaryIndexUpdate{}))

	one := mapGSIUpdate([]ddbtypes.GlobalSecondaryIndexUpdate{{Delete: &ddbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("i")}}})
	require.Len(t, one, 1)
}
