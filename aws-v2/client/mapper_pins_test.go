package client

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// These tests pin how this client's mappers treat an empty map and a few other shapes, as the code
// does today. Sharing code between the two front ends (#456) must not change what a caller sees,
// and server's mappers do some of these differently: server/mapper_pins_test.go pins its side.
// A change here is a decision, not a cleanup.

func emptyValues() map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{}
}

// An ExpressionAttributeValues, Item or Key sent as {} becomes nil when the client runs a request,
// so core cannot tell it from one that was not sent (mapDynamoToTypesMapItem).
func TestMappersTurnAnEmptyMapIntoNilToExecute(t *testing.T) {
	require.Nil(t, mapDynamoToTypesMapItem(emptyValues()))
	require.Nil(t, mapDynamoToTypesMapItem(nil))

	put := mapDynamoToTypesPutItemInput(&dynamodb.PutItemInput{Item: emptyValues(), ExpressionAttributeValues: emptyValues()})
	require.Nil(t, put.Item)
	require.Nil(t, put.ExpressionAttributeValues)

	del := mapDynamoToTypesDeleteItemInput(&dynamodb.DeleteItemInput{Key: emptyValues(), ExpressionAttributeValues: emptyValues()})
	require.Nil(t, del.Key)
	require.Nil(t, del.ExpressionAttributeValues)

	query := mapDynamoToTypesQueryInput(&dynamodb.QueryInput{ExpressionAttributeValues: emptyValues()}, "")
	require.Nil(t, query.ExpressionAttributeValues)
}

// The execution of a transaction maps its items the same way, so an empty map is nil there.
func TestTransactMappersTurnAnEmptyMapIntoNilToExecute(t *testing.T) {
	put := mapDynamoToTypesTransactPut(&dynamodbtypes.Put{Item: emptyValues(), ExpressionAttributeValues: emptyValues()})
	require.Nil(t, put.Item)
	require.Nil(t, put.ExpressionAttributeValues)

	upd := mapDynamoToTypesTransactUpdate(&dynamodbtypes.Update{Key: emptyValues(), ExpressionAttributeValues: emptyValues()})
	require.Nil(t, upd.Key)
	require.Nil(t, upd.ExpressionAttributeValues)

	del := mapDynamoToTypesTransactDelete(&dynamodbtypes.Delete{Key: emptyValues(), ExpressionAttributeValues: emptyValues()})
	require.Nil(t, del.Key)
	require.Nil(t, del.ExpressionAttributeValues)
}

// mapValuesKeepEmpty is the exception: it keeps {} an empty non-nil map, for the validation of a
// transaction (client.go) and for UpdateItem, so a request with an empty ExpressionAttributeValues
// is rejected there (#336, #243). The same field is nil one step later, when the transaction runs.
func TestMapValuesKeepEmptyKeepsAnEmptyMapForValidation(t *testing.T) {
	kept := mapValuesKeepEmpty(emptyValues())
	require.NotNil(t, kept)
	require.Empty(t, kept)

	require.Nil(t, mapValuesKeepEmpty(nil))

	upd := mapDynamoToTypesUpdateItemInput(&dynamodb.UpdateItemInput{Key: emptyValues(), ExpressionAttributeValues: emptyValues()})
	require.NotNil(t, upd.ExpressionAttributeValues, "UpdateItem keeps an empty ExpressionAttributeValues")
	require.Nil(t, upd.Key, "and maps an empty Key to nil")
}

// The other direction: a nil item stays nil and an empty one stays an empty non-nil map. It is
// not what makes a missing item an empty map: GetItem and TransactGetItems wrap the item in
// copyItem, which always allocates a map.
func TestMapTypesToDynamoMapItemKeepsAnEmptyMap(t *testing.T) {
	require.Nil(t, mapTypesToDynamoMapItem(nil))

	out := mapTypesToDynamoMapItem(map[string]*types.Item{})
	require.NotNil(t, out)
	require.Empty(t, out)
}

// An attribute definition without a type maps to a pointer to "", as server maps it (it was a nil
// AttributeType here before #456 shared the mapper; the difference was only internal).
func TestAttributeDefinitionWithoutATypeMapsToAPointerToEmpty(t *testing.T) {
	defs := mapDynamoToTypesUpdateTableInput(&dynamodb.UpdateTableInput{
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("pk")}},
	}).AttributeDefinitions
	require.Len(t, defs, 1)
	require.NotNil(t, defs[0].AttributeType)
	require.Empty(t, *defs[0].AttributeType)

	typed := mapDynamoToTypesUpdateTableInput(&dynamodb.UpdateTableInput{
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{{
			AttributeName: aws.String("pk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS,
		}},
	}).AttributeDefinitions
	require.Equal(t, "S", aws.ToString(typed[0].AttributeType))
}

// GlobalSecondaryIndexUpdates is nil when the request has none, as server maps it (it was an empty,
// non-nil slice here before #456 shared the mapper; the difference was only internal).
func TestUpdateTableMapsNoIndexUpdatesToNil(t *testing.T) {
	for _, updates := range [][]dynamodbtypes.GlobalSecondaryIndexUpdate{nil, {}} {
		in := mapDynamoToTypesUpdateTableInput(&dynamodb.UpdateTableInput{GlobalSecondaryIndexUpdates: updates})
		require.Nil(t, in.GlobalSecondaryIndexUpdates)
	}

	in := mapDynamoToTypesUpdateTableInput(&dynamodb.UpdateTableInput{
		GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{{Delete: &dynamodbtypes.DeleteGlobalSecondaryIndexAction{IndexName: aws.String("i")}}},
	})
	require.Len(t, in.GlobalSecondaryIndexUpdates, 1)
}
