package client

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

func TestMapDynamoToTypesStringSlice(t *testing.T) {
	c := require.New(t)

	slice := sdkmap.FromSDKStringSlice([]string{"1", "2", "3"})

	c.Equal(len(slice), 3)
}

func TestMapDynamoToTypes(t *testing.T) {
	c := require.New(t)

	output := mapDynamoToTypesCreateTableInput(nil)
	c.Nil(output)

	test := "test"
	outputMap := mapDynamoToTypesStringMap(map[string]string{test: test})
	c.Equal(map[string]*string{test: &test}, outputMap)

	putItemOutput := mapDynamoToTypesPutItemInput(nil)
	c.Nil(putItemOutput)

	sliceItemOUtput := mapDynamoToTypesSliceItem(nil)
	c.Nil(sliceItemOUtput)

	deleteItemOutput := mapDynamoToTypesDeleteItemInput(nil)
	c.Nil(deleteItemOutput)

	sliceItemOUtput = mapDynamoToTypesSliceItem([]dynamodbtypes.AttributeValue{&dynamodbtypes.AttributeValueMemberS{Value: "test"}})
	c.Equal("test", types.StringValue(sliceItemOUtput[0].S))

	item := mapDynamoToTypesItem(&dynamodbtypes.AttributeValueMemberB{Value: []byte("test")})
	c.Equal([]byte("test"), item.B)

	item = mapDynamoToTypesItem(&dynamodbtypes.AttributeValueMemberNS{Value: []string{"1", "2"}})
	c.Equal([]*string{new("1"), new("2")}, item.NS)

	trueValue := true

	expectedMap := map[string]*types.Item(map[string]*types.Item{"test": {BOOL: &trueValue}})
	item = mapDynamoToTypesAttributeDefinitionMapOrList(&dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{"test": &dynamodbtypes.AttributeValueMemberBOOL{Value: true}}})
	c.Equal(expectedMap, item.M)
}

func TestMapTypesToDynamo(t *testing.T) {
	c := require.New(t)

	tableDescriptionOutput := mapTypesToDynamoTableDescription(nil)
	c.Nil(tableDescriptionOutput)

	provisionedThroughputOutput := sdkmap.ToSDKProvisionedThroughput(nil)
	c.Nil(provisionedThroughputOutput)

	provisionedThroughputOutput = sdkmap.ToSDKProvisionedThroughput(&types.ProvisionedThroughput{ReadCapacityUnits: 1})
	c.Equal(aws.Int64(1), provisionedThroughputOutput.ReadCapacityUnits)

	var expectedAttributteValue dynamodbtypes.AttributeValue = &dynamodbtypes.AttributeValueMemberM{
		Value: map[string]dynamodbtypes.AttributeValue{},
	}
	input := &types.Item{M: map[string]*types.Item{}}

	attributeDefinitionMapOutput := sdkmap.ToSDKItem(input)
	c.Equal(expectedAttributteValue, attributeDefinitionMapOutput)

	input.M = map[string]*types.Item{"test": {S: new("test")}}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{"test": &dynamodbtypes.AttributeValueMemberS{Value: "test"}}}

	attributeDefinitionMapOutput = sdkmap.ToSDKItem(input)
	c.Equal(expectedAttributteValue, attributeDefinitionMapOutput)

	item := &types.Item{B: []byte("test")}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberB{Value: []byte("test")}

	resultItem := sdkmap.ToSDKItem(item)
	c.Equal(expectedAttributteValue, resultItem)

	trueValue := true

	item = &types.Item{BOOL: &trueValue}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberBOOL{Value: true}

	resultItem = sdkmap.ToSDKItem(item)
	c.Equal(expectedAttributteValue, resultItem)

	item = &types.Item{BS: [][]byte{[]byte("test")}}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{[]byte("test")}}

	resultItem = sdkmap.ToSDKItem(item)
	c.Equal(expectedAttributteValue, resultItem)

	item = &types.Item{NS: []*string{new("1")}}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1"}}

	resultItem = sdkmap.ToSDKItem(item)
	c.Equal(expectedAttributteValue, resultItem)

	sliceResult := sdkmap.ToSDKStringSlice([]*string{new("1")})
	c.Equal([]string{"1"}, sliceResult)

	projection := sdkmap.ToSDKProjection(nil)
	c.Nil(projection)
}

func TestMapDynamoToTypesProjection(t *testing.T) {
	c := require.New(t)

	output := sdkmap.FromSDKProjection(nil)
	c.Nil(output)

	output = sdkmap.FromSDKProjection(&dynamodbtypes.Projection{})
	c.NotNil(output)
}

func TestMapDynamoToTypesExpectedAttributeValue(t *testing.T) {
	c := require.New(t)

	output := mapDynamoToTypesExpectedAttributeValue(dynamodbtypes.ExpectedAttributeValue{})
	c.NotNil(output)

	attributeValueOutput := mapDynamoToTypesExpectedAttributeValueMap(map[string]dynamodbtypes.ExpectedAttributeValue{"test": {}})
	c.Len(attributeValueOutput, 1)

	keySchemaElementsOutput := mapTypesToDynamoKeySchemaElementsPointer(nil)
	c.Nil(keySchemaElementsOutput)

	keySchemaElementsOutput = mapTypesToDynamoKeySchemaElementsPointer([]*types.KeySchemaElement{{AttributeName: "test"}})
	c.Len(keySchemaElementsOutput, 1)
}

func TestMapDynamoToTypesTransactNil(t *testing.T) {
	c := require.New(t)

	c.Nil(mapDynamoToTypesTransactPut(nil))
	c.Nil(mapDynamoToTypesTransactUpdate(nil))
	c.Nil(mapDynamoToTypesTransactDelete(nil))
}

func TestMapEmptyMapAndListBothWays(t *testing.T) {
	c := require.New(t)

	dynamo := map[string]dynamodbtypes.AttributeValue{
		"info":  &dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{}},
		"local": &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{}},
		"nested": &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{
			&dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{}},
		}},
	}
	typed := map[string]*types.Item{
		"info":   {M: map[string]*types.Item{}},
		"local":  {L: []*types.Item{}},
		"nested": {L: []*types.Item{{M: map[string]*types.Item{}}}},
	}

	c.Equal(typed, mapDynamoToTypesMapItem(dynamo))
	c.Equal(dynamo, mapTypesToDynamoMapItem(typed))
	c.Equal(&dynamodbtypes.AttributeValueMemberNULL{Value: true}, sdkmap.ToSDKItem(&types.Item{}))
}

func TestMapTypesToDynamoTableThroughputNil(t *testing.T) {
	require.Nil(t, sdkmap.ToSDKTableThroughput(nil))
	require.Nil(t, sdkmap.ToSDKBillingModeSummary(nil))
	require.Nil(t, sdkmap.ToSDKOnDemandThroughput(nil))
	require.Nil(t, sdkmap.ToSDKAttributeDefinitions(nil))
}
