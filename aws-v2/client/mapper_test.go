package client

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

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

	// ToSDKProvisionedThroughput, ToSDKStringSlice and ToSDKProjection are unexported in sdkmap (#456
	// step 3), so the cases that called them go through their exported callers with the same input and
	// the same expected value.
	provisionedThroughputOutput := sdkmap.ToSDKTableDescription(&types.TableDescription{}).ProvisionedThroughput
	c.Nil(provisionedThroughputOutput)

	provisionedThroughputOutput = sdkmap.ToSDKTableDescription(&types.TableDescription{
		ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1},
	}).ProvisionedThroughput
	c.Equal(aws.Int64(1), provisionedThroughputOutput.ReadCapacityUnits)

	var expectedAttributteValue dynamodbtypes.AttributeValue = &dynamodbtypes.AttributeValueMemberM{
		Value: map[string]dynamodbtypes.AttributeValue{},
	}
	input := &types.Item{M: map[string]*types.Item{}}

	attributeDefinitionMapOutput := toSDKItemOf(input)
	c.Equal(expectedAttributteValue, attributeDefinitionMapOutput)

	input.M = map[string]*types.Item{"test": {S: new("test")}}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{"test": &dynamodbtypes.AttributeValueMemberS{Value: "test"}}}

	attributeDefinitionMapOutput = toSDKItemOf(input)
	c.Equal(expectedAttributteValue, attributeDefinitionMapOutput)

	item := &types.Item{B: []byte("test")}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberB{Value: []byte("test")}

	resultItem := toSDKItemOf(item)
	c.Equal(expectedAttributteValue, resultItem)

	trueValue := true

	item = &types.Item{BOOL: &trueValue}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberBOOL{Value: true}

	resultItem = toSDKItemOf(item)
	c.Equal(expectedAttributteValue, resultItem)

	item = &types.Item{BS: [][]byte{[]byte("test")}}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{[]byte("test")}}

	resultItem = toSDKItemOf(item)
	c.Equal(expectedAttributteValue, resultItem)

	item = &types.Item{NS: []*string{new("1")}}
	expectedAttributteValue = &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1"}}

	resultItem = toSDKItemOf(item)
	c.Equal(expectedAttributteValue, resultItem)

	// ToSDKStringSlice([]*string{"1"}) is what an NS item maps its numbers with.
	c.Equal([]string{"1"}, resultItem.(*dynamodbtypes.AttributeValueMemberNS).Value)

	projection := sdkmap.ToSDKTableDescription(&types.TableDescription{
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndexDescription{{IndexName: aws.String("g")}},
	}).GlobalSecondaryIndexes[0].Projection
	c.Nil(projection)
}

// FromSDKProjection is unexported in sdkmap (#456 step 3), so the nil case goes through its exported
// caller, FromSDKGlobalSecondaryIndexes, with the same input and the same expected value.
func TestMapDynamoToTypesProjection(t *testing.T) {
	c := require.New(t)

	gsis := sdkmap.FromSDKGlobalSecondaryIndexes([]dynamodbtypes.GlobalSecondaryIndex{
		{IndexName: aws.String("no-projection")},
		{IndexName: aws.String("empty-projection"), Projection: &dynamodbtypes.Projection{}},
	})
	c.Nil(gsis[0].Projection)
	c.NotNil(gsis[1].Projection)
}

// ToSDKTableThroughput, ToSDKBillingModeSummary, ToSDKOnDemandThroughput and ToSDKAttributeDefinitions
// are unexported in sdkmap (#456 step 3): ToSDKTableDescription calls them, and maps their nil
// inputs to nil.
func TestMapTypesToDynamoTableThroughputNil(t *testing.T) {
	desc := sdkmap.ToSDKTableDescription(&types.TableDescription{})

	require.Nil(t, desc.ProvisionedThroughput)
	require.Nil(t, desc.BillingModeSummary)
	require.Nil(t, desc.OnDemandThroughput)
	require.Nil(t, desc.AttributeDefinitions)
}

// toSDKItemOf is sdkmap's ToSDKItem of one item, which sdkmap no longer exports: a map of one item
// maps it with the same function.
func toSDKItemOf(it *types.Item) dynamodbtypes.AttributeValue {
	return sdkmap.ToSDKItemMap(map[string]*types.Item{"k": it}, sdkmap.EmptyAsNil)["k"]
}

func TestMapDynamoToTypesExpectedAttributeValue(t *testing.T) {
	c := require.New(t)

	output := mapDynamoToTypesExpectedAttributeValue(dynamodbtypes.ExpectedAttributeValue{})
	c.NotNil(output)

	attributeValueOutput := mapDynamoToTypesExpectedAttributeValueMap(map[string]dynamodbtypes.ExpectedAttributeValue{"test": {}})
	c.Len(attributeValueOutput, 1)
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
	c.Equal(&dynamodbtypes.AttributeValueMemberNULL{Value: true}, toSDKItemOf(&types.Item{}))
}
