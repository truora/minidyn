package client

import (
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// The mappers of the SDK's element types (table descriptions, indexes, the items and errors the
// SDK returns) are shared with server: see internal/sdkmap. What stays here maps whole requests,
// which take *dynamodb.X, and the places where this client shows its callers another shape than
// server does.

// maps dynamo to types

func mapDynamoToTypesCreateTableInput(input *dynamodb.CreateTableInput) *types.CreateTableInput {
	if input == nil {
		return nil
	}

	return &types.CreateTableInput{
		ProvisionedThroughput:     sdkmap.FromSDKProvisionedThroughput(input.ProvisionedThroughput),
		KeySchema:                 sdkmap.FromSDKKeySchema(input.KeySchema),
		DeletionProtectionEnabled: input.DeletionProtectionEnabled,
		OnDemandThroughput:        sdkmap.FromSDKOnDemandThroughput(input.OnDemandThroughput),
	}
}

// mapDynamoToTypesUpdateTableInput maps the part of an UpdateTable request that minidyn models.
func mapDynamoToTypesUpdateTableInput(input *dynamodb.UpdateTableInput) *types.UpdateTableInput {
	var billingMode *string
	if input.BillingMode != "" {
		billingMode = aws.String(string(input.BillingMode))
	}

	return &types.UpdateTableInput{
		AttributeDefinitions:        sdkmap.FromSDKAttributeDefinitions(input.AttributeDefinitions),
		BillingMode:                 billingMode,
		DeletionProtectionEnabled:   input.DeletionProtectionEnabled,
		GlobalSecondaryIndexUpdates: sdkmap.FromSDKGlobalSecondaryIndexUpdates(input.GlobalSecondaryIndexUpdates),
		OnDemandThroughput:          sdkmap.FromSDKOnDemandThroughput(input.OnDemandThroughput),
		ProvisionedThroughput:       sdkmap.FromSDKProvisionedThroughput(input.ProvisionedThroughput),
		UnsupportedChanges:          types.HasUnsupportedUpdateTableChanges(input),
	}
}

func mapDynamoToTypesStringMap(input map[string]string) map[string]*string {
	if len(input) == 0 {
		return nil
	}

	output := map[string]*string{}

	// An empty value is kept: a name of 0 bytes is invalid (#344), not absent.
	for key, value := range input {
		output[key] = aws.String(value)
	}

	return output
}

func mapDynamoToTypesPutItemInput(input *dynamodb.PutItemInput) *types.PutItemInput {
	if input == nil {
		return nil
	}

	return &types.PutItemInput{
		Legacy:                              types.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""},
		ConditionExpression:                 input.ConditionExpression,
		ConditionalOperator:                 toString(string(input.ConditionalOperator)),
		ExpressionAttributeNames:            input.ExpressionAttributeNames,
		ExpressionAttributeValues:           mapDynamoToTypesMapItem(input.ExpressionAttributeValues),
		Item:                                mapDynamoToTypesMapItem(input.Item),
		ReturnConsumedCapacity:              toString(string(input.ReturnConsumedCapacity)),
		ReturnItemCollectionMetrics:         toString(string(input.ReturnItemCollectionMetrics)),
		ReturnValues:                        toString(string(input.ReturnValues)),
		TableName:                           input.TableName,
		ReturnValuesOnConditionCheckFailure: toString(string(input.ReturnValuesOnConditionCheckFailure)),
	}
}

// mapDynamoToTypesStartKey maps an ExclusiveStartKey. Unlike the other maps, an empty one stays
// empty: core rejects it as DynamoDB does, and tells it from an absent (nil) one (#277).
func mapDynamoToTypesStartKey(input map[string]dynamodbtypes.AttributeValue) map[string]*types.Item {
	if input == nil {
		return nil
	}

	if len(input) == 0 {
		return map[string]*types.Item{}
	}

	return mapDynamoToTypesMapItem(input)
}

// mapValuesKeepEmpty is mapDynamoToTypesMapItem, except that a values map sent as {} stays an
// empty non-nil map, which core tells from none (#336, #243).
func mapValuesKeepEmpty(m map[string]dynamodbtypes.AttributeValue) map[string]*types.Item {
	if m != nil && len(m) == 0 {
		return map[string]*types.Item{}
	}

	return mapDynamoToTypesMapItem(m)
}

func mapDynamoToTypesMapItem(input map[string]dynamodbtypes.AttributeValue) map[string]*types.Item {
	if len(input) == 0 {
		return nil
	}

	output := map[string]*types.Item{}

	for key, item := range input {
		output[key] = mapDynamoToTypesItem(item)
	}

	return output
}

func mapDynamoToTypesSliceItem(input []dynamodbtypes.AttributeValue) []*types.Item {
	if len(input) == 0 {
		return nil
	}

	output := []*types.Item{}

	for _, item := range input {
		output = append(output, mapDynamoToTypesItem(item))
	}

	return output
}

// emptyForNilMembers gives a nil member of a Binary Set as an empty one, as it goes over the wire,
// not as the JSON null that validation rejects (#281). The caller's slice stays as it was.
func emptyForNilMembers(bs [][]byte) [][]byte {
	cloned := false

	for i, m := range bs {
		if m != nil {
			continue
		}

		if !cloned {
			bs = slices.Clone(bs)
			cloned = true
		}

		bs[i] = []byte{}
	}

	return bs
}

func mapDynamoToTypesItem(item dynamodbtypes.AttributeValue) *types.Item {
	// Keep a nil AttributeValue nil so the validation rejects it (#268). The real SDK never sends
	// a JSON null for it: an untyped nil inside an L is dropped ([a, nil] is sent as [a]), and a
	// nil anywhere else produces malformed JSON (a SerializationException). minidyn rejects it as
	// a D1 level-3 choice, so a bug in the caller surfaces instead of being hidden.
	if item == nil {
		return nil
	}

	itemB, ok := item.(*dynamodbtypes.AttributeValueMemberB)
	if ok {
		return &types.Item{B: itemB.Value}
	}

	itemBOOL, ok := item.(*dynamodbtypes.AttributeValueMemberBOOL)
	if ok {
		return &types.Item{BOOL: &itemBOOL.Value}
	}

	itemBS, ok := item.(*dynamodbtypes.AttributeValueMemberBS)
	if ok {
		// A nil slice is an empty set on the wire; keep it distinct from an attribute that
		// is not a set so the empty-set check sees it (#294).
		bs := itemBS.Value
		if bs == nil {
			bs = [][]byte{}
		}

		return &types.Item{BS: emptyForNilMembers(bs)}
	}

	itemS, ok := item.(*dynamodbtypes.AttributeValueMemberS)
	if ok {
		return &types.Item{S: new(itemS.Value)}
	}

	itemN, ok := item.(*dynamodbtypes.AttributeValueMemberN)
	if ok {
		return &types.Item{N: new(itemN.Value)}
	}

	itemNS, ok := item.(*dynamodbtypes.AttributeValueMemberNS)
	if ok {
		return &types.Item{NS: toStringSlice(itemNS.Value)}
	}

	itemSS, ok := item.(*dynamodbtypes.AttributeValueMemberSS)
	if ok {
		return &types.Item{SS: toStringSlice(itemSS.Value)}
	}

	return mapDynamoToTypesAttributeDefinitionMapOrList(item)
}

func mapDynamoToTypesAttributeDefinitionMapOrList(item dynamodbtypes.AttributeValue) *types.Item {
	itemL, ok := item.(*dynamodbtypes.AttributeValueMemberL)
	if ok {
		output := []*types.Item{}

		for _, itemLValue := range itemL.Value {
			output = append(output, mapDynamoToTypesItem(itemLValue))
		}

		return &types.Item{L: output}
	}

	itemM, ok := item.(*dynamodbtypes.AttributeValueMemberM)
	if ok {
		output := map[string]*types.Item{}

		for key, itemMValue := range itemM.Value {
			output[key] = mapDynamoToTypesItem(itemMValue)
		}

		return &types.Item{M: output}
	}

	nullTrue := true

	return &types.Item{NULL: &nullTrue}
}

func mapDynamoToTypesDeleteItemInput(input *dynamodb.DeleteItemInput) *types.DeleteItemInput {
	if input == nil {
		return nil
	}

	return &types.DeleteItemInput{
		Legacy:                              types.LegacyParameters{Expected: len(input.Expected) > 0, ConditionalOperator: input.ConditionalOperator != ""},
		ConditionExpression:                 input.ConditionExpression,
		ConditionalOperator:                 toString(string(input.ConditionalOperator)),
		Expected:                            mapDynamoToTypesExpectedAttributeValueMap(input.Expected),
		ExpressionAttributeNames:            mapDynamoToTypesStringMap(input.ExpressionAttributeNames),
		ExpressionAttributeValues:           mapDynamoToTypesMapItem(input.ExpressionAttributeValues),
		Key:                                 mapDynamoToTypesMapItem(input.Key),
		ReturnConsumedCapacity:              toString(string(input.ReturnConsumedCapacity)),
		ReturnItemCollectionMetrics:         toString(string(input.ReturnItemCollectionMetrics)),
		ReturnValues:                        toString(string(input.ReturnValues)),
		TableName:                           input.TableName,
		ReturnValuesOnConditionCheckFailure: toString(string(input.ReturnValuesOnConditionCheckFailure)),
	}
}

func mapDynamoToTypesTransactPut(input *dynamodbtypes.Put) *types.PutItemInput {
	if input == nil {
		return nil
	}

	return &types.PutItemInput{
		ConditionExpression:                 input.ConditionExpression,
		ExpressionAttributeNames:            input.ExpressionAttributeNames,
		ExpressionAttributeValues:           mapDynamoToTypesMapItem(input.ExpressionAttributeValues),
		Item:                                mapDynamoToTypesMapItem(input.Item),
		TableName:                           input.TableName,
		ReturnValuesOnConditionCheckFailure: toString(string(input.ReturnValuesOnConditionCheckFailure)),
	}
}

func mapDynamoToTypesTransactUpdate(input *dynamodbtypes.Update) *types.UpdateItemInput {
	if input == nil {
		return nil
	}

	return &types.UpdateItemInput{
		ConditionExpression:                 input.ConditionExpression,
		ExpressionAttributeNames:            input.ExpressionAttributeNames,
		ExpressionAttributeValues:           mapDynamoToTypesMapItem(input.ExpressionAttributeValues),
		Key:                                 mapDynamoToTypesMapItem(input.Key),
		TableName:                           input.TableName,
		UpdateExpression:                    aws.ToString(input.UpdateExpression),
		EmptyExpressions:                    types.EmptyOf(input.UpdateExpression, types.UpdateExpr),
		ReturnValuesOnConditionCheckFailure: toString(string(input.ReturnValuesOnConditionCheckFailure)),
	}
}

func mapDynamoToTypesTransactDelete(input *dynamodbtypes.Delete) *types.DeleteItemInput {
	if input == nil {
		return nil
	}

	return &types.DeleteItemInput{
		ConditionExpression:                 input.ConditionExpression,
		ExpressionAttributeNames:            mapDynamoToTypesStringMap(input.ExpressionAttributeNames),
		ExpressionAttributeValues:           mapDynamoToTypesMapItem(input.ExpressionAttributeValues),
		Key:                                 mapDynamoToTypesMapItem(input.Key),
		TableName:                           input.TableName,
		ReturnValuesOnConditionCheckFailure: toString(string(input.ReturnValuesOnConditionCheckFailure)),
	}
}

func mapDynamoToTypesExpectedAttributeValue(input dynamodbtypes.ExpectedAttributeValue) *types.ExpectedAttributeValue {
	return &types.ExpectedAttributeValue{
		AttributeValueList: mapDynamoToTypesSliceItem(input.AttributeValueList),
		ComparisonOperator: toString(string(input.ComparisonOperator)),
		Exists:             input.Exists,
		Value:              mapDynamoToTypesItem(input.Value),
	}
}

func mapDynamoToTypesExpectedAttributeValueMap(input map[string]dynamodbtypes.ExpectedAttributeValue) map[string]*types.ExpectedAttributeValue {
	if len(input) == 0 {
		return nil
	}

	output := map[string]*types.ExpectedAttributeValue{}

	for key, item := range input {
		output[key] = mapDynamoToTypesExpectedAttributeValue(item)
	}

	return output
}

// mapDynamoToTypesUpdateItemInput maps an UpdateItem. A legacy request (AttributeUpdates) has no
// UpdateExpression: it is rejected before the expression is read (#156). A values map sent as {} stays an
// empty map, which core tells from none (#336, #243).
func mapDynamoToTypesUpdateItemInput(input *dynamodb.UpdateItemInput) *types.UpdateItemInput {
	return &types.UpdateItemInput{
		Legacy:                              updateItemLegacy(input),
		ConditionExpression:                 input.ConditionExpression,
		ConditionalOperator:                 toString(string(input.ConditionalOperator)),
		Expected:                            mapDynamoToTypesExpectedAttributeValueMap(input.Expected),
		ExpressionAttributeNames:            input.ExpressionAttributeNames,
		ExpressionAttributeValues:           mapValuesKeepEmpty(input.ExpressionAttributeValues),
		Key:                                 mapDynamoToTypesMapItem(input.Key),
		ReturnConsumedCapacity:              toString(string(input.ReturnConsumedCapacity)),
		ReturnItemCollectionMetrics:         toString(string(input.ReturnItemCollectionMetrics)),
		ReturnValues:                        toString(string(input.ReturnValues)),
		TableName:                           input.TableName,
		UpdateExpression:                    aws.ToString(input.UpdateExpression),
		EmptyExpressions:                    types.EmptyOf(input.UpdateExpression, types.UpdateExpr),
		ReturnValuesOnConditionCheckFailure: toString(string(input.ReturnValuesOnConditionCheckFailure)),
	}
}

func mapDynamoToTypesQueryInput(input *dynamodb.QueryInput, indexName string) core.QueryInput {
	output := core.QueryInput{
		Index:                     indexName,
		ExpressionAttributeValues: mapDynamoToTypesMapItem(input.ExpressionAttributeValues),
		Aliases:                   input.ExpressionAttributeNames,
		ExclusiveStartKey:         mapDynamoToTypesStartKey(input.ExclusiveStartKey),
		Legacy: types.LegacyParameters{
			ConditionalOperator: input.ConditionalOperator != "",
			KeyConditions:       len(input.KeyConditions) > 0,
			QueryFilter:         len(input.QueryFilter) > 0,
			AttributesToGet:     len(input.AttributesToGet) > 0,
		},
	}

	if input.Limit != nil {
		output.Limit = int64(aws.ToInt32(input.Limit))
		output.LimitSet = true
	}

	if input.KeyConditionExpression != nil {
		output.KeyConditionExpression = aws.ToString(input.KeyConditionExpression)
	}

	if input.FilterExpression != nil {
		output.FilterExpression = aws.ToString(input.FilterExpression)
	}

	if input.ScanIndexForward != nil {
		output.ScanIndexForward = aws.ToBool(input.ScanIndexForward)
	}

	output.Select = string(input.Select)
	output.ConsistentRead = aws.ToBool(input.ConsistentRead)

	if input.ProjectionExpression != nil {
		output.ProjectionExpression = aws.ToString(input.ProjectionExpression)
	}

	output.EmptyExpressions = core.EmptySearchExpressions(input.KeyConditionExpression, input.FilterExpression, input.ProjectionExpression)

	return output
}

// map types to dynamo

// mapTypesToDynamoTableDescription is sdkmap.ToSDKTableDescription, with the two things this client
// has always shown its callers that server does not: a table without a local secondary index has an
// empty, non-nil list of them, and an index of that kind has no ItemCount.
func mapTypesToDynamoTableDescription(input *types.TableDescription) *dynamodbtypes.TableDescription {
	output := sdkmap.ToSDKTableDescription(input)
	if output == nil {
		return nil
	}

	if output.LocalSecondaryIndexes == nil {
		output.LocalSecondaryIndexes = []dynamodbtypes.LocalSecondaryIndexDescription{}
	}

	for i := range output.LocalSecondaryIndexes {
		output.LocalSecondaryIndexes[i].ItemCount = nil
	}

	return output
}

func mapTypesToDynamoKeySchemaElementsPointer(input []*types.KeySchemaElement) []dynamodbtypes.KeySchemaElement {
	if len(input) == 0 || input == nil {
		return nil
	}

	output := []dynamodbtypes.KeySchemaElement{}

	for _, keySchemaElement := range input {
		keySchemaElementOutput := dynamodbtypes.KeySchemaElement{
			AttributeName: &keySchemaElement.AttributeName,
			KeyType:       dynamodbtypes.KeyType(keySchemaElement.KeyType),
		}

		output = append(output, keySchemaElementOutput)
	}

	return output
}

// mapTypesToDynamoMapItem is sdkmap.ToSDKItemMap, with an empty, non-nil map of items kept as an
// empty, non-nil map: a missing item is {} here, where server answers nil.
func mapTypesToDynamoMapItem(input map[string]*types.Item) map[string]dynamodbtypes.AttributeValue {
	return sdkmap.ToSDKItemMap(input, sdkmap.EmptyAsMap)
}

func mapTypesToDynamoSliceMapItem(input []map[string]*types.Item) []map[string]dynamodbtypes.AttributeValue {
	output := []map[string]dynamodbtypes.AttributeValue{}

	for _, item := range input {
		output = append(output, mapTypesToDynamoMapItem(item))
	}

	return output
}

func toStringSlice(slice []string) []*string {
	output := []*string{}

	for _, item := range slice {
		newItem := item
		output = append(output, &newItem)
	}

	return output
}

func toString(str string) *string {
	if str == "" {
		return nil
	}

	return aws.String(str)
}

// mapConditionCheckError is sdkmap.MapConditionCheckError, with the empty item an error carries
// as an empty map, as this client answers.
func mapConditionCheckError(err error) error {
	return sdkmap.MapConditionCheckError(err, sdkmap.EmptyAsMap)
}

// mapKnownError is sdkmap.MapKnownError, with the empty item an error carries as an empty map, as
// this client answers.
func mapKnownError(err error) error {
	return sdkmap.MapKnownError(err, sdkmap.EmptyAsMap)
}
