package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func TestValidateLegacyParameters(t *testing.T) {
	cases := []struct {
		name   string
		legacy types.LegacyParameters
		want   string
	}{
		{"Expected", types.LegacyParameters{Expected: true}, "minidyn does not support the legacy parameter Expected; use ConditionExpression"},
		{"ConditionalOperator", types.LegacyParameters{ConditionalOperator: true}, "minidyn does not support the legacy parameter ConditionalOperator; use ConditionExpression"},
		{"ConditionalOperatorOfASearch", types.LegacyParameters{ConditionalOperator: true, Search: true}, "minidyn does not support the legacy parameter ConditionalOperator; use FilterExpression"},
		{"AttributeUpdates", types.LegacyParameters{AttributeUpdates: true}, "minidyn does not support the legacy parameter AttributeUpdates; use UpdateExpression"},
		{"KeyConditions", types.LegacyParameters{KeyConditions: true}, "minidyn does not support the legacy parameter KeyConditions; use KeyConditionExpression"},
		{"QueryFilter", types.LegacyParameters{QueryFilter: true}, "minidyn does not support the legacy parameter QueryFilter; use FilterExpression"},
		{"ScanFilter", types.LegacyParameters{ScanFilter: true}, "minidyn does not support the legacy parameter ScanFilter; use FilterExpression"},
		{"AttributesToGet", types.LegacyParameters{AttributesToGet: true}, "minidyn does not support the legacy parameter AttributesToGet; use ProjectionExpression"},
		{"FirstOfSeveral", types.LegacyParameters{KeyConditions: true, QueryFilter: true, AttributesToGet: true}, "minidyn does not support the legacy parameter KeyConditions; use KeyConditionExpression"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateLegacyParameters(tc.legacy)
			require.Error(t, err)
			require.Equal(t, "ValidationException: "+tc.want, err.Error())

			var typed types.Error

			require.ErrorAs(t, err, &typed)
			require.Equal(t, "ValidationException", typed.Code())
		})
	}

	require.NoError(t, ValidateLegacyParameters(types.LegacyParameters{}))
}

// DynamoDB Local reports the legacy parameters of a write after the table and ReturnValues and
// before the numbers, the key and the placeholders (#156).
func TestWritesRejectLegacyParametersAfterReturnValues(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	badNumber := map[string]*types.Item{"id": {S: new("001")}, "n": {N: new("abc")}}
	legacy := types.LegacyParameters{Expected: true}
	want := "ValidationException: minidyn does not support the legacy parameter Expected; use ConditionExpression"

	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: badNumber, Legacy: legacy})
	require.EqualError(t, err, want)

	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: badNumber, Legacy: legacy, ReturnValues: new("ALL_NEW")})
	require.ErrorContains(t, err, "Return values set to invalid value")

	_, err = table.Update(&types.UpdateItemInput{
		TableName: &table.Name,
		Key:       map[string]*types.Item{"id": {N: new("abc")}},
		Legacy:    types.LegacyParameters{AttributeUpdates: true},
	})
	require.EqualError(t, err, "ValidationException: minidyn does not support the legacy parameter AttributeUpdates; use UpdateExpression")

	_, err = table.Update(&types.UpdateItemInput{
		TableName:    &table.Name,
		Key:          map[string]*types.Item{"id": {S: new("001")}},
		Legacy:       types.LegacyParameters{AttributeUpdates: true},
		ReturnValues: new("FOO"),
	})
	require.ErrorContains(t, err, "Return values set to invalid value")

	_, err = table.Delete(&types.DeleteItemInput{
		TableName: &table.Name,
		Key:       map[string]*types.Item{"id": {N: new("abc")}},
		Legacy:    legacy,
	})
	require.EqualError(t, err, want)

	_, err = table.Delete(&types.DeleteItemInput{
		TableName:    &table.Name,
		Key:          map[string]*types.Item{"id": {S: new("001")}},
		Legacy:       legacy,
		ReturnValues: new("ALL_NEW"),
	})
	require.ErrorContains(t, err, "Return values set to invalid value")
}

// A PutItem or DeleteItem with a legacy parameter next to a ConditionExpression answers Local's
// mixed-parameter error ahead of the item, the key, RVOCCF and the placeholders; the names or values
// sent with no condition come before it (#447).
func TestPutDeleteLegacyParameterNextToCondition(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	const (
		mixed = "ValidationException: Can not use both expression and non-expression parameters in the same request: " +
			"Non-expression parameters: {Expected, ConditionalOperator} Expression parameters: {ConditionExpression}"
		badMode    = "'FOO' at 'returnValuesOnConditionCheckFailure'"
		legacyOnly = "ValidationException: minidyn does not support the legacy parameter Expected; use ConditionExpression"
	)

	legacy := types.LegacyParameters{Expected: true, ConditionalOperator: true}
	condition := new("attribute_exists(#a)")
	names := map[string]string{"#a": "name"}
	deleteNames := map[string]*string{"#a": new("name")}
	badNumber := map[string]*types.Item{"id": {S: new("001")}, "n": {N: new("abc")}}
	noKey := map[string]*types.Item{}

	_, err = table.Put(&types.PutItemInput{
		TableName: &table.Name, Item: badNumber, Legacy: legacy, ConditionExpression: condition,
		ReturnValuesOnConditionCheckFailure: new("FOO"), ExpressionAttributeNames: names,
	})
	require.ErrorContains(t, err, badMode)

	_, err = table.Delete(&types.DeleteItemInput{
		TableName: &table.Name, Key: noKey, Legacy: legacy, ConditionExpression: condition,
		ReturnValuesOnConditionCheckFailure: new("FOO"), ExpressionAttributeNames: deleteNames,
	})
	require.ErrorContains(t, err, badMode)

	// an invalid enum comes ahead of all of them (#463); without it, the mixed-parameter error
	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: badNumber, Legacy: legacy, ConditionExpression: condition, ExpressionAttributeNames: names})
	require.ErrorContains(t, err, mixed)

	_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: noKey, Legacy: legacy, ConditionExpression: condition, ExpressionAttributeNames: deleteNames})
	require.ErrorContains(t, err, mixed)

	// names with no condition to use them come first; with the condition sent as "", so does its error
	_, err = table.Put(&types.PutItemInput{
		TableName: &table.Name, Item: badNumber, Legacy: types.LegacyParameters{Expected: true}, ExpressionAttributeNames: names,
	})
	require.ErrorContains(t, err, "ExpressionAttributeNames can only be specified when using expressions")

	_, err = table.Delete(&types.DeleteItemInput{
		TableName: &table.Name, Key: noKey, Legacy: types.LegacyParameters{Expected: true}, ExpressionAttributeNames: deleteNames,
	})
	require.ErrorContains(t, err, "ExpressionAttributeNames can only be specified when using expressions")

	empty := new("")

	_, err = table.Put(&types.PutItemInput{
		TableName: &table.Name, Item: createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}), Legacy: types.LegacyParameters{Expected: true}, ConditionExpression: empty,
		ExpressionAttributeNames: names,
	})
	require.ErrorContains(t, err, "Invalid ConditionExpression: The expression can not be empty")

	// a legacy parameter alone stays minidyn's rejection
	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: badNumber, Legacy: types.LegacyParameters{Expected: true}})
	require.EqualError(t, err, legacyOnly)
}

// A Query reports them after Limit and the index, a Scan after the index and ConsistentRead, and
// both before the placeholders, the expressions and everything else (#156).
func TestSearchRejectsLegacyParametersAtLocalsPosition(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	_, err = table.Put(&types.PutItemInput{Item: createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}), TableName: &table.Name})
	require.NoError(t, err)

	const (
		keyConditions = "ValidationException: minidyn does not support the legacy parameter KeyConditions; use KeyConditionExpression"
		scanFilter    = "ValidationException: minidyn does not support the legacy parameter ScanFilter; use FilterExpression"
	)

	query := QueryInput{
		Index:                  PrimaryIndexName,
		KeyConditionExpression: "((",
		Legacy:                 types.LegacyParameters{KeyConditions: true},
		ScanIndexForward:       true,
	}

	_, err = table.SearchData(query)
	require.EqualError(t, err, keyConditions)

	withLimit := query
	withLimit.LimitSet = true
	_, err = table.SearchData(withLimit)
	require.ErrorContains(t, err, "Limit must be greater than or equal to 1")

	withIndex := query
	withIndex.Index = "nope"
	_, err = table.SearchData(withIndex)
	require.ErrorContains(t, err, "The table does not have the specified index: nope")

	scan := QueryInput{
		Index:                     PrimaryIndexName,
		Scan:                      true,
		FilterExpression:          "((",
		Legacy:                    types.LegacyParameters{ScanFilter: true},
		ScanIndexForward:          true,
		ExpressionAttributeValues: map[string]*types.Item{":a": {N: new("abc")}},
	}

	_, err = table.SearchData(scan)
	require.EqualError(t, err, scanFilter)

	scanLimit := scan
	scanLimit.LimitSet = true
	_, err = table.SearchData(scanLimit)
	require.EqualError(t, err, scanFilter)
}

// A Query or Scan has no ConditionExpression: its ConditionalOperator joins the filter, so the
// message names FilterExpression (#156).
func TestSearchNamesFilterExpressionForConditionalOperator(t *testing.T) {
	table, err := createPokemonTable()
	require.NoError(t, err)

	const want = "ValidationException: minidyn does not support the legacy parameter ConditionalOperator; use FilterExpression"

	_, err = table.SearchData(QueryInput{Index: PrimaryIndexName, Scan: true, ScanIndexForward: true, Legacy: types.LegacyParameters{ConditionalOperator: true}})
	require.EqualError(t, err, want)

	_, err = table.SearchData(QueryInput{Index: PrimaryIndexName, ScanIndexForward: true, Legacy: types.LegacyParameters{ConditionalOperator: true}})
	require.EqualError(t, err, want)
}
