package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// The checks of PutItem, DeleteItem and GetItem that the front ends ran before core live in core
// now (#243), in DynamoDB Local's order.

const (
	needsExpression = "ExpressionAttributeValues can only be specified when using expressions"
	missingKey      = "One of the required keys was not given a value"
	badModeText     = "Member must satisfy enum value set: [ALL_OLD, NONE]"
	unusedValueText = "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"
	unusedNameText  = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"
)

func TestValidateMapsNeedExpression(t *testing.T) {
	names := map[string]string{"#b": "b", "#a": "a"}
	values := map[string]*types.Item{":v": {S: new("x")}}

	require.NoError(t, validateMapsNeedExpression(0, nil, nil))
	require.NoError(t, validateMapsNeedExpression(0, names, values, "#a = :v"))
	// an expression that was sent as "" is an expression
	require.NoError(t, validateMapsNeedExpression(types.ConditionExpr, names, values, ""))

	// names are reported before values, with the keys in the detail
	requireAttrValidation(t, validateMapsNeedExpression(0, names, values, ""),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#a, #b}")
	requireAttrValidation(t, validateMapsNeedExpression(0, nil, values, ""),
		"ExpressionAttributeValues can only be specified when using expressions | keys: {:v}")
}

func TestValidatePlaceholderKeys(t *testing.T) {
	require.NoError(t, validatePlaceholderKeys(nil, nil))
	require.NoError(t, validatePlaceholderKeys(map[string]string{"#a": "a"}, map[string]*types.Item{":v": {S: new("x")}}))

	// names before values
	requireAttrValidation(t, validatePlaceholderKeys(map[string]string{"a": "a"}, map[string]*types.Item{"v": {S: new("x")}}),
		`ExpressionAttributeNames contains invalid key: Syntax error; key: "a"`)
	requireAttrValidation(t, validatePlaceholderKeys(nil, map[string]*types.Item{"v": {S: new("x")}}),
		`ExpressionAttributeValues contains invalid key: Syntax error; key: "v"`)
}

func TestValidateUnusedPlaceholders(t *testing.T) {
	names := map[string]string{"#z": "z", "#a": "a"}
	values := map[string]*types.Item{":y": {S: new("x")}, ":x": {S: new("x")}}

	require.NoError(t, validateUnusedPlaceholders(nil, nil, nil, nil))
	require.NoError(t, validateUnusedPlaceholders(names, values, []string{"#a = :x", "#z = :y"}, []string{"#a = :x", "#z = :y"}))

	// names before values, sorted, across all the expressions, with the keys as detail
	requireAttrValidation(t, validateUnusedPlaceholders(names, values, []string{"#a = :x"}, []string{"#a = :x"}),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#z} | keys: #z")
	requireAttrValidation(t, validateUnusedPlaceholders(nil, values, nil, []string{"a = b"}),
		"Value provided in ExpressionAttributeValues unused in expressions: keys: {:x, :y} | keys: :x, :y")

	// a placeholder is used when it is a token, not when its text is part of another
	requireAttrValidation(t, validateUnusedPlaceholders(map[string]string{"#a": "a", "#aa": "b"}, nil, []string{"#aa = :v"}, nil),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a} | keys: #a")
	requireAttrValidation(t, validateUnusedPlaceholders(nil, map[string]*types.Item{":v": {S: new("x")}, ":vv": {S: new("x")}}, nil, []string{"n = :vv"}),
		"Value provided in ExpressionAttributeValues unused in expressions: keys: {:v} | keys: :v")
}

func orderTable(t *testing.T) *Table {
	t.Helper()

	table, err := createPokemonTable()
	require.NoError(t, err)

	return table
}

// PutItem: ReturnValues, the maps sent with no condition, the key of the item, RVOCCF, the keys of
// the placeholders, the condition's own problems, then the names and values it does not use.
func TestPutItemValidationOrder(t *testing.T) {
	table := orderTable(t)
	item := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}

	noKey := map[string]*types.Item{"name": {S: new("Bulbasaur")}}
	unused := map[string]*types.Item{":u": {S: new("y")}}
	badMode := new("BOGUS")

	tests := []struct {
		name  string
		input types.PutItemInput
		want  string
	}{
		{"ValuesWithoutConditionBeforeKey", types.PutItemInput{Item: noKey, ExpressionAttributeValues: unused}, needsExpression},
		{"ValuesWithoutConditionBeforeMode", types.PutItemInput{Item: item, ExpressionAttributeValues: unused, ReturnValuesOnConditionCheckFailure: badMode}, needsExpression},
		{"KeyBeforeMode", types.PutItemInput{Item: noKey, ReturnValuesOnConditionCheckFailure: badMode}, missingKey},
		{"ModeBeforePlaceholderKey", types.PutItemInput{
			Item: item, ConditionExpression: new("name = :a"), ExpressionAttributeValues: map[string]*types.Item{"a": {S: new("x")}},
			ReturnValuesOnConditionCheckFailure: badMode,
		}, badModeText},
		{"KeyBeforePlaceholderKey", types.PutItemInput{
			Item: noKey, ConditionExpression: new("name = :a"), ExpressionAttributeValues: map[string]*types.Item{"a": {S: new("x")}},
		}, missingKey},
		{"SyntaxErrorBeforeUnusedValue", types.PutItemInput{Item: item, ConditionExpression: new("name = "), ExpressionAttributeValues: unused}, "Invalid ConditionExpression: Syntax error"},
		{"UnusedValue", types.PutItemInput{Item: item, ConditionExpression: new("attribute_not_exists(id)"), ExpressionAttributeValues: unused}, unusedValueText},
		{"UnusedName", types.PutItemInput{Item: item, ConditionExpression: new("attribute_not_exists(id)"), ExpressionAttributeNames: map[string]string{"#u": "u"}}, unusedNameText},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.input.TableName = &table.Name

			_, err := table.Put(&tt.input)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// DeleteItem: the maps sent with no condition, then RVOCCF, the key, the keys of the placeholders,
// the condition's own problems, then the names and values it does not use.
func TestDeleteItemValidationOrder(t *testing.T) {
	table := orderTable(t)
	key := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}
	noKey := map[string]*types.Item{"id": {S: new("001")}}
	unused := map[string]*types.Item{":u": {S: new("y")}}
	badMode := new("BOGUS")
	badKeyValues := map[string]*types.Item{"a": {S: new("x")}}

	tests := []struct {
		name  string
		input types.DeleteItemInput
		want  string
	}{
		{"ValuesWithoutConditionBeforeMode", types.DeleteItemInput{Key: key, ExpressionAttributeValues: unused, ReturnValuesOnConditionCheckFailure: badMode}, needsExpression},
		{"ModeBeforeKey", types.DeleteItemInput{Key: noKey, ReturnValuesOnConditionCheckFailure: badMode}, "Member must satisfy enum value set: [ALL_OLD, NONE]"},
		{"KeyBeforePlaceholderKey", types.DeleteItemInput{Key: noKey, ConditionExpression: new("name = :a"), ExpressionAttributeValues: badKeyValues}, "The number of conditions on the keys is invalid"},
		{"PlaceholderKey", types.DeleteItemInput{Key: key, ConditionExpression: new("name = :a"), ExpressionAttributeValues: badKeyValues}, `ExpressionAttributeValues contains invalid key: Syntax error; key: "a"`},
		{"SyntaxErrorBeforeUnusedValue", types.DeleteItemInput{Key: key, ConditionExpression: new("name = "), ExpressionAttributeValues: unused}, "Invalid ConditionExpression: Syntax error"},
		{"UnusedName", types.DeleteItemInput{Key: key, ConditionExpression: new("attribute_exists(id)"), ExpressionAttributeNames: map[string]*string{"#u": new("u")}}, unusedNameText},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.input.TableName = &table.Name

			_, err := table.Delete(&tt.input)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// GetItem: the maps of the request, the projection's own problems, the names it does not use, then
// the key.
func TestGetItemValidationOrder(t *testing.T) {
	table := orderTable(t)
	badKey := map[string]*types.Item{"id": {S: new("001")}}

	_, err := table.GetItem(badKey, nil, map[string]string{"#u": "u"})
	require.ErrorContains(t, err, "ExpressionAttributeNames can only be specified when using expressions")

	_, err = table.GetItem(badKey, new("#a"), map[string]string{"a": "a"})
	require.ErrorContains(t, err, `ExpressionAttributeNames contains invalid key: Syntax error; key: "a"`)

	_, err = table.GetItem(badKey, new("a,"), map[string]string{"#u": "u"})
	require.ErrorContains(t, err, "Invalid ProjectionExpression: Syntax error")

	_, err = table.GetItem(badKey, new("name"), map[string]string{"#u": "u"})
	require.ErrorContains(t, err, "Invalid ProjectionExpression: Attribute name is a reserved keyword")

	_, err = table.GetItem(badKey, new("#n"), map[string]string{"#n": "n", "#u": "u"})
	require.ErrorContains(t, err, "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}")

	_, err = table.GetItem(badKey, new("#n"), map[string]string{"#n": "n"})
	require.ErrorContains(t, err, "The number of conditions on the keys is invalid")

	require.NoError(t, ValidateReadNamesNeedProjection(new("#n"), map[string]string{"#n": "n"}))
	require.Error(t, ValidateReadNamesNeedProjection(nil, map[string]string{"#n": "n"}))
	require.NoError(t, ValidateReadNamesNeedProjection(new(""), map[string]string{"#n": "n"}))
	require.True(t, strings.Contains(ValidateReadNamesNeedProjection(nil, map[string]string{"#n": "n"}).Error(), "can only be specified"))
}
