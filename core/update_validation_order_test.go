package core

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// UpdateItem checks its request in DynamoDB Local's order (#243): ReturnValues, the maps sent with
// no expression, the key, the keys of the placeholders, the numbers and sizes, the update's own
// problems, then the condition's, the names and values no expression uses, and RVOCCF last.
func TestUpdateItemValidationOrder(t *testing.T) {
	const badNumberText = "A value provided cannot be converted into a number for key :v"

	table := orderTable(t)
	key := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}
	noKey := map[string]*types.Item{"id": {S: new("001")}}
	value := map[string]*types.Item{":v": {S: new("x")}}
	unused := map[string]*types.Item{":v": {S: new("x")}, ":u": {S: new("y")}}
	badMode := new("BOGUS")
	badNumber := map[string]*types.Item{":v": {N: new("abc")}}
	unusedName := map[string]string{"#u": "u"}

	tests := []struct {
		name  string
		input types.UpdateItemInput
		want  string
	}{
		{"ReturnValuesBeforeMaps", types.UpdateItemInput{Key: key, ExpressionAttributeValues: unused, ReturnValues: badMode}, "Return values set to invalid value"},
		{"MapsWithoutExpressionBeforeKey", types.UpdateItemInput{Key: noKey, ExpressionAttributeValues: unused}, needsExpression},
		{"KeyBeforePlaceholderKey", types.UpdateItemInput{
			Key: noKey, UpdateExpression: "SET #a = :v", ExpressionAttributeNames: map[string]string{"a": "a"}, ExpressionAttributeValues: value,
		}, "The number of conditions on the keys is invalid"},
		{"PlaceholderKeyBeforeNumber", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET n = :v", ExpressionAttributeValues: map[string]*types.Item{":v": {N: new("abc")}, "a": {S: new("x")}},
		}, `ExpressionAttributeValues contains invalid key: Syntax error; key: "a"`},
		{"NumberBeforeUnused", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET n = :w", ExpressionAttributeValues: map[string]*types.Item{":w": {S: new("x")}, ":v": {N: new("abc")}},
		}, badNumberText},
		{"NumberBeforeMode", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET n = :v", ExpressionAttributeValues: badNumber, ReturnValuesOnConditionCheckFailure: badMode,
		}, badNumberText},
		{"SyntaxBeforeUnused", types.UpdateItemInput{Key: key, UpdateExpression: "SET", ExpressionAttributeValues: value}, "Invalid UpdateExpression: Syntax error"},
		{"StaticBeforeUnused", types.UpdateItemInput{Key: key, UpdateExpression: "SET a = foo(b)", ExpressionAttributeValues: unused}, "Invalid UpdateExpression"},
		{"OverlapBeforeUnusedName", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v, a = :v", ExpressionAttributeNames: unusedName, ExpressionAttributeValues: value,
		}, "Two document paths overlap"},
		{"OverlapBeforeMode", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v, a = :v", ExpressionAttributeValues: value, ReturnValuesOnConditionCheckFailure: badMode,
		}, "Two document paths overlap"},
		{"RedundantParenthesesBeforeUnused", types.UpdateItemInput{Key: key, UpdateExpression: "SET a = ((:v))", ExpressionAttributeValues: unused}, "redundant parentheses"},
		{"OperandBeforeUnused", types.UpdateItemInput{Key: key, UpdateExpression: "SET a = :v + :v", ExpressionAttributeValues: unused}, "Incorrect operand type"},
		{"TwoClausesBeforeUnusedName", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v SET b = :v", ExpressionAttributeNames: unusedName, ExpressionAttributeValues: value,
		}, `The "SET" section can only be used once`},
		{"ConditionSyntaxBeforeUnused", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ConditionExpression: new("n = "), ExpressionAttributeValues: unused,
		}, "Invalid ConditionExpression: Syntax error"},
		{"UnusedValueBeforeMode", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ExpressionAttributeValues: unused, ReturnValuesOnConditionCheckFailure: badMode,
		}, unusedValueText},
		{"UnusedNameBeforeMode", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ExpressionAttributeNames: unusedName, ExpressionAttributeValues: value, ReturnValuesOnConditionCheckFailure: badMode,
		}, unusedNameText},
		{"UnusedNameBeforeValue", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ExpressionAttributeNames: unusedName, ExpressionAttributeValues: unused,
		}, unusedNameText},
		{"UnusedBeforeTargetOnKey", types.UpdateItemInput{Key: key, UpdateExpression: "SET id = :v", ExpressionAttributeValues: unused}, unusedValueText},
		{"ModeBeforeTargetOnKey", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET id = :v", ExpressionAttributeValues: value, ReturnValuesOnConditionCheckFailure: badMode,
		}, badModeText},
		{"ConditionNestedKeyBeforeMode", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ConditionExpression: new("id.x = :v"), ExpressionAttributeValues: value,
			ReturnValuesOnConditionCheckFailure: badMode,
		}, "Key attributes must be scalars"},
		{"SubstringValueIsUnused", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :vv", ExpressionAttributeValues: map[string]*types.Item{":v": {S: new("x")}, ":vv": {S: new("y")}},
		}, "Value provided in ExpressionAttributeValues unused in expressions: keys: {:v}"},
		{"Mode", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ExpressionAttributeValues: value, ReturnValuesOnConditionCheckFailure: badMode,
		}, badModeText},
		{"ModeBeforeCapacity", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ExpressionAttributeValues: value, ReturnValuesOnConditionCheckFailure: badMode, ReturnConsumedCapacity: badMode,
		}, badModeText},
		{"UnusedBeforeCapacity", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ExpressionAttributeValues: unused, ReturnConsumedCapacity: badMode,
		}, unusedValueText},
		{"KeyBeforeCapacity", types.UpdateItemInput{
			Key: noKey, UpdateExpression: "SET a = :v", ExpressionAttributeValues: value, ReturnConsumedCapacity: badMode,
		}, "The number of conditions on the keys is invalid"},
		{"Capacity", types.UpdateItemInput{
			Key: key, UpdateExpression: "SET a = :v", ExpressionAttributeValues: value, ReturnConsumedCapacity: badMode,
		}, "'BOGUS' at 'returnConsumedCapacity'"},
		// the maps sent with no expression, then a legacy parameter next to an expression, then the key
		{"MapsWithoutExpressionBeforeLegacy", types.UpdateItemInput{
			Key: key, Legacy: types.LegacyParameters{AttributeUpdates: true}, ExpressionAttributeValues: value,
		}, needsExpression},
		{"LegacyNextToExpression", types.UpdateItemInput{
			Key: noKey, Legacy: types.LegacyParameters{AttributeUpdates: true}, UpdateExpression: "REMOVE a",
		}, "Can not use both expression and non-expression parameters in the same request: " +
			"Non-expression parameters: {AttributeUpdates} Expression parameters: {UpdateExpression}"},
		{"LegacyAloneBeforeKey", types.UpdateItemInput{
			Key: noKey, Legacy: types.LegacyParameters{AttributeUpdates: true},
		}, "minidyn does not support the legacy parameter AttributeUpdates; use UpdateExpression"},
		{"LegacyBeforeEmptyNames", types.UpdateItemInput{
			Key: key, Legacy: types.LegacyParameters{Expected: true}, UpdateExpression: "REMOVE a", ExpressionAttributeNames: map[string]string{},
		}, "Non-expression parameters: {Expected} Expression parameters: {UpdateExpression}"},
		{"KeyBeforeEmptyNames", types.UpdateItemInput{
			Key: noKey, UpdateExpression: "REMOVE a", ExpressionAttributeNames: map[string]string{},
		}, "The number of conditions on the keys is invalid"},
		{"EmptyNames", types.UpdateItemInput{
			Key: key, UpdateExpression: "REMOVE a", ExpressionAttributeNames: map[string]string{},
		}, "ExpressionAttributeNames must not be empty"},
		{"EmptyValues", types.UpdateItemInput{
			Key: key, UpdateExpression: "REMOVE a", ExpressionAttributeValues: map[string]*types.Item{},
		}, "ExpressionAttributeValues must not be empty"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.input.TableName = &table.Name

			_, err := table.Update(&tt.input)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// usedOnly returns the names and values that one of the expressions uses. A test that shares one
// set of placeholders between several expressions passes it through here, as DynamoDB rejects a
// request that declares a placeholder no expression uses (#243).
func usedOnly(names map[string]string, values map[string]*types.Item, exprs ...string) (map[string]string, map[string]*types.Item) {
	unusedNames, unusedValues := interpreter.UnusedPlaceholders(names, values, exprs, exprs)

	usedNames := make(map[string]string, len(names))

	for k, v := range names {
		if !slices.Contains(unusedNames, k) {
			usedNames[k] = v
		}
	}

	usedValues := make(map[string]*types.Item, len(values))

	for k, v := range values {
		if !slices.Contains(unusedValues, k) {
			usedValues[k] = v
		}
	}

	if len(usedNames) == 0 {
		usedNames = nil
	}

	if len(usedValues) == 0 {
		usedValues = nil
	}

	return usedNames, usedValues
}

// A name or a value that an expression uses is not reported, and a valid update still runs.
func TestUpdateItemUsedPlaceholders(t *testing.T) {
	table := orderTable(t)

	_, err := table.Update(&types.UpdateItemInput{
		TableName:                 &table.Name,
		Key:                       map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}},
		UpdateExpression:          "SET #a = :v",
		ConditionExpression:       new("attribute_not_exists(#c)"),
		ExpressionAttributeNames:  map[string]string{"#a": "a", "#c": "c"},
		ExpressionAttributeValues: map[string]*types.Item{":v": {S: new("x")}},
	})
	require.NoError(t, err)
}
