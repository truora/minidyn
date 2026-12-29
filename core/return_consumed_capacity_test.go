package core

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

func TestValidateReturnConsumedCapacity(t *testing.T) {
	require.NoError(t, ValidateReturnConsumedCapacity(nil))

	for _, ok := range []string{"", "NONE", "TOTAL", "INDEXES"} {
		require.NoError(t, ValidateReturnConsumedCapacity(&ok))
	}

	for _, bad := range []string{"total", "FOO"} {
		require.ErrorContains(t, ValidateReturnConsumedCapacity(&bad),
			"Value '"+bad+"' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]")
	}
}

// PutItem and DeleteItem reject an invalid mode, which Local never checks, only after the condition's
// own problems, the names and values it does not use, and the condition itself, right before the
// write (#243).
func TestPutAndDeleteReturnConsumedCapacityIsTheLastCheck(t *testing.T) {
	table := orderTable(t)
	item := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}
	key := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}
	unused := map[string]*types.Item{":u": {S: new("y")}}
	badMode := new("FOO")

	_, err := table.Put(&types.PutItemInput{
		TableName: &table.Name, Item: item, ConditionExpression: new("attribute_not_exists(id)"),
		ExpressionAttributeValues: unused, ReturnConsumedCapacity: badMode,
	})
	require.ErrorContains(t, err, unusedValueText)

	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: item, ConditionExpression: new("n = "), ReturnConsumedCapacity: badMode})
	require.ErrorContains(t, err, "Invalid ConditionExpression: Syntax error")

	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: item, ReturnConsumedCapacity: badMode})
	require.ErrorContains(t, err, "'FOO' at 'returnConsumedCapacity'")
	require.Empty(t, table.Data, "a rejected put writes nothing")

	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: item})
	require.NoError(t, err)

	_, err = table.Delete(&types.DeleteItemInput{
		TableName: &table.Name, Key: key, ConditionExpression: new("attribute_exists(id)"),
		ExpressionAttributeValues: unused, ReturnConsumedCapacity: badMode,
	})
	require.ErrorContains(t, err, unusedValueText)

	_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key, ReturnConsumedCapacity: badMode})
	require.ErrorContains(t, err, "'FOO' at 'returnConsumedCapacity'")
	require.Len(t, table.Data, 1, "a rejected delete removes nothing")
}

// DynamoDB Local does not report an invalid ReturnConsumedCapacity at all, so minidyn rejects it, as
// the docs say, only when nothing else in the request fails: a failing condition, or an update that
// fails when it is evaluated, is reported instead, and a rejected write leaves the item as it was.
func TestReturnConsumedCapacityIsRejectedRightBeforeTheWrite(t *testing.T) {
	table := orderTable(t)
	item := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}
	key := map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}}
	badMode := new("FOO")
	failing := new("attribute_not_exists(id)")

	_, err := table.Put(&types.PutItemInput{TableName: &table.Name, Item: item})
	require.NoError(t, err)

	_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: item, ConditionExpression: failing, ReturnConsumedCapacity: badMode})
	require.ErrorContains(t, err, "The conditional request failed")

	_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key, ConditionExpression: failing, ReturnConsumedCapacity: badMode})
	require.ErrorContains(t, err, "The conditional request failed")

	_, err = table.Update(&types.UpdateItemInput{
		TableName: &table.Name, Key: key, UpdateExpression: "SET a = :v", ConditionExpression: failing,
		ExpressionAttributeValues: map[string]*types.Item{":v": {S: new("x")}}, ReturnConsumedCapacity: badMode,
	})
	require.ErrorContains(t, err, "The conditional request failed")

	// a runtime error of the update
	_, err = table.Update(&types.UpdateItemInput{
		TableName: &table.Name, Key: key, UpdateExpression: "SET a = b + :v",
		ExpressionAttributeValues: map[string]*types.Item{":v": {N: new("1")}}, ReturnConsumedCapacity: badMode,
	})
	require.ErrorContains(t, err, "The provided expression refers to an attribute that does not exist in the item")

	// nothing else fails: the value is rejected and the item is as it was
	_, err = table.Update(&types.UpdateItemInput{
		TableName: &table.Name, Key: key, UpdateExpression: "SET a = :v",
		ExpressionAttributeValues: map[string]*types.Item{":v": {S: new("x")}}, ReturnConsumedCapacity: badMode,
	})
	require.ErrorContains(t, err, "'FOO' at 'returnConsumedCapacity'")

	got, err := table.GetItem(key, nil, nil)
	require.NoError(t, err)
	require.Equal(t, item, got.Stored)

	_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key, ReturnConsumedCapacity: badMode})
	require.ErrorContains(t, err, "'FOO' at 'returnConsumedCapacity'")
	require.Len(t, table.Data, 1)

	// deleting an item that is not there is rejected too
	missing := map[string]*types.Item{"id": {S: new("002")}, "name": {S: new("Ivysaur")}}
	_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: missing, ReturnConsumedCapacity: badMode})
	require.ErrorContains(t, err, "'FOO' at 'returnConsumedCapacity'")
}

// The expressions of an item of a TransactWriteItems, then the names and values they do not use, are
// checked in the item's turn, ahead of the shape of the items after it (#243, #444). A problem of an
// expression is a marked error a front end reports after the ClientRequestToken lookup; an unused
// name or value is not, and comes before it (#470). An item with no expression is left
// to its own checks.
func TestValidateWriteValuesExpressionsInTheItemsTurn(t *testing.T) {
	check := WriteValues{
		Operations: 1, Names: map[string]string{"#u": "u"},
		Sized: LabeledWriteExpressions(nil, new("attribute_exists(pk)")),
	}
	err := ValidateWriteValues([]WriteValues{check, {}})
	require.ErrorContains(t, err, "Value provided in ExpressionAttributeNames unused in expressions")
	require.False(t, IsInItemTurn(err))

	unfinished := WriteValues{Operations: 1, Sized: LabeledWriteExpressions(nil, new("attribute_exists("))}
	err = ValidateWriteValues([]WriteValues{unfinished, {}})
	require.ErrorContains(t, err, "Invalid ConditionExpression: Syntax error")
	require.True(t, IsInItemTurn(err))

	// the wrapped error is the ValidationException itself, for a caller that unwraps it
	inner := errors.Unwrap(err)
	require.NotNil(t, inner)
	require.False(t, IsInItemTurn(inner))
	require.EqualError(t, err, inner.Error())

	// an item before it keeps its turn
	err = ValidateWriteValues([]WriteValues{{}, check})
	require.ErrorContains(t, err, msgTransactWriteNoOp)
	require.False(t, IsInItemTurn(err))

	update := WriteValues{
		Operations: 1, Names: map[string]string{"#u": "u"}, Expression: map[string]*types.Item{":v": {S: new("x")}},
		Sized: LabeledWriteExpressions(new("SET a = :v"), nil), Expressions: []string{"SET a = :v", ""},
	}
	require.False(t, IsInItemTurn(ValidateWriteValues([]WriteValues{update})))

	// a problem of the expression itself comes before the unused name of the same item, and before the
	// shape of the items after it
	syntax := WriteValues{
		Operations: 1, Names: map[string]string{"#u": "u"}, Sized: LabeledWriteExpressions(nil, new("id = ")),
	}
	err = ValidateWriteValues([]WriteValues{syntax, {}})
	require.ErrorContains(t, err, "Invalid ConditionExpression: Syntax error")
	require.True(t, IsInItemTurn(err))

	err = ValidateWriteValues([]WriteValues{check, syntax})
	require.ErrorContains(t, err, "unused in expressions")

	err = ValidateWriteValues([]WriteValues{{Operations: 1, Sized: LabeledWriteExpressions(nil, new("attribute_exists(pk)"))}, syntax})
	require.ErrorContains(t, err, "Invalid ConditionExpression: Syntax error")

	overlap := WriteValues{
		Operations: 1, Names: map[string]string{"#u": "u"}, Expression: map[string]*types.Item{":v": {S: new("x")}},
		Sized: LabeledWriteExpressions(new("SET a = :v, a.b = :v"), nil), Expressions: []string{"SET a = :v, a.b = :v", ""},
	}
	err = ValidateWriteValues([]WriteValues{overlap, {}})
	require.ErrorContains(t, err, "Two document paths overlap with each other")
	require.True(t, IsInItemTurn(err))

	// a name or a value an expression uses that is not declared is the expression's problem
	undefined := WriteValues{Operations: 1, Sized: LabeledWriteExpressions(nil, new("n = :x"))}
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{undefined}), ":x")

	// the text of a native matcher is not DynamoDB syntax
	native := WriteValues{Operations: 1, Sized: LabeledWriteExpressions(nil, new("id = "))}
	native.Sized[0].SkipSyntax = true
	require.NoError(t, ValidateWriteValues([]WriteValues{native}))

	require.NoError(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: LabeledWriteExpressions(nil, new("attribute_exists(pk)"))}}))
}

// A front end marks the expressions of a table's native matchers and updaters, and a missing table
// marks nothing.
func TestLabeledWriteExpressionsFor(t *testing.T) {
	update, condition := "SET a = :v", "id = :v"

	missing := LabeledWriteExpressionsFor(nil, &update, &condition)
	require.Len(t, missing, 2)
	require.False(t, missing[0].SkipSyntax)
	require.False(t, missing[1].SkipSyntax)

	table := orderTable(t)
	plain := LabeledWriteExpressionsFor(table, &update, &condition)
	require.False(t, plain[0].SkipSyntax)
	require.False(t, plain[1].SkipSyntax)

	// the texts of a native updater and a native matcher are Go functions, not DynamoDB syntax
	native := nativeOf(table)
	table.UseNativeInterpreter = true

	native.AddUpdater(table.Name, update, func(_, _ map[string]*types.Item) {})
	native.AddMatcher(table.Name, interpreter.ExpressionTypeConditional, condition, func(_, _ map[string]*types.Item) bool { return true })

	marked := LabeledWriteExpressionsFor(table, &update, &condition)
	require.True(t, marked[0].SkipSyntax)
	require.True(t, marked[1].SkipSyntax)
}

func TestValidateWriteLegacyParameters(t *testing.T) {
	update, none := "SET a = :v", ""

	require.NoError(t, validateWriteLegacyParameters(types.LegacyParameters{}, update, false, nil))

	// a legacy parameter alone is minidyn's rejection
	require.ErrorContains(t, validateWriteLegacyParameters(types.LegacyParameters{AttributeUpdates: true}, "", false, nil),
		"minidyn does not support the legacy parameter AttributeUpdates; use UpdateExpression")

	// an expression sent as "" is that expression's error, which comes first
	require.NoError(t, validateWriteLegacyParameters(types.LegacyParameters{Expected: true}, "", false, &none))
	require.NoError(t, validateWriteLegacyParameters(types.LegacyParameters{AttributeUpdates: true}, "", true, nil))

	// next to an expression it is Local's own error, the parameters as AttributeUpdates, Expected, ConditionalOperator
	const mixed = "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: "

	cond := "attribute_exists(id)"
	require.ErrorContains(t, validateWriteLegacyParameters(types.LegacyParameters{Expected: true, AttributeUpdates: true, ConditionalOperator: true}, update, false, &cond),
		mixed+"{AttributeUpdates, Expected, ConditionalOperator} Expression parameters: {UpdateExpression, ConditionExpression}")
	require.ErrorContains(t, validateWriteLegacyParameters(types.LegacyParameters{Expected: true}, "", false, &cond),
		mixed+"{Expected} Expression parameters: {ConditionExpression}")

	// the others stay minidyn's rejection
	require.ErrorContains(t, validateWriteLegacyParameters(types.LegacyParameters{KeyConditions: true}, update, false, nil),
		"minidyn does not support the legacy parameter KeyConditions")
}
