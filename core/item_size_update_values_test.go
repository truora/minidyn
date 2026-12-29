package core

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// Before it looks at the item, UpdateItem adds up the target names and the values of the SET and ADD
// actions and rejects the update when the sum is over 409600 bytes by itself (#343). The texts and
// the rules are DynamoDB Local's, as probed; see e2e/parity_item_size_update_values_test.go.
func TestUpdateOperandsSizeLimit(t *testing.T) {
	long := strings.Repeat("a", 60000)
	list := func(n int) *types.Item { return &types.Item{L: []*types.Item{sizedS(n)}} }
	set := func(n int) *types.Item { return &types.Item{SS: []*string{new(strings.Repeat("a", n))}} }
	two := func(a, b *types.Item) map[string]*types.Item { return map[string]*types.Item{":v": a, ":w": b} }
	one := func(v *types.Item) map[string]*types.Item { return map[string]*types.Item{":v": v} }

	tests := []struct {
		name   string
		expr   string
		values map[string]*types.Item
		names  map[string]string
		over   bool
	}{
		{"a string at the limit", "SET n = :v", one(sizedS(maxItemBytes - 1)), nil, false},
		{"a string over the limit", "SET n = :v", one(sizedS(maxItemBytes)), nil, true},
		{"a binary", "SET n = :v", one(sizedB(maxItemBytes)), nil, true},
		{"a string set", "SET n = :v", one(set(maxItemBytes)), nil, true},
		{"a list adds 4 bytes", "SET n = :v", one(list(maxItemBytes - 5)), nil, false},
		{"a list over by one", "SET n = :v", one(list(maxItemBytes - 4)), nil, true},
		{"ADD", "ADD n :v", one(set(maxItemBytes)), nil, true},
		{"ADD at the limit", "ADD n :v", one(set(maxItemBytes - 1)), nil, false},
		{"an alias counts its value", "SET #n = :v", one(sizedS(maxItemBytes - 60000 + 1)), map[string]string{"#n": long}, true},
		{"an alias at the limit", "SET #n = :v", one(sizedS(maxItemBytes - 60000)), map[string]string{"#n": long}, false},
		{"a multi-byte name counts bytes", "SET #n = :v", one(sizedS(maxItemBytes - 5)), map[string]string{"#n": "€€"}, true},
		{"each name of a path", "SET a.b.c = :v", one(sizedS(maxItemBytes - 2)), nil, true},
		{"the names of a path at the limit", "SET a.b.c = :v", one(sizedS(maxItemBytes - 3)), nil, false},
		{"a list index counts nothing", "SET x[10].y = :v", one(sizedS(maxItemBytes - 2)), nil, false},
		{"the actions add up", "SET a = :v, b = :w", two(sizedS(204799), sizedS(204800)), nil, true},
		{"the actions at the limit", "SET a = :v, b = :w", two(sizedS(204799), sizedS(204799)), nil, false},
		{"a value counts each time it is used", "SET a = :v, b = :v", one(sizedS(204800)), nil, true},
		{"SET and ADD add up", "SET a = :v ADD b :w", two(sizedS(204799), set(204800)), nil, true},
		{"if_not_exists counts its value, not its path", "SET a = if_not_exists(b, :v)", one(sizedS(maxItemBytes - 1)), nil, false},
		{"if_not_exists over", "SET a = if_not_exists(b, :v)", one(sizedS(maxItemBytes)), nil, true},
		{"list_append counts both lists", "SET a = list_append(:v, :w)", two(list(204796), list(204796)), nil, true},
		{"REMOVE counts nothing", "REMOVE #n", nil, map[string]string{"#n": strings.Repeat("a", 65535)}, false},
		{"DELETE counts nothing", "DELETE n :v", one(set(maxItemBytes)), nil, false},
		{"DELETE leaves SET at the limit", "SET a = :v DELETE b :w", two(sizedS(maxItemBytes-1), set(250000)), nil, false},
		{"null and boolean are 1 byte", "SET a = :v, b = :w", two(&types.Item{NULL: new(true)}, &types.Item{BOOL: new(true)}), nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)

			_, err := table.Update(&types.UpdateItemInput{
				Key:                       map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}},
				UpdateExpression:          tt.expr,
				ConditionExpression:       new("attribute_exists(zzz)"),
				ExpressionAttributeNames:  tt.names,
				ExpressionAttributeValues: tt.values,
			})
			require.Error(t, err)

			if !tt.over {
				require.NotContains(t, err.Error(), updateItemSizeMsg)
				require.Equal(t, "ConditionalCheckFailedException", errorCode(err))

				return
			}

			requireValidationException(t, err, updateItemSizeMsg)
			require.Empty(t, CancellationCodeOf(err), "it is an error of the whole request")
			require.Equal(t, updateItemSizeMsg, CancellationReasonMessage(err))
		})
	}
}

func errorCode(err error) string {
	typed, ok := errors.AsType[types.Error](err)
	if !ok {
		return ""
	}

	return typed.Code()
}

// It comes after the update expression's own checks and before the condition, ReturnValuesOnConditionCheckFailure,
// the key attributes an update may not target, and the item.
func TestUpdateOperandsSizeOrder(t *testing.T) {
	over := map[string]*types.Item{":v": sizedS(maxItemBytes)}
	with := func(extra map[string]*types.Item) map[string]*types.Item {
		m := map[string]*types.Item{":v": sizedS(maxItemBytes)}
		for k, v := range extra {
			m[k] = v
		}

		return m
	}

	tests := []struct {
		name string
		mod  func(*types.UpdateItemInput)
		want string
	}{
		{"nothing else", func(*types.UpdateItemInput) {}, updateItemSizeMsg},
		{"a failing condition", func(in *types.UpdateItemInput) { in.ConditionExpression = new("attribute_exists(zzz)") }, updateItemSizeMsg},
		{"a condition with a syntax error", func(in *types.UpdateItemInput) { in.ConditionExpression = new("a b") }, updateItemSizeMsg},
		{"an undefined value in the condition", func(in *types.UpdateItemInput) { in.ConditionExpression = new("n = :u") }, updateItemSizeMsg},
		{"an undeclared name in the condition", func(in *types.UpdateItemInput) { in.ConditionExpression = new("#z = :v") }, updateItemSizeMsg},
		{"a nested key path in the condition", func(in *types.UpdateItemInput) { in.ConditionExpression = new("id.x = :v") }, updateItemSizeMsg},
		{"an invalid ReturnValuesOnConditionCheckFailure", func(in *types.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = new("X") }, "returnValuesOnConditionCheckFailure"},
		{"a target on the key", func(in *types.UpdateItemInput) { in.UpdateExpression = "SET id = :v" }, updateItemSizeMsg},
		{"a nested target on the key", func(in *types.UpdateItemInput) { in.UpdateExpression = "SET n = :v, id.x = :v" }, updateItemSizeMsg},

		{"a syntax error", func(in *types.UpdateItemInput) { in.UpdateExpression = "SET n = :v :v" }, "Syntax error"},
		{"an undefined value", func(in *types.UpdateItemInput) { in.UpdateExpression = "SET n = :v, x = :u" }, "attribute value used in expression is not defined"},
		{"an undeclared name", func(in *types.UpdateItemInput) { in.UpdateExpression = "SET n = :v, #a = :v" }, "attribute name used in the document path is not defined"},
		{"a function with the wrong operands", func(in *types.UpdateItemInput) { in.UpdateExpression = "SET n = :v, x = if_not_exists(a)" }, "Incorrect number of operands"},
		{"a number that is not one", func(in *types.UpdateItemInput) {
			in.ExpressionAttributeValues = with(map[string]*types.Item{":x": {N: new("abc")}})
		}, "The parameter cannot be converted to a numeric value: abc"},
		{"a duplicate set member", func(in *types.UpdateItemInput) {
			in.ExpressionAttributeValues = with(map[string]*types.Item{":x": {SS: []*string{new("a"), new("a")}}})
		}, "contains duplicates"},
		{"a map over the limit by itself", func(in *types.UpdateItemInput) {
			in.ExpressionAttributeValues = map[string]*types.Item{":v": {M: map[string]*types.Item{"k": sizedS(maxItemBytes)}}}
		}, "ExpressionAttributeValues contains invalid value: Item size has exceeded the maximum allowed size for key :v"},
		{"an empty alias", func(in *types.UpdateItemInput) {
			in.UpdateExpression, in.ExpressionAttributeNames = "SET #n = :v", map[string]string{"#n": ""}
		}, namesPrefix + emptyNameMsg},
		{"a long alias", func(in *types.UpdateItemInput) {
			in.UpdateExpression, in.ExpressionAttributeNames = "SET #n = :v", map[string]string{"#n": strings.Repeat("a", 65536)}
		}, namesPrefix + nameTooLargeMsg},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := ikTable(t)
			in := &types.UpdateItemInput{
				Key:                       map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}},
				UpdateExpression:          "SET n = :v",
				ExpressionAttributeValues: over,
			}
			tt.mod(in)

			_, err := table.Update(in)
			requireValidationException(t, err, tt.want)
		})
	}
}

// In a TransactWriteItems an update over the limit by itself fails the whole request, not the item,
// in the order of the items.
func TestValidateWriteValuesUpdateOperandsSize(t *testing.T) {
	update := func(expr string, values map[string]*types.Item) WriteValues {
		return WriteValues{
			Operations: 1, Update: true, UpdateExpression: expr, Expression: values, Expressions: []string{expr, ""},
			Item: map[string]*types.Item{"id": {S: new("a")}, "name": {S: new("n")}},
		}
	}
	over := update("SET n = :v", map[string]*types.Item{":v": sizedS(maxItemBytes)})
	atLimit := update("SET n = :v", map[string]*types.Item{":v": sizedS(maxItemBytes - 1)})
	badNumber := WriteValues{Operations: 1, Put: true, Item: map[string]*types.Item{"x": {N: new("abc")}}}

	require.NoError(t, ValidateWriteValues([]WriteValues{atLimit}))

	err := ValidateWriteValues([]WriteValues{over})
	requireValidationException(t, err, updateItemSizeMsg)
	require.Empty(t, CancellationCodeOf(err))

	requireValidationException(t, ValidateWriteValues([]WriteValues{over, badNumber}), updateItemSizeMsg)
	requireValidationException(t, ValidateWriteValues([]WriteValues{badNumber, over}), "The parameter cannot be converted to a numeric value: abc")
	requireValidationException(t, ValidateWriteValues([]WriteValues{over, {}}), updateItemSizeMsg)
	requireValidationException(t, ValidateWriteValues([]WriteValues{{}, over}), "TransactWriteRequest should contain Delete or Put or Update request")

	// an update that does not parse is reported by its own check later, not sized
	require.NoError(t, ValidateWriteValues([]WriteValues{update("SET n = :v :v", map[string]*types.Item{":v": sizedS(maxItemBytes)})}))

	// the names of an operation come before its update operands
	named := over
	named.Names = map[string]string{"#n": ""}
	requireValidationException(t, ValidateWriteValues([]WriteValues{named}), namesPrefix+emptyNameMsg)
}
