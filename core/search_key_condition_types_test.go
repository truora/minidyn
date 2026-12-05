package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func TestSearchData_keyConditionValueTypes(t *testing.T) {
	table := createKeyConditionTable(t)
	aliases := map[string]string{"#n": "name"}

	cases := []struct {
		name   string
		expr   string
		values map[string]*types.Item
		bad    bool
	}{
		{"matching", "id = :a AND #n = :b", map[string]*types.Item{":a": {S: new("a")}, ":b": {S: new("b")}}, false},
		{"missing placeholder", "id = :a", map[string]*types.Item{}, false},
		{"hash number", "id = :a", map[string]*types.Item{":a": {N: new("1")}}, true},
		{"range number", "id = :a AND #n > :b", map[string]*types.Item{":a": {S: new("a")}, ":b": {N: new("1")}}, true},
		{"between number", "id = :a AND #n BETWEEN :b AND :c", map[string]*types.Item{":a": {S: new("a")}, ":b": {N: new("1")}, ":c": {N: new("2")}}, true},
		{"begins_with binary", "id = :a AND begins_with(#n, :b)", map[string]*types.Item{":a": {S: new("a")}, ":b": {B: []byte("b")}}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := table.SearchData(onlyUsedPlaceholders(QueryInput{
				KeyConditionExpression:    tc.expr,
				Aliases:                   aliases,
				ExpressionAttributeValues: tc.values,
				ScanIndexForward:          true,
			}))

			if tc.bad {
				require.ErrorContains(t, err, "One or more parameter values were invalid: Condition parameter type does not match schema type")

				return
			}

			// A missing placeholder is reported by the evaluation, not by this check.
			if tc.name == "matching" {
				require.NoError(t, err)
			}
		})
	}
}

// A comparison, a BETWEEN or a begins_with of a key condition that takes an operand of another
// type than a String, a Number or a Binary (a begins_with only a String or a Binary) is an operand
// type error of the KeyConditionExpression, not a type mismatch with the key schema (#367). It
// comes before everything else DynamoDB looks at in the key condition, and before the placeholders
// nothing uses, but after the values themselves and the placeholders with no value.
func TestSearchData_keyConditionOperandTypes(t *testing.T) {
	table := createKeyConditionTable(t)
	set := &types.Item{SS: []*string{new("a")}}
	operandError := func(op, typ string) string {
		return "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: " + op + ", operand type: " + typ
	}
	const mismatch = "Condition parameter type does not match schema type"

	cases := []struct {
		name   string
		expr   string
		index  string
		values map[string]*types.Item
		want   string
	}{
		{"range key >", "id = :a AND #n > :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": set}, operandError(">", "SS")},
		{"range key <", "id = :a AND #n < :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {NS: []*string{new("1")}}}, operandError("<", "NS")},
		{"range key >=", "id = :a AND #n >= :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {L: []*types.Item{}}}, operandError(">=", "L")},
		{"range key <=", "id = :a AND #n <= :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {M: map[string]*types.Item{}}}, operandError("<=", "M")},
		{"range key BETWEEN", "id = :a AND #n BETWEEN :s AND :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {BOOL: new(true)}}, operandError("BETWEEN", "BOOL")},
		{"range key begins_with", "id = :a AND begins_with(#n, :s)", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {NULL: new(true)}}, operandError("begins_with", "NULL")},
		{"begins_with number", "id = :a AND begins_with(#n, :s)", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {N: new("1")}}, operandError("begins_with", "N")},
		{"hash key >", "id > :a", "", map[string]*types.Item{":a": set}, operandError(">", "SS")},
		{"hash key begins_with", "begins_with(id, :a)", "", map[string]*types.Item{":a": set}, operandError("begins_with", "SS")},
		{"index range key", "#t = :a AND #r > :s", "by-type", map[string]*types.Item{":a": {S: new("a")}, ":s": set}, operandError(">", "SS")},
		{"attribute that is not a key", "id = :a AND foo > :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": set}, operandError(">", "SS")},

		{"before the shape", "id > :a AND #n > :b", "", map[string]*types.Item{":a": {S: new("a")}, ":b": set}, operandError(">", "SS")},
		{"before one condition per key", "id = :a AND #n > :s AND #n < :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": set}, operandError(">", "SS")},
		{"before the hash key type", "id = :a AND #n > :s", "", map[string]*types.Item{":a": {N: new("1")}, ":s": set}, operandError(">", "SS")},
		{"before an empty hash key", "id = :a AND #n > :s", "", map[string]*types.Item{":a": {S: new("")}, ":s": set}, operandError(">", "SS")},
		{"before the bounds of a BETWEEN", "id = :a AND #n BETWEEN :s AND :b", "", map[string]*types.Item{":a": {S: new("a")}, ":s": set, ":b": {N: new("1")}}, operandError("BETWEEN", "SS")},
		{"the first operand of the text", "id > :a AND #n > :s", "", map[string]*types.Item{":a": {NS: []*string{new("1")}}, ":s": set}, operandError(">", "NS")},
		{"a begins_with of size() before a later set", "begins_with(#n, size(x)) AND id > :a", "", map[string]*types.Item{":a": set}, operandError("begins_with", "N")},
		{"an equality of a set is a type mismatch", "id = :a", "", map[string]*types.Item{":a": set}, mismatch},
		{"a scalar of another type is a type mismatch", "id = :a AND #n > :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {N: new("1")}}, mismatch},
		{"a binary for begins_with is a type mismatch", "id = :a AND begins_with(#n, :s)", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {B: []byte("a")}}, mismatch},
		{"a set with a duplicate comes first", "id = :a AND #n > :s", "", map[string]*types.Item{":a": {S: new("a")}, ":s": {SS: []*string{new("a"), new("a")}}}, "contains duplicates"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := table.SearchData(onlyUsedPlaceholders(QueryInput{
				Index:                     tc.index,
				KeyConditionExpression:    tc.expr,
				Aliases:                   map[string]string{"#n": "name", "#t": "type", "#r": "rank"},
				ExpressionAttributeValues: tc.values,
				ScanIndexForward:          true,
			}))

			require.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("before the placeholders nothing uses", func(t *testing.T) {
		_, err := table.SearchData(QueryInput{
			KeyConditionExpression:    "id = :a AND #n > :s",
			Aliases:                   map[string]string{"#n": "name", "#unused": "x"},
			ExpressionAttributeValues: map[string]*types.Item{":a": {S: new("a")}, ":s": set, ":unused": {S: new("a")}},
			ScanIndexForward:          true,
		})

		require.ErrorContains(t, err, operandError(">", "SS"))
	})

	t.Run("a placeholder with no value comes first", func(t *testing.T) {
		_, err := table.SearchData(QueryInput{
			KeyConditionExpression:    "id = :a AND #n BETWEEN :s AND :missing",
			Aliases:                   map[string]string{"#n": "name"},
			ExpressionAttributeValues: map[string]*types.Item{":a": {S: new("a")}, ":s": set},
			ScanIndexForward:          true,
		})

		require.ErrorContains(t, err, "An expression attribute value used in expression is not defined; attribute value: :missing")
	})

	t.Run("a begins_with of size() before the placeholders nothing uses", func(t *testing.T) {
		_, err := table.SearchData(QueryInput{
			KeyConditionExpression:    "id = :a AND begins_with(#n, size(#n))",
			Aliases:                   map[string]string{"#n": "name"},
			ExpressionAttributeValues: map[string]*types.Item{":a": {S: new("a")}, ":unused": {S: new("a")}},
			ScanIndexForward:          true,
		})

		require.ErrorContains(t, err, operandError("begins_with", "N"))
	})
}
