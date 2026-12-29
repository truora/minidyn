package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// A key of an item's ExpressionAttributeNames, then of its ExpressionAttributeValues, is checked
// right after the operation count and before the numbers, the sizes and the expressions of the
// item, as DynamoDB Local does (#140). An item with no expression is not checked here: its names
// and values are rejected for that, later.
func TestValidateWriteValues_placeholderKeysComeFirst(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	cond := func(e string) []interpreter.LabeledExpression {
		return []interpreter.LabeledExpression{{Label: "ConditionExpression", Expression: e}}
	}
	big := spaces("a = :v", 5000)
	badNumber := map[string]*types.Item{":v": {N: new("x")}}

	tests := []struct {
		name string
		ops  []WriteValues
		want string
	}{
		{"EmptyNameBeforeBigExpression", []WriteValues{{Operations: 1, Sized: cond(big), Names: map[string]string{"": "x"}}}, "ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key;"},
		{"LongNameBeforeBigNames", []WriteValues{{Operations: 1, Sized: cond("a = :v"), Names: bigNamesWith("#" + strings.Repeat("a", 255))}}, "key that is too long; size of key: 256"},
		{"SyntaxValueBeforeBigValues", []WriteValues{{Operations: 1, Sized: cond("a = :v"), Expression: map[string]*types.Item{":a-b": s("x"), ":v": s(strings.Repeat("x", 2*1024*1024))}}}, `ExpressionAttributeValues contains invalid key: Syntax error; key: ":a-b"`},
		{"EmptyValueBeforeNumber", []WriteValues{{Operations: 1, Sized: cond("a = :v"), Expression: map[string]*types.Item{"": s("x"), ":v": {N: new("x")}}}}, "ExpressionAttributeValues contains invalid key: The expression attribute map contains an empty key;"},
		{"NamesBeforeValues", []WriteValues{{Operations: 1, Sized: cond("a = :v"), Names: map[string]string{"": "x"}, Expression: map[string]*types.Item{"": s("x")}}}, "ExpressionAttributeNames contains invalid key"},
		{"NextItemKeyAfterThisItemNumber", []WriteValues{{Operations: 1, Sized: cond("a = :v"), Expression: badNumber}, {Operations: 1, Sized: cond("a = :v"), Names: map[string]string{"": "x"}}}, "cannot be converted to a numeric value"},
		{"ThisItemKeyBeforeNextItemNumber", []WriteValues{{Operations: 1, Sized: cond("a = :v"), Names: map[string]string{"": "x"}}, {Operations: 1, Sized: cond("a = :v"), Expression: badNumber}}, "empty key"},
		{"OperationCountBeforeKey", []WriteValues{{Operations: 0}, {Operations: 1, Sized: cond("a = :v"), Names: map[string]string{"": "x"}}}, "should contain Delete or Put or Update"},
		{"KeyBeforeNextOperationCount", []WriteValues{{Operations: 1, Sized: cond("a = :v"), Names: map[string]string{"": "x"}}, {Operations: 0}}, "empty key"},
		{"NoExpressionIsCheckedLater", []WriteValues{{Operations: 1, Names: map[string]string{"": "x"}}, {Operations: 1, Sized: cond("a = :v"), Expression: badNumber}}, "cannot be converted to a numeric value"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorContains(t, ValidateWriteValues(tt.ops), tt.want)
		})
	}
}

func bigNamesWith(key string) map[string]string {
	m := bigNames(33)
	m[key] = "x"

	return m
}

// The detail of a bad placeholder key has one shape everywhere (D2): the empty key as key: "",
// a key over 255 bytes as its size and the limit, a syntax error nothing, as its text has the key.
func TestPlaceholderKeyError_detail(t *testing.T) {
	tests := []struct {
		name   string
		isName bool
		key    string
		want   string
	}{
		{"EmptyName", true, "", `ValidationException: ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key; | key: ""`},
		{"EmptyValue", false, "", `ValidationException: ExpressionAttributeValues contains invalid key: The expression attribute map contains an empty key; | key: ""`},
		{"LongName", true, "#" + strings.Repeat("a", 255), "ValidationException: ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256 | size: 256; limit: 255"},
		{"LongValue", false, ":" + strings.Repeat("a", 299), "ValidationException: ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long; | size: 300; limit: 255"},
		{"SyntaxName", true, "#a-b", `ValidationException: ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.EqualError(t, placeholderKeyError(tt.isName, tt.key), tt.want)
		})
	}
}

// An item with no expression is skipped for its expression attributes: Local reports "can only be
// specified when using expressions" for them, later, ahead of their numbers and sizes. Its item
// or key is still checked.
func TestValidateWriteValues_noExpressionSkipsExpressionAttributes(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	bad := map[string]*types.Item{"n": {N: new("x")}}

	skipped := []WriteValues{
		{Operations: 1, Expression: map[string]*types.Item{":v": {N: new("x")}}},
		{Operations: 1, Expression: map[string]*types.Item{":v": s(strings.Repeat("x", 2*1024*1024))}},
		{Operations: 1, Names: map[string]string{"#a": strings.Repeat("a", 65536)}},
		{Operations: 1, Names: map[string]string{"#a": ""}},
		{Operations: 1, Names: bigNames(33)},
	}
	for _, op := range skipped {
		require.NoError(t, ValidateWriteValues([]WriteValues{op}))
	}

	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Names: map[string]string{"#a": "x"}, Item: bad}}), "cannot be converted to a numeric value")
}
