package core

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

func TestValidateEmptyAttributeMaps(t *testing.T) {
	tests := []struct {
		name         string
		namesEmpty   bool
		valuesEmpty  bool
		sent         bool
		wantContains string
	}{
		{name: "NothingSent"},
		{name: "EmptyMapsWithoutExpression", namesEmpty: true, valuesEmpty: true},
		{name: "ExpressionWithMaps", sent: true},
		{name: "EmptyNamesWithExpression", namesEmpty: true, valuesEmpty: true, sent: true, wantContains: "ExpressionAttributeNames must not be empty"},
		{name: "EmptyValuesWithExpression", valuesEmpty: true, sent: true, wantContains: "ExpressionAttributeValues must not be empty"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateEmptyAttributeMaps(tt.namesEmpty, tt.valuesEmpty, tt.sent)
			if tt.wantContains == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantContains)
		})
	}
}

func TestEmptyExpressionSets(t *testing.T) {
	empty, text := new(""), new("a = :v")

	require.Equal(t, types.KeyConditionExpr|types.ProjectionExpr, EmptySearchExpressions(empty, text, empty))
	require.Equal(t, types.FilterExpr, EmptySearchExpressions(nil, empty, nil))
	require.Equal(t, types.ExpressionSet(0), EmptySearchExpressions(text, text, nil))

	require.Equal(t, types.UpdateExpr|types.ConditionExpr, EmptyWriteExpressions(empty, empty))
	require.Equal(t, types.ConditionExpr, EmptyWriteExpressions(text, empty))
	require.Equal(t, types.ExpressionSet(0), EmptyWriteExpressions(nil, text))
}

func TestAnySent(t *testing.T) {
	empty := ""

	require.False(t, AnySent())
	require.False(t, AnySent(nil, nil))
	require.True(t, AnySent(nil, &empty))
	require.True(t, AnySent(new("a = :v")))
}

// A Query's Limit and the index come before the empty maps; a Scan has no Limit check. An
// expression sent as "" is not this check's: the search reads it at its syntax step.
func TestValidateSearchPresent(t *testing.T) {
	table := NewTable("orders")
	emptyNames := SearchPresent{NamesEmpty: true, Sent: true}

	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Limit: 0, LimitSet: true, NamesEmpty: true, Sent: true}), "limit")
	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Limit: 1, LimitSet: true, Index: "nope", NamesEmpty: true, Sent: true}), "nope")
	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Scan: true, Limit: 0, LimitSet: true, Index: "nope", NamesEmpty: true, Sent: true}), "nope")
	require.ErrorContains(t, table.ValidateSearchPresent(emptyNames), "ExpressionAttributeNames must not be empty")
	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Scan: true, Limit: 0, LimitSet: true, NamesEmpty: true, Sent: true}),
		"ExpressionAttributeNames must not be empty")
	require.NoError(t, table.ValidateSearchPresent(SearchPresent{NamesEmpty: true}))
	require.NoError(t, table.ValidateSearchPresent(SearchPresent{}))
}

func TestEmptyMap(t *testing.T) {
	require.False(t, EmptyMap[string](nil))
	require.True(t, EmptyMap(map[string]string{}))
	require.False(t, EmptyMap(map[string]string{"#a": "a"}))
}

// A transaction item that sends an empty map next to an expression is rejected with its operation
// count, ahead of its numbers and placeholders. An expression sent as "" is the item's own problem,
// reported in its turn after those (#336, #444).
func TestValidateWriteValuesEmptyMaps(t *testing.T) {
	empty := ""
	ok := LabeledWriteExpressions(nil, new("a = :v"))
	emptyCondition := LabeledWriteExpressions(nil, &empty)
	declared := map[string]*types.Item{":v": {S: new("x")}}

	require.NoError(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: ok, Expression: declared}}))
	require.NoError(t, ValidateWriteValues([]WriteValues{{Operations: 1, Names: map[string]string{}}}))
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: emptyCondition}}), "The expression can not be empty")
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: ok, Names: map[string]string{}}}),
		"ExpressionAttributeNames must not be empty")
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: ok, Expression: map[string]*types.Item{}}}),
		"ExpressionAttributeValues must not be empty")
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: emptyCondition, Names: map[string]string{}}}),
		"ExpressionAttributeNames must not be empty")

	// The first item with a problem is the one reported.
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: ok, Expression: declared}, {Operations: 1, Sized: ok, Names: map[string]string{}}}),
		"ExpressionAttributeNames must not be empty")
}

func TestLabeledWriteExpressionsMarkEmpty(t *testing.T) {
	empty, text := "", "a = :v"

	exprs := LabeledWriteExpressions(&empty, &text)
	require.Len(t, exprs, 2)
	require.True(t, exprs[0].Empty)
	require.False(t, exprs[1].Empty)

	exprs = LabeledWriteExpressions(&text, &empty)
	require.False(t, exprs[0].Empty)
	require.True(t, exprs[1].Empty)

	require.Empty(t, LabeledWriteExpressions(nil, nil))
	require.True(t, WriteValues{Sized: LabeledWriteExpressions(nil, &empty)}.hasExpression())
	require.False(t, WriteValues{}.hasExpression())
}
