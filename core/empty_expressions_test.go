package core

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

func TestValidateExpressionsPresent(t *testing.T) {
	empty, text := "", "a = :v"

	tests := []struct {
		name         string
		namesEmpty   bool
		valuesEmpty  bool
		exprs        []PresentExpression
		wantContains string
	}{
		{name: "NothingSent"},
		{name: "AbsentExpression", exprs: []PresentExpression{{Label: "FilterExpression"}}},
		{name: "TextExpression", exprs: []PresentExpression{{Label: "FilterExpression", Expression: &text}}},
		{name: "EmptyMapsWithoutExpression", namesEmpty: true, valuesEmpty: true, exprs: []PresentExpression{{Label: "FilterExpression"}}},
		{
			name: "EmptyExpression", exprs: []PresentExpression{{Label: "ProjectionExpression", Expression: &empty}},
			wantContains: "Invalid ProjectionExpression: The expression can not be empty;",
		},
		{
			name: "FirstEmptyInOrderWins",
			exprs: []PresentExpression{
				{Label: "UpdateExpression", Expression: &text},
				{Label: "ConditionExpression", Expression: &empty},
				{Label: "FilterExpression", Expression: &empty},
			},
			wantContains: "Invalid ConditionExpression: The expression can not be empty;",
		},
		{
			name: "EmptyNamesWithEmptyExpression", namesEmpty: true, valuesEmpty: true,
			exprs:        []PresentExpression{{Label: "FilterExpression", Expression: &empty}},
			wantContains: "ExpressionAttributeNames must not be empty",
		},
		{
			name: "EmptyValuesWithTextExpression", valuesEmpty: true,
			exprs:        []PresentExpression{{Label: "FilterExpression", Expression: &text}},
			wantContains: "ExpressionAttributeValues must not be empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateExpressionsPresent(tt.namesEmpty, tt.valuesEmpty, tt.exprs...)
			if tt.wantContains == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantContains)
		})
	}
}

// A Query's Limit and the index come before the "" of an expression; a Scan has no Limit check.
func TestValidateSearchPresent(t *testing.T) {
	table := NewTable("orders")
	empty := ""
	exprs := []PresentExpression{{Label: "KeyConditionExpression", Expression: &empty}}

	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Limit: 0, LimitSet: true}, exprs...), "limit")
	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Limit: 1, LimitSet: true, Index: "nope"}, exprs...), "nope")
	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Scan: true, Limit: 0, LimitSet: true, Index: "nope"}, exprs...), "nope")
	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Limit: 1, LimitSet: true}, exprs...),
		"Invalid KeyConditionExpression: The expression can not be empty;")
	require.ErrorContains(t, table.ValidateSearchPresent(SearchPresent{Scan: true, Limit: 0, LimitSet: true}, exprs...),
		"Invalid KeyConditionExpression: The expression can not be empty;")
	require.NoError(t, table.ValidateSearchPresent(SearchPresent{}))
}

func TestEmptyMap(t *testing.T) {
	require.False(t, EmptyMap[string](nil))
	require.True(t, EmptyMap(map[string]string{}))
	require.False(t, EmptyMap(map[string]string{"#a": "a"}))
}

// A transaction item that sends "" or an empty map is rejected with its operation count, ahead
// of its numbers and placeholders.
func TestValidateWriteValuesEmptyExpressions(t *testing.T) {
	empty := ""
	ok := LabeledWriteExpressions(nil, new("a = :v"))
	emptyCondition := LabeledWriteExpressions(nil, &empty)
	emptyUpdate := LabeledWriteExpressions(&empty, new("a = :v"))

	require.NoError(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: ok}}))
	require.NoError(t, ValidateWriteValues([]WriteValues{{Operations: 1, Names: map[string]string{}}}))
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: emptyCondition}}),
		"Invalid ConditionExpression: The expression can not be empty;")
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: emptyUpdate}}),
		"Invalid UpdateExpression: The expression can not be empty;")
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: ok, Names: map[string]string{}}}),
		"ExpressionAttributeNames must not be empty")
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: ok, Expression: map[string]*types.Item{}}}),
		"ExpressionAttributeValues must not be empty")

	// The first item with a problem is the one reported.
	require.ErrorContains(t, ValidateWriteValues([]WriteValues{{Operations: 1, Sized: ok}, {Operations: 1, Sized: emptyCondition}}),
		"ConditionExpression: The expression can not be empty;")
}
