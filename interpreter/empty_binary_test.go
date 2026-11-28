package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

// DynamoDB accepts an empty binary in a non-key attribute, so an expression can bind it,
// store it, read it back and compare it.

func emptyB() *types.Item { return &types.Item{B: []byte{}} }

func TestEmptyBinaryUpdateSetsAnEmptyBinary(t *testing.T) {
	item := map[string]*types.Item{"pk": {S: new("a")}}

	err := (&Language{}).Update(UpdateInput{
		Expression: "SET x = :v",
		Item:       item,
		Attributes: map[string]*types.Item{":v": emptyB()},
	})
	require.NoError(t, err)
	require.NotNil(t, item["x"])
	require.NotNil(t, item["x"].B, "the stored binary must stay non-nil")
	require.Empty(t, item["x"].B)
}

func TestEmptyBinaryStoredAttributeInConditions(t *testing.T) {
	li := &Language{}
	item := map[string]*types.Item{"x": emptyB()}
	attrs := map[string]*types.Item{":e": emptyB(), ":one": {B: []byte{1}}, ":zero": {N: new("0")}}

	tests := []struct {
		expr string
		want bool
	}{
		{"x = :e", true},
		{"x <> :e", false},
		{"x < :one", true},
		{"x >= :one", false},
		{"size(x) = :zero", true},
		{"attribute_exists(x)", true},
		{"attribute_type(x, :t)", true},
		{"begins_with(x, :e)", true},
		{"begins_with(x, :one)", false},
		{"contains(x, :e)", true},
		{"x BETWEEN :e AND :one", true},
		{"x IN (:e, :one)", true},
	}

	attrs[":t"] = &types.Item{S: new("B")}

	for _, tt := range tests {
		for _, et := range []ExpressionType{ExpressionTypeConditional, ExpressionTypeFilter} {
			got, err := li.Match(MatchInput{Expression: tt.expr, ExpressionType: et, Item: item, Attributes: attrs})
			require.NoError(t, err, tt.expr)
			require.Equal(t, tt.want, got, tt.expr)
		}
	}
}

func TestEmptyBinaryProjectionKeepsANonNilEmptyBinary(t *testing.T) {
	item := map[string]*types.Item{"x": emptyB(), "y": {S: new("s")}}

	out, err := (&Language{}).Project(ProjectInput{Expression: "x", Item: item})
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.NotNil(t, out["x"].B)
	require.Empty(t, out["x"].B)
}
