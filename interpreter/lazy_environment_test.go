package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// An update rewrites the attributes it reads or writes and leaves every other one as it is
// stored: a number written as 1.0 stays 1.0 unless the expression reads it.
func TestUpdateLeavesUnreadAttributesAsStored(t *testing.T) {
	li := Language{}
	untouched := &types.Item{N: new("1.0")}
	item := map[string]*types.Item{
		"untouched": untouched,
		"seen":      {N: new("2.50")},
		"gone":      {S: new("x")},
	}

	err := li.Update(UpdateInput{
		Expression: "SET w = seen REMOVE gone",
		Item:       item,
	})
	require.NoError(t, err)

	require.Same(t, untouched, item["untouched"])
	require.Equal(t, "2.5", types.StringValue(item["w"].N))
	require.Equal(t, "2.5", types.StringValue(item["seen"].N))
	require.NotContains(t, item, "gone")
}

// An update can remove an attribute it never read, and set one again after removing it.
func TestUpdateRemovesAndSetsUnreadAttributes(t *testing.T) {
	li := Language{}
	item := map[string]*types.Item{
		"a": {S: new("x")},
		"b": {S: new("y")},
	}

	require.NoError(t, li.Update(UpdateInput{Expression: "REMOVE a", Item: item}))
	require.Equal(t, map[string]*types.Item{"b": {S: new("y")}}, item)

	require.NoError(t, li.Update(UpdateInput{
		Expression: "REMOVE b SET c = :v",
		Item:       item,
		Attributes: map[string]*types.Item{":v": {S: new("z")}},
	}))
	require.Equal(t, map[string]*types.Item{"c": {S: new("z")}}, item)
}

// A value the interpreter cannot convert is reported as before when the expression reads it.
func TestUnconvertibleReadAttributeIsUnsupported(t *testing.T) {
	li := Language{}
	bad := map[string]*types.Item{"a": {}}

	_, err := li.Match(MatchInput{Expression: "attribute_exists(a)", ExpressionType: ExpressionTypeConditional, Item: bad})
	require.ErrorIs(t, err, ErrUnsupportedFeature)

	_, err = li.Project(ProjectInput{Expression: "a", Item: bad})
	require.ErrorIs(t, err, ErrUnsupportedFeature)

	require.ErrorIs(t, li.Update(UpdateInput{Expression: "SET b = a", Item: map[string]*types.Item{"a": {}}}), ErrUnsupportedFeature)

	// The first action fails before the second reads bad; the walk that orders the errors reads
	// it, and the attribute is still unsupported, as when every attribute was converted first.
	require.ErrorIs(t, li.Update(UpdateInput{
		Expression: "SET a = absent1, b = bad",
		Item:       map[string]*types.Item{"bad": {}},
	}), ErrUnsupportedFeature)
}

// The item a condition or a projection reads is not changed.
func TestMatchAndProjectDoNotChangeTheItem(t *testing.T) {
	li := Language{}
	item := map[string]*types.Item{"a": {N: new("1.0")}, "l": {L: []*types.Item{{N: new("01")}}}}
	before := map[string]*types.Item{"a": {N: new("1.0")}, "l": {L: []*types.Item{{N: new("01")}}}}

	ok, err := li.Match(MatchInput{
		Expression: "a = :one AND size(l) = :one", ExpressionType: ExpressionTypeConditional, Item: item,
		Attributes: map[string]*types.Item{":one": {N: new("1")}},
	})
	require.NoError(t, err)
	require.True(t, ok)

	_, err = li.Project(ProjectInput{Expression: "a, l[0]", Item: item})
	require.NoError(t, err)

	require.Equal(t, before, item)
	require.Equal(t, "1.0", types.StringValue(item["a"].N))
	require.Equal(t, "01", types.StringValue(item["l"].L[0].N))
}
