//go:build !race && !tinygo

package interpreter

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// wideItem is an item with the attributes a and n and width more that no expression of these
// tests reads.
func wideItem(width int) map[string]*types.Item {
	item := map[string]*types.Item{
		"a": {S: new("x")},
		"n": {N: new("1")},
	}

	for i := range width {
		item["extra"+strconv.Itoa(i)] = &types.Item{L: []*types.Item{{N: new(strconv.Itoa(i))}, {S: new("v")}}}
	}

	return item
}

// An expression converts only the attributes it reads: what a condition, a projection or an
// update costs does not grow with the attributes it does not read.
func TestEvaluationCostDoesNotGrowWithUnreadAttributes(t *testing.T) {
	li := Language{}
	values := map[string]*types.Item{":v": {S: new("x")}, ":one": {N: new("1")}}

	match := func(item map[string]*types.Item) func() {
		return func() {
			_, err := li.Match(MatchInput{Expression: "a = :v", ExpressionType: ExpressionTypeConditional, Item: item, Attributes: values})
			require.NoError(t, err)
		}
	}
	project := func(item map[string]*types.Item) func() {
		return func() {
			_, err := li.Project(ProjectInput{Expression: "a, n", Item: item})
			require.NoError(t, err)
		}
	}
	update := func(width int) (func(), func()) {
		var item map[string]*types.Item

		return func() { item = wideItem(width) }, func() {
			require.NoError(t, li.Update(UpdateInput{Expression: "SET n = n + :one", Item: item, Attributes: values}))
		}
	}

	narrow, wide := wideItem(0), wideItem(50)
	require.Equal(t, testing.AllocsPerRun(50, match(narrow)), testing.AllocsPerRun(50, match(wide)), "Match")
	require.Equal(t, testing.AllocsPerRun(50, project(narrow)), testing.AllocsPerRun(50, project(wide)), "Project")

	updateCost := func(width int) float64 {
		reset, run := update(width)
		reset()
		base := testing.AllocsPerRun(50, reset)

		return testing.AllocsPerRun(50, func() { reset(); run() }) - base
	}
	require.Equal(t, updateCost(0), updateCost(50), "Update")
}
