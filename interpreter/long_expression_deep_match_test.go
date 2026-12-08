package interpreter

import (
	"testing"

	"github.com/truora/minidyn/types"
)

// Every phase a condition goes through (the syntax check, the parser, the walks and the
// evaluator) keeps its own stack and does not call itself once per level of nesting, so the 4 KB
// expressions of deepExpressions run under TinyGo's wasm target, whose JavaScript host has a small
// call stack, as they do with the gc toolchain (#406).
func TestDeepExpressionsThroughMatch(t *testing.T) {
	input := MatchInput{
		TableName:  "test",
		Item:       map[string]*types.Item{"a": {S: new("x")}},
		Attributes: map[string]*types.Item{":v": {S: new("x")}},
	}

	for name, expr := range deepExpressions(t) {
		input.Expression = expr

		got, err := (&Language{}).Match(input)

		t.Logf("%s: match %v, err %v", name, got, err)
	}
}
