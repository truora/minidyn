//go:build !tinygo

package interpreter

import (
	"testing"

	"github.com/truora/minidyn/types"
)

// The syntax check and the evaluator still call themselves once per level of nesting, which
// overflows the JavaScript host's call stack under TinyGo's wasm target on the 4 KB expressions of
// deepExpressions even with a large -stack-size, so this runs only with the gc toolchain (#406).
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
