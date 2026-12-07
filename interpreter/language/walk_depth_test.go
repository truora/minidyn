//go:build !tinygo

package language

import (
	"runtime/debug"
	"strings"
	"testing"

	"github.com/truora/minidyn/types"
)

// depthLevels is far beyond what 4 KB of expression text allows (about 2000 levels), so a walk
// that grew the call stack with the depth would not fit the small stack of runWithSmallStack.
const depthLevels = 50000

// runWithSmallStack runs fn in a goroutine whose stack may not grow past 256 KB: a recursion of
// depthLevels frames needs megabytes, and Go ends the process when it passes the limit. This is
// what stands in for the wasm build of TinyGo, whose stack is small and fixed (#406).
func runWithSmallStack(t *testing.T, fn func()) {
	t.Helper()

	previous := debug.SetMaxStack(256 * 1024)
	defer debug.SetMaxStack(previous)

	done := make(chan struct{})

	go func() {
		defer close(done)

		fn()
	}()

	<-done
}

// leftChain is a AND a AND a ..., a left spine of depthLevels InfixExpressions, which is the tree
// the parser builds for a long chain of AND.
func leftChain() Expression {
	var e Expression = &Identifier{Value: "a"}

	for range depthLevels {
		e = &InfixExpression{Operator: AND, Left: e, Right: &Identifier{Value: "a"}}
	}

	return e
}

func notChainTree() Expression {
	var e Expression = &Identifier{Value: "a"}

	for range depthLevels {
		e = &PrefixExpression{Operator: NOT, Right: e}
	}

	return e
}

// pathTree is a.b.b.b ..., a path of depthLevels steps.
func pathTree() Expression {
	var e Expression = &Identifier{Value: "a"}

	for range depthLevels {
		e = &IndexExpression{Token: Token{Type: DOT}, Left: e, Index: &Identifier{Value: "b"}, Type: ObjectTypeMap}
	}

	return e
}

func TestWalksDoNotGrowTheStackWithTheDepth(t *testing.T) {
	trees := map[string]Expression{
		"left chain of AND": leftChain(),
		"chain of NOT":      notChainTree(),
		"long path":         pathTree(),
	}
	chk := OperandChecker{Values: map[string]*types.Item{":v": {S: new("x")}}}

	for name, tree := range trees {
		runWithSmallStack(t, func() {
			if msg := StaticError(ConditionSyntax, tree); msg != "" {
				t.Errorf("%s: static error %q", name, msg)
			}

			// The walk reads the whole tree and then the count stops at the 301st operator.
			if err := CheckConditionOperands(tree, chk); err != nil && !strings.Contains(err.Error(), "too many operators") {
				t.Errorf("%s: operand check %v", name, err)
			}

			if err := FindOperandCountError(&ConditionalExpression{Expression: tree}); err != nil {
				t.Errorf("%s: operand count %v", name, err)
			}

			if hasLongIn(tree) {
				t.Errorf("%s: long IN", name)
			}
		})
	}
}

func TestParserDoesNotGrowTheStackWithNestedParenthesesOrNOT(t *testing.T) {
	texts := map[string]string{
		"parentheses":        strings.Repeat("(", depthLevels) + "a = :v" + strings.Repeat(")", depthLevels),
		"NOT":                strings.Repeat("NOT ", depthLevels) + "a = :v",
		"NOT in parentheses": strings.Repeat("NOT (", depthLevels) + "a = :v" + strings.Repeat(")", depthLevels),
		"operators":          strings.Repeat("(", depthLevels) + "a" + strings.Repeat(" AND a)", depthLevels),
	}

	for name, text := range texts {
		runWithSmallStack(t, func() {
			p := NewParser(NewLexer(text))
			cond := p.ParseConditionalExpression()

			if len(p.Errors()) != 0 || cond.Expression == nil {
				t.Errorf("%s: errors %v", name, p.Errors())
			}
		})
	}
}
