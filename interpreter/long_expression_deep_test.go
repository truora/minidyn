//go:build !tinygo

package interpreter

import (
	"strings"
	"testing"

	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

// Expressions sized to minidyn's own 4 KB limit (ExpressionSizeLimit): about 2000 nested
// parentheses, 680 NOT levels or 450 AND clauses. Very deep nesting overflows the JavaScript
// host's call stack under TinyGo's wasm target even with a large -stack-size, so they run only
// with the gc toolchain. Iterative parsing and walking is tracked in #406.

func deepExpressions(t *testing.T) map[string]string {
	t.Helper()

	const body = "a = :v"

	notDepth := (ExpressionSizeLimit - len(body)) / len("NOT ()")
	parenDepth := (ExpressionSizeLimit - len(body)) / len("()")
	ands := (ExpressionSizeLimit + len(" AND ")) / (len("a=:v") + len(" AND "))

	exprs := map[string]string{
		"AND chain":          andChain(ands),
		"NOT chain":          notChain(notDepth),
		"nested parentheses": strings.Repeat("(", parenDepth) + body + strings.Repeat(")", parenDepth),
	}

	for name, expr := range exprs {
		if len(expr) > ExpressionSizeLimit {
			t.Fatalf("%s is %d bytes, over the limit of %d", name, len(expr), ExpressionSizeLimit)
		}
	}

	return exprs
}

func TestDeepExpressionsThroughTheWalkers(t *testing.T) {
	values := map[string]*types.Item{":v": {S: new("x")}}

	for name, expr := range deepExpressions(t) {
		p := language.NewParser(language.NewLexer(expr))
		cond := p.ParseConditionalExpression()

		if len(p.Errors()) != 0 {
			t.Logf("%s: parser errors %v", name, p.Errors())

			continue
		}

		got := language.StaticError(language.ConditionSyntax, cond.Expression)
		err := language.CheckConditionOperands(cond.Expression, language.OperandChecker{Values: values})

		t.Logf("%s: static walk %q, operand walk %v", name, got, err)
	}
}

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
