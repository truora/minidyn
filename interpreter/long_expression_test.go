package interpreter

import (
	"strings"
	"testing"

	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

// A phase that called itself for each level of a long chain (the parser, StaticError, the operand
// walk, the syntax check, the evaluator) used one set of stack frames per level. TinyGo's wasm
// target gives each goroutine a fixed stack (64 KiB unless -stack-size says more), so a long chain
// ended its process with "stack overflow" when the stack was too small (#406); none does now, and
// these tests keep it that way. These expressions are the longest DynamoDB accepts once
// the operator limit (language.MaxOperators, 300) applies: an AND chain of 150 clauses (299
// operators) and a NOT chain of 299 levels around one comparison (300 operators). They have no
// !tinygo tag: `make test-tinygo` runs them, and so does go test, where the stack grows. Each
// must return normally under TinyGo, whatever result or error it gives. The 4 KB-sized cases
// are in long_expression_deep_test.go.

// andChain is "a=:v AND a=:v AND ..." with n clauses: a left spine of *InfixExpression nodes,
// 2n-1 operators.
func andChain(n int) string {
	return strings.TrimSuffix(strings.Repeat("a=:v AND ", n), " AND ")
}

// notChain is NOT (NOT (... a = :v ...)) depth levels deep, a chain of *PrefixExpression:
// depth+1 operators.
func notChain(depth int) string {
	return strings.Repeat("NOT (", depth) + "a = :v" + strings.Repeat(")", depth)
}

func longExpressions(t *testing.T) map[string]string {
	t.Helper()

	exprs := map[string]string{
		"AND chain": andChain(150),
		"NOT chain": notChain(299),
	}

	for name, expr := range exprs {
		cond := language.NewParser(language.NewLexer(expr)).ParseConditionalExpression()

		if language.OperatorLimitExceeded(cond.Expression) {
			t.Fatalf("%s is over the operator limit of %d", name, language.MaxOperators)
		}
	}

	// One more clause or level is over the limit, so the two above are the longest.
	for name, expr := range map[string]string{"AND chain": andChain(151), "NOT chain": notChain(300)} {
		cond := language.NewParser(language.NewLexer(expr)).ParseConditionalExpression()

		if !language.OperatorLimitExceeded(cond.Expression) {
			t.Fatalf("%s one longer is not over the operator limit of %d", name, language.MaxOperators)
		}
	}

	return exprs
}

func TestLongExpressionsThroughTheWalkers(t *testing.T) {
	values := map[string]*types.Item{":v": {S: new("x")}}

	// Each case runs in its own subtest, so under TinyGo it also runs on a spawned goroutine, as
	// every call from JavaScript does in the wasm build.
	for name, expr := range longExpressions(t) {
		t.Run(name, func(t *testing.T) {
			p := language.NewParser(language.NewLexer(expr))
			cond := p.ParseConditionalExpression()

			if len(p.Errors()) != 0 {
				t.Logf("parser errors %v", p.Errors())

				return
			}

			// The walks must return; a later check may reject the expression.
			got := language.StaticError(language.ConditionSyntax, cond.Expression)
			err := language.CheckConditionOperands(cond.Expression, language.OperandChecker{Values: values})

			t.Logf("static walk %q, operand walk %v", got, err)
		})
	}
}

func TestLongExpressionsThroughMatch(t *testing.T) {
	input := MatchInput{
		TableName:  "test",
		Item:       map[string]*types.Item{"a": {S: new("x")}},
		Attributes: map[string]*types.Item{":v": {S: new("x")}},
	}

	for name, expr := range longExpressions(t) {
		t.Run(name, func(t *testing.T) {
			in := input
			in.Expression = expr

			// Any result or error is fine; the call must return without a crash.
			got, err := (&Language{}).Match(in)

			t.Logf("match %v, err %v", got, err)
		})
	}
}
