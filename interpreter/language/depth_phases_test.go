//go:build !tinygo

package language

import (
	"strings"
	"testing"

	"github.com/truora/minidyn/types"
)

// phaseDepthLevels is the depth of the shapes below, which go through every phase under -race
// and -cover in CI's time limit. It is about 5 times what 4 KB of expression text allows, and a
// call per level of even 26 bytes would still pass the 256 KB of runWithSmallStack, so any
// recursion that comes back is caught.
const phaseDepthLevels = 10_000

// deepConditions are the shapes of condition that nest, phaseDepthLevels deep. Every phase of a condition (the syntax check, the parse, the walks,
// the evaluation and the text of the tree) must go through them on the small stack of
// runWithSmallStack.
func deepConditions() map[string]string {
	const body = "a = :v"

	n := phaseDepthLevels

	return map[string]string{
		"parentheses":                 strings.Repeat("(", n) + body + strings.Repeat(")", n),
		"NOT":                         strings.Repeat("NOT ", n) + body,
		"NOT in parentheses":          strings.Repeat("NOT (", n) + body + strings.Repeat(")", n),
		"AND chain":                   strings.Repeat(body+" AND ", n) + body,
		"OR chain":                    strings.Repeat(body+" OR ", n) + body,
		"AND of parentheses":          strings.Repeat("("+body+") AND ", n) + body,
		"parentheses to the right":    strings.Repeat(body+" AND (", n) + body + strings.Repeat(")", n),
		"OR in parentheses to right":  strings.Repeat(body+" OR (", n) + body + strings.Repeat(")", n),
		"NOT to the right":            strings.Repeat(body+" AND NOT ", n) + body,
		"left parentheses of AND":     strings.Repeat("(", n) + body + strings.Repeat(" AND "+body+")", n),
		"size calls":                  strings.Repeat("size(", n) + "a" + strings.Repeat(")", n) + " > :n",
		"size calls and a condition":  "a = :v AND " + strings.Repeat("size(", n) + "a" + strings.Repeat(")", n) + " > :n",
		"calls of a function":         strings.Repeat("contains(", n) + "a" + strings.Repeat(", :v)", n),
		"calls in parentheses":        strings.Repeat("(size(", n) + "a" + strings.Repeat("))", n) + " > :n",
		"parentheses in BETWEEN":      "a BETWEEN " + strings.Repeat("(", n) + ":v" + strings.Repeat(")", n) + " AND :v",
		"parentheses in IN":           "a IN (" + strings.Repeat("(", n) + ":v" + strings.Repeat(")", n) + ")",
		"long path":                   "a" + strings.Repeat(".b", n) + " = :v",
		"long index path":             "a" + strings.Repeat("[0]", n) + " = :v",
		"path and parentheses":        strings.Repeat("(", n) + "a" + strings.Repeat(".b", n) + " = :v" + strings.Repeat(")", n),
		"BETWEEN chain":               strings.Repeat("a BETWEEN :x AND :y AND ", n) + body,
		"IN chain":                    strings.Repeat("a IN (:v) AND ", n) + body,
		"parentheses of calls to AND": strings.Repeat("(", n) + "size(a) > :n" + strings.Repeat(" OR (a = :v))", n),
	}
}

func deepAttributes() map[string]*types.Item {
	return map[string]*types.Item{
		":v": {S: new("x")},
		":n": {N: new("5")},
		":x": {N: new("1")},
		":y": {N: new("9")},
		"a":  {S: new("x")},
	}
}

// The check of the syntax of the text is the first phase of every condition.
func TestCheckSyntaxDoesNotGrowTheStackWithTheDepth(t *testing.T) {
	for name, text := range deepConditions() {
		t.Run(name, func(t *testing.T) {
			runWithSmallStack(t, func() {
				_ = CheckSyntax(ConditionSyntax, text)
			})
		})
	}
}

// The parser, the walks that follow it, the evaluation and the text of a tree are the other
// phases: they run on whatever the check lets through, which is every shape that is valid.
func TestEveryPhaseOfAConditionDoesNotGrowTheStackWithTheDepth(t *testing.T) {
	values := deepAttributes()

	for name, text := range deepConditions() {
		t.Run(name, func(t *testing.T) {
			// A text that the syntax check rejects (redundant parentheses, say) still has the tree
			// that the parser builds, which is what the other phases are checked on.
			runWithSmallStack(t, func() {
				p := NewParser(NewLexer(text))
				cond := p.ParseConditionalExpression()

				if len(p.Errors()) != 0 {
					t.Errorf("parser errors %v", p.Errors()[:1])

					return
				}

				_ = StaticError(ConditionSyntax, cond.Expression)
				_ = CheckConditionOperands(cond.Expression, OperandChecker{Values: values})
				_ = FindOperandCountError(cond)
				_ = OperatorLimitExceeded(cond.Expression)
				_ = RootAttributes(nil, cond.Expression)
				_ = NestedRootAttributes(nil, cond.Expression)

				env := NewEnvironment()
				if err := env.AddAttributes(values); err != nil {
					t.Error(err)
				}

				_ = Eval(cond, env)

				if got := cond.String(); got == "" {
					t.Error("no text")
				}
			})
		})
	}
}

// deepUpdates are the shapes of update expression that nest.
func deepUpdates() map[string]string {
	n := phaseDepthLevels

	return map[string]string{
		"parentheses":             "SET a = " + strings.Repeat("(", n) + ":v" + strings.Repeat(")", n),
		"if_not_exists calls":     "SET a = " + strings.Repeat("if_not_exists(a, ", n) + ":v" + strings.Repeat(")", n),
		"list_append calls":       "SET l = " + strings.Repeat("list_append(l, ", n) + ":l" + strings.Repeat(")", n),
		"list_append to the left": "SET l = " + strings.Repeat("list_append(:l, ", n) + ":l" + strings.Repeat(")", n),
		"long path":               "SET a" + strings.Repeat(".b", n) + " = :v",
		"repeated clauses":        strings.Repeat("SET a = :v ", n/10),
		"all clauses repeated":    strings.Repeat("SET a = :v ADD b :x DELETE ss :ss REMOVE c ", n/10),
		"long list of actions":    "SET " + strings.Repeat("a = :v, ", n) + "b = :n",
		"long list of removals":   "REMOVE " + strings.Repeat("a.b, ", n) + "c",
	}
}

func TestEveryPhaseOfAnUpdateDoesNotGrowTheStackWithTheDepth(t *testing.T) {
	values := deepAttributes()

	for name, text := range deepUpdates() {
		t.Run(name, func(t *testing.T) {
			runWithSmallStack(t, func() {
				_ = CheckSyntax(UpdateSyntax, text)

				p := NewUpdateParser(NewLexer(text))
				stmt := p.ParseUpdateExpression()

				if len(p.Errors()) != 0 && p.DuplicateClauseError() == "" {
					t.Errorf("parser errors %v", p.Errors()[:1])

					return
				}

				_ = StaticError(UpdateSyntax, stmt.Expression)
				_ = CheckUpdateOperands(stmt, OperandChecker{Values: values})
				_ = CheckUpdateTargets(stmt, nil)
				_ = OperatorLimitExceeded(stmt.Expression)
				_ = UpdateTargetPaths(stmt, nil)
				_ = UpdateStoredTargetPaths(stmt, nil)
				_ = UpdateNestedRootAttributes(stmt, nil)
				_ = UpdateOperandBytes(stmt, nil, values, func(*types.Item) int { return 1 })

				env := NewEnvironment()
				if err := env.AddAttributes(values); err != nil {
					t.Error(err)
				}

				_ = EvalUpdate(stmt, env)

				_ = stmt.String()
			})
		})
	}
}

func TestProjectionDoesNotGrowTheStackWithTheDepth(t *testing.T) {
	texts := map[string]string{
		"long path":       "a" + strings.Repeat(".b", phaseDepthLevels),
		"index path":      "a" + strings.Repeat("[0]", phaseDepthLevels),
		"list of paths":   strings.Repeat("a, ", phaseDepthLevels) + "b",
		"list of paths 2": strings.Repeat("a.b[0], ", phaseDepthLevels) + "b",
		// two long paths that differ only at the last step: the relation walks the full depth
		"long paths apart": "a" + strings.Repeat(".b", phaseDepthLevels) + ".x, a" + strings.Repeat(".b", phaseDepthLevels) + ".y",
	}

	for name, text := range texts {
		t.Run(name, func(t *testing.T) {
			runWithSmallStack(t, func() {
				_ = CheckSyntax(ProjectionSyntax, text)

				p := NewParser(NewLexer(text))
				exprs := p.ParseProjectionExpression()

				if len(p.Errors()) != 0 {
					t.Errorf("parser errors %v", p.Errors()[:1])
				}

				target := map[string]*types.Item{}

				for _, e := range exprs {
					_ = e.String()

					path, err := ExtractPath(e, NewEnvironment())
					if err != nil {
						t.Error(err)

						continue
					}

					_ = SetProjectedPath(target, path, types.Item{S: new("x")})

					if _, ok := LookupProjectedPath(target, path); !ok {
						t.Error("path not found")
					}
				}

				_ = RootAttributes(nil, exprs...)
				_ = NestedRootAttributes(nil, exprs...)
				_ = CheckDocumentPaths(exprs, nil)
			})
		})
	}
}
