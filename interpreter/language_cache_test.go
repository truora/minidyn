package interpreter

import (
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

func cacheTestItem(v string) map[string]*types.Item {
	return map[string]*types.Item{"status": {S: &v}}
}

func TestLanguageMatch_parsesEachExpressionOnce(t *testing.T) {
	li := &Language{}
	active := "active"
	expr := "#s = :v AND attribute_exists(#s) AND :v = :v" // unique to this test

	var first *parsedCondition

	for _, status := range []string{"active", "inactive", "active"} {
		matched, err := li.Match(MatchInput{
			Expression:     expr,
			ExpressionType: ExpressionTypeFilter,
			Item:           cacheTestItem(status),
			Attributes:     map[string]*types.Item{":v": {S: &active}},
			Aliases:        map[string]string{"#s": "status"},
		})
		require.NoError(t, err)
		require.Equal(t, status == "active", matched)

		if first == nil {
			first = parseCondition(expr)
		}

		require.Same(t, first, parseCondition(expr), "the same expression should be parsed once")
	}
}

func TestLanguageMatch_cachedExpressionStillValidatesAliases(t *testing.T) {
	li := &Language{}
	active := "active"
	input := MatchInput{
		Expression:     "#s = :v",
		ExpressionType: ExpressionTypeFilter,
		Item:           cacheTestItem("active"),
		Attributes:     map[string]*types.Item{":v": {S: &active}},
		Aliases:        map[string]string{"#s": "status"},
	}

	_, err := li.Match(input)
	require.NoError(t, err)

	input.Aliases = map[string]string{}

	_, err = li.Match(input)
	require.EqualError(t, err, "Invalid FilterExpression: An expression attribute name used in the document path is not defined; attribute name: #s")
}

func TestLanguageMatch_cachedSyntaxErrorIsReturnedAgain(t *testing.T) {
	li := &Language{}
	input := MatchInput{Expression: "status = ", ExpressionType: ExpressionTypeConditional}

	_, first := li.Match(input)
	require.Error(t, first)

	_, second := li.Match(input)
	require.EqualError(t, second, first.Error())
}

func TestLanguageMatch_cacheIsBounded(t *testing.T) {
	li := &Language{}
	active := "active"

	for i := range maxParsedExpressions + 10 {
		_, err := li.Match(MatchInput{
			Expression:     fmt.Sprintf("#s = :v%d", i),
			ExpressionType: ExpressionTypeFilter,
			Item:           cacheTestItem("active"),
			Attributes:     map[string]*types.Item{fmt.Sprintf(":v%d", i): {S: &active}},
			Aliases:        map[string]string{"#s": "status"},
		})
		require.NoError(t, err)
	}

	require.LessOrEqual(t, cachedConditions(), maxParsedExpressions)
}

func TestLanguageUpdate_parsesEachExpressionOnce(t *testing.T) {
	expr := "SET cacheOnce = :v"

	first := parseUpdate(expr)
	require.Same(t, first, parseUpdate(expr))
	require.Equal(t, [][]language.PathElement{{{Kind: language.PathKindMapKey, Key: "cacheOnce"}}},
		UpdateTargetPaths(expr, nil))
	require.Same(t, first, parseUpdate(expr))
}

func TestLanguageUpdate_cachedSyntaxErrorIsReturnedAgain(t *testing.T) {
	li := &Language{}
	input := UpdateInput{Expression: "SET = ="}

	first := li.Update(input)
	require.ErrorIs(t, first, ErrSyntaxError)
	require.EqualError(t, li.Update(input), first.Error())
	require.Empty(t, UpdateTargetPaths(input.Expression, nil))
}

func TestLanguageUpdate_cacheIsBounded(t *testing.T) {
	for i := range maxParsedExpressions + 10 {
		parseUpdate(fmt.Sprintf("SET bounded%d = :v", i))
	}

	require.LessOrEqual(t, cachedUpdates(), maxParsedExpressions)
}

func TestCheckProjection(t *testing.T) {
	aliases := map[string]string{"#n": "name"}

	require.NoError(t, checkProjectionErr("", nil))
	require.NoError(t, checkProjectionErr("a, #n, b.c[1]", aliases))

	err := checkProjectionErr("a,,", aliases)
	require.ErrorIs(t, err, ErrSyntaxError)
	require.Contains(t, err.Error(), "Invalid ProjectionExpression")

	err = checkProjectionErr("a, #x", aliases)
	require.ErrorIs(t, err, ErrSyntaxError)
	require.Equal(t, "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #x", err.Error())

	// a syntax error is reported before an undeclared name, as Project does
	err = checkProjectionErr("#x,,", nil)
	require.Contains(t, err.Error(), "Invalid ProjectionExpression")
	require.NotContains(t, err.Error(), "not defined")
}

// Two paths of a projection where one is the other or lies inside it are rejected, as Local does
// (#435): the walk goes from the last path to the first, a #name the request does not declare
// before the overlap of the paths up to it. The pair named is the first of the text (#473).
func TestCheckProjectionOverlap(t *testing.T) {
	aliases := map[string]string{"#a": "a", "#b": "a"}
	overlap := func(one, two string) string {
		return "Invalid ProjectionExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [" +
			one + "], path two: [" + two + "]"
	}
	conflict := func(one, two string) string {
		return "Invalid ProjectionExpression: Two document paths conflict with each other; must remove or rewrite one of these paths; path one: [" +
			one + "], path two: [" + two + "]"
	}
	undeclared := func(name string) string {
		return "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: " + name
	}

	for expr, want := range map[string]string{
		"a, a":             overlap("a", "a"),
		"a.b, a":           overlap("a, b", "a"),
		"a, a.b":           overlap("a", "a, b"),
		"a[0], a":          overlap("a, [0]", "a"),
		"#a, a":            overlap("a", "a"),
		"#a, #b":           overlap("a", "a"),
		"a.b, a.b":         overlap("a, b", "a, b"),
		"a[0], a[0]":       overlap("a, [0]", "a, [0]"),
		"a, b, a":          overlap("a", "a"),
		"#x, a, a":         overlap("a", "a"),
		"a, a, #x":         undeclared("#x"),
		"a, #x, a":         undeclared("#x"),
		"a, #x, #y":        undeclared("#y"),
		"a.#x, a":          undeclared("#x"),
		"a, a,":            "",
		"a[0], a.b":        conflict("a, [0]", "a, b"),
		"a.b, a[0]":        conflict("a, b", "a, [0]"),
		"a[0].b, a[0][1]":  conflict("a, [0], b", "a, [0], [1]"),
		"a.b[0], a.b.c":    conflict("a, b, [0]", "a, b, c"),
		"a.b.c, a.b[1], a": overlap("a, b, c", "a"),
		"b, a, b, a":       overlap("b", "b"),
		"a.b.c, a.b, a":    overlap("a, b, c", "a, b"),
		"#x, a[0], a.b":    conflict("a, [0]", "a, b"),
		"a[0].b, a[1].c":   "ok",
		"a.b[0], a.c.d":    "ok",
		"a.b, a.c":         "ok",
		"a[0], a[1]":       "ok",
		"a, A":             "ok",
		"a, b, c, d":       "ok",
	} {
		err := checkProjectionErr(expr, aliases)

		switch want {
		case "ok":
			require.NoError(t, err, expr)
		case "":
			require.ErrorIs(t, err, ErrSyntaxError, expr)
		default:
			require.EqualError(t, err, want, expr)
		}
	}
}

func TestLanguageProject_parsesEachExpressionOnce(t *testing.T) {
	li := &Language{}
	expr := "projOnce1, projOnce2.k" // unique to this test
	item := map[string]*types.Item{"projOnce1": {S: new("x")}}

	first := parseProjection(expr)

	for range 3 {
		out, err := li.Project(ProjectInput{Expression: expr, Item: item})
		require.NoError(t, err)
		require.Len(t, out, 1)
		require.NoError(t, checkProjectionErr(expr, nil))
		require.Same(t, first, parseProjection(expr), "the same expression should be parsed once")
	}
}

func TestLanguageProject_cacheIsBounded(t *testing.T) {
	for i := range maxParsedExpressions + 10 {
		parseProjection(fmt.Sprintf("bounded%d", i))
	}

	require.LessOrEqual(t, cachedProjections(), maxParsedExpressions)
}

// checkProjectionErr is the error CheckProjection reports, without the checked projection.
func checkProjectionErr(expr string, aliases map[string]string) error {
	_, err := CheckProjection(expr, aliases)

	return err
}

// UpdateOperandBytes sizes an update that is valid, and says when it cannot: the write reports that
// error itself (#343).
func TestUpdateOperandBytes(t *testing.T) {
	size := func(it *types.Item) int {
		if it == nil || it.S == nil {
			return 0
		}

		return len(*it.S)
	}
	v := "vvvvv"
	values := map[string]*types.Item{":v": {S: &v}}
	aliases := map[string]string{"#n": "name"}

	total, ok := UpdateOperandBytes("SET #n = :v", aliases, values, size)
	require.True(t, ok)
	require.Equal(t, int64(4+5), total)

	for name, expr := range map[string]string{
		"empty":              "",
		"a syntax error":     "SET a = :v :v",
		"an undeclared name": "SET #z = :v",
		"an undefined value": "SET a = :u",
		"operand count":      "SET a = if_not_exists(b)",
	} {
		_, ok := UpdateOperandBytes(expr, aliases, values, size)
		require.False(t, ok, name)
	}
}

func TestUpdateStoredTargetPaths_skipsRemoveAndDelete(t *testing.T) {
	require.Equal(t, [][]language.PathElement{{{Kind: language.PathKindMapKey, Key: "a"}}},
		UpdateStoredTargetPaths("SET a = :v REMOVE b DELETE c :s", nil))
	require.Empty(t, UpdateStoredTargetPaths("SET = =", nil))
}

// coldParseRing builds maxParsedExpressions+1 distinct expressions from template. A cache clears
// itself once it holds maxParsedExpressions entries, so cycling through the ring never finds an
// expression still cached, and the loop that does it allocates nothing of its own.
func coldParseRing(template func(tag string) string) []string {
	ring := make([]string, maxParsedExpressions+1)
	for i := range ring {
		ring[i] = template(strconv.Itoa(i))
	}

	return ring
}

// clearExpressionCaches empties the four expression caches, so that a benchmark starts cold
// whatever ran before it, a -count run included. Each cache is cleared under its own lock, never
// two at once, so no lock order can conflict with parseCondition's.
func clearExpressionCaches() {
	clearUnder(&placeholderCache.mu, func() { clear(placeholderCache.m) })
	clearUnder(&conditionCache.mu, func() { clear(conditionCache.m) })
	clearUnder(&updateCache.mu, func() { clear(updateCache.m) })
	clearUnder(&projectionCache.mu, func() { clear(projectionCache.m) })
}

func clearUnder(mu *sync.Mutex, clearCache func()) {
	mu.Lock()
	defer mu.Unlock()

	clearCache()
}

// coldParseLoop runs parse over ring in the benchmark loop, from empty caches, after check has
// said that the first expression of the ring parses with no error: a template edited into an
// error would otherwise measure the error path.
func coldParseLoop(b *testing.B, ring []string, check func(expr string) bool, parse func(expr string)) {
	b.Helper()

	if !check(ring[0]) {
		b.Fatalf("%q does not parse cleanly", ring[0])
	}

	clearExpressionCaches()
	b.ReportAllocs()

	i := 0
	for b.Loop() {
		parse(ring[i])

		i++
		if i == len(ring) {
			i = 0
		}
	}
}

// BenchmarkColdParse measures the uncached cost of parsing and scanning a single-use expression
// for each expression cache (condition, update, projection, placeholder scan). The expressions are
// built before the loop, so the allocations reported are the parser's alone.
func BenchmarkColdParse(b *testing.B) {
	b.Run("Condition", func(b *testing.B) {
		ring := coldParseRing(func(tag string) string { return "attribute_exists(#pk" + tag + ") AND #n" + tag + " >= :z" + tag })
		coldParseLoop(b, ring, func(expr string) bool {
			pc := parseCondition(expr)

			return len(pc.errs) == 0 && pc.staticErr == "" && pc.operandErr == nil && pc.syntaxDetail == ""
		}, func(expr string) { parseCondition(expr) })
	})

	b.Run("Update", func(b *testing.B) {
		ring := coldParseRing(func(tag string) string {
			return "SET #n" + tag + " = #n" + tag + " + :one" + tag + ", #st" + tag + " = :st" + tag
		})
		coldParseLoop(b, ring, func(expr string) bool {
			pu := parseUpdate(expr)

			return len(pu.errs) == 0 && pu.staticErr == "" && pu.operandErr == nil && pu.syntaxDetail == "" &&
				pu.sectionErr == "" && !pu.unsupported
		}, func(expr string) { parseUpdate(expr) })
	})

	b.Run("Projection", func(b *testing.B) {
		ring := coldParseRing(func(tag string) string { return "#st" + tag + ", tags, info.#nm" + tag })
		coldParseLoop(b, ring, func(expr string) bool {
			pp := parseProjection(expr)

			return len(pp.errs) == 0 && pp.staticErr == "" && pp.syntaxDetail == ""
		}, func(expr string) { parseProjection(expr) })
	})

	b.Run("PlaceholderScan", func(b *testing.B) {
		ring := coldParseRing(func(tag string) string {
			return "SET #n" + tag + " = #n" + tag + " + :one" + tag + ", #st" + tag + " = :st" + tag
		})
		coldParseLoop(b, ring, func(expr string) bool {
			scan := exprScan(expr)

			return len(scan.Names) == 2 && len(scan.Values) == 2 && scan.IndexSyntax == "" && scan.IndexRange == ""
		}, func(expr string) { exprScan(expr) })
	})
}
