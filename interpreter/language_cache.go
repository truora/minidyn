package interpreter

import (
	"sync"

	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

// maxParsedExpressions bounds the parsed-expression cache. Expressions in tests are usually a
// small fixed set; generated ones (e.g. with unique placeholders) just reset the cache.
const maxParsedExpressions = 1024

// parsedCondition is a condition expression parsed once and reused for every item a request
// evaluates. The AST is never modified by evaluation, so sharing it is safe.
type parsedCondition struct {
	conditional *language.ConditionalExpression
	errs        []string
	// names are the #names the expression uses, in order of first appearance, shared with the
	// placeholder cache so alias validation doesn't need to lex the expression again.
	names []string
	// values are the :values the expression uses, in order of first appearance.
	values []string
	// operandErr is the first built-in call with the wrong number of operands, if any.
	operandErr *language.OperandCountError
	// staticErr is DynamoDB's text for the first problem the expression has before any item is
	// read (language.StaticError): a list index above the range, a function that is not one or
	// is used where it is not allowed, or a reserved word in a path. It is "" when there is none.
	staticErr string
	// syntaxDetail is the detail (`token: "=", near: "= ="`) of the first syntax error, or "".
	syntaxDetail string
}

// conditionCache maps expression text to its parsed form. Parsing depends only on the text,
// so one process-wide cache serves every Language (which tables copy by value).
var conditionCache = struct {
	mu sync.Mutex
	m  map[string]*parsedCondition
}{m: map[string]*parsedCondition{}}

// placeholderCache maps expression text to its #names and :values, scanned in one lexer pass
// together with its first list index problems.
// Placeholders don't depend on the expression kind, so the cache serves condition, filter, key
// condition, projection and update expressions alike.
var placeholderCache = struct {
	mu sync.Mutex
	m  map[string]language.ExpressionScan
}{m: map[string]language.ExpressionScan{}}

// exprScan returns what one lexer pass finds in expr: its #names and :values in order of first
// appearance, and the first list index that is not an integer literal. It lexes expr only on
// first use. The returned slices are shared and must not be modified.
func exprScan(expr string) language.ExpressionScan {
	placeholderCache.mu.Lock()
	defer placeholderCache.mu.Unlock()

	if scan, ok := placeholderCache.m[expr]; ok {
		return scan
	}

	scan := language.ScanExpression(expr)

	if len(placeholderCache.m) >= maxParsedExpressions {
		clear(placeholderCache.m)
	}

	placeholderCache.m[expr] = scan

	return scan
}

// exprPlaceholders returns the #names and :values expr uses, lexing it only on first use. The
// returned slices are shared and must not be modified.
func exprPlaceholders(expr string) (names, values []string) {
	scan := exprScan(expr)

	return scan.Names, scan.Values
}

// cachedPlaceholders reports how many expressions have cached placeholders (for tests).
func cachedPlaceholders() int {
	placeholderCache.mu.Lock()
	defer placeholderCache.mu.Unlock()

	return len(placeholderCache.m)
}

// syntaxErrorPrefix starts the message of a syntax error that carries DynamoDB's token and context.
const syntaxErrorPrefix = "Syntax error; "

// syntaxMessage is the message of the first syntax problem of a text, from the detail CheckSyntax
// gives: a syntax error that names its token, or a complaint DynamoDB words as its own.
func syntaxMessage(detail string) string {
	if detail == language.RedundantParentheses {
		return detail
	}

	return syntaxErrorPrefix + detail
}

// checkSyntax is language.CheckSyntax for a text that is an expression: the empty text is no
// expression, which the callers treat before they parse it.
func checkSyntax(kind language.SyntaxKind, expr string) string {
	if expr == "" {
		return ""
	}

	return language.CheckSyntax(kind, expr)
}

// parseCondition returns the parsed form of expr, parsing it on first use.
func parseCondition(expr string) *parsedCondition {
	conditionCache.mu.Lock()
	defer conditionCache.mu.Unlock()

	if pc, ok := conditionCache.m[expr]; ok {
		return pc
	}

	pc := &parsedCondition{}
	pc.names, pc.values = exprPlaceholders(expr)

	if detail := checkSyntax(language.ConditionSyntax, expr); detail != "" {
		pc.conditional = &language.ConditionalExpression{}
		pc.syntaxDetail = detail
		pc.errs = []string{syntaxMessage(detail)}
	} else {
		p := language.NewParser(language.NewLexer(expr))
		pc.conditional = p.ParseConditionalExpression()
		pc.errs = p.Errors()

		if len(pc.errs) == 0 {
			pc.staticErr = language.StaticError(language.ConditionSyntax, pc.conditional.Expression)
		}
	}

	if len(pc.errs) == 0 && pc.conditional != nil {
		pc.operandErr = language.FindOperandCountError(pc.conditional)
	}

	if len(conditionCache.m) >= maxParsedExpressions {
		clear(conditionCache.m)
	}

	conditionCache.m[expr] = pc

	return pc
}

// cachedConditions reports how many expressions are cached (for tests).
func cachedConditions() int {
	conditionCache.mu.Lock()
	defer conditionCache.mu.Unlock()

	return len(conditionCache.m)
}

// parsedUpdate is an update expression parsed once, like parsedCondition.
type parsedUpdate struct {
	stmt         *language.UpdateStatement
	errs         []string
	unsupported  bool
	operandErr   *language.OperandCountError
	staticErr    string
	syntaxDetail string
	// sectionErr is DynamoDB's text for an update clause that appears twice, or for the static
	// problem that comes before it in the text, or "".
	sectionErr string
}

// updateCache maps update expression text to its parsed form, bounded by maxParsedExpressions.
var updateCache = struct {
	mu sync.Mutex
	m  map[string]*parsedUpdate
}{m: map[string]*parsedUpdate{}}

// parseUpdate returns the parsed form of an update expression, parsing it on first use.
func parseUpdate(expr string) *parsedUpdate {
	updateCache.mu.Lock()
	defer updateCache.mu.Unlock()

	if pu, ok := updateCache.m[expr]; ok {
		return pu
	}

	pu := &parsedUpdate{}

	if detail := checkSyntax(language.UpdateSyntax, expr); detail != "" {
		pu.stmt = &language.UpdateStatement{}
		pu.syntaxDetail = detail
		pu.errs = []string{syntaxMessage(detail)}
	} else {
		p := language.NewUpdateParser(language.NewLexer(expr))
		pu.stmt = p.ParseUpdateExpression()
		pu.errs = p.Errors()
		pu.unsupported = p.IsUnsupportedExpression()
		pu.sectionErr = p.DuplicateClauseError()

		if ue, ok := pu.stmt.Expression.(*language.UpdateExpression); ok && pu.sectionErr != "" {
			// Local reports a problem of the text up to the end of the clause that repeats, a
			// function that is not one for example, before the repetition (#407).
			read := &language.UpdateExpression{Expressions: ue.Expressions[:min(p.DuplicateClauseActions(), len(ue.Expressions))]}

			if msg := language.StaticError(language.UpdateSyntax, read); msg != "" {
				pu.sectionErr = msg
			}
		}

		if len(pu.errs) == 0 && pu.stmt != nil {
			pu.staticErr = language.StaticError(language.UpdateSyntax, pu.stmt.Expression)
		}
	}

	if len(pu.errs) == 0 && pu.stmt != nil {
		pu.operandErr = language.FindOperandCountError(pu.stmt)
	}

	if len(updateCache.m) >= maxParsedExpressions {
		clear(updateCache.m)
	}

	updateCache.m[expr] = pu

	return pu
}

// cachedUpdates reports how many update expressions are cached (for tests).
func cachedUpdates() int {
	updateCache.mu.Lock()
	defer updateCache.mu.Unlock()

	return len(updateCache.m)
}

// validateDeclaredNames reports the first #name missing from aliases.
func validateDeclaredNames(expressionType string, names []string, aliases map[string]string) error {
	for _, name := range names {
		if _, ok := aliases[name]; !ok {
			return &undeclaredAttributeNameError{expressionType: expressionType, name: name}
		}
	}

	return nil
}

// validateDeclaredValues reports the first :value missing from values.
func validateDeclaredValues(expressionType string, placeholders []string, values map[string]*types.Item) error {
	for _, name := range placeholders {
		if _, ok := values[name]; !ok {
			return &undeclaredAttributeValueError{expressionType: expressionType, value: name}
		}
	}

	return nil
}

// parsedProjection is a projection expression parsed once, like parsedCondition.
type parsedProjection struct {
	exprs        []language.Expression
	errs         []string
	staticErr    string
	syntaxDetail string
}

// projectionCache maps projection expression text to its parsed form, bounded by
// maxParsedExpressions.
var projectionCache = struct {
	mu sync.Mutex
	m  map[string]*parsedProjection
}{m: map[string]*parsedProjection{}}

// parseProjection returns the parsed form of a projection expression, parsing it on first use.
func parseProjection(expr string) *parsedProjection {
	projectionCache.mu.Lock()
	defer projectionCache.mu.Unlock()

	if pp, ok := projectionCache.m[expr]; ok {
		return pp
	}

	pp := &parsedProjection{}

	if detail := checkSyntax(language.ProjectionSyntax, expr); detail != "" {
		pp.syntaxDetail = detail
		pp.errs = []string{syntaxMessage(detail)}
	} else {
		p := language.NewParser(language.NewLexer(expr))
		pp.exprs = p.ParseProjectionExpression()
		pp.errs = p.Errors()

		if len(pp.errs) == 0 {
			pp.staticErr = language.StaticError(language.ProjectionSyntax, pp.exprs...)
		}
	}

	if len(projectionCache.m) >= maxParsedExpressions {
		clear(projectionCache.m)
	}

	projectionCache.m[expr] = pp

	return pp
}

// cachedProjections reports how many projection expressions are cached (for tests).
func cachedProjections() int {
	projectionCache.mu.Lock()
	defer projectionCache.mu.Unlock()

	return len(projectionCache.m)
}
