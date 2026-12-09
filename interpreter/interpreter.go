package interpreter

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

var (
	// ErrSyntaxError when a syntax error is detected
	ErrSyntaxError = errors.New("Syntax error") //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors
	// ErrUnsupportedFeature when an expression or attribute type in not yet supported by the interpreter
	ErrUnsupportedFeature = errors.New("unsupported expression or attribute type")
)

// undeclaredAttributeNameError reports an expression that references an attribute name
// placeholder (#name) not declared in ExpressionAttributeNames. Its message mirrors
// DynamoDB's ValidationException wording; it unwraps to ErrSyntaxError so the same error
// gating that maps expression syntax errors to ValidationException also covers this case.
type undeclaredAttributeNameError struct {
	expressionType string
	name           string
}

func (e *undeclaredAttributeNameError) Error() string {
	//nolint:stylecheck,staticcheck,ST1005 // DynamoDB ValidationException wording (parity)
	return fmt.Sprintf(
		"Invalid %s: An expression attribute name used in the document path is not defined; attribute name: %s",
		e.expressionType, e.name,
	)
}

func (e *undeclaredAttributeNameError) Unwrap() error { return ErrSyntaxError }

// undeclaredAttributeValueError reports an expression that references an attribute value
// placeholder (:value) not declared in ExpressionAttributeValues. Like
// undeclaredAttributeNameError it unwraps to ErrSyntaxError.
type undeclaredAttributeValueError struct {
	expressionType string
	value          string
}

func (e *undeclaredAttributeValueError) Error() string {
	//nolint:stylecheck,staticcheck,ST1005 // DynamoDB ValidationException wording (parity)
	return fmt.Sprintf(
		"Invalid %s: An expression attribute value used in expression is not defined; attribute value: %s",
		e.expressionType, e.value,
	)
}

func (e *undeclaredAttributeValueError) Unwrap() error { return ErrSyntaxError }

// syntaxErrorAtToken reports a syntax error that names the token DynamoDB rejects, such as a
// placeholder used as a list index. Its message is DynamoDB's, with the expression label, and it
// unwraps to ErrSyntaxError like the other expression errors.
type syntaxErrorAtToken struct {
	expressionType string
	detail         string
}

func (e *syntaxErrorAtToken) Error() string {
	if e.detail == language.RedundantParentheses {
		return "Invalid " + e.expressionType + ": " + e.detail
	}

	return "Invalid " + e.expressionType + ": " + ErrSyntaxError.Error() + "; " + e.detail
}

func (e *syntaxErrorAtToken) Unwrap() error { return ErrSyntaxError }

// expressionMessageError is an error of an expression that DynamoDB words in its own text, such
// as a literal list index above the range or an update clause used twice. It is not a syntax error
// in DynamoDB's words, but it maps to the same ValidationException, so it unwraps to
// ErrSyntaxError like the other expression errors.
type expressionMessageError struct {
	expressionType string
	message        string
}

func (e *expressionMessageError) Error() string {
	return "Invalid " + e.expressionType + ": " + e.message
}

func (e *expressionMessageError) Unwrap() error { return ErrSyntaxError }

// emptyExpressionMessage is DynamoDB's error for an expression that is the empty string.
const emptyExpressionMessage = "The expression can not be empty;"

// EmptyExpressionError is DynamoDB's error for the expression with the given label that a request
// sent as "". Local reads it at the syntax step of that expression, ahead of its size and its
// syntax and after everything the request is checked for before the expressions (#336).
func EmptyExpressionError(label string) error {
	return &expressionMessageError{expressionType: label, message: emptyExpressionMessage}
}

// parseError is the error of an expression that did not parse: DynamoDB's syntax error with the
// token and its context, or, for the text the parser rejects without one, its own words.
func parseError(label, detail string, errs []string) error {
	if detail != "" {
		return &syntaxErrorAtToken{expressionType: label, detail: detail}
	}

	return &syntaxErrorAtToken{expressionType: label, detail: strings.TrimPrefix(strings.Join(errs, "; "), syntaxErrorPrefix)}
}

// syntaxAndStaticError returns the error of the first syntax error, or static error, that
// DynamoDB rejects before it checks any placeholder. A syntax error (a list index that is not a
// literal is one) in any expression comes first, as DynamoDB finds those while parsing; then the
// first problem of the text that needs no item (language.StaticError: a list index above the
// range, a function that is not one or is used where it is not allowed, a reserved word), or a
// clause of an update used twice, which it reports once the expression parsed. When that
// expression has a syntax error elsewhere, that error is the one DynamoDB reports, so it is
// returned: the error the parse of the same text gives, which no undefined placeholder or
// evaluation can come before.
func syntaxAndStaticError(exprs []LabeledExpression) error {
	for _, e := range exprs {
		if detail := syntaxDetailOf(e); detail != "" {
			return &syntaxErrorAtToken{expressionType: e.Label, detail: detail}
		}
	}

	for _, e := range exprs {
		if e.SkipSyntax || e.Expression == "" {
			continue
		}

		message, parseErr := staticErrorOf(e)
		if parseErr != nil {
			return parseErr
		}

		if message == "" {
			continue
		}

		return &expressionMessageError{expressionType: e.Label, message: message}
	}

	return nil
}

// syntaxDetailOf returns the detail of the first syntax error of e, parsed with the grammar of its
// kind, or "". The parses are cached. A native updater's text has no DynamoDB syntax to check.
func syntaxDetailOf(e LabeledExpression) string {
	if e.SkipSyntax || e.Expression == "" {
		return ""
	}

	switch e.Label {
	case "UpdateExpression":
		return parseUpdate(e.Expression).syntaxDetail
	case "ProjectionExpression":
		return parseProjection(e.Expression).syntaxDetail
	default:
		return parseCondition(e.Expression).syntaxDetail
	}
}

// staticErrorOf returns the static error of e (language.StaticError), parsed with the grammar of
// its kind, or the error of the update when it has a clause twice, which DynamoDB reports once the
// text parsed too. A syntax error is not here: syntaxAndStaticError returns it first. The parses are
// cached.
func staticErrorOf(e LabeledExpression) (message string, parseErr error) {
	switch e.Label {
	case "UpdateExpression":
		pu := parseUpdate(e.Expression)
		if len(pu.errs) != 0 {
			return "", updateParseError(pu)
		}

		return pu.staticErr, nil
	case "ProjectionExpression":
		return parseProjection(e.Expression).staticErr, nil
	default:
		return parseCondition(e.Expression).staticErr, nil
	}
}

// HasInvalidListIndex reports whether expression has a list index DynamoDB rejects before it
// checks the placeholders: a token that is not a literal, such as a placeholder, a literal with
// a leading zero, or a literal above 2147483647. Front ends use it to let that error win over
// the unused-placeholder checks, as DynamoDB does.
func HasInvalidListIndex(expression string) bool {
	scan := exprScan(expression)

	return scan.IndexSyntax != "" || scan.IndexRange != ""
}

// operandCountError reports a built-in function called with the wrong number of operands. Its
// message mirrors DynamoDB's ValidationException wording; like undeclaredAttributeNameError it
// unwraps to ErrSyntaxError so the same gating maps it to ValidationException.
type operandCountError struct {
	expressionType string
	cause          *language.OperandCountError
}

func (e *operandCountError) Error() string {
	return "Invalid " + e.expressionType + ": " + e.cause.Error()
}

func (e *operandCountError) Unwrap() error { return ErrSyntaxError }

// ValidateFunctionOperandCounts returns an error when the condition expression calls a built-in
// function with the wrong number of operands. DynamoDB rejects this before reading any item,
// so callers use it to fail even when no item would be evaluated. Expressions that don't parse
// are left to the evaluation that reports their syntax error. expressionType is the DynamoDB
// expression label used in the message (e.g. "FilterExpression").
func ValidateFunctionOperandCounts(expressionType, expression string) error {
	parsed := parseCondition(expression)
	if parsed.operandErr == nil {
		return nil
	}

	return &operandCountError{expressionType: expressionType, cause: parsed.operandErr}
}

// LabeledExpression is an expression with the DynamoDB label used in its error messages
// (e.g. "UpdateExpression", "FilterExpression").
type LabeledExpression struct {
	Label      string
	Expression string
	// SkipSyntax leaves the syntax of the expression unchecked: its text is that of a native
	// updater, a Go function, so only its placeholders are validated.
	SkipSyntax bool
	// Empty says the request sent the expression as "": Expression is "" too, and the expression
	// is an error ahead of every check of it (EmptyExpressionError), as it is not when the request
	// did not send it (#336).
	Empty bool
}

// ValidateExpressionAttributeNamesDeclared returns an error when an expression references an
// attribute name placeholder (#name) that is absent from aliases (ExpressionAttributeNames),
// matching DynamoDB which reports the first undeclared name in the order given. Expressions
// are scanned once and cached.
func ValidateExpressionAttributeNamesDeclared(aliases map[string]string, exprs ...LabeledExpression) error {
	if err := syntaxAndStaticError(exprs); err != nil {
		return err
	}

	for _, e := range exprs {
		names, _ := exprPlaceholders(e.Expression)
		if err := validateDeclaredNames(e.Label, names, aliases); err != nil {
			return err
		}
	}

	return nil
}

// ValidateExpressionAttributeValuesDeclared returns an error when an expression references an
// attribute value placeholder (:value) that is absent from values (ExpressionAttributeValues),
// matching DynamoDB which reports the first undefined value in the order given. Expressions
// are scanned once and cached.
func ValidateExpressionAttributeValuesDeclared(values map[string]*types.Item, exprs ...LabeledExpression) error {
	if err := syntaxAndStaticError(exprs); err != nil {
		return err
	}

	for _, e := range exprs {
		_, names := exprPlaceholders(e.Expression)
		if err := validateDeclaredValues(e.Label, names, values); err != nil {
			return err
		}
	}

	return nil
}

// ValidateExpressionPlaceholders checks the placeholders of all of a request's expressions:
// an undeclared name in any of them is reported before an undefined value, as DynamoDB does.
func ValidateExpressionPlaceholders(aliases map[string]string, values map[string]*types.Item, exprs ...LabeledExpression) error {
	if err := ValidateExpressionAttributeNamesDeclared(aliases, exprs...); err != nil {
		return err
	}

	return ValidateExpressionAttributeValuesDeclared(values, exprs...)
}

// ExpressionValuePlaceholders lists the value placeholders (:name) of the expressions, the
// placeholders of each expression in the order it names them, the expressions in the order given.
func ExpressionValuePlaceholders(exprs ...string) []string {
	var names []string

	for _, expr := range exprs {
		_, values := exprPlaceholders(expr)
		names = append(names, values...)
	}

	return names
}

// ValidateExpressionsInOrder checks the expressions of a write one at a time, in the order given,
// each in full before the next, as DynamoDB Local does for the UpdateExpression and the
// ConditionExpression of an update (#296): the syntax (a list index that is not a literal, a
// generic syntax error of an update), the static errors (a literal index above the range, a
// function that is not one or is used where it is not allowed, a reserved word: #338), then the
// operands (#368): in a condition one walk from left to right (an undeclared #name, an undefined
// :value, a function called with the wrong number of operands, one that needs a document path,
// an operand of a type it does not take), in an update the #names of the targets, then the #names,
// :values and operands of the actions from the last to the first. Across expressions it is not the order of ValidateExpressionPlaceholders,
// which reports every name before any value (#190, a Query).
func ValidateExpressionsInOrder(aliases map[string]string, values map[string]*types.Item, exprs ...LabeledExpression) error {
	for _, e := range exprs {
		if e.Empty {
			return EmptyExpressionError(e.Label)
		}

		// The text of a native updater is a Go function, not DynamoDB syntax.
		if !e.SkipSyntax {
			if err := CheckExpressionSize(e.Label, e.Expression); err != nil {
				return err
			}
		}

		if err := validateExpressionSyntax(e); err != nil {
			return err
		}

		if err := validateOperands(e, aliases, values); err != nil {
			return err
		}
	}

	return nil
}

// ValidateSearchExpression checks a FilterExpression or KeyConditionExpression of a Query or Scan
// in full, before any item is read, in the order DynamoDB Local does (#242): the syntax (a list
// index that is not a literal comes with it), the static errors (a literal list index above the
// range, a function that is not one or is used where it is not allowed, a reserved word: #338), and
// then the operands in one walk (#368): the first placeholder the request does not declare (an
// undeclared #name or an undefined :value), operand count, document path or operand type, whichever
// comes first in the text. Local checks the expressions of a search one at a time, each in full, so
// a caller passes them in request order.
func ValidateSearchExpression(label, expression string, aliases map[string]string, values map[string]*types.Item) error {
	if expression == "" {
		return nil
	}

	if err := CheckExpressionSize(label, expression); err != nil {
		return err
	}

	parsed := parseCondition(expression)

	if len(parsed.errs) != 0 {
		return conditionParseError(parsed, label)
	}

	// Only "" is no expression, and it was returned above: a blank one is a syntax error.
	if parsed.conditional == nil || parsed.conditional.Expression == nil {
		return &expressionMessageError{expressionType: label, message: emptyExpressionMessage}
	}

	if parsed.staticErr != "" {
		return &expressionMessageError{expressionType: label, message: parsed.staticErr}
	}

	return wrapOperandError(language.CheckConditionOperands(parsed.conditional.Expression, language.OperandChecker{
		Names: aliases, CheckNames: true, Values: values,
	}), label)
}

// ValidateSearchPlaceholders is the last part of ValidateSearchExpression: the first placeholder
// of the expression the request does not declare, in the order of the text. An expression a native
// matcher handles has no DynamoDB syntax to check, but its placeholders still must be declared.
func ValidateSearchPlaceholders(label, expression string, aliases map[string]string, values map[string]*types.Item) error {
	for _, name := range exprScan(expression).Order {
		if strings.HasPrefix(name, "#") {
			if _, ok := aliases[name]; !ok {
				return &undeclaredAttributeNameError{expressionType: label, name: name}
			}

			continue
		}

		if _, ok := values[name]; !ok {
			return &undeclaredAttributeValueError{expressionType: label, value: name}
		}
	}

	return nil
}

// validateOperands is the part of ValidateExpressionsInOrder that comes after the syntax and the
// static walk: the placeholders the request does not declare, the operand counts, the document
// paths and the operand types (language.CheckConditionOperands, language.CheckUpdateOperands),
// which Local reads in one walk. A condition goes from left to right; an update reads the #names of
// its targets first, then the #names, values and operands of its actions from the last to the
// first (#368, #407). An expression that is a native
// matcher's text, or does not parse, has only its placeholders checked, the names, then the values.
func validateOperands(e LabeledExpression, aliases map[string]string, values map[string]*types.Item) error {
	// An absent expression: nothing to walk, and no lock of the parse caches on every
	// unconditional write. A blank one is not absent, its syntax error was found before.
	if e.Expression == "" {
		return nil
	}

	if !e.SkipSyntax {
		if e.Label == "UpdateExpression" {
			if pu := parseUpdate(e.Expression); len(pu.errs) == 0 && pu.stmt != nil {
				// The targets first, from the last action to the first: a path that overlaps another
				// comes before the placeholders of the operands (#164).
				if err := wrapOperandError(language.CheckUpdateTargets(pu.stmt, aliases), e.Label); err != nil {
					return err
				}

				return wrapOperandError(language.CheckUpdateOperands(pu.stmt, language.OperandChecker{Names: aliases, CheckNames: true, Values: values}), e.Label)
			}
		} else if pc := parseCondition(e.Expression); len(pc.errs) == 0 && pc.conditional != nil && pc.conditional.Expression != nil {
			return wrapOperandError(language.CheckConditionOperands(pc.conditional.Expression, language.OperandChecker{
				Names: aliases, CheckNames: true, Values: values,
			}), e.Label)
		}
	}

	names, valueNames := exprPlaceholders(e.Expression)

	if err := validateDeclaredNames(e.Label, names, aliases); err != nil {
		return err
	}

	return validateDeclaredValues(e.Label, valueNames, values)
}

// wrapOperandError words an error of the operand walk as the error of an expression with the given
// label: an operand count, a document path or an operand type are DynamoDB's text with the label of
// the expression, and so is an undeclared placeholder.
func wrapOperandError(err error, label string) error {
	if err == nil {
		return nil
	}

	var count *language.OperandCountError
	if errors.As(err, &count) {
		return &operandCountError{expressionType: label, cause: count}
	}

	var msg *language.OperandMessageError
	if errors.As(err, &msg) {
		return &expressionMessageError{expressionType: label, message: msg.Message}
	}

	var undeclared *language.UndeclaredPlaceholderError
	if errors.As(err, &undeclared) {
		if undeclared.Name[0] == '#' {
			return &undeclaredAttributeNameError{expressionType: label, name: undeclared.Name}
		}

		return &undeclaredAttributeValueError{expressionType: label, value: undeclared.Name}
	}

	return err
}

// validateExpressionSyntax is the part of ValidateExpressionsInOrder that needs no placeholders.
// An update expression is parsed in full, so its syntax errors come before the condition is
// looked at; the other kinds report their list index errors, and leave the rest of their syntax
// to the evaluation.
func validateExpressionSyntax(e LabeledExpression) error {
	if e.Label != "UpdateExpression" {
		return syntaxAndStaticError([]LabeledExpression{e})
	}

	if e.SkipSyntax {
		return nil
	}

	if e.Expression == "" {
		return nil
	}

	// Only an empty expression is absent: DynamoDB Local reads a whitespace-only one as text
	// and reports a syntax error, as it does for a bare SET.
	pu := parseUpdate(e.Expression)

	// An unsupported feature too: it is the update's error, so it comes before the condition's.
	// (The parser marks none today, so no expression reaches that text.)
	if len(pu.errs) != 0 {
		return updateParseError(pu)
	}

	if pu.staticErr != "" {
		return &expressionMessageError{expressionType: e.Label, message: pu.staticErr}
	}

	return nil
}

// HasUndeclaredExpressionAttributeNames reports whether expression references a name placeholder
// that declared rejects. Front ends use it to let the undeclared-name error win over the
// unused-name and unused-value ones, as DynamoDB does.
func HasUndeclaredExpressionAttributeNames(expression string, declared func(string) bool) bool {
	names, _ := exprPlaceholders(expression)

	return slices.ContainsFunc(names, func(name string) bool { return !declared(name) })
}

// UnusedPlaceholders returns, sorted, the keys of aliases and of values that none of the
// expressions uses: DynamoDB rejects them once the expressions are valid. A placeholder is used
// when it is a token of an expression, not when its text is part of another (":p" is not used by
// ":pp"). valueExprs are the expressions that can use a value, nameExprs the ones that can use a
// name.
func UnusedPlaceholders(aliases map[string]string, values map[string]*types.Item, nameExprs, valueExprs []string) (names, vals []string) {
	// The placeholders of an expression are cached; each expression is looked up once, into a small
	// stack array, so a request whose placeholders are all used allocates nothing here (D6).
	var nameBuf, valueBuf [4][]string

	usedNames := appendPlaceholders(nameBuf[:0], nameExprs, true)
	usedValues := appendPlaceholders(valueBuf[:0], valueExprs, false)

	for name := range aliases {
		if !placeholderUsed(name, usedNames) {
			names = append(names, name)
		}
	}

	for name := range values {
		if !placeholderUsed(name, usedValues) {
			vals = append(vals, name)
		}
	}

	slices.Sort(names)
	slices.Sort(vals)

	return names, vals
}

// appendPlaceholders appends the #names (or the :values) of each non-empty expression, from the
// cache. The lists are shared and must not be modified.
func appendPlaceholders(dst [][]string, expressions []string, isName bool) [][]string {
	for _, e := range expressions {
		if e == "" {
			continue
		}

		n, v := exprPlaceholders(e)
		if isName {
			dst = append(dst, n)
		} else {
			dst = append(dst, v)
		}
	}

	return dst
}

// placeholderUsed reports whether one of the lists has the placeholder.
func placeholderUsed(placeholder string, lists [][]string) bool {
	for _, list := range lists {
		if slices.Contains(list, placeholder) {
			return true
		}
	}

	return false
}

// HasUndeclaredExpressionAttributeValues reports whether expression references a value
// placeholder that declared rejects. Front ends use it to let the undefined-value error win
// over the unused-value one, as DynamoDB does.
func HasUndeclaredExpressionAttributeValues(expression string, declared func(string) bool) bool {
	_, values := exprPlaceholders(expression)

	return slices.ContainsFunc(values, func(name string) bool { return !declared(name) })
}

// ExpressionType type of the evaluated expression
type ExpressionType string

const (
	// ExpressionTypeKey expression used to evalute primary key values
	ExpressionTypeKey ExpressionType = "key"
	// ExpressionTypeFilter expression used to filter items
	ExpressionTypeFilter ExpressionType = "filter"
	// ExpressionTypeConditional expression used for conditional writes
	ExpressionTypeConditional ExpressionType = "conditional"
)

// MatchInput parameters to use match function
type MatchInput struct {
	TableName      string
	Expression     string
	ExpressionType ExpressionType
	Item           map[string]*types.Item
	Attributes     map[string]*types.Item
	Aliases        map[string]string
}

// UpdateInput parameters to use Update function
type UpdateInput struct {
	TableName  string
	Expression string
	Item       map[string]*types.Item
	Attributes map[string]*types.Item
	Aliases    map[string]string
}

// Interpreter types expression interpreter interface
type Interpreter interface {
	Match(input MatchInput) (bool, error)
	Update(input UpdateInput) error
}

// MatcherLookup is implemented by an Interpreter that can tell whether it owns the text of an
// expression of a table. The table then skips the DynamoDB syntax check of that text.
type MatcherLookup interface {
	HasMatcher(tablename, expression string, kind ExpressionType) bool
}

// UpdaterLookup is the update-expression counterpart of MatcherLookup.
type UpdaterLookup interface {
	HasUpdater(tablename, expression string) bool
}

// TableForgetter is implemented by an Interpreter that keeps state per table name. The front
// ends call ForgetTable when a table is deleted, so a table created later under the same name
// starts clean.
type TableForgetter interface {
	ForgetTable(tablename string)
}
