package interpreter

import (
	"errors"
	"fmt"
	"strings"

	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

// ProjectInput parameters for Project.
type ProjectInput struct {
	Expression string
	Item       map[string]*types.Item
	Aliases    map[string]string
}

// Language interpreter
type Language struct {
	Debug bool
}

// Match evalute the item with given expression and attributes
func (li *Language) Match(input MatchInput) (bool, error) {
	parsed := parseCondition(input.Expression)
	conditional := parsed.conditional

	if len(parsed.errs) != 0 {
		return false, conditionParseError(parsed, matchExpressionLabel(input.ExpressionType))
	}

	if parsed.staticErr != "" {
		return false, &expressionMessageError{expressionType: matchExpressionLabel(input.ExpressionType), message: parsed.staticErr}
	}

	// Only "" is no expression: a blank one is a syntax error, found above.
	if conditional.Expression == nil {
		return false, &expressionMessageError{expressionType: matchExpressionLabel(input.ExpressionType), message: emptyExpressionMessage}
	}

	// The placeholders, operand counts, document paths and operand types, in one walk (#368).
	if err := wrapOperandError(language.CheckConditionOperands(conditional.Expression, language.OperandChecker{
		Names: input.Aliases, CheckNames: true, Values: input.Attributes,
	}), matchExpressionLabel(input.ExpressionType)); err != nil {
		return false, err
	}

	// The environment only reads the item, the values and the aliases, and converts only the
	// attributes the expression reads.
	env := language.NewEnvironment()
	env.Aliases = input.Aliases
	env.AddSource(input.Item)
	env.AddSource(input.Attributes)

	result := language.Eval(conditional, env)
	if err := env.LoadError(); err != nil {
		return false, fmt.Errorf("%w: %s", ErrUnsupportedFeature, err.Error())
	}

	if li.Debug {
		fmt.Printf("evaluating: %q\nin: %s\n$>%s\n", conditional, env, result.Inspect())
	}

	if result.Type() == language.ObjectTypeError {
		return false, conditionEvaluationError(input.ExpressionType, result)
	}

	return result == language.TRUE, nil
}

// conditionEvaluationError is the error of a condition whose evaluation failed with result: DynamoDB's
// own text, or a syntax error for one the checks before the evaluation should have found.
func conditionEvaluationError(expressionType ExpressionType, result language.Object) error {
	if err := bareEvaluationError(matchExpressionLabel(expressionType), result); err != nil {
		return err
	}

	if expressionType == ExpressionTypeKey {
		return fmt.Errorf("Invalid KeyConditionExpression: %w; %s", ErrSyntaxError, result.Inspect()) //nolint:staticcheck,ST1005 // DynamoDB ValidationException wording (parity)
	}

	return fmt.Errorf("%w: %s", ErrSyntaxError, result.Inspect())
}

// bareEvaluationError is the error of an evaluation that failed with DynamoDB's own text, labeled
// with the expression it was found in, or nil for any other result.
func bareEvaluationError(label string, result language.Object) error {
	if errObj, ok := result.(*language.Error); ok && errObj.Bare {
		return &expressionMessageError{expressionType: label, message: errObj.Message}
	}

	return nil
}

// matchExpressionLabel maps a MatchInput expression type to its DynamoDB expression label
// used in ValidationException messages.
func matchExpressionLabel(t ExpressionType) string {
	switch t {
	case ExpressionTypeKey:
		return "KeyConditionExpression"
	case ExpressionTypeFilter:
		return "FilterExpression"
	default:
		return "ConditionExpression"
	}
}

// conditionParseError is the error of a condition, filter or key condition expression that did
// not parse, for the Match of the same text.
func conditionParseError(parsed *parsedCondition, label string) error {
	return parseError(label, parsed.syntaxDetail, parsed.errs)
}

// projectionParseError is the error of a projection expression that did not parse.
func projectionParseError(pp *parsedProjection) error {
	return parseError("ProjectionExpression", pp.syntaxDetail, pp.errs)
}

// updateParseError is the error of an update expression that did not parse.
func updateParseError(pu *parsedUpdate) error {
	if pu.syntaxDetail == "" && pu.sectionErr != "" {
		return &expressionMessageError{expressionType: "UpdateExpression", message: pu.sectionErr}
	}

	if pu.syntaxDetail == "" && pu.unsupported {
		return fmt.Errorf("%w: %s", ErrUnsupportedFeature, strings.Join(pu.errs, "\n"))
	}

	return parseError("UpdateExpression", pu.syntaxDetail, pu.errs)
}

// CheckedProjection is a projection expression that passed CheckProjection, ready for
// ProjectChecked. It carries the parse and the aliases it was checked against, so the checks run
// once per request.
type CheckedProjection struct {
	exprs   []language.Expression
	aliases map[string]string
}

// CheckProjection returns the error DynamoDB reports for a projection expression: the syntax
// first, then a #name missing from aliases, two paths that overlap ("Two document paths overlap
// with each other") or two paths that conflict, one stepping into a map and the other into a list
// ("Two document paths conflict with each other"). Which of them wins is decided from the last path to
// the first (#435), and the pair named is the first of the text (#473). It needs no item, so a request can reject a bad projection up front and project with the result
// afterwards.
func CheckProjection(expr string, aliases map[string]string) (*CheckedProjection, error) {
	if err := CheckExpressionSize("ProjectionExpression", expr); err != nil {
		return nil, err
	}

	pp := parseProjection(expr)

	if len(pp.errs) != 0 {
		return nil, projectionParseError(pp)
	}

	if pp.staticErr != "" {
		return nil, &expressionMessageError{expressionType: "ProjectionExpression", message: pp.staticErr}
	}

	// Which error wins is decided from the last path to the first: a #name the request does not declare and two paths that overlap
	// are found in the one walk, as Local does (#435).
	if err := wrapOperandError(language.CheckDocumentPaths(pp.exprs, aliases), "ProjectionExpression"); err != nil {
		return nil, err
	}

	if err := CheckExpressionTotalSize("ProjectionExpression", expr, aliases, nil); err != nil {
		return nil, err
	}

	return &CheckedProjection{exprs: pp.exprs, aliases: aliases}, nil
}

// RootAttributes returns the top-level attributes the projection reads, once each, in order of
// first appearance. It reads the parse CheckProjection kept, so it costs no new parse.
func (c *CheckedProjection) RootAttributes() []string {
	return language.RootAttributes(c.aliases, c.exprs...)
}

// FilterRootAttributes returns the top-level attributes a filter (or condition) expression
// reads, once each, in order of first appearance. It reads the cached parse. An expression that
// does not parse reads none: its syntax error is reported where the expression is evaluated.
func FilterRootAttributes(expr string, aliases map[string]string) []string {
	parsed := parseCondition(expr)
	if len(parsed.errs) != 0 || parsed.conditional == nil {
		return nil
	}

	return language.RootAttributes(aliases, parsed.conditional.Expression)
}

// NestedRootAttributes returns the top-level attributes the projection goes into with a map
// lookup or a list index, once each, in order of first appearance.
func (c *CheckedProjection) NestedRootAttributes() []string {
	return language.NestedRootAttributes(c.aliases, c.exprs...)
}

// FilterNestedRootAttributes returns the top-level attributes a filter (or condition)
// expression goes into with a map lookup or a list index, once each, in order of first
// appearance. An expression that does not parse reads none.
func FilterNestedRootAttributes(expr string, aliases map[string]string) []string {
	parsed := parseCondition(expr)
	if len(parsed.errs) != 0 || parsed.conditional == nil {
		return nil
	}

	return language.NestedRootAttributes(aliases, parsed.conditional.Expression)
}

// KeyConditionNestedRootAttributes is FilterNestedRootAttributes for a key condition. It
// reports ok false when the expression does not parse: DynamoDB reports that syntax error
// before it looks at the paths.
func KeyConditionNestedRootAttributes(expr string, aliases map[string]string) ([]string, bool) {
	parsed := parseCondition(expr)
	if len(parsed.errs) != 0 || parsed.conditional == nil {
		return nil, false
	}

	return language.NestedRootAttributes(aliases, parsed.conditional.Expression), true
}

// Project evaluates a projection expression and returns a new attribute map containing only the requested paths.
func (li *Language) Project(input ProjectInput) (map[string]*types.Item, error) {
	checked, err := CheckProjection(input.Expression, input.Aliases)
	if err != nil {
		return nil, err
	}

	return li.ProjectChecked(checked, input.Item)
}

// ProjectChecked projects item with a projection CheckProjection already accepted.
func (li *Language) ProjectChecked(checked *CheckedProjection, itemIn map[string]*types.Item) (map[string]*types.Item, error) {
	exprs := checked.exprs

	env := language.NewEnvironment()
	env.Aliases = checked.aliases
	env.AddSource(itemIn)

	out := map[string]*types.Item{}

	var padded []*types.Item

	for _, expr := range exprs {
		result := language.Eval(expr, env)
		if err := env.LoadError(); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrUnsupportedFeature, err.Error())
		}

		if language.IsUndefinedObject(result) {
			continue
		}

		if result.Type() == language.ObjectTypeError {
			if err := bareEvaluationError("ProjectionExpression", result); err != nil {
				return nil, err
			}

			return nil, fmt.Errorf("%w: %s", ErrSyntaxError, result.Inspect())
		}

		path, err := language.ExtractPath(expr, env)
		if err != nil {
			return nil, fmt.Errorf("%w: %s", ErrSyntaxError, err.Error())
		}

		val := result.ToDynamoDB()
		padded = append(padded, language.SetProjectedPath(out, path, val)...)
	}

	language.CompactPaddedLists(padded)

	return out, nil
}

// buildAliases is the alias map of an update. The interpreter only reads it, so it is the input's.
func buildAliases(input UpdateInput) map[string]string {
	return input.Aliases
}

// UpdateTargetPaths returns the document path of every attribute an update expression writes,
// from the cached parse of expression. A blank or invalid expression has no paths: Update
// reports the error.
func UpdateTargetPaths(expression string, aliases map[string]string) [][]language.PathElement {
	pu := parseUpdate(expression)
	if len(pu.errs) != 0 {
		return nil
	}

	return language.UpdateTargetPaths(pu.stmt, aliases)
}

// UpdateStoredTargetPaths is UpdateTargetPaths for the SET and ADD targets only, the paths whose
// names the update stores (#344).
func UpdateStoredTargetPaths(expression string, aliases map[string]string) [][]language.PathElement {
	pu := parseUpdate(expression)
	if len(pu.errs) != 0 {
		return nil
	}

	return language.UpdateStoredTargetPaths(pu.stmt, aliases)
}

// UpdateOperandBytes is language.UpdateOperandBytes for the cached parse of an update expression:
// the bytes of the target names and of the values of its SET and ADD actions (#343). ok is false
// when the expression cannot be sized because the write reports an error of it first: it does not
// parse, a name has no alias or a value placeholder no value, or a function has the wrong number of
// operands.
func UpdateOperandBytes(expression string, aliases map[string]string, values map[string]*types.Item, size func(*types.Item) int) (total int64, ok bool) {
	if expression == "" {
		return 0, false
	}

	if err := ValidateExpressionsInOrder(aliases, values, LabeledExpression{Label: "UpdateExpression", Expression: expression}); err != nil {
		return 0, false
	}

	pu := parseUpdate(expression)
	if len(pu.errs) != 0 || pu.operandErr != nil {
		return 0, false
	}

	return language.UpdateOperandBytes(pu.stmt, aliases, values, size), true
}

// UpdateNestedRootAttributes returns the top-level attributes an update expression goes into with
// a map lookup or a list index, in a target or an operand, once each, in order of first
// appearance. An expression that does not parse reads none.
func UpdateNestedRootAttributes(expression string, aliases map[string]string) []string {
	pu := parseUpdate(expression)
	if len(pu.errs) != 0 {
		return nil
	}

	return language.UpdateNestedRootAttributes(pu.stmt, aliases)
}

// Update change the item with given expression and attributes
func (li *Language) Update(input UpdateInput) error {
	pu := parseUpdate(input.Expression)
	update := pu.stmt

	aliases := buildAliases(input)
	env := language.NewEnvironment()
	env.Aliases = aliases

	if len(pu.errs) != 0 {
		return updateParseError(pu)
	}

	if pu.staticErr != "" {
		return &expressionMessageError{expressionType: "UpdateExpression", message: pu.staticErr}
	}

	if err := wrapOperandError(language.CheckUpdateTargets(update, aliases), "UpdateExpression"); err != nil {
		return err
	}

	// The actions' operands: #names, values, operand counts, document paths and operand types, in
	// one walk from the last action to the first (#368, #407).
	if err := wrapOperandError(language.CheckUpdateOperands(update, language.OperandChecker{Names: aliases, CheckNames: true, Values: input.Attributes}), "UpdateExpression"); err != nil {
		return err
	}

	// The environment converts only the attributes the expression reads, and Apply writes back
	// only those: the item is not changed before then.
	env.AddSource(input.Item)
	env.AddSource(input.Attributes)

	result := language.EvalUpdate(update, env)

	// After the evaluation, as Match does: the environment holds what the update read and set.
	if li.Debug {
		fmt.Printf("evaluating: %q\nin: %s\n$>%s\n", update, env, result.Inspect())
	}

	if err := env.LoadError(); err != nil {
		return fmt.Errorf("%w: %s", ErrUnsupportedFeature, err.Error())
	}

	if result.Type() == language.ObjectTypeError {
		// Local reports a missing operand or an invalid document path from the last action to the
		// first (#215): read the item again, the failed evaluation has changed the first one.
		walk := language.NewEnvironment()
		walk.Aliases = aliases
		walk.AddSource(input.Item)
		walk.AddSource(input.Attributes)

		result = language.UpdateErrorInWalkOrder(update, walk, result)

		// The walk reads actions the failed evaluation did not reach: an attribute of theirs it
		// cannot convert is unsupported, as it was when every attribute was converted first.
		if err := walk.LoadError(); err != nil {
			return fmt.Errorf("%w: %s", ErrUnsupportedFeature, err.Error())
		}

		if err := bareEvaluationError("UpdateExpression", result); err != nil {
			return err
		}

		if errObj, ok := result.(*language.Error); ok {
			return errors.New(errObj.Message)
		}

		return errors.New(result.Inspect())
	}

	attributes := make(map[string]bool, len(input.Attributes))
	for key := range input.Attributes {
		attributes[key] = true
	}

	env.Apply(input.Item, aliases, attributes)

	return nil
}
