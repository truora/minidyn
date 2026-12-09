package core

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// DynamoDB's texts for the pre-checks of ExpressionAttributeNames and ExpressionAttributeValues,
// shared by every front end and by the Query and Scan checks (D2, D10).
const (
	MsgNamesOnlyWithExpressions  = "ExpressionAttributeNames can only be specified when using expressions"
	MsgValuesOnlyWithExpressions = "ExpressionAttributeValues can only be specified when using expressions"
	MsgUnusedNames               = "Value provided in ExpressionAttributeNames unused in expressions"
	MsgUnusedValues              = "Value provided in ExpressionAttributeValues unused in expressions"
	MsgInvalidNameKey            = "ExpressionAttributeNames contains invalid key"
	MsgInvalidValueKey           = "ExpressionAttributeValues contains invalid key"
)

// ValidateExpressionKeys is the check DynamoDB Local runs before the numbers, the sizes and the
// expressions of a request: names, then values, sent with no expression to use them, then the keys
// of the names and of the values. TransactGetItems calls it for each item, and GetItem calls it
// before its projection. PutItem, DeleteItem and UpdateItem run the two parts at their own places
// in DynamoDB's order (#243). A TransactWriteItems gets the same order from ValidateWriteValues,
// whose validateWriteItemKeys checks the keys of each item once, so no front end calls it (#140).
//
// empty holds the expressions of the request that were sent as "", whose texts are "" here: the
// request did send them, so they are expressions, as a text of whitespace is (#336).
func ValidateExpressionKeys(empty types.ExpressionSet, exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	if mapsWithoutExpression(empty, exprNames, len(exprValueKeys), genericExpressions) {
		return mapsNeedExpressionError(exprNames, exprValueKeys)
	}

	if err := checkNameKeys(exprNames); err != nil {
		return err
	}

	if name, ok := lowestBadKey(slices.Values(exprValueKeys), false); ok {
		return placeholderKeyError(false, name)
	}

	return nil
}

// validateMapsNeedExpression is the first part of ValidateExpressionKeys, for a write whose values
// are the core's: names, then values, sent with no expression to use them. PutItem, DeleteItem and
// UpdateItem run it ahead of the key. Then, as Local does (#243): PutItem checks the key,
// ReturnValuesOnConditionCheckFailure and the keys of the placeholders; DeleteItem checks
// ReturnValuesOnConditionCheckFailure, the key and the keys of the placeholders; UpdateItem
// checks the key and the keys of the placeholders, and ReturnValuesOnConditionCheckFailure near
// the end, after the nested key path of the condition.
func validateMapsNeedExpression(empty types.ExpressionSet, exprNames map[string]string, exprValues map[string]*types.Item, genericExpressions ...string) error {
	if !mapsWithoutExpression(empty, exprNames, len(exprValues), genericExpressions) {
		return nil
	}

	return mapsNeedExpressionError(exprNames, slices.Collect(maps.Keys(exprValues)))
}

// validatePlaceholderKeys is the second part of ValidateExpressionKeys: the keys of the names, then
// of the values.
func validatePlaceholderKeys(exprNames map[string]string, exprValues map[string]*types.Item) error {
	if err := checkNameKeys(exprNames); err != nil {
		return err
	}

	if name, ok := lowestBadKey(maps.Keys(exprValues), false); ok {
		return placeholderKeyError(false, name)
	}

	return nil
}

// mapsWithoutExpression reports whether the request has names or values and no expression to use
// them. Only "" is no expression, unless it was sent: a text of whitespace is one, as in DynamoDB.
func mapsWithoutExpression(empty types.ExpressionSet, exprNames map[string]string, valueCount int, genericExpressions []string) bool {
	return (len(exprNames) > 0 || valueCount > 0) && !hasExpression(empty, genericExpressions)
}

// mapsNeedExpressionError is the error of mapsWithoutExpression: names are rejected first, then
// values, ahead of any key. The text is DynamoDB's; the keys go in the detail.
func mapsNeedExpressionError(exprNames map[string]string, valueKeys []string) error {
	if len(exprNames) > 0 {
		return validationError(MsgNamesOnlyWithExpressions, "keys", "{"+sortedKeyList(keysFromStringMap(exprNames))+"}")
	}

	return validationError(MsgValuesOnlyWithExpressions, "keys", "{"+sortedKeyList(valueKeys)+"}")
}

// checkNameKeys reports the lowest bad key of the names. DynamoDB Local checks the keys of the
// names, then of the values, before it reads any expression, so before an unused name or value.
func checkNameKeys(exprNames map[string]string) error {
	if name, ok := lowestBadKey(maps.Keys(exprNames), true); ok {
		return placeholderKeyError(true, name)
	}

	return nil
}

// validateUnusedPlaceholders reports the names and values no expression uses, names first, once the
// expressions passed their own checks (#243): DynamoDB reads the expressions' syntax, functions,
// paths and placeholders before it compares the placeholders with what was declared. A
// placeholder is used when it is a token of an expression (interpreter.UnusedPlaceholders, which
// Query and Scan use too), not when its text is part of another: ":v" is not used by ":vv".
// nameExprs are the expressions that can use a name, valueExprs those that can use a value. It
// allocates only to build the error.
func validateUnusedPlaceholders(names map[string]string, values map[string]*types.Item, nameExprs, valueExprs []string) error {
	unusedNames, unusedValues := interpreter.UnusedPlaceholders(names, values, nameExprs, valueExprs)

	return unusedPlaceholdersError(unusedNames, unusedValues)
}

// unusedPlaceholdersError is the error for the names, then the values, that no expression uses, as
// DynamoDB words it, with the keys as detail; nil when none is unused.
func unusedPlaceholdersError(names, values []string) error {
	if len(names) > 0 {
		return validationError(msgUnusedNames+"{"+strings.Join(names, ", ")+"}", "keys", strings.Join(names, ", "))
	}

	if len(values) > 0 {
		return validationError(msgUnusedValues+"{"+strings.Join(values, ", ")+"}", "keys", strings.Join(values, ", "))
	}

	return nil
}

// ValidateProjectionAttributes is the check of the names of a BatchGetItem's ProjectionExpression
// that its front ends run before the table lookup: an unused name, once the projection's own
// problems have been left to the core. Every other expression is checked in its operation's own
// order, by the core (#243): PutItem, UpdateItem, DeleteItem and GetItem in `Table.Put`, `Update`,
// `Delete` and `GetItem`, a TransactWriteItems item in `ValidateWriteValues`.
//
// empty is the expressions the request sent as "" (see ValidateExpressionKeys): one that is sent
// and empty is reported by the core at its syntax step, so, like a text of whitespace, it comes
// ahead of an unused name (#336).
func ValidateProjectionAttributes(empty types.ExpressionSet, exprNames map[string]string, projection string) error {
	expressions := [1]string{projection}

	// An expression over 4096 bytes is reported by the core, first among the checks of that
	// expression and so before an unused name (#140). A text of whitespace, or an expression sent
	// as "", is reported the same way: its size or its syntax comes first.
	oversized := reportsFirst(empty, expressions[:])

	if err := ValidateExpressionKeys(empty, exprNames, nil, expressions[:]...); err != nil {
		return err
	}

	if !hasExpression(empty, expressions[:]) && len(exprNames) == 0 {
		return nil
	}

	expression := strings.TrimSpace(projection)
	flattenNames := keysFromStringMap(exprNames)
	missingNames := getMissingSubstrs(expression, flattenNames)

	// DynamoDB parses before it compares the placeholders with the declared ones, so a list index
	// that is not a literal, or is above DynamoDB's range, is reported ahead of an unused name. An
	// undeclared name is reported by the core too, ahead of an unused one (#296), and so is an empty
	// or too long name (#344). The core reports them with the label of the expression (#164).
	reportsUnused := !oversized && !interpreter.HasInvalidListIndex(expression) &&
		!hasUndeclaredName(expression, flattenNames) && ValidateExpressionNames(exprNames) == nil

	// Any other problem of a projection is the core's too, in the check of the projection (#435): its
	// syntax, its reserved words, paths that overlap or conflict. It comes before an unused name, so
	// the front end leaves it to the core.
	if reportsUnused && projectionFails(missingNames, projection, exprNames) {
		return nil
	}

	if len(missingNames) > 0 && reportsUnused {
		sort.Strings(missingNames)

		return validationError(fmt.Sprintf("%s: keys: {%s}", MsgUnusedNames, strings.Join(missingNames, ", ")))
	}

	return nil
}

// projectionFails reports whether the check of the projection (interpreter.CheckProjection, the one
// the core runs) rejects it, which the core reports ahead of an unused name (#435). It checks the
// raw text, so it shares the parse of that check, and only when a name is unused.
func projectionFails(unusedNames []string, projection string, aliases map[string]string) bool {
	if len(unusedNames) == 0 {
		return false
	}

	_, err := interpreter.CheckProjection(projection, aliases)

	return err != nil
}

// reportsFirst reports whether the core reports the size or the syntax of one of the expressions
// before it checks the placeholders: one over 4096 bytes, a text of whitespace, or one the request
// sent as "". Callers pass the set of exactly the expressions they pass in expressions, not a
// request-wide set, since any bit counts.
func reportsFirst(empty types.ExpressionSet, expressions []string) bool {
	return empty != 0 || interpreter.HasOversizedExpression(expressions...) || interpreter.HasBlankExpression(expressions...)
}

// hasExpression reports whether the request has an expression: a text that is not "", or one the
// request sent as "".
func hasExpression(empty types.ExpressionSet, expressions []string) bool {
	return empty != 0 || interpreter.HasExpression(expressions...)
}

func keysFromStringMap(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	return keys
}

// sortedKeyList lists keys in order, an empty one as "".
func sortedKeyList(keys []string) string {
	sorted := slices.Sorted(slices.Values(keys))

	for i, k := range sorted {
		if k == "" {
			sorted[i] = `""`
		}
	}

	return strings.Join(sorted, ", ")
}

func getMissingSubstrs(s string, substrs []string) []string {
	missingSubstrs := make([]string, 0, len(substrs))

	for _, substr := range substrs {
		if strings.Contains(s, substr) {
			continue
		}

		missingSubstrs = append(missingSubstrs, substr)
	}

	return missingSubstrs
}

// hasUndeclaredName reports whether the expressions use a name placeholder that is not among the
// declared ExpressionAttributeNames keys.
func hasUndeclaredName(expression string, declared []string) bool {
	return interpreter.HasUndeclaredExpressionAttributeNames(expression, func(name string) bool {
		return slices.Contains(declared, name)
	})
}
