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

// ValidateExpressionKeys is the part of ValidateExpressionAttributes that DynamoDB Local runs
// before the numbers, the sizes and the expressions of a request: names, then values, sent with
// no expression to use them, then the keys of the names and of the values. TransactGetItems calls
// it for each item, and GetItem calls it before its projection. PutItem, DeleteItem and UpdateItem
// run the two parts at their own places in DynamoDB's order (#243). A TransactWriteItems gets the same order from
// ValidateWriteValues, whose validateWriteItemKeys checks the keys of each item, so it does not
// call it (#140).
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

// ValidateExpressionAttributes checks that every ExpressionAttributeNames / ExpressionAttributeValues
// key appears in the concatenated expression strings, and that placeholder keys match DynamoDB syntax.
// exprValueKeys are the map keys of ExpressionAttributeValues (e.g. ":x"); pass nil when unused.
//
// empty is the expressions the request sent as "" (see ValidateExpressionKeys): one that is sent
// and empty is reported by the core at its syntax step, so, like a text of whitespace, it comes
// ahead of an unused name or value (#336).
func ValidateExpressionAttributes(empty types.ExpressionSet, exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	return checkExpressionAttributes(false, empty, exprNames, exprValueKeys, genericExpressions...)
}

// ValidateProjectionAttributes is ValidateExpressionAttributes for a ProjectionExpression, which
// has no operators to count.
func ValidateProjectionAttributes(empty types.ExpressionSet, exprNames map[string]string, projection string) error {
	return checkExpressionAttributes(true, empty, exprNames, nil, projection)
}

func checkExpressionAttributes(projection bool, empty types.ExpressionSet, exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	// An expression over 4096 bytes is reported by the core, first among the checks of that
	// expression and so before an unused name or value (#140).
	// A text of whitespace, or an expression sent as "", is reported the same way: its size or its
	// syntax comes first.
	oversized := reportsFirst(empty, genericExpressions)

	if err := ValidateExpressionKeys(empty, exprNames, exprValueKeys, genericExpressions...); err != nil {
		return err
	}

	if !hasExpression(empty, genericExpressions) && len(exprNames) == 0 && len(exprValueKeys) == 0 {
		return nil
	}

	genericExpression := strings.TrimSpace(strings.Join(genericExpressions, " "))

	flattenNames := keysFromStringMap(exprNames)

	missingNames := getMissingSubstrs(genericExpression, flattenNames)
	missingValues := getMissingSubstrs(genericExpression, exprValueKeys)

	// DynamoDB parses before it compares the placeholders with the declared ones, so a list index
	// that is not a literal, or is above DynamoDB's range, is reported ahead of an unused name or
	// value. The core reports it, with the label of the expression it is in (#164).
	invalidListIndex := interpreter.HasInvalidListIndex(genericExpression)

	// An undeclared name or an undefined value is reported by the core, ahead of an unused one,
	// as DynamoDB does (#296).
	undeclared := hasUndeclaredName(genericExpression, flattenNames) || hasUndefinedValue(genericExpression, exprValueKeys)

	// An empty or too long name is reported by the core, ahead of an unused one (#344).
	undeclared = undeclared || ValidateExpressionNames(exprNames) != nil

	reportsUnused := !invalidListIndex && !undeclared && !oversized

	// An expression over the operator limits (#387), or an update whose targets overlap or conflict
	// (#435), is reported by the core, ahead of an unused name or value. The expression comes from
	// the parse cache, and the parse is only reached when something is unused (the error path), so
	// the cheap checks come first.
	if reportsUnused && !projection && len(missingNames)+len(missingValues) > 0 && expressionFailsInCore(exprNames, genericExpressions) {
		return nil
	}

	// Any other problem of a projection is the core's too, in the check of the projection (#435): its
	// syntax, its reserved words, an undeclared name, paths that overlap or conflict. It comes before
	// an unused name, so the front end leaves it to the core.
	if reportsUnused && projectionFails(projection, missingNames, genericExpressions, exprNames) {
		return nil
	}

	if len(missingNames) > 0 && reportsUnused {
		sort.Strings(missingNames)

		return validationError(fmt.Sprintf("%s: keys: {%s}", MsgUnusedNames, strings.Join(missingNames, ", ")))
	}

	// An undefined placeholder is reported by the core, with its expression label, ahead of
	// an unused value, as DynamoDB does.
	if len(missingValues) > 0 && reportsUnused {
		sort.Strings(missingValues)

		return validationError(fmt.Sprintf("%s: keys: {%s}", MsgUnusedValues, strings.Join(missingValues, ", ")))
	}

	return nil
}

// expressionFailsInCore reports whether the expressions go over the operator limits (#387) or an
// update's targets overlap or conflict (#435): the core reports either ahead of an unused name or
// value. It parses, so callers ask it only when something is unused.
func expressionFailsInCore(aliases map[string]string, expressions []string) bool {
	return interpreter.HasOperatorLimitExceeded(expressions...) || interpreter.HasUpdateTargetProblem(aliases, expressions...)
}

// projectionFails reports whether the check of the projection (interpreter.CheckProjection, the one
// the core runs) rejects it, which the core reports ahead of an unused name (#435). It checks the
// raw text, so it shares the parse of that check, and only when a name is unused.
func projectionFails(projection bool, unusedNames, expressions []string, aliases map[string]string) bool {
	if !projection || len(unusedNames) == 0 || len(expressions) == 0 {
		return false
	}

	_, err := interpreter.CheckProjection(expressions[0], aliases)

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

// hasUndefinedValue reports whether the expressions use a value placeholder that is not among
// the declared ExpressionAttributeValues keys.
func hasUndefinedValue(expression string, declared []string) bool {
	return interpreter.HasUndeclaredExpressionAttributeValues(expression, func(name string) bool {
		return slices.Contains(declared, name)
	})
}

// hasUndeclaredName reports whether the expressions use a name placeholder that is not among the
// declared ExpressionAttributeNames keys.
func hasUndeclaredName(expression string, declared []string) bool {
	return interpreter.HasUndeclaredExpressionAttributeNames(expression, func(name string) bool {
		return slices.Contains(declared, name)
	})
}
