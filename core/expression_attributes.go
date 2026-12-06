package core

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/truora/minidyn/interpreter"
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
// no expression to use them, then the keys of the names and of the values. UpdateItem calls it
// directly, ahead of the limits it checks itself, and TransactGetItems calls it for each item. A
// TransactWriteItems gets the same order from ValidateWriteValues, whose validateWriteItemKeys
// checks the keys of each item, so it does not call it (#140).
func ValidateExpressionKeys(exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	// Only "" is no expression: a text of whitespace is one, as in DynamoDB.
	hasExpression := interpreter.HasExpression(genericExpressions...)

	if !hasExpression && len(exprNames) == 0 && len(exprValueKeys) == 0 {
		return nil
	}

	// With no expression to use them, names are rejected first, then values, ahead of any key.
	// The text is DynamoDB's; the keys go in the detail.
	if !hasExpression {
		if len(exprNames) > 0 {
			return validationError(MsgNamesOnlyWithExpressions, "keys", "{"+sortedKeyList(keysFromStringMap(exprNames))+"}")
		}

		if len(exprValueKeys) > 0 {
			return validationError(MsgValuesOnlyWithExpressions, "keys", "{"+sortedKeyList(exprValueKeys)+"}")
		}
	}

	// DynamoDB Local checks the keys of the names, then of the values, before it reads any
	// expression, so before an unused name or value.
	if name, ok := lowestBadKey(maps.Keys(exprNames), true); ok {
		return placeholderKeyError(true, name)
	}

	if name, ok := lowestBadKey(slices.Values(exprValueKeys), false); ok {
		return placeholderKeyError(false, name)
	}

	return nil
}

// ValidateExpressionAttributes checks that every ExpressionAttributeNames / ExpressionAttributeValues
// key appears in the concatenated expression strings, and that placeholder keys match DynamoDB syntax.
// exprValueKeys are the map keys of ExpressionAttributeValues (e.g. ":x"); pass nil when unused.
func ValidateExpressionAttributes(exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	return checkExpressionAttributes(false, exprNames, exprValueKeys, genericExpressions...)
}

// ValidateProjectionAttributes is ValidateExpressionAttributes for a ProjectionExpression, which
// has no operators to count.
func ValidateProjectionAttributes(exprNames map[string]string, projection string) error {
	return checkExpressionAttributes(true, exprNames, nil, projection)
}

func checkExpressionAttributes(projection bool, exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	// An expression over 4096 bytes is reported by the core, first among the checks of that
	// expression and so before an unused name or value (#140).
	// A text of whitespace is reported the same way: its size or its syntax comes first.
	oversized := interpreter.HasOversizedExpression(genericExpressions...) || interpreter.HasBlankExpression(genericExpressions...)

	if err := ValidateExpressionKeys(exprNames, exprValueKeys, genericExpressions...); err != nil {
		return err
	}

	if !interpreter.HasExpression(genericExpressions...) && len(exprNames) == 0 && len(exprValueKeys) == 0 {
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

	// An expression over the operator limits is reported by the core, ahead of an unused name or
	// value (#387). Parsing it is only worth it when something is unused, so the cheap checks
	// come first and it is parsed once.
	reportsUnused := !invalidListIndex && !undeclared && !oversized
	if reportsUnused && (len(missingNames) > 0 || len(missingValues) > 0) && !projection && interpreter.HasOperatorLimitExceeded(genericExpressions...) {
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
