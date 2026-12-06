package server

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/aws/smithy-go"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

const (
	expressionAttributeNamesOnlyWithExpressionsMsg  = "ExpressionAttributeNames can only be specified when using expressions"
	expressionAttributeValuesOnlyWithExpressionsMsg = "ExpressionAttributeValues can only be specified when using expressions"
	unusedExpressionAttributeNamesMsg               = "Value provided in ExpressionAttributeNames unused in expressions"
	unusedExpressionAttributeValuesMsg              = "Value provided in ExpressionAttributeValues unused in expressions"
	invalidExpressionAttributeName                  = "ExpressionAttributeNames contains invalid key"
	invalidExpressionAttributeValue                 = "ExpressionAttributeValues contains invalid key"
)

// validateExpressionKeys is the part of validateExpressionAttributes that DynamoDB Local runs
// before the numbers, the sizes and the expressions of a request: names, then values, sent with
// no expression to use them, then the keys of the names and of the values. UpdateItem calls it
// directly, ahead of the limits it checks itself, and TransactGetItems calls it for each item. A
// TransactWriteItems gets the same order from core.ValidateWriteValues, whose validateWriteItemKeys
// checks the keys of each item, so it does not call it (#140).
func validateExpressionKeys(exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	// Only "" is no expression: a text of whitespace is one, as in DynamoDB.
	hasExpression := interpreter.HasExpression(genericExpressions...)

	if !hasExpression && len(exprNames) == 0 && len(exprValueKeys) == 0 {
		return nil
	}

	flattenNames, flattenValues := keysFromStringMap(exprNames), exprValueKeys

	// With no expression to use them, names are rejected first, then values, ahead of any key.
	// The text is DynamoDB's; the keys go in the detail.
	if !hasExpression {
		if len(flattenNames) > 0 {
			return &smithy.GenericAPIError{Code: "ValidationException", Message: expressionAttributeNamesOnlyWithExpressionsMsg + types.Detail("keys", "{"+sortedKeyList(flattenNames)+"}")}
		}

		if len(flattenValues) > 0 {
			return &smithy.GenericAPIError{Code: "ValidationException", Message: expressionAttributeValuesOnlyWithExpressionsMsg + types.Detail("keys", "{"+sortedKeyList(flattenValues)+"}")}
		}
	}

	// DynamoDB Local checks the keys of the names, then of the values, before it reads any
	// expression, so before an unused name or value.
	if err := validatePlaceholderKeys(flattenNames, true, invalidExpressionAttributeName); err != nil {
		return err
	}

	return validatePlaceholderKeys(flattenValues, false, invalidExpressionAttributeValue)
}

// validateExpressionAttributes checks that every ExpressionAttributeNames / ExpressionAttributeValues
// key appears in the concatenated expression strings, and that placeholder keys match DynamoDB syntax.
// exprValueKeys are the map keys of ExpressionAttributeValues (e.g. ":x"); pass nil when unused.
func validateExpressionAttributes(exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	return checkExpressionAttributes(false, exprNames, exprValueKeys, genericExpressions...)
}

// validateProjectionAttributes is validateExpressionAttributes for a ProjectionExpression, which
// has no operators to count.
func validateProjectionAttributes(exprNames map[string]string, projection string) error {
	return checkExpressionAttributes(true, exprNames, nil, projection)
}

func checkExpressionAttributes(projection bool, exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	// An expression over 4096 bytes is reported by the core, first among the checks of that
	// expression and so before an unused name or value (#140).
	// A text of whitespace is reported the same way: its size or its syntax comes first.
	oversized := interpreter.HasOversizedExpression(genericExpressions...) || interpreter.HasBlankExpression(genericExpressions...)

	if err := validateExpressionKeys(exprNames, exprValueKeys, genericExpressions...); err != nil {
		return err
	}

	genericExpression := strings.Join(genericExpressions, " ")
	genericExpression = strings.TrimSpace(genericExpression)

	if !interpreter.HasExpression(genericExpressions...) && len(exprNames) == 0 && len(exprValueKeys) == 0 {
		return nil
	}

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
	undeclared = undeclared || core.ValidateExpressionNames(exprNames) != nil

	// An expression over the operator limits is reported by the core, ahead of an unused name or
	// value (#387). Parsing it is only worth it when something is unused, and once.
	checked, exceeded := false, false
	overLimit := func() bool {
		if !checked {
			checked, exceeded = true, !projection && interpreter.HasOperatorLimitExceeded(genericExpressions...)
		}

		return exceeded
	}

	if len(missingNames) > 0 && !invalidListIndex && !undeclared && !oversized && !overLimit() {
		sort.Strings(missingNames)

		return &smithy.GenericAPIError{Code: "ValidationException", Message: fmt.Sprintf("%s: keys: {%s}", unusedExpressionAttributeNamesMsg, strings.Join(missingNames, ", "))}
	}

	// An undefined placeholder is reported by the core, with its expression label, ahead of
	// an unused value, as DynamoDB does.
	if len(missingValues) > 0 && !invalidListIndex && !undeclared && !oversized && !overLimit() {
		sort.Strings(missingValues)

		return &smithy.GenericAPIError{Code: "ValidationException", Message: fmt.Sprintf("%s: keys: {%s}", unusedExpressionAttributeValuesMsg, strings.Join(missingValues, ", "))}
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

func keysFromAttributeValueMap(m map[string]*AttributeValue) []string {
	if len(m) == 0 {
		return nil
	}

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

// validatePlaceholderKeys rejects the lowest key of names (isName) or values that DynamoDB Local
// rejects, as it words it (interpreter.PlaceholderKeyProblem): empty, too long or not a # (or :)
// and letters, digits and underscores. What its text does not say, the empty key, goes in the
// detail (#362).
func validatePlaceholderKeys(keys []string, isName bool, errorMsg string) error {
	bad, found := "", false

	for _, key := range keys {
		if interpreter.PlaceholderKeyProblem(isName, key) != "" && (!found || key < bad) {
			bad, found = key, true
		}
	}

	if !found {
		return nil
	}

	message := fmt.Sprintf("%s: %s", errorMsg, interpreter.PlaceholderKeyProblem(isName, bad))

	message += interpreter.PlaceholderKeyDetail(bad)

	return &smithy.GenericAPIError{Code: "ValidationException", Message: message}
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
