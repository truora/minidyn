package server

import (
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/aws/smithy-go"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/interpreter"
)

const (
	expressionAttributeNamesOnlyWithExpressionsMsg  = "ExpressionAttributeNames can only be specified when using expressions"
	expressionAttributeValuesOnlyWithExpressionsMsg = "ExpressionAttributeValues can only be specified when using expressions"
	unusedExpressionAttributeNamesMsg               = "Value provided in ExpressionAttributeNames unused in expressions"
	unusedExpressionAttributeValuesMsg              = "Value provided in ExpressionAttributeValues unused in expressions"
	invalidExpressionAttributeName                  = "ExpressionAttributeNames contains invalid key"
	invalidExpressionAttributeValue                 = "ExpressionAttributeValues contains invalid key"
)

var (
	expressionAttributeNamesRegex  = regexp.MustCompile("^#[A-Za-z0-9_]+$")
	expressionAttributeValuesRegex = regexp.MustCompile("^:[A-Za-z0-9_]+$")
)

// validateExpressionAttributes checks that every ExpressionAttributeNames / ExpressionAttributeValues
// key appears in the concatenated expression strings, and that placeholder keys match DynamoDB syntax.
// exprValueKeys are the map keys of ExpressionAttributeValues (e.g. ":x"); pass nil when unused.
func validateExpressionAttributes(exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	genericExpression := strings.Join(genericExpressions, " ")
	genericExpression = strings.TrimSpace(genericExpression)

	if genericExpression == "" && len(exprNames) == 0 && len(exprValueKeys) == 0 {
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

	if len(missingNames) > 0 && !invalidListIndex && !undeclared {
		sort.Strings(missingNames)

		msg := unusedExpressionAttributeNamesMsg
		if genericExpression == "" {
			msg = expressionAttributeNamesOnlyWithExpressionsMsg
		}

		return &smithy.GenericAPIError{Code: "ValidationException", Message: fmt.Sprintf("%s: keys: {%s}", msg, strings.Join(missingNames, ", "))}
	}

	err := validateSyntaxExpression(expressionAttributeNamesRegex, flattenNames, invalidExpressionAttributeName)
	if err != nil {
		return err
	}

	// An undefined placeholder is reported by the core, with its expression label, ahead of
	// an unused value, as DynamoDB does.
	if len(missingValues) > 0 && !invalidListIndex && !undeclared {
		if genericExpression == "" {
			return &smithy.GenericAPIError{Code: "ValidationException", Message: expressionAttributeValuesOnlyWithExpressionsMsg}
		}

		sort.Strings(missingValues)

		return &smithy.GenericAPIError{Code: "ValidationException", Message: fmt.Sprintf("%s: keys: {%s}", unusedExpressionAttributeValuesMsg, strings.Join(missingValues, ", "))}
	}

	err = validateSyntaxExpression(expressionAttributeValuesRegex, exprValueKeys, invalidExpressionAttributeValue)
	if err != nil {
		return err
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

func validateSyntaxExpression(regex *regexp.Regexp, expressions []string, errorMsg string) error {
	for _, exprName := range expressions {
		if !regex.MatchString(exprName) {
			return &smithy.GenericAPIError{Code: "ValidationException", Message: fmt.Sprintf("%s: Syntax error; key: %q", errorMsg, exprName)}
		}
	}

	return nil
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
