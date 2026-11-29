package core

import (
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// DynamoDB's texts for the request checks of a Query or Scan that need no item, probed against
// DynamoDB Local (#242).
const (
	msgSearchLimit            = "Limit must be greater than or equal to 1"
	msgNamesWithoutExpression = "ExpressionAttributeNames can only be specified when using expressions"
	msgValuesWithoutExpr      = "ExpressionAttributeValues can only be specified when using expressions"
	msgInvalidNameKey         = "ExpressionAttributeNames contains invalid key: Syntax error; key: "
	msgInvalidValueKey        = "ExpressionAttributeValues contains invalid key: Syntax error; key: "
	msgUnusedNames            = "Value provided in ExpressionAttributeNames unused in expressions: keys: "
	msgUnusedValues           = "Value provided in ExpressionAttributeValues unused in expressions: keys: "
	msgNoKeyCondition         = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
)

var (
	nameKeyPattern  = regexp.MustCompile(`^#[A-Za-z0-9_]+$`)
	valueKeyPattern = regexp.MustCompile(`^:[A-Za-z0-9_]+$`)
)

// validateSearchLimit rejects a Limit below 1. A Limit of 0 is the same as none for a caller that
// does not set LimitSet, which is how a request that sent Limit: 0 differs from one without it.
func validateSearchLimit(input QueryInput) error {
	if input.Limit > 0 || (input.Limit == 0 && !input.LimitSet) {
		return nil
	}

	return validationError(msgSearchLimit, "limit", strconv.FormatInt(input.Limit, 10))
}

// validateSearchPlaceholdersPresent rejects the names and the values of a request that has no
// expression to use them, names first. ExpressionAttributeNames needs one of the filter, key
// condition or projection; ExpressionAttributeValues needs the filter or the key condition (a
// projection cannot use a value). Local words the values error by the expressions the operation
// has.
func validateSearchPlaceholdersPresent(input QueryInput) error {
	hasCondition := input.ConditionExpression != nil && *input.ConditionExpression != ""

	if len(input.Aliases) > 0 && input.FilterExpression == "" && input.KeyConditionExpression == "" && input.ProjectionExpression == "" && !hasCondition {
		return validationError(msgNamesWithoutExpression, "keys", strings.Join(slices.Sorted(maps.Keys(input.Aliases)), ", "))
	}

	if len(input.ExpressionAttributeValues) > 0 && input.FilterExpression == "" && input.KeyConditionExpression == "" && !hasCondition {
		msg := msgValuesWithoutExpr + ": FilterExpression is null"
		if !input.Scan {
			msg = msgValuesWithoutExpr + ": FilterExpression and KeyConditionExpression are null"
		}

		return validationError(msg, "keys", strings.Join(slices.Sorted(maps.Keys(input.ExpressionAttributeValues)), ", "))
	}

	return nil
}

// validateSearchPlaceholderKeys rejects a key of ExpressionAttributeNames that is not # and a
// name, then one of ExpressionAttributeValues that is not : and a name. Local reports the lowest
// key; minidyn goes by the sorted keys (D1 level 3: Local's order is its hash order).
func validateSearchPlaceholderKeys(input QueryInput) error {
	for _, name := range slices.Sorted(maps.Keys(input.Aliases)) {
		if !nameKeyPattern.MatchString(name) {
			return validationError(msgInvalidNameKey+strconv.Quote(name), "key", name)
		}
	}

	for _, name := range slices.Sorted(maps.Keys(input.ExpressionAttributeValues)) {
		if !valueKeyPattern.MatchString(name) {
			return validationError(msgInvalidValueKey+strconv.Quote(name), "key", name)
		}
	}

	return nil
}

// validateSearchExpressions checks the expressions of a Query or Scan one at a time, each in full,
// in Local's order: the filter, then the projection (whose parse it keeps in input), then the key
// condition of a Query. See interpreter.ValidateSearchExpression.
func (t *Table) validateSearchExpressions(input *QueryInput) error {
	if err := t.validateSearchExpression(interpreter.ExpressionTypeFilter, "FilterExpression", input); err != nil {
		return err
	}

	if err := input.checkProjection(); err != nil {
		return err
	}

	if !input.Scan {
		if err := t.validateSearchExpression(interpreter.ExpressionTypeKey, "KeyConditionExpression", input); err != nil {
			return err
		}
	}

	// Front ends run write conditions through SearchData as a pre-check.
	if input.ConditionExpression != nil {
		return validationException(interpreter.ValidateExpressionPlaceholders(input.Aliases, input.ExpressionAttributeValues,
			interpreter.LabeledExpression{Label: "ConditionExpression", Expression: *input.ConditionExpression}))
	}

	return nil
}

// validateSearchExpression checks the filter or key condition of a search in full. An expression
// that a native matcher handles is not DynamoDB syntax, so only its placeholders are checked.
func (t *Table) validateSearchExpression(kind interpreter.ExpressionType, label string, input *QueryInput) error {
	expression := input.FilterExpression
	if kind == interpreter.ExpressionTypeKey {
		expression = input.KeyConditionExpression
	}

	check := interpreter.ValidateSearchExpression
	if t.UseNativeInterpreter && t.NativeInterpreter.HasMatcher(t.Name, expression, kind) {
		check = interpreter.ValidateSearchPlaceholders
	}

	if err := check(label, expression, input.Aliases, input.ExpressionAttributeValues); err != nil {
		return types.NewError("ValidationException", err.Error(), nil)
	}

	return nil
}

// validateSearchUnusedPlaceholders rejects the names, then the values, that no expression of a
// valid request uses.
func validateSearchUnusedPlaceholders(input QueryInput) error {
	exprs := []string{input.FilterExpression, input.KeyConditionExpression, derefString(input.ConditionExpression)}
	names, values := interpreter.UnusedPlaceholders(input.Aliases, input.ExpressionAttributeValues,
		append(exprs, input.ProjectionExpression), exprs)

	if len(names) > 0 {
		return validationError(msgUnusedNames+"{"+strings.Join(names, ", ")+"}", "keys", strings.Join(names, ", "))
	}

	if len(values) > 0 {
		return validationError(msgUnusedValues+"{"+strings.Join(values, ", ")+"}", "keys", strings.Join(values, ", "))
	}

	return nil
}

// validateSearchKeyConditionPresent rejects a Query without a KeyConditionExpression.
func validateSearchKeyConditionPresent(input QueryInput) error {
	if input.Scan || input.KeyConditionExpression != "" {
		return nil
	}

	return validationError(msgNoKeyCondition)
}

// validateSearchRequest runs the checks DynamoDB makes of a Query or Scan before anything that
// depends on the key schema or the start key, in Local's order (#242):
//
//   - a Query's Limit, then the index; a Scan's index, then ConsistentRead on a GSI;
//   - names and values with no expression to use them, then, for a Scan, Limit;
//   - the keys of the names and of the values, then the number values;
//   - the filter, the projection and a Query's key condition, each in full before the next;
//   - the names, then the values, no expression uses;
//   - a Query's missing key condition, then ConsistentRead on a GSI.
//
// A request fails the same way on an empty table as on a full one.
func (t *Table) validateSearchRequest(input *QueryInput) error {
	steps := []func() error{
		func() error {
			if input.Scan {
				return nil
			}

			return validateSearchLimit(*input)
		},
		func() error { return t.ValidateSearchIndex(input.Index) },
		func() error {
			if !input.Scan {
				return nil
			}

			return t.ValidateConsistentRead(input.Index, input.ConsistentRead)
		},
		func() error { return validateSearchPlaceholdersPresent(*input) },
		func() error {
			if !input.Scan {
				return nil
			}

			return validateSearchLimit(*input)
		},
		func() error { return validateSearchPlaceholderKeys(*input) },
		func() error { return validateExpressionValues(input.ExpressionAttributeValues) },
		func() error { return t.validateSearchExpressions(input) },
		func() error { return validateSearchUnusedPlaceholders(*input) },
		func() error { return validateSearchKeyConditionPresent(*input) },
		func() error {
			if input.Scan {
				return nil
			}

			return t.ValidateConsistentRead(input.Index, input.ConsistentRead)
		},
	}

	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}

	return nil
}
