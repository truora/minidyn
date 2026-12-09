package core

import (
	"strings"

	"github.com/truora/minidyn/types"
)

// ValidateLegacyParameters rejects a request that carries a legacy, non-expression parameter:
// Expected, ConditionalOperator, AttributeUpdates, KeyConditions, QueryFilter, ScanFilter or
// AttributesToGet (#156). DynamoDB and DynamoDB Local accept them; minidyn does not translate
// them to expressions, and ignoring them would give the caller a wrong answer without an error.
// It names the first one present, in that order, and the expression parameter that replaces it:
// ConditionExpression for the ConditionalOperator of a write, FilterExpression for that of a Query
// or Scan (Legacy.Search).
//
// The front ends call it where DynamoDB Local reports the mixed-parameter error ("Can not use
// both expression and non-expression parameters in the same request"), which is the first place
// it looks at them: after the table lookup and ReturnValues of a PutItem, UpdateItem or
// DeleteItem, after the table name of a GetItem, before everything in a BatchGetItem, after the
// index of a Query, and after the index and ConsistentRead of a Scan.
func ValidateLegacyParameters(legacy types.LegacyParameters) error {
	switch {
	case legacy.Expected:
		return legacyParameterError("Expected", "ConditionExpression")
	case legacy.ConditionalOperator && legacy.Search:
		return legacyParameterError("ConditionalOperator", "FilterExpression")
	case legacy.ConditionalOperator:
		return legacyParameterError("ConditionalOperator", "ConditionExpression")
	case legacy.AttributeUpdates:
		return legacyParameterError("AttributeUpdates", "UpdateExpression")
	case legacy.KeyConditions:
		return legacyParameterError("KeyConditions", "KeyConditionExpression")
	case legacy.QueryFilter:
		return legacyParameterError("QueryFilter", "FilterExpression")
	case legacy.ScanFilter:
		return legacyParameterError("ScanFilter", "FilterExpression")
	case legacy.AttributesToGet:
		return legacyParameterError("AttributesToGet", "ProjectionExpression")
	}

	return nil
}

// validateWriteLegacyParameters is ValidateLegacyParameters for an UpdateItem, a PutItem or a
// DeleteItem, which DynamoDB Local answers in two ways (#243, #447; a Put and a Delete pass no
// update expression: update is "" and updateSentEmpty false). A legacy parameter next to an
// expression (a non-empty UpdateExpression or ConditionExpression: one sent as "" is read at its
// syntax step) is Local's own error, "Can not use both expression and non-expression parameters in
// the same request", which lists the legacy parameters and the expressions present, the legacy ones
// as AttributeUpdates, Expected, ConditionalOperator (probed). Local accepts one with no
// expression, so minidyn's rejection of it (ValidateLegacyParameters) stands, and it stays behind
// the names and values sent with no expression to use them, which Local reports for such a request.
// An expression sent as "" is no expression for the mixed-parameter error: with a legacy parameter
// and nothing else, Local reports that expression's error ("The expression can not be empty"), so
// the legacy parameter is left alone then (updateSentEmpty is true when the UpdateExpression was
// sent as ""). With a non-empty expression beside it, the mixed-parameter error lists only the
// non-empty ones: an UpdateExpression "" next to a ConditionExpression is still the mixed error,
// with {ConditionExpression} (probed, TestE2E_UpdateLegacyParameterWithEmptyExpression).
func validateWriteLegacyParameters(legacy types.LegacyParameters, update string, updateSentEmpty bool, condition *string) error {
	if !legacy.AttributeUpdates && !legacy.ConditionalOperator && !legacy.Expected {
		return ValidateLegacyParameters(legacy)
	}

	var expressions []string

	if update != "" {
		expressions = append(expressions, "UpdateExpression")
	}

	if derefString(condition) != "" {
		expressions = append(expressions, "ConditionExpression")
	}

	if len(expressions) == 0 {
		if updateSentEmpty || (condition != nil && *condition == "") {
			return nil
		}

		return ValidateLegacyParameters(legacy)
	}

	var present []string

	if legacy.AttributeUpdates {
		present = append(present, "AttributeUpdates")
	}

	if legacy.Expected {
		present = append(present, "Expected")
	}

	if legacy.ConditionalOperator {
		present = append(present, "ConditionalOperator")
	}

	return validationError("Can not use both expression and non-expression parameters in the same request: "+
		"Non-expression parameters: {"+strings.Join(present, ", ")+"} Expression parameters: {"+strings.Join(expressions, ", ")+"}",
		"unsupported", "minidyn does not support the legacy parameters")
}

func legacyParameterError(parameter, replacement string) error {
	return types.NewError("ValidationException", "minidyn does not support the legacy parameter "+parameter+"; use "+replacement, nil)
}
