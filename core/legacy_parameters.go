package core

import (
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

func legacyParameterError(parameter, replacement string) error {
	return types.NewError("ValidationException", "minidyn does not support the legacy parameter "+parameter+"; use "+replacement, nil)
}
