package core

import "github.com/truora/minidyn/types"

// DynamoDB's texts for a request that sends a names map or a values map as empty (#336).
const (
	msgEmptyNames  = "ExpressionAttributeNames must not be empty"
	msgEmptyValues = "ExpressionAttributeValues must not be empty"
)

// ValidateEmptyAttributeMaps is the check DynamoDB Local runs first on the expressions of a
// request, ahead of the limits and the placeholders (#336); an UpdateItem with a map sent as {}
// shows that Local looks at the table, ReturnValues, the legacy parameters and the key before it
// (known cases of #243, still checked by the front ends ahead of the table): an
// ExpressionAttributeNames or an ExpressionAttributeValues that is sent and empty ({}, not null)
// next to an expression is an error, the names first. namesEmpty and valuesEmpty are that (a front
// end passes EmptyMap of the map, or false for an operation without it), and sent says the request
// sent an expression, whatever its text: a request that sends none may send either map empty.
//
// An expression sent as "" is not checked here: Local reads it at the syntax step of that
// expression, after the key, the numbers and the other checks of the request. The core does it,
// from the request's EmptyExpressions (types.ExpressionSet).
func ValidateEmptyAttributeMaps(namesEmpty, valuesEmpty, sent bool) error {
	if !sent {
		return nil
	}

	if namesEmpty {
		return validationError(msgEmptyNames)
	}

	if valuesEmpty {
		return validationError(msgEmptyValues)
	}

	return nil
}

// AnySent reports whether the request sent any of its expressions, whatever its text: a front end
// that holds the request's *string fields passes them, nil being not sent.
func AnySent(expressions ...*string) bool {
	for _, e := range expressions {
		if e != nil {
			return true
		}
	}

	return false
}

// EmptySearchExpressions are the expressions of a Query or Scan that the request sent as "", for
// QueryInput.EmptyExpressions. A Scan passes nil for its key condition.
func EmptySearchExpressions(keyCondition, filter, projection *string) types.ExpressionSet {
	return types.EmptyOf(keyCondition, types.KeyConditionExpr) |
		types.EmptyOf(filter, types.FilterExpr) |
		types.EmptyOf(projection, types.ProjectionExpr)
}

// EmptyWriteExpressions are the update and the condition expressions of an UpdateItem that the
// request sent as "", for the pre-checks that take the texts. UpdateItemInput.EmptyExpressions
// holds the update only: its condition is a pointer.
func EmptyWriteExpressions(update, condition *string) types.ExpressionSet {
	return types.EmptyOf(update, types.UpdateExpr) | types.EmptyOf(condition, types.ConditionExpr)
}

// SearchPresent is what ValidateSearchPresent needs of a Query or Scan.
type SearchPresent struct {
	// Scan is true for a Scan, which has no Limit check here; Limit and LimitSet are then ignored.
	Scan bool
	// Limit and LimitSet are the Query's, as in QueryInput.
	Limit    int64
	LimitSet bool
	// Index is the IndexName.
	Index string
	// NamesEmpty and ValuesEmpty are EmptyMap of ExpressionAttributeNames and Values.
	NamesEmpty, ValuesEmpty bool
	// Sent is true when the request sent a KeyConditionExpression (a Query), a FilterExpression or
	// a ProjectionExpression, whatever its text.
	Sent bool
}

// ValidateSearchPresent is ValidateEmptyAttributeMaps for a Query or a Scan, which Local runs
// after what it looks at first: a Query's Limit, then the IndexName (#242).
func (t *Table) ValidateSearchPresent(req SearchPresent) error {
	if !req.Scan {
		if err := validateSearchLimit(QueryInput{Limit: req.Limit, LimitSet: req.LimitSet}); err != nil {
			return err
		}
	}

	if err := t.ValidateSearchIndex(req.Index); err != nil {
		return err
	}

	return ValidateEmptyAttributeMaps(req.NamesEmpty, req.ValuesEmpty, req.Sent)
}

// validateWriteItemEmptyMaps is ValidateEmptyAttributeMaps for an item of a TransactWriteItems:
// its Sized expressions are those the item sent (LabeledWriteExpressions leaves out the ones it
// did not).
func validateWriteItemEmptyMaps(op WriteValues) error {
	return ValidateEmptyAttributeMaps(EmptyMap(op.Names), EmptyMap(op.Expression), len(op.Sized) > 0)
}

// EmptyMap reports whether a map was sent and is empty: {} rather than null or absent.
func EmptyMap[V any](m map[string]V) bool {
	return m != nil && len(m) == 0
}
