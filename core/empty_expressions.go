package core

// DynamoDB's texts for a request that sends an expression, a names map or a values map as empty
// (#336).
const (
	msgEmptyNames  = "ExpressionAttributeNames must not be empty"
	msgEmptyValues = "ExpressionAttributeValues must not be empty"
	msgEmptyExpr   = "The expression can not be empty;"
)

// PresentExpression is an expression field of a request as the front end received it: Expression
// is nil when the request did not send it, and points at "" when it sent an empty string. The
// core's input types hold the text only, so only the front ends can tell the two apart.
type PresentExpression struct {
	Label      string
	Expression *string
}

// ValidateExpressionsPresent is the first check DynamoDB Local runs on the expressions of a
// request, ahead of the key, the limits, the legacy parameters and the placeholders (#336). When
// the request sends an expression, whatever its text:
//
//   - an ExpressionAttributeNames or an ExpressionAttributeValues map that is sent and empty
//     ({}, not null) is an error, the names first (namesEmpty and valuesEmpty are that: a front
//     end passes map != nil && len(map) == 0, or false for an operation without that map);
//   - an expression that is "" is an error, "Invalid <Label>: The expression can not be empty;".
//     The expressions come in the order Local checks them: UpdateExpression, ConditionExpression,
//     KeyConditionExpression, FilterExpression, ProjectionExpression.
//
// A whitespace-only text is a syntax error, reported later with the rest of the syntax. A
// request that sends no expression may send either map empty.
func ValidateExpressionsPresent(namesEmpty, valuesEmpty bool, exprs ...PresentExpression) error {
	if namesEmpty || valuesEmpty {
		for _, e := range exprs {
			if e.Expression == nil {
				continue
			}

			if namesEmpty {
				return validationError(msgEmptyNames)
			}

			return validationError(msgEmptyValues)
		}
	}

	for _, e := range exprs {
		if e.Expression != nil && *e.Expression == "" {
			return validationError("Invalid " + e.Label + ": " + msgEmptyExpr)
		}
	}

	return nil
}

// SearchPresent is what ValidateSearchPresent needs of a Query or Scan besides its expressions.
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
}

// ValidateSearchPresent is ValidateExpressionsPresent for a Query or a Scan, which Local runs after
// what it looks at first: a Query's Limit, then the IndexName (#242).
func (t *Table) ValidateSearchPresent(req SearchPresent, exprs ...PresentExpression) error {
	if !req.Scan {
		if err := validateSearchLimit(QueryInput{Limit: req.Limit, LimitSet: req.LimitSet}); err != nil {
			return err
		}
	}

	if err := t.ValidateSearchIndex(req.Index); err != nil {
		return err
	}

	return ValidateExpressionsPresent(req.NamesEmpty, req.ValuesEmpty, exprs...)
}

// validateWriteItemPresent is ValidateExpressionsPresent for an item of a TransactWriteItems: its
// Sized expressions are those the item sent (LabeledWriteExpressions leaves out the ones it did
// not), an UpdateExpression first.
func validateWriteItemPresent(op WriteValues) error {
	var sent [2]PresentExpression

	n := 0

	for i := range op.Sized {
		if n == len(sent) {
			break
		}

		sent[n] = PresentExpression{Label: op.Sized[i].Label, Expression: &op.Sized[i].Expression}
		n++
	}

	return ValidateExpressionsPresent(EmptyMap(op.Names), EmptyMap(op.Expression), sent[:n]...)
}

// EmptyMap reports whether a map was sent and is empty: {} rather than null or absent.
func EmptyMap[V any](m map[string]V) bool {
	return m != nil && len(m) == 0
}
