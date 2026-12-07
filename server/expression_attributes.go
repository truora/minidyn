package server

import "github.com/truora/minidyn/core"

// validateExpressionsPresent is core.ValidateExpressionsPresent: an expression sent as "" and a
// names or values map sent as {} (#336). The request's *string fields tell "" from absent here;
// core's inputs hold the text only. values is nil for an operation without them.
func validateExpressionsPresent(names map[string]string, values map[string]*AttributeValue, exprs ...core.PresentExpression) error {
	return mapKnownError(core.ValidateExpressionsPresent(core.EmptyMap(names), core.EmptyMap(values), exprs...))
}

// validateExpressionKeys is core.ValidateExpressionKeys with the keys of the values of a request
// (see there for the order, UpdateItem and TransactGetItems).
func validateExpressionKeys(exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	return mapKnownError(core.ValidateExpressionKeys(exprNames, exprValueKeys, genericExpressions...))
}

// validateExpressionAttributes is core.ValidateExpressionAttributes: the pre-checks of the names
// and values of a request live once in the core (D2, D10). exprValueKeys are the map keys of
// ExpressionAttributeValues; pass nil when unused.
func validateExpressionAttributes(exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	return mapKnownError(core.ValidateExpressionAttributes(exprNames, exprValueKeys, genericExpressions...))
}

// validateProjectionAttributes is core.ValidateProjectionAttributes: a ProjectionExpression has no
// operators to count.
func validateProjectionAttributes(exprNames map[string]string, projection string) error {
	return mapKnownError(core.ValidateProjectionAttributes(exprNames, projection))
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
