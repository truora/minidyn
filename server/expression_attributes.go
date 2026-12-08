package server

import (
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/types"
)

// validateEmptyMaps is core.ValidateEmptyAttributeMaps: a names or values map sent as {} next to
// an expression, whatever its text (#336). The request's *string fields tell "" from absent here;
// core's inputs hold the text only. values is nil for an operation without them.
func validateEmptyMaps(names map[string]string, values map[string]*AttributeValue, exprs ...*string) error {
	return mapKnownError(core.ValidateEmptyAttributeMaps(core.EmptyMap(names), core.EmptyMap(values), core.AnySent(exprs...)))
}

// validateExpressionKeys is core.ValidateExpressionKeys with the keys of the values of a request
// (see there for the order, UpdateItem and TransactGetItems). empty is the expressions the request
// sent as "".
func validateExpressionKeys(empty types.ExpressionSet, exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	return mapKnownError(core.ValidateExpressionKeys(empty, exprNames, exprValueKeys, genericExpressions...))
}

// validateExpressionAttributes is core.ValidateExpressionAttributes: the pre-checks of the names
// and values of a request live once in the core (D2, D10). exprValueKeys are the map keys of
// ExpressionAttributeValues; pass nil when unused.
func validateExpressionAttributes(empty types.ExpressionSet, exprNames map[string]string, exprValueKeys []string, genericExpressions ...string) error {
	return mapKnownError(core.ValidateExpressionAttributes(empty, exprNames, exprValueKeys, genericExpressions...))
}

// validateProjectionAttributes is core.ValidateProjectionAttributes: a ProjectionExpression has no
// operators to count.
func validateProjectionAttributes(empty types.ExpressionSet, exprNames map[string]string, projection string) error {
	return mapKnownError(core.ValidateProjectionAttributes(empty, exprNames, projection))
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
