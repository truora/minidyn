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

// validateExpressionKeys is core.ValidateExpressionKeys for the ProjectionExpression of a
// TransactGetItems item (see there for the order). empty is the expressions the request sent as "".
func validateExpressionKeys(empty types.ExpressionSet, exprNames map[string]string, projection string) error {
	return mapKnownError(core.ValidateExpressionKeys(empty, exprNames, nil, projection))
}

// validateProjectionAttributes is core.ValidateProjectionAttributes: a ProjectionExpression has no
// operators to count.
func validateProjectionAttributes(empty types.ExpressionSet, exprNames map[string]string, projection string) error {
	return mapKnownError(core.ValidateProjectionAttributes(empty, exprNames, projection))
}
