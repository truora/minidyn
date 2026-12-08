package types

// ExpressionSet is a set of the expression fields of a request. A request input of core carries
// the text of each expression as a string, which cannot tell an expression sent as "" from one
// that was not sent, so an input says in its EmptyExpressions which of its expressions the request
// sent as "" (#336). The zero value is the empty set: no expression was sent empty.
type ExpressionSet uint8

// The expression fields of a request.
const (
	UpdateExpr ExpressionSet = 1 << iota
	ConditionExpr
	KeyConditionExpr
	FilterExpr
	ProjectionExpr
)

// Has reports whether the set holds expression.
func (s ExpressionSet) Has(expression ExpressionSet) bool {
	return s&expression != 0
}

// EmptyOf is expression when the field was sent as "" (text is not nil and points at ""), and the
// empty set otherwise. A front end ORs one per expression field of its request.
func EmptyOf(text *string, expression ExpressionSet) ExpressionSet {
	if text != nil && *text == "" {
		return expression
	}

	return 0
}
