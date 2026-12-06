package language

import "strings"

// StaticError returns the first problem of a parsed expression that DynamoDB reports without
// reading an item, worded as DynamoDB words it (without the "Invalid <X>Expression: " prefix,
// which depends on the expression), or "" when there is none. Local walks the expression once,
// from left to right, and stops at the first of these:
//
//   - a literal list index above 2147483647;
//   - a function that is not one of DynamoDB's (names are case sensitive);
//   - a function used where it is not allowed: a number (size) or an update function as a
//     condition, a condition function as an operand, a condition function in an update, an update
//     function in a condition, and list_append inside a sum or another function;
//   - a reserved word at any step of a path (a.name), in the case it is written.
//
// A call is judged before its operands, and the operands in the order of the text, so the first
// problem of the text is the one reported. It only reads the tree: the syntax is CheckSyntax's,
// and the operands (placeholders, operand counts, document paths and types) are checked after, by
// CheckConditionOperands and CheckUpdateOperands.
func StaticError(kind SyntaxKind, exprs ...Expression) string {
	w := staticWalker{update: kind == UpdateSyntax}

	// A condition is a whole condition; a projection is made of paths and an update of actions,
	// which set their own context.
	root := useOperand
	if kind == ConditionSyntax {
		root = useCondition
	}

	for _, e := range exprs {
		if msg := w.walk(e, root); msg != "" {
			return msg
		}
	}

	return ""
}

// useContext is the place a node stands in: what DynamoDB expects of a function call there.
type useContext int

const (
	// useCondition is a condition: the whole of a condition expression, an operand of AND or OR,
	// or of NOT.
	useCondition useContext = iota
	// useOperand is a value: an operand of a comparison, BETWEEN or IN, an argument of a function
	// in a condition, a path of a projection.
	useOperand
	// useSetValue is the whole right side of a SET action.
	useSetValue
	// useSumOperand is a value of an update that is part of something: an operand of a sum or
	// an argument of a function.
	useSumOperand
)

type staticWalker struct {
	update bool
}

// walk returns the first problem of e, which stands in ctx.
func (w staticWalker) walk(e Expression, ctx useContext) string {
	switch node := e.(type) {
	case *Identifier:
		return reservedWordError(node.Value)
	case *IndexExpression:
		return w.walkIndex(node)
	case *CallExpression:
		return w.walkCall(node, ctx)
	case *PrefixExpression:
		return w.walk(node.Right, useCondition)
	case *InfixExpression:
		return w.walkInfix(node)
	case *BetweenExpression:
		return w.walkAll(useOperand, node.Left, node.Range[0], node.Range[1])
	case *InExpression:
		return w.walkAll(useOperand, append([]Expression{node.Left}, node.Range...)...)
	case *UpdateExpression:
		return w.walkAll(useSetValue, node.Expressions...)
	case *ActionExpression:
		return w.walkAction(node)
	}

	return ""
}

func (w staticWalker) walkAll(ctx useContext, exprs ...Expression) string {
	for _, e := range exprs {
		if msg := w.walk(e, ctx); msg != "" {
			return msg
		}
	}

	return ""
}

// walkInfix is AND and OR of conditions, a comparison or a sum of operands.
func (w staticWalker) walkInfix(node *InfixExpression) string {
	ctx := useOperand

	switch {
	case node.Operator == AND || node.Operator == OR:
		ctx = useCondition
	case w.update:
		ctx = useSumOperand
	}

	return w.walkAll(ctx, node.Left, node.Right)
}

// walkAction is a target, then the value of a SET.
func (w staticWalker) walkAction(node *ActionExpression) string {
	if msg := w.walk(node.Left, useOperand); msg != "" {
		return msg
	}

	if node.Right == nil {
		return ""
	}

	if node.Token.Type == SET {
		return w.walk(node.Right, useSetValue)
	}

	return w.walk(node.Right, useSumOperand)
}

// walkIndex is a step of a path: the path before it, then the step. A name after a dot is checked
// as a reserved word, an index in brackets against the range.
func (w staticWalker) walkIndex(node *IndexExpression) string {
	if msg := w.walk(node.Left, useOperand); msg != "" {
		return msg
	}

	step, ok := node.Index.(*Identifier)
	if !ok {
		return ""
	}

	if node.Token.Type == DOT {
		return reservedWordError(step.Value)
	}

	if _, rangeErr := classifyListIndex(step.Value); rangeErr != "" {
		return rangeErr
	}

	return ""
}

// walkCall judges a call by its name and the place it stands in, then reads its operands.
func (w staticWalker) walkCall(call *CallExpression, ctx useContext) string {
	id, ok := call.Function.(*Identifier)
	if !ok {
		return w.walkAll(useOperand, call.Arguments...)
	}

	fn, known := functions[id.Value]
	if !known {
		return "Invalid function name; function: " + id.Value
	}

	if msg := w.useError(fn, ctx); msg != "" {
		return msg
	}

	argCtx := useOperand
	if w.update {
		argCtx = useSumOperand
	}

	return w.walkAll(argCtx, call.Arguments...)
}

// useError is DynamoDB's complaint about fn standing in ctx, or "".
func (w staticWalker) useError(fn *Function, ctx useContext) string {
	const notThisWay = "The function is not allowed to be used this way in an expression; function: "

	if w.update {
		switch {
		case !fn.ForUpdate:
			return "The function is not allowed in an update expression; function: " + fn.Name
		case fn.Name == "list_append" && ctx != useSetValue:
			return notThisWay + fn.Name
		}

		return ""
	}

	switch {
	case fn.ForUpdate:
		return "The function is not allowed in a condition expression; function: " + fn.Name
	case fn.Condition != (ctx == useCondition):
		return notThisWay + fn.Name
	}

	return ""
}

// reservedWordError is the complaint about name when it is a reserved word. A #placeholder and a
// :value are not names, and the check is case insensitive.
func reservedWordError(name string) string {
	if name == "" || name[0] == '#' || name[0] == ':' {
		return ""
	}

	if IsReservedWord(strings.ToUpper(name)) {
		return "Attribute name is a reserved keyword; reserved keyword: " + name
	}

	return ""
}
