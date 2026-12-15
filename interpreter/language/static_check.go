package language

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

// staticEntry is a node being walked, the place it stands in, and how many of its operands have
// been walked.
type staticEntry struct {
	e    Expression
	ctx  useContext
	done int
}

// walk returns the first problem of e, which stands in ctx. It does not recurse (see
// walkPostOrder): a call is judged when the walk reaches it, before its operands, and the step of a
// path after the path before it.
func (w staticWalker) walk(root Expression, ctx useContext) string {
	var buf [walkStackSize]staticEntry

	stack := append(buf[:0], staticEntry{e: root, ctx: ctx})

	for len(stack) > 0 {
		top := &stack[len(stack)-1]

		if top.done == 0 {
			if msg := w.enter(top.e, top.ctx); msg != "" {
				return msg
			}
		}

		if child, childCtx, ok := w.operand(top.e, top.done); ok {
			top.done++

			stack = append(stack, staticEntry{e: child, ctx: childCtx})

			continue
		}

		if index, ok := top.e.(*IndexExpression); ok {
			if msg := w.leaveIndex(index); msg != "" {
				return msg
			}
		}

		stack = stack[:len(stack)-1]
	}

	return ""
}

// enter is the problem of a node itself, found before its operands: a reserved word, or a call
// judged by its name and the place it stands in.
func (w staticWalker) enter(e Expression, ctx useContext) string {
	switch node := e.(type) {
	case *Identifier:
		return reservedWordError(node.Value)
	case *CallExpression:
		return w.enterCall(node, ctx)
	}

	return ""
}

// operand is the i-th operand of e that the walk reads, and the place it stands in.
func (w staticWalker) operand(e Expression, i int) (Expression, useContext, bool) {
	switch node := e.(type) {
	case *IndexExpression:
		return node.Left, useOperand, i == 0
	case *PrefixExpression:
		return node.Right, useCondition, i == 0
	case *InfixExpression:
		child, ok := operand(node, i)

		return child, w.infixContext(node), ok
	case *BetweenExpression:
		child, ok := operand(node, i)

		return child, useOperand, ok
	case *InExpression:
		child, ok := operand(node, i)

		return child, useOperand, ok
	case *UpdateExpression:
		if i < len(node.Expressions) {
			return node.Expressions[i], useSetValue, true
		}
	case *ActionExpression:
		return w.actionOperand(node, i)
	case *CallExpression:
		if i < len(node.Arguments) {
			return node.Arguments[i], w.argumentContext(node), true
		}
	}

	return nil, useOperand, false
}

// infixContext is the place the operands of an infix stand in: AND and OR of conditions, a
// comparison or a sum of operands.
func (w staticWalker) infixContext(node *InfixExpression) useContext {
	switch {
	case node.Operator == AND || node.Operator == OR:
		return useCondition
	case w.update:
		return useSumOperand
	}

	return useOperand
}

// actionOperand is a target, then the value of a SET.
func (w staticWalker) actionOperand(node *ActionExpression, i int) (Expression, useContext, bool) {
	switch {
	case i == 0:
		return node.Left, useOperand, true
	case i == 1 && node.Right != nil && node.Token.Type == SET:
		return node.Right, useSetValue, true
	case i == 1 && node.Right != nil:
		return node.Right, useSumOperand, true
	}

	return nil, useOperand, false
}

// leaveIndex is a step of a path, checked after the path before it. A name after a dot is checked
// as a reserved word, an index in brackets against the range.
func (w staticWalker) leaveIndex(node *IndexExpression) string {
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

// enterCall judges a call by its name and the place it stands in, before its operands.
func (w staticWalker) enterCall(call *CallExpression, ctx useContext) string {
	id, ok := call.Function.(*Identifier)
	if !ok {
		return ""
	}

	fn, known := functions[id.Value]
	if !known {
		return "Invalid function name; function: " + id.Value
	}

	return w.useError(fn, ctx)
}

// argumentContext is the place the operands of a call stand in. The operands of a call whose
// callee is not a name are read as values, in an update too.
func (w staticWalker) argumentContext(call *CallExpression) useContext {
	if _, ok := call.Function.(*Identifier); ok && w.update {
		return useSumOperand
	}

	return useOperand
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

	if _, reserved := lookupFold(reservedWords, name); reserved {
		return "Attribute name is a reserved keyword; reserved keyword: " + name
	}

	return ""
}
