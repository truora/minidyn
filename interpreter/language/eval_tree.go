package language

// Eval and EvalUpdate do not call themselves once per level of the tree, as the other walks of
// this package (see walk.go): an expression can be 2000 levels deep inside the 4 KB limit, and
// under TinyGo's wasm target a call per level overflows the stack of the JavaScript host (#406).
// They keep a stack of the nodes whose operands are being evaluated, and a stack of the results
// of the operands.

// evalStackSize is the levels of the tree whose frames live on the call stack: a few, as the
// stacks are cleared on every evaluation, which runs once for each item a scan reads. A deeper
// tree moves them to the heap.
const evalStackSize = 32

// evalFrame is a node whose operands are being evaluated, and how many of them have been. The
// results of the operands are on top of the value stack.
type evalFrame struct {
	node Expression
	// fn is the function a call node calls.
	fn   *Function
	done int
}

// treeEval is the evaluation of a tree: of a condition, or of the right side of an update, whose
// trees are made of different nodes that DynamoDB checks in different ways.
type treeEval struct {
	env    *Environment
	update bool
}

// isTree reports whether e is a node whose operands are evaluated by the loop, as opposed to the
// leaves: an identifier, which is a value, and a path, which is read as a whole.
func (w treeEval) isTree(e Expression) bool {
	switch e.(type) {
	case *InfixExpression, *CallExpression:
		return true
	case *PrefixExpression, *BetweenExpression, *InExpression:
		return !w.update
	}

	return false
}

// leaf is the result of an operand that is not a tree.
func (w treeEval) leaf(e Expression) Object {
	if w.update {
		return EvalUpdate(e, w.env)
	}

	return Eval(e, w.env)
}

// open makes the frame of a tree node, after the checks that DynamoDB makes on the node before it
// reads an operand: a call must call a function that the expression may use, with a number of
// operands the function takes, and an operator must be one that its expression takes. It returns
// the error of the first check that fails.
func (w treeEval) open(e Expression) (evalFrame, Object) {
	switch node := e.(type) {
	case *InfixExpression:
		if errObj := w.infixError(node); errObj != nil {
			return evalFrame{}, errObj
		}
	case *CallExpression:
		fn, errObj := w.function(node)
		if errObj != nil {
			return evalFrame{}, errObj
		}

		return evalFrame{node: e, fn: fn}, nil
	}

	return evalFrame{node: e}, nil
}

// infixError is the error of an operator that is rejected before its operands are read, or nil.
func (w treeEval) infixError(node *InfixExpression) Object {
	if w.update {
		return arithmeticOperandsError(node, w.env)
	}

	if syntaxObj := checkSyntaxInfixParts(node); isError(syntaxObj) {
		return syntaxObj
	}

	return nil
}

// function is the function that a call calls, or the error of a call that is rejected before its
// operands are read.
func (w treeEval) function(node *CallExpression) (*Function, Object) {
	if w.update {
		return updateFunction(node, w.env)
	}

	return conditionFunction(node)
}

// term checks the result of an operand of the node of frame: the operands of + and - must be
// numbers that exist. It returns an error, or nil.
func (w treeEval) term(frame *evalFrame, operand Expression, result Object) Object {
	if node, ok := frame.node.(*InfixExpression); ok && w.update {
		return arithmeticTermError(node.Operator, operand, result, w.env)
	}

	return nil
}

// apply is the result of the node of frame, given the results of its operands.
func (w treeEval) apply(frame *evalFrame, operands []Object) Object {
	switch node := frame.node.(type) {
	case *PrefixExpression:
		return evalPrefixExpression(node, operands[0])
	case *InfixExpression:
		if w.update {
			return evalArithmeticOperands(node, operands[0], operands[1])
		}

		return evalInfixOperands(node, operands[0], operands[1])
	case *BetweenExpression:
		return evalBetweenOperands(node, operands[0], operands[1], operands[2])
	case *InExpression:
		return evalInOperands(node, operands[0], operands[1:])
	case *CallExpression:
		return w.applyCall(node, frame.fn, operands)
	}

	return nil
}

// applyCall is the result of a call, given its operands.
func (w treeEval) applyCall(node *CallExpression, fn *Function, operands []Object) Object {
	// The function may keep its arguments, and the operands are on a stack that is reused.
	var args []Object
	if len(operands) > 0 {
		args = append(args, operands...)
	}

	if !w.update {
		if errObj := staticFunctionError(fn, node.Arguments, args); errObj != nil {
			return errObj
		}
	}

	return fn.Value(args...)
}

// evalTree evaluates a tree of operators, calls, BETWEEN and IN, in the order of the text: the
// operands of a node, from the first, and then the node, or the first error.
func evalTree(root Expression, env *Environment, update bool) Object {
	var (
		frameBuf [evalStackSize]evalFrame
		valueBuf [evalStackSize]Object
	)

	w := treeEval{env: env, update: update}

	frame, errObj := w.open(root)
	if errObj != nil {
		return errObj
	}

	frames := append(frameBuf[:0], frame)
	values := valueBuf[:0]

	for {
		top := &frames[len(frames)-1]

		child, ok := operand(top.node, top.done)
		if ok && w.isTree(child) {
			frame, errObj := w.open(child)
			if errObj != nil {
				return errObj
			}

			frames = append(frames, frame)

			continue
		}

		var result Object

		source := child

		if ok {
			result = w.leaf(child)
		} else {
			source = top.node
			result = w.apply(top, values[len(values)-top.done:])
			values = values[:len(values)-top.done]
			frames = frames[:len(frames)-1]
		}

		if isError(result) || len(frames) == 0 {
			return result
		}

		parent := &frames[len(frames)-1]

		if errObj := w.term(parent, source, result); errObj != nil {
			return errObj
		}

		parent.done++

		values = append(values, result)
	}
}
