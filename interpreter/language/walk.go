package language

// The tree walks of this package do not recurse: an expression can be 2000 levels deep inside the
// 4 KB limit (a path, a chain of AND or NOT), and under TinyGo's wasm target a call per level
// overflows the stack of the JavaScript host (#406). They keep their own stack, one entry per
// level, in a fixed array big enough for any expression within MaxOperators of depth, which
// allocates nothing; a deeper one (a path of a few hundred steps is valid) moves the stack to the
// heap.

// walkStackSize is the entries of the stack that live on the call stack: a chain of MaxOperators
// operators, and some room for paths and parentheses.
const walkStackSize = MaxOperators + 20

// walkEntry is a node whose operands are being read, and how many of them have been.
type walkEntry struct {
	e    Expression
	done int
}

// operand is the i-th operand of e, in the order of the text, or false when e has no more.
func operand(e Expression, i int) (Expression, bool) {
	switch node := e.(type) {
	case *IndexExpression:
		switch i {
		case 0:
			return node.Left, true
		case 1:
			return node.Index, true
		}
	case *PrefixExpression:
		return node.Right, i == 0
	case *InfixExpression:
		switch i {
		case 0:
			return node.Left, true
		case 1:
			return node.Right, true
		}
	case *BetweenExpression:
		switch i {
		case 0:
			return node.Left, true
		case 1, 2:
			return node.Range[i-1], true
		}
	case *CallExpression:
		if i < len(node.Arguments) {
			return node.Arguments[i], true
		}
	default:
		return listOperand(e, i)
	}

	return nil, false
}

// listOperand is operand for the nodes that hold a list: an IN and the actions of an update.
func listOperand(e Expression, i int) (Expression, bool) {
	switch node := e.(type) {
	case *InExpression:
		if i == 0 {
			return node.Left, true
		}

		if i <= len(node.Range) {
			return node.Range[i-1], true
		}
	case *UpdateExpression:
		if i < len(node.Expressions) {
			return node.Expressions[i], true
		}
	case *ActionExpression:
		switch i {
		case 0:
			return node.Left, true
		case 1:
			return node.Right, true
		}
	}

	return nil, false
}

// walkPreOrder calls visit on every node under root, a node before its operands and the operands
// in the order of the text, and stops when visit returns false.
func walkPreOrder(root Expression, visit func(Expression) bool) {
	var buf [walkStackSize]walkEntry

	stack := append(buf[:0], walkEntry{e: root})

	for len(stack) > 0 {
		top := &stack[len(stack)-1]

		if top.done == 0 && !visit(top.e) {
			return
		}

		if child, ok := operand(top.e, top.done); ok {
			top.done++

			stack = append(stack, walkEntry{e: child})

			continue
		}

		stack = stack[:len(stack)-1]
	}
}

// walkPostOrder calls visit on every node under root, the operands of a node in the order of the
// text and before the node, and stops at the first error.
func walkPostOrder(root Expression, visit func(Expression) error) error {
	var buf [walkStackSize]walkEntry

	stack := append(buf[:0], walkEntry{e: root})

	for len(stack) > 0 {
		top := &stack[len(stack)-1]

		if child, ok := operand(top.e, top.done); ok {
			top.done++

			stack = append(stack, walkEntry{e: child})

			continue
		}

		if err := visit(top.e); err != nil {
			return err
		}

		stack = stack[:len(stack)-1]
	}

	return nil
}
