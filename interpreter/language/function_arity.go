package language

import "fmt"

// OperandCountError reports a built-in function called with the wrong number of operands.
// Its message is DynamoDB's, without the "Invalid <Expression>: " prefix, which depends on the
// expression the call appears in.
type OperandCountError struct {
	Function string
	Count    int
}

func (e *OperandCountError) Error() string {
	return fmt.Sprintf(
		"Incorrect number of operands for operator or function; operator or function: %s, number of operands: %d",
		e.Function, e.Count,
	)
}

// operandCountError returns the error for a call to fn with count operands, or nil when
// the count is right.
func operandCountError(fn *Function, count int) *OperandCountError {
	if count == fn.Arity {
		return nil
	}

	return &OperandCountError{Function: fn.Name, Count: count}
}

// FindOperandCountError returns the first call (in source order) to a built-in function with
// the wrong number of operands in the parsed condition or update expression, or nil. It only
// looks at the tree, so it works before any item is read.
func FindOperandCountError(n Node) *OperandCountError {
	switch node := n.(type) {
	case *ConditionalExpression:
		return findInExpression(node.Expression)
	case *UpdateStatement:
		return findInExpression(node.Expression)
	case Expression:
		return findInExpression(node)
	}

	return nil
}

func findInExpression(e Expression) *OperandCountError {
	if e == nil {
		return nil
	}

	var found *OperandCountError

	// A call is judged before its operands, and the walk does not recurse (see walkPreOrder).
	walkPreOrder(e, func(n Expression) walkStep {
		if call, ok := n.(*CallExpression); ok {
			found = callCountError(call)
		}

		if found != nil {
			return walkStop
		}

		return walkInto
	})

	return found
}

func callCountError(call *CallExpression) *OperandCountError {
	if id, ok := call.Function.(*Identifier); ok {
		if fn, known := functions[id.Value]; known {
			return operandCountError(fn, len(call.Arguments))
		}
	}

	return nil
}
