package language

import (
	"strconv"

	"github.com/truora/minidyn/types"
)

// The documented limits of an expression
// (https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html), which
// DynamoDB Local enforces with the same numbers (#387).
const (
	// MaxOperators is the most operators and functions an expression has.
	MaxOperators = 300
	// MaxInOperands is the most operands the list of an IN has.
	MaxInOperands = 100
)

// Where Local counts (probed, #387): an operator is each comparator, AND, OR, NOT, BETWEEN, IN and
// function call, and in an update each + and - and function call too. Not the AND of a BETWEEN, the
// operands of an IN, parentheses, paths or the actions of an update. It stops at the first operator
// over the limit and words that as 301 however many follow.
//
// The checks come late: after the syntax, the static walk and, in a condition, the whole walk of
// the operands (a placeholder, an operand count or type error anywhere in the text is reported
// first); an IN is judged in that walk, a call after its operands, so an operand error before it
// or inside it comes first and one after it does not. An update counts action by action, from the
// last to the first, once the action's own operands are read.

// operatorCountError is the error of a count over MaxOperators, nil for one within it.
func operatorCountError(count int) error {
	if count <= MaxOperators {
		return nil
	}

	return &OperandMessageError{Message: types.WithDetail(
		"The expression contains too many operators; operator count: "+strconv.Itoa(MaxOperators+1),
		"limit", strconv.Itoa(MaxOperators))}
}

// inOperandsError is the error of an IN with n operands, nil for one within MaxInOperands.
func inOperandsError(n int) error {
	if n <= MaxInOperands {
		return nil
	}

	return &OperandMessageError{Message: types.WithDetail(
		"The IN operator is provided with too many operands; number of operands: "+strconv.Itoa(n),
		"limit", strconv.Itoa(MaxInOperands))}
}

// countOperators adds the operators of e to total and returns the new total. It stops reading as
// soon as the total is over MaxOperators, and it allocates nothing.
func countOperators(e Expression, total int) int {
	if total > MaxOperators {
		return total
	}

	switch node := e.(type) {
	case *InfixExpression:
		return countOperators(node.Right, countOperators(node.Left, total+1))
	case *PrefixExpression:
		return countOperators(node.Right, total+1)
	case *BetweenExpression:
		return countOperators(node.Range[1], countOperators(node.Range[0], countOperators(node.Left, total+1)))
	case *InExpression:
		total = countOperators(node.Left, total+1)

		for _, operand := range node.Range {
			total = countOperators(operand, total)
		}

		return total
	case *CallExpression:
		total++

		for _, arg := range node.Arguments {
			total = countOperators(arg, total)
		}

		return total
	}

	return total
}

// OperatorLimitExceeded reports whether a parsed condition or update is over MaxOperators, or has
// an IN over MaxInOperands. A front end uses it, for an expression that parsed, to let that error
// come ahead of its pre-check of unused placeholders, as it does in DynamoDB.
func OperatorLimitExceeded(e Expression) bool {
	return updateOperators(e, 0) > MaxOperators || hasLongIn(e)
}

// updateOperators is countOperators for a condition or an update, whose actions count by their
// right sides.
func updateOperators(e Expression, total int) int {
	switch node := e.(type) {
	case *UpdateExpression:
		for _, sub := range node.Expressions {
			total = updateOperators(sub, total)
		}

		return total
	case *ActionExpression:
		return countOperators(node.Right, total)
	}

	return countOperators(e, total)
}

func hasLongIn(e Expression) bool {
	switch node := e.(type) {
	case *InfixExpression:
		return hasLongIn(node.Left) || hasLongIn(node.Right)
	case *PrefixExpression:
		return hasLongIn(node.Right)
	case *InExpression:
		return len(node.Range) > MaxInOperands
	}

	return false
}
