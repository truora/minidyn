package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// An expression the request sent as "" is an error at its own step, in the order the expressions
// are checked in, and ahead of the syntax of the ones after it (#336).
func TestValidateExpressionsInOrderEmptyExpression(t *testing.T) {
	const emptyUpdate = "Invalid UpdateExpression: The expression can not be empty;"

	require.EqualError(t, EmptyExpressionError("FilterExpression"), "Invalid FilterExpression: The expression can not be empty;")

	err := ValidateExpressionsInOrder(nil, nil,
		LabeledExpression{Label: "UpdateExpression", Empty: true},
		LabeledExpression{Label: "ConditionExpression", Expression: "= ="},
	)
	require.EqualError(t, err, emptyUpdate)

	err = ValidateExpressionsInOrder(nil, nil,
		LabeledExpression{Label: "UpdateExpression", Expression: "SET ="},
		LabeledExpression{Label: "ConditionExpression", Empty: true},
	)
	require.ErrorContains(t, err, "Invalid UpdateExpression: Syntax error")

	err = ValidateExpressionsInOrder(nil, nil,
		LabeledExpression{Label: "ConditionExpression", Empty: true},
	)
	require.EqualError(t, err, "Invalid ConditionExpression: The expression can not be empty;")

	// An expression that was not sent is none.
	require.NoError(t, ValidateExpressionsInOrder(nil, nil, LabeledExpression{Label: "ConditionExpression"}))
}
