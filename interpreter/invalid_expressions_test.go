package interpreter

import (
	"errors"
	"testing"

	"github.com/truora/minidyn/types"
)

// DynamoDB's complaints about redundant parentheses, overlapping update paths and a repeated first
// operand are validation errors of their own (#164, #401): the message has no "Syntax error; "
// prefix, and the error unwraps to ErrSyntaxError like the other expression errors.
func TestInvalidExpressionsAreValidationErrors(t *testing.T) {
	t.Parallel()

	attrs := map[string]*types.Item{":v": {S: new("x")}, ":w": {N: new("1")}}
	item := map[string]*types.Item{"id": {S: new("x")}, "a": {S: new("x")}}

	for expr, want := range map[string]string{
		"((a = :v))":         "Invalid ConditionExpression: The expression has redundant parentheses;",
		"a = ((:v))":         "Invalid ConditionExpression: The expression has redundant parentheses;",
		"a = a":              "Invalid ConditionExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: =, first operand: [a]",
		"a.b[0] = a.b[0]":    "Invalid ConditionExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: =, first operand: [a, b, [0]]",
		"a BETWEEN :w AND a": "Invalid ConditionExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: BETWEEN, first operand: [a]",
	} {
		_, err := (&Language{}).Match(MatchInput{
			TableName: "t", Expression: expr, ExpressionType: ExpressionTypeConditional, Item: item, Attributes: attrs,
		})
		if err == nil || err.Error() != want {
			t.Errorf("Match(%q) = %v, want %q", expr, err, want)
		}

		if !errors.Is(err, ErrSyntaxError) {
			t.Errorf("Match(%q): %v does not unwrap to ErrSyntaxError", expr, err)
		}

		err = ValidateExpressionsInOrder(nil, attrs, LabeledExpression{Label: "ConditionExpression", Expression: expr})
		if err == nil || err.Error() != want {
			t.Errorf("ValidateExpressionsInOrder(%q) = %v, want %q", expr, err, want)
		}
	}

	for expr, want := range map[string]string{
		"SET a = ((:v))":              "Invalid UpdateExpression: The expression has redundant parentheses;",
		"SET a = :v, a.b = :v":        "Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a, b]",
		"ADD n :w, n :w":              "Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [n], path two: [n]",
		"SET a = if_not_exists(a, a)": "Invalid UpdateExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: if_not_exists, first operand: [a]",
		"SET #m = :v, a = :v, a = :v": "Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a]",
		"SET a = :v, a = :v, #m = :v": "Invalid UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: #m",
		"SET a = :v, a = :zz":         "Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a]",
		"SET a = :v, b = #m, a = :v":  "Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a]",
		"SET a = foo(:v), a = :v":     "Invalid UpdateExpression: Invalid function name; function: foo",
	} {
		err := (&Language{}).Update(UpdateInput{Expression: expr, Item: map[string]*types.Item{"id": {S: new("x")}}, Attributes: attrs})
		if err == nil || err.Error() != want {
			t.Errorf("Update(%q) = %v, want %q", expr, err, want)
		}

		err = ValidateExpressionsInOrder(nil, attrs, LabeledExpression{Label: "UpdateExpression", Expression: expr})
		if err == nil || err.Error() != want {
			t.Errorf("ValidateExpressionsInOrder(%q) = %v, want %q", expr, err, want)
		}
	}
}
