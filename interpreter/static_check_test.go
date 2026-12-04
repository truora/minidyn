package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

// A function that is not one, a function used where it is not allowed and a reserved word at any
// step of a path are DynamoDB's errors before any item is read (#338): the same on an empty item
// as on a full one, and whatever the evaluation would reach.
func TestStaticExpressionErrorsNeedNoItem(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}, ":w": {N: new("1")}}
	full := map[string]*types.Item{"a": {S: new("x")}, "b": {S: new("y")}}

	const (
		invalid = "Invalid function name; function: foo"
		thisWay = "The function is not allowed to be used this way in an expression; function: "
		reserve = "Attribute name is a reserved keyword; reserved keyword: "
	)

	conditions := []struct{ expr, want string }{
		{"foo(a)", invalid},
		{"a = :v AND foo(b)", invalid},
		{"NOT size(a)", thisWay + "size"},
		{"a = :v AND size(b)", thisWay + "size"},
		{"contains(a, :v) = :v", thisWay + "contains"},
		{"attribute_exists(attribute_exists(a))", thisWay + "attribute_exists"},
		{"a = :v OR attribute_not_exists(b) AND a.name = :v", reserve + "name"},
		{"attribute_exists(a.b[0].table)", reserve + "table"},
		{"if_not_exists(a, :v)", "The function is not allowed in a condition expression; function: if_not_exists"},
		{"a = :v OR a[2147483648] = :v", "List index is not within the allowable range; index: [2147483648]"},
	}

	for _, label := range []struct {
		typ   ExpressionType
		label string
	}{
		{ExpressionTypeConditional, "ConditionExpression"},
		{ExpressionTypeFilter, "FilterExpression"},
	} {
		for _, tc := range conditions {
			for _, item := range []map[string]*types.Item{{}, full} {
				matched, err := (&Language{}).Match(MatchInput{
					TableName: "t", Expression: tc.expr, ExpressionType: label.typ, Item: item, Attributes: values,
				})
				require.False(t, matched, "%s %q", label.label, tc.expr)
				require.EqualError(t, err, "Invalid "+label.label+": "+tc.want, "%s %q", label.label, tc.expr)
				require.ErrorIs(t, err, ErrSyntaxError)
			}

			require.EqualError(t,
				ValidateSearchExpression(label.label, tc.expr, nil, values), "Invalid "+label.label+": "+tc.want, "%q", tc.expr)
		}
	}

	updates := []struct{ expr, want string }{
		{"SET a = foo(:v)", invalid},
		{"SET a = list_append(a, :v) + :w", thisWay + "list_append"},
		{"SET a = if_not_exists(b, list_append(c, :v))", thisWay + "list_append"},
		{"SET a = :v, b.name = :v", reserve + "name"},
		{"REMOVE a.b[1].status", reserve + "status"},
		{"ADD a.name :w", reserve + "name"},
	}

	for _, tc := range updates {
		err := (&Language{}).Update(UpdateInput{TableName: "t", Expression: tc.expr, Item: map[string]*types.Item{}, Attributes: values})
		require.EqualError(t, err, "Invalid UpdateExpression: "+tc.want, "%q", tc.expr)

		err = ValidateExpressionsInOrder(nil, values, LabeledExpression{Label: "UpdateExpression", Expression: tc.expr})
		require.EqualError(t, err, "Invalid UpdateExpression: "+tc.want, "%q", tc.expr)
	}

	for expr, want := range map[string]string{"a.name": reserve + "name", "a, b[0].status": reserve + "status"} {
		_, err := CheckProjection(expr, nil)
		require.EqualError(t, err, "Invalid ProjectionExpression: "+want, "%q", expr)
	}
}

// The walk is the first check after the syntax of an expression: ahead of the placeholders and of
// the operand counts, whichever comes first in the text, as in Local (#338).
func TestStaticExpressionErrorsComeBeforePlaceholdersAndOperandCounts(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}}
	update := func(e string) LabeledExpression { return LabeledExpression{Label: "UpdateExpression", Expression: e} }
	condition := func(e string) LabeledExpression {
		return LabeledExpression{Label: "ConditionExpression", Expression: e}
	}

	const (
		invalid  = "Invalid function name; function: foo"
		reserved = "Attribute name is a reserved keyword; reserved keyword: name"
		sizeUse  = "The function is not allowed to be used this way in an expression; function: size"
		syntax   = `Syntax error; token: "=", near: "= = :v"`
	)

	tests := map[string]struct {
		exprs []LabeledExpression
		want  string
	}{
		"function before an undefined value":      {[]LabeledExpression{condition("foo(a) AND b = :x")}, "ConditionExpression: " + invalid},
		"use before an undefined value":           {[]LabeledExpression{condition("size(a) AND b = :x")}, "ConditionExpression: " + sizeUse},
		"reserved before an undefined value":      {[]LabeledExpression{condition("name = :x")}, "ConditionExpression: " + reserved},
		"function before an undeclared name":      {[]LabeledExpression{condition("foo(#m) = :v")}, "ConditionExpression: " + invalid},
		"reserved before an undeclared name":      {[]LabeledExpression{condition("name = :v AND #m = :v")}, "ConditionExpression: " + reserved},
		"function before an operand count":        {[]LabeledExpression{condition("size(a, b) = :v AND foo(a)")}, "ConditionExpression: " + invalid},
		"reserved before an operand count":        {[]LabeledExpression{condition("size(a, b) = :v AND name = :v")}, "ConditionExpression: " + reserved},
		"use before an operand count":             {[]LabeledExpression{condition("size(a, b)")}, "ConditionExpression: " + sizeUse},
		"range after a function":                  {[]LabeledExpression{condition("foo(a) AND a[2147483648] = :v")}, "ConditionExpression: " + invalid},
		"range before a function":                 {[]LabeledExpression{condition("a[2147483648] = :v AND foo(a)")}, "ConditionExpression: List index is not within the allowable range; index: [2147483648]"},
		"syntax before a function":                {[]LabeledExpression{condition("foo(a) AND a = = :v")}, "ConditionExpression: " + syntax},
		"update function before update value":     {[]LabeledExpression{update("SET a = :x, b = foo(:v)")}, "UpdateExpression: " + invalid},
		"update reserved before update count":     {[]LabeledExpression{update("SET a = if_not_exists(a) REMOVE a.name")}, "UpdateExpression: " + reserved},
		"update function before condition syntax": {[]LabeledExpression{update("SET a = foo(:v)"), condition("a = = :v")}, "UpdateExpression: " + invalid},
		"update value before condition function":  {[]LabeledExpression{update("SET a = :x"), condition("foo(a)")}, "UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :x"},
		"update count before condition reserved":  {[]LabeledExpression{update("SET a = if_not_exists(a)"), condition("name = :v")}, "UpdateExpression: Incorrect number of operands for operator or function; operator or function: if_not_exists, number of operands: 1"},
		"condition function after a valid update": {[]LabeledExpression{update("SET a = :v"), condition("foo(a)")}, "ConditionExpression: " + invalid},
	}

	for tn, tt := range tests {
		t.Run(tn, func(t *testing.T) {
			t.Parallel()

			err := ValidateExpressionsInOrder(nil, values, tt.exprs...)
			require.EqualError(t, err, "Invalid "+tt.want)
			require.ErrorIs(t, err, ErrSyntaxError)
		})
	}
}

// A native matcher's text is not an expression, so it is not walked.
func TestStaticExpressionErrorsSkipNativeText(t *testing.T) {
	t.Parallel()

	require.NoError(t, ValidateExpressionsInOrder(nil, nil,
		LabeledExpression{Label: "UpdateExpression", Expression: "name foo(", SkipSyntax: true},
		LabeledExpression{Label: "ConditionExpression", Expression: "foo(name)", SkipSyntax: true}))
}

// The validation finds these before the evaluation, so no request reaches the evaluator's own
// errors with DynamoDB's text any more; the evaluator keeps them for a tree evaluated without the
// validation, and the interpreter still labels them as the expression's.
func TestBareEvaluationErrorIsLabeledWithTheExpression(t *testing.T) {
	t.Parallel()

	bare := &language.Error{Message: "Invalid function name; function: foo", Bare: true}

	err := bareEvaluationError("FilterExpression", bare)
	require.EqualError(t, err, "Invalid FilterExpression: Invalid function name; function: foo")
	require.ErrorIs(t, err, ErrSyntaxError)

	require.NoError(t, bareEvaluationError("FilterExpression", &language.Error{Message: "a condition must evaluate to a BOOL"}))
	require.NoError(t, bareEvaluationError("FilterExpression", language.TRUE))
}
