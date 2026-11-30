package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// ValidateExpressionsInOrder checks each expression in full before the next one: syntax, list
// index range, undeclared names, then undefined values, as DynamoDB Local does for the update
// and the condition of a write (#296).
func TestValidateExpressionsInOrder(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}}
	update := func(e string) LabeledExpression { return LabeledExpression{Label: "UpdateExpression", Expression: e} }
	condition := func(e string) LabeledExpression {
		return LabeledExpression{Label: "ConditionExpression", Expression: e}
	}

	const (
		rangeErr = "Invalid UpdateExpression: List index is not within the allowable range; index: [2147483648]"
		value    = "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :uv"
		name     = "Invalid UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: #un"
		indexErr = `Invalid UpdateExpression: Syntax error; token: ":i", near: "[:i]"`
		arity    = "Invalid UpdateExpression: Incorrect number of operands for operator or function; operator or function: if_not_exists, number of operands: 1"
		condErr  = `Invalid ConditionExpression: Syntax error; token: ":i", near: "[:i]"`
	)

	tests := map[string]struct {
		exprs []LabeledExpression
		want  string
	}{
		"update range before condition syntax":   {[]LabeledExpression{update("SET l[2147483648] = :v"), condition("l[:i] = :v")}, rangeErr},
		"update value before condition syntax":   {[]LabeledExpression{update("SET a = :uv"), condition("l[:i] = :v")}, value},
		"update name before update value":        {[]LabeledExpression{update("SET #un = :uv")}, name},
		"update name before condition syntax":    {[]LabeledExpression{update("SET #un = :v"), condition("l[:i] = :v")}, name},
		"update value before condition name":     {[]LabeledExpression{update("SET a = :uv"), condition("attribute_exists(#cn)")}, value},
		"update placeholder index first":         {[]LabeledExpression{update("SET l[:i] = :v"), condition("l[2147483648] = :v")}, indexErr},
		"update syntax before its own name":      {[]LabeledExpression{update("SET #un = :v, ="), condition("a = :v")}, ""},
		"condition syntax after a valid update":  {[]LabeledExpression{update("SET a = :v"), condition("l[:i] = :v")}, condErr},
		"condition range after a valid update":   {[]LabeledExpression{update("SET a = :v"), condition("l[2147483648] = :v")}, "Invalid ConditionExpression: List index is not within the allowable range; index: [2147483648]"},
		"arity after update name":                {[]LabeledExpression{update("SET #un = if_not_exists(n)")}, name},
		"arity after update value":               {[]LabeledExpression{update("SET a = if_not_exists(:uv)")}, value},
		"arity before condition syntax":          {[]LabeledExpression{update("SET n = if_not_exists(n)"), condition("l[:i] = :v")}, arity},
		"arity before condition name":            {[]LabeledExpression{update("SET n = if_not_exists(n)"), condition("attribute_exists(#cn)")}, arity},
		"nothing wrong":                          {[]LabeledExpression{update("SET a = :v"), condition("a = :v")}, "-"},
		"generic update syntax before condition": {[]LabeledExpression{update("SET"), condition("a = :uv")}, `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"`},
	}

	for tn, tt := range tests {
		t.Run(tn, func(t *testing.T) {
			t.Parallel()

			err := ValidateExpressionsInOrder(nil, values, tt.exprs...)

			switch tt.want {
			case "-":
				require.NoError(t, err)
			case "":
				require.ErrorIs(t, err, ErrSyntaxError)
				require.NotContains(t, err.Error(), "attribute")
			default:
				require.EqualError(t, err, tt.want)
			}
		})
	}
}

func TestHasUndeclaredExpressionAttributeNames(t *testing.T) {
	t.Parallel()

	declared := func(name string) bool { return name == "#a" }

	require.False(t, HasUndeclaredExpressionAttributeNames("SET #a = :v", declared))
	require.True(t, HasUndeclaredExpressionAttributeNames("SET #a = :v, #b = :v", declared))
	require.False(t, HasUndeclaredExpressionAttributeNames("SET a = :v", declared))
}

// The value placeholders of the expressions come in the order each names them, the expressions in
// the order given.
func TestExpressionValuePlaceholders(t *testing.T) {
	require.Empty(t, ExpressionValuePlaceholders())
	require.Equal(t, []string{":z", ":a", ":m"}, ExpressionValuePlaceholders("SET n = :z, o = :a", "n = :m"))
}

// Only an empty expression is absent; a whitespace-only one is present and is a syntax error,
// as DynamoDB Local reports it (#296).
func TestValidateExpressionsInOrder_blankUpdate(t *testing.T) {
	t.Parallel()

	require.NoError(t, ValidateExpressionsInOrder(nil, nil, LabeledExpression{Label: "UpdateExpression"}))

	err := ValidateExpressionsInOrder(nil, nil, LabeledExpression{Label: "UpdateExpression", Expression: "   "})
	require.EqualError(t, err, `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "   "`)
}

// A native updater's text is free-form: its syntax is not checked, its placeholders still are.
func TestValidateExpressionsInOrder_skipSyntax(t *testing.T) {
	t.Parallel()

	update := LabeledExpression{Label: "UpdateExpression", Expression: "bump #n", SkipSyntax: true}

	require.EqualError(t, ValidateExpressionsInOrder(nil, nil, update),
		"Invalid UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: #n")
	require.NoError(t, ValidateExpressionsInOrder(map[string]string{"#n": "n"}, nil, update))
}
