package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// syntaxErrorTextCases are DynamoDB Local's answers to texts that do not parse (#188): the same
// one for every operation that reads the expression, whatever it does with it afterwards.
var syntaxErrorTextCases = []struct {
	label string
	expr  string
	want  string
}{
	{"UpdateExpression", "SET", `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"`},
	{"UpdateExpression", "SET n = =", `Invalid UpdateExpression: Syntax error; token: "=", near: "= ="`},
	{"UpdateExpression", "SET a = :v, = x", `Invalid UpdateExpression: Syntax error; token: "=", near: ", = x"`},
	{"UpdateExpression", "SET a = :v b = :v", `Invalid UpdateExpression: Syntax error; token: "b", near: ":v b ="`},
	{"UpdateExpression", "  ", `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "  "`},
	{"ConditionExpression", "a = = :v", `Invalid ConditionExpression: Syntax error; token: "=", near: "= = :v"`},
	{"ConditionExpression", "a", `Invalid ConditionExpression: Syntax error; token: "<EOF>", near: "a"`},
	{"ConditionExpression", "a = :v AND", `Invalid ConditionExpression: Syntax error; token: "<EOF>", near: "AND"`},
	{"ConditionExpression", "a = :v b", `Invalid ConditionExpression: Syntax error; token: "b", near: ":v b"`},
	{"ConditionExpression", " ", `Invalid ConditionExpression: Syntax error; token: "<EOF>", near: " "`},
	{"FilterExpression", "a", `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "a"`},
	{"FilterExpression", "a = :v AND", `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "AND"`},
	{"FilterExpression", "a BETWEEN :v", `Invalid FilterExpression: Syntax error; token: "<EOF>", near: ":v"`},
	{"KeyConditionExpression", "id = :v sk", `Invalid KeyConditionExpression: Syntax error; token: "sk", near: ":v sk"`},
	{"KeyConditionExpression", "id", `Invalid KeyConditionExpression: Syntax error; token: "<EOF>", near: "id"`},
	{"ProjectionExpression", "a,", `Invalid ProjectionExpression: Syntax error; token: "<EOF>", near: ","`},
	{"ProjectionExpression", "a b", `Invalid ProjectionExpression: Syntax error; token: "b", near: "a b"`},
	{"ProjectionExpression", "  ", `Invalid ProjectionExpression: Syntax error; token: "<EOF>", near: "  "`},
}

func TestSyntaxErrorTextMatchesDynamoDBLocal(t *testing.T) {
	values := map[string]*types.Item{":v": {S: new("x")}}

	for _, tt := range syntaxErrorTextCases {
		t.Run(tt.label+"/"+tt.expr, func(t *testing.T) {
			var err error

			switch tt.label {
			case "UpdateExpression":
				err = (&Language{}).Update(UpdateInput{Expression: tt.expr, Item: map[string]*types.Item{}, Attributes: values})
				require.EqualError(t, err, tt.want, "Update")

				err = ValidateExpressionsInOrder(nil, values, LabeledExpression{Label: tt.label, Expression: tt.expr})
			case "ProjectionExpression":
				_, err = CheckProjection(tt.expr, nil)
			default:
				_, err = (&Language{}).Match(MatchInput{
					Expression: tt.expr, ExpressionType: expressionTypeOfLabel(tt.label),
					Item: map[string]*types.Item{}, Attributes: values,
				})
				require.EqualError(t, err, tt.want, "Match")

				err = ValidateSearchExpression(tt.label, tt.expr, nil, values)
			}

			require.EqualError(t, err, tt.want)
			require.ErrorIs(t, err, ErrSyntaxError)
		})
	}
}

func expressionTypeOfLabel(label string) ExpressionType {
	switch label {
	case "FilterExpression":
		return ExpressionTypeFilter
	case "KeyConditionExpression":
		return ExpressionTypeKey
	}

	return ExpressionTypeConditional
}

// DynamoDB parses an expression in full before it looks at its placeholders, so a syntax error
// anywhere in the text comes before an undeclared name or an undefined value, whatever the kind of
// expression.
func TestSyntaxErrorComesBeforeUndeclaredPlaceholders(t *testing.T) {
	tests := map[string]struct {
		label, expr, want string
	}{
		"condition name":   {"ConditionExpression", "#a = :v b", `Invalid ConditionExpression: Syntax error; token: "b", near: ":v b"`},
		"condition value":  {"ConditionExpression", "a = :u:w", `Invalid ConditionExpression: Syntax error; token: ":w", near: ":u:w"`},
		"filter bare path": {"FilterExpression", "#a", `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "#a"`},
		"update name":      {"UpdateExpression", "SET #a = :u b", `Invalid UpdateExpression: Syntax error; token: "b", near: ":u b"`},
		"projection name":  {"ProjectionExpression", "#a b", `Invalid ProjectionExpression: Syntax error; token: "b", near: "#a b"`},
		"index with space": {"ConditionExpression", "a[ x ] = :v", `Invalid ConditionExpression: Syntax error; token: "x", near: "[ x ]"`},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			e := LabeledExpression{Label: tt.label, Expression: tt.expr}

			require.EqualError(t, ValidateExpressionAttributeNamesDeclared(nil, e), tt.want)
			require.EqualError(t, ValidateExpressionAttributeValuesDeclared(nil, e), tt.want)
			require.EqualError(t, ValidateExpressionPlaceholders(nil, nil, e), tt.want)
			require.EqualError(t, ValidateExpressionsInOrder(nil, nil, e), tt.want)
		})
	}
}

// The errors the evaluator finds in a text that parses carry DynamoDB's text and the label of the
// expression they are in (#188).
func TestEvaluationErrorsCarryTheExpressionLabel(t *testing.T) {
	values := map[string]*types.Item{":v": {S: new("x")}}
	item := map[string]*types.Item{"a": {S: new("x")}}

	matches := []struct{ label, expr, want string }{
		{"ConditionExpression", "foo(a)", "Invalid ConditionExpression: Invalid function name; function: foo"},
		{"FilterExpression", "a = foo(a)", "Invalid FilterExpression: Invalid function name; function: foo"},
		{"ConditionExpression", "size(a)", "Invalid ConditionExpression: The function is not allowed to be used this way in an expression; function: size"},
		{"FilterExpression", "a = if_not_exists(a, :v)", "Invalid FilterExpression: The function is not allowed in a condition expression; function: if_not_exists"},
		{"ConditionExpression", "name = :v", "Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: name"},
	}

	for _, tt := range matches {
		_, err := (&Language{}).Match(MatchInput{
			Expression: tt.expr, ExpressionType: expressionTypeOfLabel(tt.label), Item: item, Attributes: values,
		})

		require.EqualError(t, err, tt.want, tt.expr)
		require.ErrorIs(t, err, ErrSyntaxError)
	}

	updates := map[string]string{
		"SET a = foo(:v)":  "Invalid UpdateExpression: Invalid function name; function: foo",
		"SET a = size(a)":  "Invalid UpdateExpression: The function is not allowed in an update expression; function: size",
		"SET name = :v":    "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: name",
		"REMOVE a, status": "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: status",
	}

	for expr, want := range updates {
		err := (&Language{}).Update(UpdateInput{Expression: expr, Item: item, Attributes: values})

		require.EqualError(t, err, want, expr)
		require.ErrorIs(t, err, ErrSyntaxError)
	}

	_, err := (&Language{}).Project(ProjectInput{Expression: "a, name", Item: item})
	require.EqualError(t, err, "Invalid ProjectionExpression: Attribute name is a reserved keyword; reserved keyword: name")
	require.ErrorIs(t, err, ErrSyntaxError)
}

// A clause used twice is found once the whole text parsed, so a syntax error anywhere comes before
// it, and it comes before the placeholders.
func TestUpdateClauseUsedTwice(t *testing.T) {
	const section = `Invalid UpdateExpression: The "SET" section can only be used once in an update expression;`

	values := map[string]*types.Item{":v": {S: new("x")}}

	err := (&Language{}).Update(UpdateInput{Expression: "SET a = :v REMOVE b SET c = :v", Item: map[string]*types.Item{}, Attributes: values})
	require.EqualError(t, err, section)
	require.ErrorIs(t, err, ErrSyntaxError)

	require.EqualError(t, ValidateExpressionsInOrder(nil, values, LabeledExpression{Label: "UpdateExpression", Expression: "set a = :v SET c = :v"}), section)

	// the range error is not reported ahead of it, unless it is in the text DynamoDB has read when the
	// clause ends (#407)
	err = ValidateExpressionAttributeNamesDeclared(nil, LabeledExpression{Label: "UpdateExpression", Expression: "SET c = :v SET a = :v REMOVE l[2147483648]"})
	require.EqualError(t, err, section)

	err = ValidateExpressionAttributeNamesDeclared(nil, LabeledExpression{Label: "UpdateExpression", Expression: "SET l[2147483648] = :v SET c = :v"})
	require.EqualError(t, err, "Invalid UpdateExpression: List index is not within the allowable range; index: [2147483648]")

	// a function that is not one is, in the clause that repeats or before it, but not after it
	err = (&Language{}).Update(UpdateInput{Expression: "SET a = :v SET b = foo(a)", Item: map[string]*types.Item{}, Attributes: values})
	require.EqualError(t, err, "Invalid UpdateExpression: Invalid function name; function: foo")

	err = (&Language{}).Update(UpdateInput{Expression: "SET a = :v SET b = :v REMOVE c SET d = foo(a)", Item: map[string]*types.Item{}, Attributes: values})
	require.EqualError(t, err, section)

	// an update without a list index reports it too
	err = ValidateExpressionAttributeNamesDeclared(nil, LabeledExpression{Label: "UpdateExpression", Expression: "SET a = :v SET c = :v"})
	require.EqualError(t, err, section)

	err = ValidateExpressionAttributeValuesDeclared(values, LabeledExpression{Label: "UpdateExpression", Expression: "SET #a = :v SET c = :v"})
	require.EqualError(t, err, section)

	err = (&Language{}).Update(UpdateInput{Expression: "SET a = :v SET c = :v b", Item: map[string]*types.Item{}, Attributes: values})
	require.EqualError(t, err, `Invalid UpdateExpression: Syntax error; token: "b", near: ":v b"`)
}

// The text of a native updater or matcher is not DynamoDB syntax: a list index in it is no index.
func TestNativeTextIsNotCheckedForListIndexes(t *testing.T) {
	for _, label := range []string{"UpdateExpression", "ConditionExpression"} {
		e := LabeledExpression{Label: label, Expression: "native[2147483648]", SkipSyntax: true}

		require.NoError(t, ValidateExpressionAttributeNamesDeclared(nil, e), label)
		require.NoError(t, ValidateExpressionAttributeValuesDeclared(nil, e), label)
		require.NoError(t, ValidateExpressionsInOrder(nil, nil, e), label)
	}
}

func TestParseErrorWithoutDetail(t *testing.T) {
	err := parseError("FilterExpression", "", []string{"Syntax error; expected next token to be )"})
	require.EqualError(t, err, "Invalid FilterExpression: Syntax error; expected next token to be )")
	require.ErrorIs(t, err, ErrSyntaxError)

	err = updateParseError(&parsedUpdate{errs: []string{"the SET expression is not supported yet"}, unsupported: true})
	require.ErrorIs(t, err, ErrUnsupportedFeature)
}

// The empty string is no expression, in DynamoDB's words.
func TestMatchEmptyExpression(t *testing.T) {
	for _, label := range []string{"ConditionExpression", "FilterExpression", "KeyConditionExpression"} {
		_, err := (&Language{}).Match(MatchInput{ExpressionType: expressionTypeOfLabel(label), Item: map[string]*types.Item{}})

		require.EqualError(t, err, "Invalid "+label+": The expression can not be empty;")
		require.ErrorIs(t, err, ErrSyntaxError)
	}
}
