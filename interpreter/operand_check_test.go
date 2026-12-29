package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

// After the syntax and the static walk, the operands of an expression are read in one walk (#368):
// the placeholders, the operand counts, the document paths and the operand types. A condition goes
// from left to right; an update reads every #name, then its actions from the last to the first.
func TestOperandChecksComeInOneWalk(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}, ":w": {N: new("1")}, ":ss": {SS: []*string{new("q")}}}
	update := func(e string) LabeledExpression { return LabeledExpression{Label: "UpdateExpression", Expression: e} }
	condition := func(e string) LabeledExpression {
		return LabeledExpression{Label: "ConditionExpression", Expression: e}
	}

	const (
		undefined = "An expression attribute value used in expression is not defined; attribute value: :x"
		count     = "Incorrect number of operands for operator or function; operator or function: size, number of operands: 2"
		sizeType  = "Incorrect operand type for operator or function; operator or function: size, operand type: N"
		docPath   = "Operator or function requires a document path; operator or function: attribute_exists"
		addType   = "Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND"
		sumType   = "Incorrect operand type for operator or function; operator or function: +, operand type: S"
	)

	tests := map[string]struct {
		exprs []LabeledExpression
		want  string
	}{
		"type of size":                  {[]LabeledExpression{condition("size(size(a)) = :v")}, "ConditionExpression: " + sizeType},
		"document path":                 {[]LabeledExpression{condition("attribute_exists(size(a))")}, "ConditionExpression: " + docPath},
		"type before a later value":     {[]LabeledExpression{condition("size(size(a)) = :v AND b = :x")}, "ConditionExpression: " + sizeType},
		"earlier value before a type":   {[]LabeledExpression{condition("b = :x AND size(size(a)) = :v")}, "ConditionExpression: " + undefined},
		"count before a later value":    {[]LabeledExpression{condition("size(a, b) = :v AND b = :x")}, "ConditionExpression: " + count},
		"earlier value before a count":  {[]LabeledExpression{condition("b = :x AND size(a, b) = :v")}, "ConditionExpression: " + undefined},
		"path before a later count":     {[]LabeledExpression{condition("attribute_exists(size(a)) AND size(a, b) = :v")}, "ConditionExpression: " + docPath},
		"earlier name before a value":   {[]LabeledExpression{condition("#m = :v AND b = :x")}, "ConditionExpression: An expression attribute name used in the document path is not defined; attribute name: #m"},
		"earlier value before a name":   {[]LabeledExpression{condition("b = :x AND #m = :v")}, "ConditionExpression: " + undefined},
		"update value type":             {[]LabeledExpression{update("ADD n :v")}, "UpdateExpression: " + addType},
		"update sum type":               {[]LabeledExpression{update("SET a = :v + :w")}, "UpdateExpression: " + sumType},
		"update last action first":      {[]LabeledExpression{update("SET b = :x, a = if_not_exists(a)")}, "UpdateExpression: Incorrect number of operands for operator or function; operator or function: if_not_exists, number of operands: 1"},
		"update first action last":      {[]LabeledExpression{update("SET a = if_not_exists(a), b = :x")}, "UpdateExpression: " + undefined},
		"update add after set":          {[]LabeledExpression{update("SET b = :x ADD n :v")}, "UpdateExpression: " + addType},
		"update names before actions":   {[]LabeledExpression{update("SET #m = :v, b = :x")}, "UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: #m"},
		"update before condition":       {[]LabeledExpression{update("ADD n :v"), condition("size(size(a)) = :v")}, "UpdateExpression: " + addType},
		"update path before condition":  {[]LabeledExpression{update("SET a = if_not_exists(:v, :w)"), condition("size(a, b)")}, "UpdateExpression: Operator or function requires a document path; operator or function: if_not_exists"},
		"condition after valid update":  {[]LabeledExpression{update("SET a = :w"), condition("size(size(a)) = :v")}, "ConditionExpression: " + sizeType},
		"set value type from the value": {[]LabeledExpression{update("DELETE n :w")}, "UpdateExpression: Incorrect operand type for operator or function; operator: DELETE, operand type: NUMBER, typeSet: ALLOWED_FOR_DELETE_OPERAND"},
	}

	for tn, tt := range tests {
		t.Run(tn, func(t *testing.T) {
			t.Parallel()

			err := ValidateExpressionsInOrder(nil, values, tt.exprs...)
			require.EqualError(t, err, "Invalid "+tt.want)
			require.ErrorIs(t, err, ErrSyntaxError)
		})
	}

	for _, e := range []LabeledExpression{
		update("ADD ss :ss SET a = :w + :w, b = if_not_exists(b, :v)"),
		condition("size(a) = :w AND attribute_exists(a.b) AND begins_with(a, :v)"),
	} {
		require.NoError(t, ValidateExpressionsInOrder(nil, values, e), e.Expression)
	}
}

// A Query or a Scan reads the operands of a filter and of a key condition the same way, in the order
// of the text, before the unused placeholders (#368).
func TestSearchExpressionOperandChecksAreOneWalk(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}, ":w": {N: new("1")}}

	tests := map[string]string{
		"size(size(a)) = :v":                        "Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: size, operand type: N",
		"attribute_exists(size(a))":                 "Invalid FilterExpression: Operator or function requires a document path; operator or function: attribute_exists",
		"b = :x AND size(a, b) = :v":                "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :x",
		"size(a, b) = :v AND b = :x":                "Invalid FilterExpression: Incorrect number of operands for operator or function; operator or function: size, number of operands: 2",
		"begins_with(a, :w)":                        "Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: N",
		"a BETWEEN :v AND :w":                       "Invalid FilterExpression: The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: AttributeValue: {S:x}, upper bound operand: AttributeValue: {N:1} | attribute: a",
		"attribute_type(a, :v)":                     "Invalid FilterExpression: Invalid attribute type name found; type: x, valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}",
		"a < :v AND b > :w AND attribute_exists(a)": "",
	}

	for expr, want := range tests {
		err := ValidateSearchExpression("FilterExpression", expr, nil, values)
		if want == "" {
			require.NoError(t, err, expr)

			continue
		}

		require.EqualError(t, err, want, expr)
		require.ErrorIs(t, err, ErrSyntaxError)
	}
}

// The text of a native matcher is not an expression, and an expression that does not parse is the
// evaluation's: only their placeholders are checked, the names first.
func TestOperandChecksSkipNativeTextAndParseErrors(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}}

	err := ValidateExpressionsInOrder(nil, values, LabeledExpression{Label: "ConditionExpression", Expression: "size(size(a)) = :x", SkipSyntax: true})
	require.EqualError(t, err, "Invalid ConditionExpression: An expression attribute value used in expression is not defined; attribute value: :x")

	require.NoError(t, ValidateExpressionsInOrder(nil, values, LabeledExpression{Label: "ConditionExpression", Expression: "size(size(a)) = :v", SkipSyntax: true}))
}

// Matching an item and updating one read the operands the same way: a caller that skips the up
// front validation (a ConditionCheck, a registered matcher) gets the same errors (#368).
func TestMatchAndUpdateCheckOperands(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}, ":w": {N: new("1")}}
	item := map[string]*types.Item{"n": {N: new("1")}}

	for expr, want := range map[string]string{
		"size(size(a)) = :v":         "Invalid ConditionExpression: Incorrect operand type for operator or function; operator or function: size, operand type: N",
		"attribute_exists(size(a))":  "Invalid ConditionExpression: Operator or function requires a document path; operator or function: attribute_exists",
		"b = :x AND size(a, b) = :v": "Invalid ConditionExpression: An expression attribute value used in expression is not defined; attribute value: :x",
		"#m = :v":                    "Invalid ConditionExpression: An expression attribute name used in the document path is not defined; attribute name: #m",
	} {
		matched, err := (&Language{}).Match(MatchInput{TableName: "t", Expression: expr, ExpressionType: ExpressionTypeConditional, Item: item, Attributes: values})
		require.False(t, matched, expr)
		require.EqualError(t, err, want, expr)
	}

	for expr, want := range map[string]string{
		"ADD n :v":                         "Invalid UpdateExpression: Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND",
		"SET b = :x, a = if_not_exists(a)": "Invalid UpdateExpression: Incorrect number of operands for operator or function; operator or function: if_not_exists, number of operands: 1",
		"SET a = if_not_exists(a), b = :x": "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :x",
		"SET a = if_not_exists(:v, :w)":    "Invalid UpdateExpression: Operator or function requires a document path; operator or function: if_not_exists",
	} {
		err := (&Language{}).Update(UpdateInput{TableName: "t", Expression: expr, Item: map[string]*types.Item{}, Attributes: values})
		require.EqualError(t, err, want, expr)
	}
}

// A native matcher's text is not an expression, but its placeholders must still be declared, in
// the order of the text.
func TestValidateSearchPlaceholdersInTheOrderOfTheText(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}}
	aliases := map[string]string{"#n": "name"}

	require.NoError(t, ValidateSearchPlaceholders("FilterExpression", "#n = :v", aliases, values))
	require.EqualError(t, ValidateSearchPlaceholders("FilterExpression", ":x = #m", aliases, values),
		"Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :x")
	require.EqualError(t, ValidateSearchPlaceholders("FilterExpression", "#m = :x", aliases, values),
		"Invalid FilterExpression: An expression attribute name used in the document path is not defined; attribute name: #m")
}

// An evaluation that fails keeps the label of a key condition.
func TestConditionEvaluationError(t *testing.T) {
	t.Parallel()

	failed := &language.Error{Message: "invalid type N"}

	err := conditionEvaluationError(ExpressionTypeKey, failed)
	require.ErrorIs(t, err, ErrSyntaxError)
	require.ErrorContains(t, err, "Invalid KeyConditionExpression")
	require.ErrorContains(t, err, "invalid type N")

	err = conditionEvaluationError(ExpressionTypeFilter, failed)
	require.ErrorIs(t, err, ErrSyntaxError)
	require.NotContains(t, err.Error(), "KeyConditionExpression")

	err = conditionEvaluationError(ExpressionTypeFilter, &language.Error{Message: "own text", Bare: true})
	require.EqualError(t, err, "Invalid FilterExpression: own text")
}

// What depends on the item is still the evaluation's: operands of types that only the item gives,
// and an item or value that does not map to an object.
func TestMatchEvaluationErrorsStayWithTheItem(t *testing.T) {
	t.Parallel()

	values := map[string]*types.Item{":v": {S: new("x")}, ":w": {N: new("1")}}
	item := map[string]*types.Item{"a": {N: new("1")}}

	// Values of different types are never ordered: the comparison is false, not an error (#389).
	matched, err := (&Language{}).Match(MatchInput{TableName: "t", Expression: ":w < :v", ExpressionType: ExpressionTypeConditional, Item: item, Attributes: values})
	require.NoError(t, err)
	require.False(t, matched)

	_, err = (&Language{}).Match(MatchInput{TableName: "t", Expression: "a = :v", ExpressionType: ExpressionTypeConditional, Item: map[string]*types.Item{"a": {N: new("x")}}, Attributes: values})
	require.ErrorIs(t, err, ErrUnsupportedFeature)

	_, err = (&Language{}).Match(MatchInput{TableName: "t", Expression: "a = :n", ExpressionType: ExpressionTypeConditional, Item: item, Attributes: map[string]*types.Item{":n": {N: new("x")}}})
	require.ErrorIs(t, err, ErrUnsupportedFeature)
}

// An absent expression (the common unconditional write) needs no parse and no scan: validateOperands
// returns before it touches the caches, whose locks every request shares. A blank one is not absent:
// it is a syntax error, found by the syntax walk before.
func TestValidateOperandsSkipsAnAbsentExpression(t *testing.T) {
	forget := func() {
		conditionCache.mu.Lock()
		delete(conditionCache.m, "")
		conditionCache.mu.Unlock()

		placeholderCache.mu.Lock()
		delete(placeholderCache.m, "")
		placeholderCache.mu.Unlock()
	}
	cached := func() bool {
		conditionCache.mu.Lock()
		defer conditionCache.mu.Unlock()

		_, inCondition := conditionCache.m[""]

		placeholderCache.mu.Lock()
		defer placeholderCache.mu.Unlock()

		_, inPlaceholder := placeholderCache.m[""]

		return inCondition || inPlaceholder
	}

	for _, label := range []string{"ConditionExpression", "UpdateExpression", "FilterExpression"} {
		forget()

		require.NoError(t, validateOperands(LabeledExpression{Label: label}, nil, nil), label)
		require.False(t, cached(), label)
	}

	forget()
}

func BenchmarkValidateOperandsAbsentExpression(b *testing.B) {
	e := LabeledExpression{Label: "ConditionExpression"}

	b.ReportAllocs()

	for b.Loop() {
		_ = validateOperands(e, nil, nil)
	}
}
