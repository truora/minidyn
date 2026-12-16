package language

import "testing"

const (
	notAllowedThisWay = "The function is not allowed to be used this way in an expression; function: "
	notInCondition    = "The function is not allowed in a condition expression; function: "
	notInUpdate       = "The function is not allowed in an update expression; function: "
	invalidFunction   = "Invalid function name; function: "
	reservedWord      = "Attribute name is a reserved keyword; reserved keyword: "
	rangeText         = "List index is not within the allowable range; index: "
)

// Cases are DynamoDB Local's answers (probed with the same texts, on an empty table): the first
// problem in the text, from left to right, among a list index above the range, a function that
// is not one, a function used where it is not allowed and a reserved word at any step of a path.
var staticCases = []struct {
	kind  SyntaxKind
	input string
	want  string
}{
	// A function name, in any position and in the case it is written.
	{ConditionSyntax, "foo(a)", invalidFunction + "foo"},
	{ConditionSyntax, "a = foo(b)", invalidFunction + "foo"},
	{ConditionSyntax, "SIZE(a) = :v", invalidFunction + "SIZE"},
	{ConditionSyntax, "Contains(a, :v)", invalidFunction + "Contains"},
	{ConditionSyntax, "attribute_exists(foo(a))", invalidFunction + "foo"},
	{ConditionSyntax, "foo(attribute_exists(a))", invalidFunction + "foo"},
	{ConditionSyntax, "foo(a, b)", invalidFunction + "foo"},
	{UpdateSyntax, "SET a = foo(:v)", invalidFunction + "foo"},
	{UpdateSyntax, "SET a = SIZE(a)", invalidFunction + "SIZE"},
	{UpdateSyntax, "SET a = If_Not_Exists(a, :v)", invalidFunction + "If_Not_Exists"},
	{UpdateSyntax, "SET a = list_append(foo(a), :v)", invalidFunction + "foo"},

	// A function that is not a condition, as one, and a condition as an operand.
	{ConditionSyntax, "size(a)", notAllowedThisWay + "size"},
	{ConditionSyntax, "NOT size(a)", notAllowedThisWay + "size"},
	{ConditionSyntax, "a = :v AND size(b)", notAllowedThisWay + "size"},
	{ConditionSyntax, "a = :v OR (b = :v AND size(c))", notAllowedThisWay + "size"},
	{ConditionSyntax, "(size(a))", notAllowedThisWay + "size"},
	{ConditionSyntax, "size(a, b)", notAllowedThisWay + "size"},
	{ConditionSyntax, "contains(a, :v) = :v", notAllowedThisWay + "contains"},
	{ConditionSyntax, "attribute_exists(a) = :v", notAllowedThisWay + "attribute_exists"},
	{ConditionSyntax, "a = attribute_exists(b)", notAllowedThisWay + "attribute_exists"},
	{ConditionSyntax, "a BETWEEN contains(b, :v) AND :v", notAllowedThisWay + "contains"},
	{ConditionSyntax, "a BETWEEN :v AND contains(b, :v)", notAllowedThisWay + "contains"},
	{ConditionSyntax, "contains(b, :v) BETWEEN :v AND :v", notAllowedThisWay + "contains"},
	{ConditionSyntax, "a IN (size(b), contains(b, :v))", notAllowedThisWay + "contains"},
	{ConditionSyntax, "contains(a, :v) IN (:v)", notAllowedThisWay + "contains"},
	{ConditionSyntax, "attribute_exists(attribute_exists(a))", notAllowedThisWay + "attribute_exists"},
	{ConditionSyntax, "contains(a, attribute_exists(b))", notAllowedThisWay + "attribute_exists"},
	{ConditionSyntax, "begins_with(a, contains(b, :v))", notAllowedThisWay + "contains"},
	{ConditionSyntax, "size(contains(a, :v)) = :v", notAllowedThisWay + "contains"},

	// An update-only function in a condition, wherever it stands.
	{ConditionSyntax, "if_not_exists(a, :v)", notInCondition + "if_not_exists"},
	{ConditionSyntax, "a = if_not_exists(b, :v)", notInCondition + "if_not_exists"},
	{ConditionSyntax, "list_append(a, :v)", notInCondition + "list_append"},
	{ConditionSyntax, "a = list_append(a, :v)", notInCondition + "list_append"},
	{ConditionSyntax, "a = :v AND if_not_exists(a, :v)", notInCondition + "if_not_exists"},

	// Functions that are fine: size is a number, the others are conditions.
	{ConditionSyntax, "size(a) = :v", ""},
	{ConditionSyntax, "size(a) IN (:v)", ""},
	{ConditionSyntax, "a BETWEEN :v AND size(b)", ""},
	{ConditionSyntax, "size(a) > :v AND NOT contains(a, :v) OR attribute_type(a, :v)", ""},
	{ConditionSyntax, "begins_with(a, :v) AND attribute_not_exists(b)", ""},
	{ConditionSyntax, "(size(a)) = :v", ""},
	{ConditionSyntax, "size = :v AND attribute_exists(size)", ""},

	// The first problem from the left wins, and a call is looked at before its operands.
	{ConditionSyntax, "foo(a) AND size(b)", invalidFunction + "foo"},
	{ConditionSyntax, "size(a) AND foo(b)", notAllowedThisWay + "size"},
	{ConditionSyntax, "attribute_exists(b) = foo(a)", notAllowedThisWay + "attribute_exists"},
	{ConditionSyntax, "foo(a) = attribute_exists(b)", invalidFunction + "foo"},
	{ConditionSyntax, "contains(foo(a), :v) = :v", notAllowedThisWay + "contains"},
	{ConditionSyntax, "contains(a, :v) = name", notAllowedThisWay + "contains"},
	{ConditionSyntax, "name = contains(a, :v)", reservedWord + "name"},
	{ConditionSyntax, "attribute_exists(b) = if_not_exists(b, :v)", notAllowedThisWay + "attribute_exists"},
	{ConditionSyntax, "if_not_exists(a, :v) AND foo(a)", notInCondition + "if_not_exists"},
	{ConditionSyntax, "foo(a) AND if_not_exists(a, :v)", invalidFunction + "foo"},

	// A reserved word, at any step of a path, in any case, in the text's own case.
	{ConditionSyntax, "name = :v", reservedWord + "name"},
	{ConditionSyntax, "NAME = :v", reservedWord + "NAME"},
	{ConditionSyntax, "a.name = :v", reservedWord + "name"},
	{ConditionSyntax, "a.NAME = :v", reservedWord + "NAME"},
	{ConditionSyntax, "a[0].name = :v", reservedWord + "name"},
	{ConditionSyntax, "a.b[1].c.name = :v", reservedWord + "name"},
	{ConditionSyntax, "a.table = :v AND b = :v", reservedWord + "table"},
	{ConditionSyntax, "size(name) = :v", reservedWord + "name"},
	{ConditionSyntax, "attribute_type(a, name)", reservedWord + "name"},
	{ConditionSyntax, "a IN (:v, name)", reservedWord + "name"},
	{ConditionSyntax, "a BETWEEN :v AND name", reservedWord + "name"},
	{ConditionSyntax, "NOT (a = :v OR a.status = :v)", reservedWord + "status"},
	{ConditionSyntax, "name = :v AND foo(a)", reservedWord + "name"},
	{ConditionSyntax, "foo(a) AND name = :v", invalidFunction + "foo"},
	{ConditionSyntax, "#n.a = :v AND #m = :v", ""},
	{ConditionSyntax, "a.#n = :v", ""},

	// CONVERT is on the AWS list but real DynamoDB takes it as a name, in any case and at any
	// step of a path, in every kind of expression (#467); COMMENT is rejected like the rest.
	{ConditionSyntax, "CONVERT = :v", ""},
	{ConditionSyntax, "convert = :v", ""},
	{ConditionSyntax, "Convert = :v", ""},
	{ConditionSyntax, "a.CONVERT = :v", ""},
	{ConditionSyntax, "a.convert[0].Convert = :v", ""},
	{ConditionSyntax, "attribute_exists(convert)", ""},
	{ConditionSyntax, "COMMENT = :v", reservedWord + "COMMENT"},
	{ConditionSyntax, "a.comment = :v", reservedWord + "comment"},
	{ConditionSyntax, "convert = :v AND comment = :v", reservedWord + "comment"},
	{UpdateSyntax, "SET CONVERT = :v", ""},
	{UpdateSyntax, "SET convert = :v, a.Convert = :v", ""},
	{UpdateSyntax, "REMOVE Convert", ""},
	{UpdateSyntax, "SET COMMENT = :v", reservedWord + "COMMENT"},
	{UpdateSyntax, "REMOVE a.comment", reservedWord + "comment"},
	{ProjectionSyntax, "CONVERT", ""},
	{ProjectionSyntax, "a.convert, Convert", ""},
	{ProjectionSyntax, "COMMENT", reservedWord + "COMMENT"},
	{ProjectionSyntax, "a.comment", reservedWord + "comment"},

	// A list index above the range is one more problem of the same walk, in text order.
	{ConditionSyntax, "a[2147483648] = :v", rangeText + "[2147483648]"},
	{ConditionSyntax, "a[2147483648] = :v AND foo(a)", rangeText + "[2147483648]"},
	{ConditionSyntax, "foo(a) AND a[2147483648] = :v", invalidFunction + "foo"},
	{ConditionSyntax, "a[2147483647] = :v", ""},
	{ConditionSyntax, "name = :v AND a[2147483648] = :v", reservedWord + "name"},

	// An update: functions are if_not_exists and list_append; the rest of them are for conditions.
	{UpdateSyntax, "SET a = size(a)", notInUpdate + "size"},
	{UpdateSyntax, "SET a = (size(a))", notInUpdate + "size"},
	{UpdateSyntax, "SET a = attribute_exists(b)", notInUpdate + "attribute_exists"},
	{UpdateSyntax, "SET a = contains(b, :v)", notInUpdate + "contains"},
	{UpdateSyntax, "SET a = if_not_exists(b, size(a))", notInUpdate + "size"},
	{UpdateSyntax, "SET a = size(a) + :v", notInUpdate + "size"},
	{UpdateSyntax, "SET a = :v + size(a)", notInUpdate + "size"},
	{UpdateSyntax, "SET a = size(a, b)", notInUpdate + "size"},
	{UpdateSyntax, "SET a = attribute_exists(foo(a))", notInUpdate + "attribute_exists"},
	{UpdateSyntax, "SET a = size(a) + foo(a)", notInUpdate + "size"},
	{UpdateSyntax, "SET a = foo(a) + size(a)", invalidFunction + "foo"},

	// list_append is the whole value of a SET; if_not_exists goes anywhere an operand does.
	{UpdateSyntax, "SET a = list_append(a, :v)", ""},
	{UpdateSyntax, "SET a = (list_append(a, :v))", ""},
	{UpdateSyntax, "SET a = list_append(if_not_exists(a, :v), if_not_exists(b, :v))", ""},
	{UpdateSyntax, "SET a = if_not_exists(a, :v) + if_not_exists(b, :v)", ""},
	{UpdateSyntax, "SET a = (if_not_exists(a, :v))", ""},
	{UpdateSyntax, "SET a = if_not_exists(b, if_not_exists(c, :v))", ""},
	{UpdateSyntax, "SET a = list_append(a, :v) + :w", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = :w + list_append(a, :v)", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = list_append(a, :v) - :w", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = (list_append(a, :v) + :w)", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = (list_append(a, :v)) + :w", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = list_append(list_append(a, :v), :v)", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = list_append(a, list_append(a, :v))", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = if_not_exists(b, list_append(c, :v))", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = if_not_exists(a, (list_append(a, :v)))", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = if_not_exists(a, :v) + list_append(a, :v)", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = list_append(a, :v) + size(a)", notAllowedThisWay + "list_append"},
	{UpdateSyntax, "SET a = list_append(a, list_append(a, :v)) + foo(a)", notAllowedThisWay + "list_append"},

	// A reserved word in a target or an operand of any clause, and the first in the text.
	{UpdateSyntax, "SET name = :v", reservedWord + "name"},
	{UpdateSyntax, "SET a.name = :v", reservedWord + "name"},
	{UpdateSyntax, "SET a[1].name = :v", reservedWord + "name"},
	{UpdateSyntax, "REMOVE status", reservedWord + "status"},
	{UpdateSyntax, "REMOVE a.b[1].name", reservedWord + "name"},
	{UpdateSyntax, "ADD name :w", reservedWord + "name"},
	{UpdateSyntax, "ADD a.name :w", reservedWord + "name"},
	{UpdateSyntax, "DELETE a.name :v", reservedWord + "name"},
	{UpdateSyntax, "SET a = if_not_exists(name, :v)", reservedWord + "name"},
	{UpdateSyntax, "SET a = if_not_exists(a.name, :v)", reservedWord + "name"},
	{UpdateSyntax, "SET a = :v, name = :v", reservedWord + "name"},
	{UpdateSyntax, "SET name = :v, a = foo(:v)", reservedWord + "name"},
	{UpdateSyntax, "SET a = foo(:v), name = :v", invalidFunction + "foo"},
	{UpdateSyntax, "SET a = foo(a) REMOVE a.name", invalidFunction + "foo"},
	{UpdateSyntax, "REMOVE a.name SET a = foo(a)", reservedWord + "name"},
	{UpdateSyntax, "SET size = :v REMOVE size ADD size :w", ""},
	{UpdateSyntax, "SET #n = :v, a.#n = :v", ""},

	// A projection has paths only.
	{ProjectionSyntax, "name", reservedWord + "name"},
	{ProjectionSyntax, "a.name", reservedWord + "name"},
	{ProjectionSyntax, "a, name", reservedWord + "name"},
	{ProjectionSyntax, "a[0].name", reservedWord + "name"},
	{ProjectionSyntax, "a.NAME", reservedWord + "NAME"},
	{ProjectionSyntax, "a, b.status.c", reservedWord + "status"},
	{ProjectionSyntax, "a[2147483648], name", rangeText + "[2147483648]"},
	{ProjectionSyntax, "name, a[2147483648]", reservedWord + "name"},
	{ProjectionSyntax, "a, b.c[0], #n.d", ""},
	{ProjectionSyntax, "size, a.size", ""},
}

func TestStaticErrorFindsWhatDynamoDBRejectsBeforeReadingAnItem(t *testing.T) {
	for _, tc := range staticCases {
		if detail := CheckSyntax(tc.kind, tc.input); detail != "" {
			t.Fatalf("%q: the text must parse, syntax error %s", tc.input, detail)
		}

		if got := staticErrorOf(t, tc.kind, tc.input); got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.input, got, tc.want)
		}
	}
}

// staticErrorOf parses input the way a request does and returns what StaticError says of it.
func staticErrorOf(t *testing.T, kind SyntaxKind, input string) string {
	t.Helper()

	switch kind {
	case UpdateSyntax:
		p := NewUpdateParser(NewLexer(input))
		stmt := p.ParseUpdateExpression()

		if len(p.Errors()) != 0 {
			t.Fatalf("%q: parser errors %v", input, p.Errors())
		}

		return StaticError(kind, stmt.Expression)
	case ProjectionSyntax:
		p := NewParser(NewLexer(input))
		exprs := p.ParseProjectionExpression()

		if len(p.Errors()) != 0 {
			t.Fatalf("%q: parser errors %v", input, p.Errors())
		}

		return StaticError(kind, exprs...)
	default:
		p := NewParser(NewLexer(input))
		cond := p.ParseConditionalExpression()

		if len(p.Errors()) != 0 {
			t.Fatalf("%q: parser errors %v", input, p.Errors())
		}

		return StaticError(kind, cond.Expression)
	}
}

func TestStaticErrorOfNothing(t *testing.T) {
	if got := StaticError(ConditionSyntax); got != "" {
		t.Fatalf("got %q", got)
	}

	if got := StaticError(ConditionSyntax, nil); got != "" {
		t.Fatalf("got %q", got)
	}
}
