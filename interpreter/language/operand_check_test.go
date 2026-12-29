package language

import (
	"errors"
	"testing"

	"github.com/truora/minidyn/types"
)

// Cases are DynamoDB Local's answers (probed on an empty table with the same texts, #368): after
// the static walk, a condition is read once from left to right, a call after its operands; an update
// reads its actions from the last to the first.
func operandValues() map[string]*types.Item {
	return map[string]*types.Item{
		":v":  {S: new("x")},
		":w":  {N: new("1")},
		":b":  {B: []byte("zz")},
		":t":  {BOOL: new(true)},
		":nl": {NULL: new(true)},
		":l":  {L: []*types.Item{{N: new("1")}}},
		":m":  {M: map[string]*types.Item{"k": {N: new("1")}}},
		":ss": {SS: []*string{new("q")}},
		":ns": {NS: []*string{new("1")}},
		":bs": {BS: [][]byte{[]byte("zz")}},
		":tn": {S: new("SS")},
		":e":  {},
		// bounds for the order of a BETWEEN
		":two": {N: new("2")},
		":ten": {N: new("10")},
		":sa":  {S: new("a")},
		":bb":  {B: []byte("aa")},
	}
}

const (
	typeText   = "Incorrect operand type for operator or function; operator or function: "
	docPath    = "Operator or function requires a document path; operator or function: "
	boundsText = "The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: "
	orderText  = "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: "
)

// distinctText is DynamoDB's complaint about an operand repeated among those that follow the first.
func distinctText(operator, first string) string {
	return "The first operand must be distinct from the remaining operands for this operator or function; operator: " +
		operator + ", first operand: [" + first + "]"
}

func countText(fn string, n string) string {
	return "Incorrect number of operands for operator or function; operator or function: " + fn + ", number of operands: " + n
}

var conditionOperandCases = []struct{ input, want string }{
	// the type of what size returns, and of a value
	{"size(size(a)) = :v", typeText + "size, operand type: N"},
	{"size(size(size(a))) = :w", typeText + "size, operand type: N"},
	{"size(a) = size(size(a))", typeText + "size, operand type: N"},
	{"size(size(a)) BETWEEN :w AND :w", typeText + "size, operand type: N"},
	{"a IN (size(size(a)))", typeText + "size, operand type: N"},
	{"size(:w) = :w", typeText + "size, operand type: N"},
	{"size(:t) = :w", typeText + "size, operand type: BOOL"},
	{"size(:nl) = :w", typeText + "size, operand type: NULL"},
	{"size(:v) = :w AND size(:ss) = :w AND size(:l) = :w AND size(:m) = :w AND size(:b) = :w", ""},
	{"begins_with(size(a), :v)", typeText + "begins_with, operand type: N"},
	{"begins_with(a, size(b))", typeText + "begins_with, operand type: N"},
	{"begins_with(a, :w)", typeText + "begins_with, operand type: N"},
	{"begins_with(:ss, :w)", typeText + "begins_with, operand type: SS"},
	{"begins_with(:w, :ss)", typeText + "begins_with, operand type: N"},
	{"begins_with(:b, :b) AND begins_with(:v, :b) AND begins_with(a, :v)", ""},
	{"contains(size(a), :v) AND contains(a, size(b)) AND contains(:w, :w)", ""},
	{"attribute_type(a, :w)", typeText + "attribute_type, operand type: N"},
	{"attribute_type(a, :l)", typeText + "attribute_type, operand type: L"},
	{"attribute_type(a, size(b))", typeText + "attribute_type, operand type: N"},
	{"attribute_type(a, :tn) AND attribute_type(a, :x1)", undeclaredValue(":x1")},
	{"attribute_type(a, b)", typeText + "attribute_type, operand type: " + string(pathOperandTypes)},
	{"attribute_type(a, :v)", "Invalid attribute type name found; type: x, valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}"},
	{"attribute_type(size(a), :v)", "Invalid attribute type name found; type: x, valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}"},
	{"a < :l", typeText + "<, operand type: L"},
	{"a <= :t", typeText + "<=, operand type: BOOL"},
	{"a > :nl", typeText + ">, operand type: NULL"},
	{":m >= :m", typeText + ">=, operand type: M"},
	{"size(a) < :ss", typeText + "<, operand type: SS"},
	{"a < :v AND a > :w AND a < :b AND size(a) <= :w AND :w < :v", ""},
	{"a = :l AND a <> :m AND a = :t AND size(a) = :nl", ""},
	{"a BETWEEN :l AND :w", typeText + "BETWEEN, operand type: L"},
	{"a BETWEEN :w AND :t", typeText + "BETWEEN, operand type: BOOL"},
	{":m BETWEEN :w AND :w", typeText + "BETWEEN, operand type: M"},
	{"a BETWEEN :v AND :w", boundsText + "AttributeValue: {S:x}, upper bound operand: AttributeValue: {N:1} | attribute: a"},
	{"#n BETWEEN :v AND :w", boundsText + "AttributeValue: {S:x}, upper bound operand: AttributeValue: {N:1} | attribute: x"},
	{"a BETWEEN :w AND :v", boundsText + "AttributeValue: {N:1}, upper bound operand: AttributeValue: {S:x} | attribute: a"},
	{"size(a) BETWEEN :b AND :w", boundsText + "AttributeValue: {B:java.nio.HeapByteBuffer[pos=0 lim=2 cap=2]}, upper bound operand: AttributeValue: {N:1} | attribute: size(a)"},
	{"a BETWEEN :w AND :b", boundsText + "AttributeValue: {N:1}, upper bound operand: AttributeValue: {B:java.nio.HeapByteBuffer[pos=0 lim=2 cap=2]} | attribute: a"},
	{"a BETWEEN :v AND :l", typeText + "BETWEEN, operand type: L"},
	{"a BETWEEN :v AND size(a) AND a BETWEEN size(a) AND :w AND a BETWEEN :v AND :v", ""},
	// a value that holds no type has none to differ in (a caller that passes &types.Item{})
	{"a BETWEEN :e AND :v", ""},
	{"a BETWEEN :v AND :e", ""},
	{"a BETWEEN :e AND :e", ""},

	// the bounds of a BETWEEN are in order: numbers by value, strings and binary by bytes
	{"a BETWEEN :two AND :w", orderText + "AttributeValue: {N:2}, upper bound operand: AttributeValue: {N:1} | attribute: a"},
	{"a BETWEEN :ten AND :two", orderText + "AttributeValue: {N:10}, upper bound operand: AttributeValue: {N:2} | attribute: a"},
	{"a BETWEEN :two AND :ten AND a BETWEEN :w AND :w AND a BETWEEN :w AND :two", ""},
	{"#n BETWEEN :v AND :sa", orderText + "AttributeValue: {S:x}, upper bound operand: AttributeValue: {S:a} | attribute: x"},
	{"a BETWEEN :b AND :bb", orderText + "AttributeValue: {B:java.nio.HeapByteBuffer[pos=0 lim=2 cap=2]}, upper bound operand: AttributeValue: {B:java.nio.HeapByteBuffer[pos=0 lim=2 cap=2]} | attribute: a"},
	{"a BETWEEN :bb AND :b AND a BETWEEN :sa AND :v", ""},
	{"size(a) BETWEEN :two AND :w", orderText + "AttributeValue: {N:2}, upper bound operand: AttributeValue: {N:1} | attribute: size(a)"},
	{"a BETWEEN :two AND :w AND b = :x", orderText + "AttributeValue: {N:2}, upper bound operand: AttributeValue: {N:1} | attribute: a"},
	{"b = :x AND a BETWEEN :two AND :w", undeclaredValue(":x")},
	{"a BETWEEN :two AND :w AND size(size(a)) = :v", orderText + "AttributeValue: {N:2}, upper bound operand: AttributeValue: {N:1} | attribute: a"},
	{"a BETWEEN :two AND :v", boundsText + "AttributeValue: {N:2}, upper bound operand: AttributeValue: {S:x} | attribute: a"},
	{"a BETWEEN :t AND :t", typeText + "BETWEEN, operand type: BOOL"},
	{"a BETWEEN :two AND b AND a BETWEEN b AND :w", ""},

	// an operand repeated among those that follow the first, whichever the #names and parentheses
	{"a = a", distinctText("=", "a")},
	{"a <> a", distinctText("<>", "a")},
	{"a < a", distinctText("<", "a")},
	{"a <= a", distinctText("<=", "a")},
	{"a > a", distinctText(">", "a")},
	{"a >= a", distinctText(">=", "a")},
	{"a BETWEEN :w AND a", distinctText("BETWEEN", "a")},
	{"a BETWEEN a AND :w", distinctText("BETWEEN", "a")},
	{"a BETWEEN b AND a", distinctText("BETWEEN", "a")},
	{"a IN (:w, a)", distinctText("IN", "a")},
	{"a IN (a)", distinctText("IN", "a")},
	{"a IN (b, (a))", distinctText("IN", "a")},
	{"begins_with(a, a)", distinctText("begins_with", "a")},
	{"contains(a, a)", distinctText("contains", "a")},
	{"attribute_type(a, a)", distinctText("attribute_type", "a")},
	{"#n = x", distinctText("=", "x")},
	{"#n = #n", distinctText("=", "x")},
	{"x = #n", distinctText("=", "x")},
	{"a.b = a.b", distinctText("=", "a, b")},
	{"a[0] = a[0]", distinctText("=", "a, [0]")},
	{"a.b[1].c = a.b[1].c", distinctText("=", "a, b, [1], c")},
	{"(a) = a", distinctText("=", "a")},
	{"(a) = (a)", distinctText("=", "a")},
	{"a = b OR b = b", distinctText("=", "b")},
	{"NOT a = a", distinctText("=", "a")},
	{"pk = :v AND sk = sk", distinctText("=", "sk")},
	// a path that is not the same as the first, a value, and the number size returns are all fine
	{"a = b AND a.b = a AND a = a.b AND a[0] = a[1] AND a[0] = a.b AND a = A", ""},
	{"size(a) = size(a) AND size(a) < size(a) AND size(a) BETWEEN size(a) AND :w", ""},
	{":v = :v AND :w BETWEEN :w AND :w AND :w IN (:w) AND begins_with(:v, :v) AND contains(:v, :v)", ""},
	{"b BETWEEN a AND a AND b IN (a, a) AND contains(a, b) AND begins_with(a, b)", ""},
	{"attribute_exists(a) AND attribute_not_exists(a)", ""},
	// the check comes after the operands of the comparison, at the place of the comparison in the text
	{"a = a AND b = :x", distinctText("=", "a")},
	{"b = :x AND a = a", undeclaredValue(":x")},
	{"a = :x AND a = a", undeclaredValue(":x")},
	{"a = a AND size(size(b)) = :v", distinctText("=", "a")},
	{"size(size(b)) = :v AND a = a", typeText + "size, operand type: N"},
	{"a < :t AND a < a", typeText + "<, operand type: BOOL"},
	{"a BETWEEN :t AND a", typeText + "BETWEEN, operand type: BOOL"},
	{"a BETWEEN :x AND a", undeclaredValue(":x")},
	{"a IN (:x, a)", undeclaredValue(":x")},
	{"begins_with(a, a, a)", countText("begins_with", "3")},
	{"a = a AND begins_with(a, a, a)", distinctText("=", "a")},
	{"begins_with(a, a, a) AND a = a", countText("begins_with", "3")},
	{"a BETWEEN :two AND :w AND a = a", orderText + "AttributeValue: {N:2}, upper bound operand: AttributeValue: {N:1} | attribute: a"},
	{"a = a AND a BETWEEN :two AND :w", distinctText("=", "a")},
	{"a = a AND attribute_exists(size(a))", distinctText("=", "a")},
	{"attribute_exists(size(a)) AND a = a", docPath + "attribute_exists"},

	// a document path
	{"attribute_exists(size(a))", docPath + "attribute_exists"},
	{"attribute_not_exists(size(a))", docPath + "attribute_not_exists"},
	{"attribute_exists(:v)", docPath + "attribute_exists"},
	{"attribute_exists(a) AND attribute_not_exists(a.b[0]) AND attribute_exists(#n)", ""},

	// text order: a placeholder, a count, a document path and a type are one walk
	{"size(size(a)) = :v AND b = :x", typeText + "size, operand type: N"},
	{"b = :x AND size(size(a)) = :v", undeclaredValue(":x")},
	{"attribute_exists(size(a)) AND b = :x", docPath + "attribute_exists"},
	{"b = :x AND attribute_exists(size(a))", undeclaredValue(":x")},
	{"size(a, b) = :v AND b = :x", countText("size", "2")},
	{"a = :x AND size(a, b) = :v", undeclaredValue(":x")},
	{"attribute_exists(size(a)) AND size(a, b) = :v", docPath + "attribute_exists"},
	{"size(a, b) = :v AND attribute_exists(size(a))", countText("size", "2")},
	{"size(a, b) = :v AND size(size(a)) = :v", countText("size", "2")},
	{"#m = :v AND a = :x", undeclaredName("#m")},
	{"a = :x AND #m = :v", undeclaredValue(":x")},
	{"a = :v AND #m = :v AND b = :x", undeclaredName("#m")},

	// a call is judged after its operands
	{"attribute_exists(:x, b)", undeclaredValue(":x")},
	{"begins_with(size(a), :x)", undeclaredValue(":x")},
	{"begins_with(:x, size(a))", undeclaredValue(":x")},
	{"attribute_exists(size(a, b), :x)", countText("size", "2")},
	{"size(size(a, b, c), d) = :v", countText("size", "3")},
	{"attribute_exists(size(size(a)))", typeText + "size, operand type: N"},
	{"attribute_exists(size(a, b, c))", countText("size", "3")},
	{"begins_with(size(a), size(c, d))", countText("size", "2")},
	{"begins_with(a)", countText("begins_with", "1")},
}

func undeclaredValue(name string) string { return "undeclared value " + name }
func undeclaredName(name string) string  { return "undeclared name " + name }

var updateOperandCases = []struct{ input, want string }{
	// ADD, DELETE, + and -, and list_append take what Local says; the type of a value is known
	{"ADD zz :v", "Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND"},
	{"ADD zz :t", "Incorrect operand type for operator or function; operator: ADD, operand type: BOOLEAN, typeSet: ALLOWED_FOR_ADD_OPERAND"},
	{"ADD zz :nl", "Incorrect operand type for operator or function; operator: ADD, operand type: NULL, typeSet: ALLOWED_FOR_ADD_OPERAND"},
	{"ADD zz :b", "Incorrect operand type for operator or function; operator: ADD, operand type: BINARY, typeSet: ALLOWED_FOR_ADD_OPERAND"},
	{"ADD zz :l", "Incorrect operand type for operator or function; operator: ADD, operand type: LIST, typeSet: ALLOWED_FOR_ADD_OPERAND"},
	{"ADD zz :m", "Incorrect operand type for operator or function; operator: ADD, operand type: MAP, typeSet: ALLOWED_FOR_ADD_OPERAND"},
	{"ADD n :w, ss :ss, ns :ns, bs :bs", ""},
	{"DELETE zz :v", "Incorrect operand type for operator or function; operator: DELETE, operand type: STRING, typeSet: ALLOWED_FOR_DELETE_OPERAND"},
	{"DELETE zz :w", "Incorrect operand type for operator or function; operator: DELETE, operand type: NUMBER, typeSet: ALLOWED_FOR_DELETE_OPERAND"},
	{"DELETE ss :ss, ns :ns, bs :bs", ""},
	{"SET a = :v + :v", typeText + "+, operand type: S"},
	{"SET a = :w + :v", typeText + "+, operand type: S"},
	{"SET a = :t + :w", typeText + "+, operand type: BOOL"},
	{"SET a = :w - :ss", typeText + "-, operand type: SS"},
	{"SET a = n + :v", typeText + "+, operand type: S"},
	{"SET a = :w + :w, b = n - :w, c = if_not_exists(c, :v) + :w, d = :v", ""},
	{"SET a = list_append(:v, :l)", typeText + "list_append, operand type: S"},
	{"SET a = list_append(l, :w)", typeText + "list_append, operand type: N"},
	{"SET a = list_append(:l, :l), b = list_append(if_not_exists(b, :v), :l)", ""},

	// the first operand of if_not_exists repeated (list_append and the sum take it)
	{"SET a = if_not_exists(a, a)", distinctText("if_not_exists", "a")},
	{"SET a = if_not_exists(a.b, a.b)", distinctText("if_not_exists", "a, b")},
	{"SET a = if_not_exists(a, a) + :w", distinctText("if_not_exists", "a")},
	{"SET a = :w + if_not_exists(a, a)", distinctText("if_not_exists", "a")},
	{"SET a = if_not_exists(a, b) + if_not_exists(a, if_not_exists(a, :w))", ""},
	{"SET a = list_append(a, a), b = a + a, c = a, d = if_not_exists(c, d)", ""},
	{"SET b = if_not_exists(b, b), a = if_not_exists(a, a)", distinctText("if_not_exists", "a")},
	{"SET a = if_not_exists(a, a), b = :x", undeclaredValue(":x")},
	{"SET b = :x, a = if_not_exists(a, a)", distinctText("if_not_exists", "a")},
	{"SET a = if_not_exists(a, a, a)", countText("if_not_exists", "3")},
	{"SET a = if_not_exists(:w, :w)", docPath + "if_not_exists"},

	// a document path
	{"SET a = if_not_exists(:v, :w)", docPath + "if_not_exists"},
	{"SET a = if_not_exists(if_not_exists(a, :v), :v)", docPath + "if_not_exists"},
	{"SET a = if_not_exists(a.b[0], :v)", ""},

	// the actions are read from the last to the first, whatever the clause, each from left to right
	{"SET b = :x, a = if_not_exists(a)", countText("if_not_exists", "1")},
	{"SET a = if_not_exists(a), b = :x", undeclaredValue(":x")},
	{"SET b = :x, a = if_not_exists(if_not_exists(a, :v), :v)", docPath + "if_not_exists"},
	{"SET a = :x, b = :v + :v", typeText + "+, operand type: S"},
	{"SET a = :v + :v, b = :x", undeclaredValue(":x")},
	{"SET c = if_not_exists(c) ADD zz :x", undeclaredValue(":x")},
	{"ADD zz :x SET c = if_not_exists(c)", countText("if_not_exists", "1")},
	{"SET b = :x ADD zz :v", "Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND"},
	{"SET a = :v + :v ADD zz :ss", typeText + "+, operand type: S"},
	{"ADD n :w, m :x", undeclaredValue(":x")},
	{"ADD m :x, n :y", undeclaredValue(":x")},
	{"SET c = if_not_exists(c, :x) + :y", undeclaredValue(":x")},
	{"SET c = :y + if_not_exists(c)", undeclaredValue(":y")},
	{"SET c = if_not_exists(c) + :y", countText("if_not_exists", "1")},
	{"SET c = :x, d = :y", undeclaredValue(":x")},
	{"SET c = list_append(:v, :x)", undeclaredValue(":x")},
}

func TestCheckConditionOperands(t *testing.T) {
	values := operandValues()

	for _, tc := range conditionOperandCases {
		if detail := CheckSyntax(ConditionSyntax, tc.input); detail != "" {
			t.Fatalf("%q: the text must parse, syntax error %s", tc.input, detail)
		}

		p := NewParser(NewLexer(tc.input))
		cond := p.ParseConditionalExpression()

		if got := operandErrorText(CheckConditionOperands(cond.Expression, OperandChecker{CheckNames: true, Values: values, Names: map[string]string{"#n": "x"}})); got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.input, got, tc.want)
		}
	}
}

func TestCheckUpdateOperands(t *testing.T) {
	values := operandValues()

	for _, tc := range updateOperandCases {
		if detail := CheckSyntax(UpdateSyntax, tc.input); detail != "" {
			t.Fatalf("%q: the text must parse, syntax error %s", tc.input, detail)
		}

		p := NewUpdateParser(NewLexer(tc.input))
		stmt := p.ParseUpdateExpression()

		if got := operandErrorText(CheckUpdateOperands(stmt, OperandChecker{Values: values})); got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.input, got, tc.want)
		}
	}
}

// The names of an update are the caller's: the walk of its actions leaves them alone.
func TestCheckUpdateOperandsLeavesNamesToTheCaller(t *testing.T) {
	p := NewUpdateParser(NewLexer("SET #m = :v"))
	stmt := p.ParseUpdateExpression()

	if err := CheckUpdateOperands(stmt, OperandChecker{Values: operandValues()}); err != nil {
		t.Fatalf("got %v", err)
	}

	if err := CheckUpdateOperands(nil, OperandChecker{}); err != nil {
		t.Fatalf("got %v", err)
	}
}

// With the names of the request to check, an undeclared #name of an operand is found by the walk of
// the values (#407), and the one reported is the first of the text (#473).
func TestCheckUpdateOperandsNamesAndValuesInOneWalk(t *testing.T) {
	chk := OperandChecker{Names: map[string]string{"#n": "n"}, CheckNames: true, Values: operandValues()}

	for input, want := range map[string]string{
		"SET a = #b, c = #c":             undeclaredName("#b"),
		"SET a = #b, b = :x":             undeclaredName("#b"),
		"SET a = :x, b = #b":             undeclaredValue(":x"),
		"SET a = :x + #b":                undeclaredValue(":x"),
		"SET a = #b + :x":                undeclaredName("#b"),
		"SET a = if_not_exists(:x, #b)":  undeclaredValue(":x"),
		"SET a = #b REMOVE c ADD d :x":   undeclaredName("#b"),
		"ADD d :w REMOVE c SET a = #b":   undeclaredName("#b"),
		"SET a = #n, b = :v REMOVE c.#n": "",
	} {
		stmt := NewUpdateParser(NewLexer(input)).ParseUpdateExpression()

		if got := operandErrorText(CheckUpdateOperands(stmt, chk)); got != want {
			t.Errorf("%q: got %q, want %q", input, got, want)
		}
	}
}

func TestUndeclaredPlaceholderErrorText(t *testing.T) {
	if got := (&UndeclaredPlaceholderError{Name: ":x"}).Error(); got != "placeholder not declared: :x" {
		t.Fatalf("got %q", got)
	}
}

func TestCheckOperandsOfNothing(t *testing.T) {
	if err := CheckConditionOperands(nil, OperandChecker{}); err != nil {
		t.Fatalf("got %v", err)
	}
}

func operandErrorText(err error) string {
	if err == nil {
		return ""
	}

	var count *OperandCountError
	if errors.As(err, &count) {
		return count.Error()
	}

	var undeclared *UndeclaredPlaceholderError
	if errors.As(err, &undeclared) {
		if undeclared.Name[0] == '#' {
			return undeclaredName(undeclared.Name)
		}

		return undeclaredValue(undeclared.Name)
	}

	return err.Error()
}

// Local reports the bounds of a BETWEEN of different types in the walk of a key condition, as it
// does in any other condition, so what comes after them in the text is not reached (#368).
func TestCheckConditionOperandsKeyConditionBetweenBounds(t *testing.T) {
	values := operandValues()

	for input, want := range map[string]string{
		"pk = :v AND sk BETWEEN :v AND :w":                         boundsText + "AttributeValue: {S:x}, upper bound operand: AttributeValue: {N:1} | attribute: sk",
		"pk = :v AND sk BETWEEN :v AND :w AND size(size(sk)) = :v": boundsText + "AttributeValue: {S:x}, upper bound operand: AttributeValue: {N:1} | attribute: sk",
		"pk = :v AND sk BETWEEN :v AND :w AND sk = :x":             boundsText + "AttributeValue: {S:x}, upper bound operand: AttributeValue: {N:1} | attribute: sk",
		"size(size(sk)) = :v AND sk BETWEEN :v AND :w":             typeText + "size, operand type: N",
		"pk = :v AND sk BETWEEN :v AND :v":                         "",
	} {
		p := NewParser(NewLexer(input))
		cond := p.ParseConditionalExpression()

		if got := operandErrorText(CheckConditionOperands(cond.Expression, OperandChecker{CheckNames: true, Values: values})); got != want {
			t.Errorf("%q: got %q, want %q", input, got, want)
		}
	}
}

// attribute_type takes the name of its type from a :value only: an identifier that is a path is
// rejected without being looked up in the values of the request (#473).
func TestCheckConditionOperandsAttributeTypeLooksUpValuesOnly(t *testing.T) {
	p := NewParser(NewLexer("attribute_type(a, b)"))
	cond := p.ParseConditionalExpression()

	values := map[string]*types.Item{"b": {S: new("nope")}}

	want := typeText + "attribute_type, operand type: " + string(pathOperandTypes)
	if got := operandErrorText(CheckConditionOperands(cond.Expression, OperandChecker{CheckNames: true, Values: values})); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// The names of the request resolve the operands of a call: #n is x.
// A #name is one attribute name, not a path: with #n declared as b, a.#n = a.b repeats its first
// operand; declared as b.c it is one name of its own and does not.
func TestCheckConditionOperandsDistinctOfNameInPath(t *testing.T) {
	p := NewParser(NewLexer("a.#n = a.b"))
	cond := p.ParseConditionalExpression()

	chk := OperandChecker{CheckNames: true, Values: operandValues(), Names: map[string]string{"#n": "b"}}
	if got := operandErrorText(CheckConditionOperands(cond.Expression, chk)); got != distinctText("=", "a, b") {
		t.Fatalf("#n is b: got %q", got)
	}

	chk.Names = map[string]string{"#n": "b.c"}
	if err := CheckConditionOperands(cond.Expression, chk); err != nil {
		t.Fatalf("#n is the one name b.c, not b: got %v", err)
	}
}

func TestCheckConditionOperandsDistinctResolvesNames(t *testing.T) {
	p := NewParser(NewLexer("#n = x"))
	cond := p.ParseConditionalExpression()

	chk := OperandChecker{CheckNames: true, Values: operandValues(), Names: map[string]string{"#n": "y"}}
	if err := CheckConditionOperands(cond.Expression, chk); err != nil {
		t.Fatalf("#n is y, not x: got %v", err)
	}

	chk.Names = map[string]string{"#n": "x"}
	if got := operandErrorText(CheckConditionOperands(cond.Expression, chk)); got != distinctText("=", "x") {
		t.Fatalf("got %q", got)
	}
}

const overlapText = "Two document paths overlap with each other; must remove or rewrite one of these paths; "

func overlapOf(one, two string) string {
	return overlapText + "path one: [" + one + "], path two: [" + two + "]"
}

func conflictOf(one, two string) string {
	return "Two document paths conflict with each other; must remove or rewrite one of these paths; path one: [" + one + "], path two: [" + two + "]"
}

var updateTargetCases = []struct{ input, want string }{
	// equal paths, and a path inside another, whatever the actions
	{"SET a = :w, a = :w", overlapOf("a", "a")},
	{"ADD n :w, n :w", overlapOf("n", "n")},
	{"SET a.b = :w, a = :w", overlapOf("a, b", "a")},
	{"SET a = :w, a.b = :w", overlapOf("a", "a, b")},
	{"SET a.b.c = :w, a.b = :w", overlapOf("a, b, c", "a, b")},
	{"SET a.b = :w, a.b = :w", overlapOf("a, b", "a, b")},
	{"SET a[0] = :w, a[0] = :w", overlapOf("a, [0]", "a, [0]")},
	{"SET a[0] = :w, a = :w", overlapOf("a, [0]", "a")},
	{"SET a[0].b = :w, a[0] = :w", overlapOf("a, [0], b", "a, [0]")},
	{"SET a = :w REMOVE a", overlapOf("a", "a")},
	{"REMOVE a, a", overlapOf("a", "a")},
	{"REMOVE a.b, a", overlapOf("a, b", "a")},
	{"REMOVE a[0], a[0]", overlapOf("a, [0]", "a, [0]")},
	{"ADD a :w DELETE a :ss", overlapOf("a", "a")},
	{"DELETE a :ss, a :ss", overlapOf("a", "a")},
	{"ADD a.b :w DELETE a :ss", overlapOf("a, b", "a")},
	{"SET a = :w, a = :w, a = :w", overlapOf("a", "a")},
	// #names are resolved: #n is x
	{"SET #n = :w, x = :w", overlapOf("x", "x")},
	{"SET #n = :w, #n.y = :w", overlapOf("x", "x, y")},
	{"SET #n = :w, #n = :w", overlapOf("x", "x")},
	// siblings, other indexes, other cases and other names do not overlap
	{"SET a.b = :w, a.c = :w", ""},
	{"SET a[0] = :w, a[1] = :w", ""},
	{"SET a[0].b = :w, a[1].b = :w, a[0].c = :w", ""},
	{"SET a = :w, A = :w", ""},
	// a list step and a map step into the same parent conflict, at the first step where the paths
	// differ (#435), and an overlap found earlier in the walk wins
	{"SET a[0] = :w, a.b = :w", conflictOf("a, [0]", "a, b")},
	{"SET a.b = :w, a[0] = :w", conflictOf("a, b", "a, [0]")},
	{"SET a[0].b = :w, a[0][1] = :w", conflictOf("a, [0], b", "a, [0], [1]")},
	{"SET a.b[0] = :w, a.b.c = :w", conflictOf("a, b, [0]", "a, b, c")},
	{"SET #n[0] = :w, x.b = :w", conflictOf("x, [0]", "x, b")},
	{"SET a.b.c = :w, a.b[1] = :w, a = :w", overlapOf("a, b, [1]", "a")},
	{"SET a.b = :w, c[0] = :w", ""},
	{"SET a.b[0] = :w, a.c.d = :w", ""},
	{"SET #n = :w, y = :w", ""},
	{"SET a = a, b = a REMOVE c ADD n :w DELETE s :ss", ""},
	// the actions go from the last to the first: a #name that is not declared in a target is
	// reached, or not, before the overlap is
	{"SET #m = :w, a = :w, a = :w", overlapOf("a", "a")},
	{"SET a = :w, a = :w, #m = :w", undeclaredName("#m")},
	{"SET a = :w, #m = :w, a = :w", undeclaredName("#m")},
	{"SET a = :w, a.#m = :w, a = :w", undeclaredName("#m")},
	{"SET #m.x = :w, a = :w, a = :w", overlapOf("a", "a")},
	{"REMOVE a, #m, a", undeclaredName("#m")},
	{"REMOVE #m, a, a", overlapOf("a", "a")},
	{"ADD a :w, a :w, #m :w", undeclaredName("#m")},
	{"SET #n = :w, #m = :w, x = :w", undeclaredName("#m")},
	{"SET #m = :w, #n = :w, x = :w", overlapOf("x", "x")},
	// a #name is one attribute name, not a path: "x.y" and "[0]" are names, whatever they contain
	{"SET #q = :w, x.y = :w", ""},
	{"SET #z = :w, a[0] = :w", ""},
	{"SET #q = :w, #q = :w", overlapOf("x.y", "x.y")},
	// a name in an operand is not a target's: the caller reads those after
	{"SET a = :w, a = #m", overlapOf("a", "a")},
	{"SET a = #m", ""},
}

// The path being checked is located by its position in the list, not by its value: a node that
// appears twice, and nil entries, are compared with the paths after each of their places.
func TestCheckDocumentPathsLocatesPathsByPosition(t *testing.T) {
	parse := func(text string) []Expression {
		p := NewParser(NewLexer(text))
		exprs := p.ParseProjectionExpression()

		if len(p.Errors()) != 0 {
			t.Fatalf("%q: %v", text, p.Errors())
		}

		return exprs
	}

	nodes := parse("a, a.b, c")
	a, ab, c := nodes[0], nodes[1], nodes[2]

	for name, tc := range map[string]struct {
		paths []Expression
		want  string
	}{
		// the pair named is the first from the first path to the last (#473)
		"repeated node, paths between": {[]Expression{a, ab, a}, overlapOf("a", "a, b")},
		"repeated node, apart":         {[]Expression{c, a, c}, overlapOf("c", "c")},
		"repeated node, only copies":   {[]Expression{a, a}, overlapOf("a", "a")},
		"nil entries only":             {[]Expression{nil, nil, nil}, ""},
		"nil entries between":          {[]Expression{nil, a, nil, c}, ""},
		"nil entries and an overlap":   {[]Expression{nil, a, nil, ab}, overlapOf("a", "a, b")},
		"nil entries and a repeat":     {[]Expression{a, nil, a}, overlapOf("a", "a")},
		"one path":                     {[]Expression{a}, ""},
		"one nil":                      {[]Expression{nil}, ""},
		"no paths":                     {nil, ""},
		"two apart":                    {[]Expression{a, c}, ""},
		"first pair first":             {[]Expression{a, ab, c, c}, overlapOf("a", "a, b")},
	} {
		if got := operandErrorText(CheckDocumentPaths(tc.paths, nil)); got != tc.want {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}

// The walk stops at the overlap of the last paths, before the undeclared names of the first ones, which
// are left out of the search for the pair to name.
func TestCheckDocumentPathsNamesNoUndeclaredPath(t *testing.T) {
	paths := NewParser(NewLexer("#x, #x, c, a, a.b")).ParseProjectionExpression()

	if got, want := operandErrorText(CheckDocumentPaths(paths, nil)), overlapOf("a", "a, b"); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestCheckUpdateTargets(t *testing.T) {
	for _, tc := range updateTargetCases {
		if detail := CheckSyntax(UpdateSyntax, tc.input); detail != "" {
			t.Fatalf("%q: the text must parse, syntax error %s", tc.input, detail)
		}

		p := NewUpdateParser(NewLexer(tc.input))
		stmt := p.ParseUpdateExpression()

		aliases := map[string]string{"#n": "x", "#q": "x.y", "#z": "[0]"}

		if got := operandErrorText(CheckUpdateTargets(stmt, aliases)); got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.input, got, tc.want)
		}
	}

	if err := CheckUpdateTargets(nil, nil); err != nil {
		t.Fatalf("got %v", err)
	}

	// a typed nil action in the tree is skipped
	typed := &UpdateStatement{Expression: &UpdateExpression{Expressions: []Expression{(*ActionExpression)(nil)}}}
	if err := CheckUpdateTargets(typed, nil); err != nil {
		t.Fatalf("got %v", err)
	}
}
