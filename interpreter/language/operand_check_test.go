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
	}
}

const (
	typeText   = "Incorrect operand type for operator or function; operator or function: "
	docPath    = "Operator or function requires a document path; operator or function: "
	boundsText = "The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: "
)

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
	{"attribute_type(a, b)", ""},
	{"attribute_type(a, :v)", "Invalid attribute type name found; type: x, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"},
	{"attribute_type(size(a), :v)", "Invalid attribute type name found; type: x, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"},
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
	{"ADD m :x, n :y", undeclaredValue(":y")},
	{"SET c = if_not_exists(c, :x) + :y", undeclaredValue(":x")},
	{"SET c = :y + if_not_exists(c)", undeclaredValue(":y")},
	{"SET c = if_not_exists(c) + :y", countText("if_not_exists", "1")},
	{"SET c = :x, d = :y", undeclaredValue(":y")},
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

// attribute_type takes the name of its type from a :value only: an identifier that is a path is not
// looked up in the values of the request.
func TestCheckConditionOperandsAttributeTypeLooksUpValuesOnly(t *testing.T) {
	p := NewParser(NewLexer("attribute_type(a, b)"))
	cond := p.ParseConditionalExpression()

	values := map[string]*types.Item{"b": {S: new("nope")}}

	if err := CheckConditionOperands(cond.Expression, OperandChecker{CheckNames: true, Values: values}); err != nil {
		t.Fatalf("got %v", err)
	}
}
