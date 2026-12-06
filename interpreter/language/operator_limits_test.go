//go:build !tinygo

// Long expressions overflow TinyGo's fixed stack in the recursive walkers (#406).

package language

import (
	"strconv"
	"strings"
	"testing"

	"github.com/truora/minidyn/types"
)

// Cases are DynamoDB Local's answers (#387): every comparator, AND, OR, NOT, BETWEEN, IN and
// function is an operator, and in an update every + and - and function too. The AND of a BETWEEN, the
// operands of an IN, parentheses, paths and the actions of an update are not. More than 300 is an
// error, and Local reports the count as 301 however many there are.
const (
	tooManyOperators = "The expression contains too many operators; operator count: 301"
	tooManyOperands  = "The IN operator is provided with too many operands; number of operands: "
)

func repeatJoin(unit string, n int, sep string) string {
	return strings.Repeat(unit+sep, n-1) + unit
}

func limitValues() map[string]*types.Item {
	return map[string]*types.Item{":v": {S: new("x")}, ":n": {N: new("1")}, ":ss": {SS: []*string{new("q")}}}
}

func conditionOf(t *testing.T, input string) Expression {
	t.Helper()

	p := NewParser(NewLexer(input))
	c := p.ParseConditionalExpression()

	if len(p.Errors()) != 0 {
		t.Fatalf("%q: parse errors %v", input, p.Errors())
	}

	return c.Expression
}

func TestConditionOperatorLimit(t *testing.T) {
	tests := []struct {
		name, input, want string
	}{
		{"one comparison", "a = :v", ""},
		{"299 operators", repeatJoin("a = :v", 150, " AND "), ""},
		{"300 operators", "NOT " + repeatJoin("a = :v", 150, " AND "), ""},
		{"301 operators", repeatJoin("a = :v", 151, " AND "), tooManyOperators},
		{"many more", repeatJoin("a = :v", 400, " OR "), tooManyOperators},
		{"functions", repeatJoin("contains(a, :v)", 151, " AND "), tooManyOperators},
		{"functions at the limit", repeatJoin("contains(a, :v)", 150, " AND "), ""},
		{"between counts once", repeatJoin("a BETWEEN :v AND :v", 150, " AND "), ""},
		{"between over", repeatJoin("a BETWEEN :v AND :v", 151, " AND "), tooManyOperators},
		{"in counts once", repeatJoin("a IN (:v, :v, :v)", 150, " AND "), ""},
		{"in over", repeatJoin("a IN (:v, :v, :v)", 151, " AND "), tooManyOperators},
		{"size is a function and a comparison", repeatJoin("size(a) = :n", 100, " AND "), ""},
		{"size over", repeatJoin("size(a) = :n", 101, " AND "), tooManyOperators},
		{"not", repeatJoin("NOT a = :v", 100, " AND "), ""},
		{"not over", repeatJoin("NOT a = :v", 101, " AND "), tooManyOperators},
		{"parentheses are free", repeatJoin("(a = :v)", 150, " AND "), ""},
		{"parentheses over", repeatJoin("(a = :v)", 151, " AND "), tooManyOperators},
		{"nested nots", strings.Repeat("NOT (", 299) + "a = :v" + strings.Repeat(")", 299), ""},
		{"nested nots over", strings.Repeat("NOT (", 300) + "a = :v" + strings.Repeat(")", 300), tooManyOperators},
		{"paths are free", "NOT " + repeatJoin("a = :v", 149, " AND ") + " AND a.b[1].c.d[2] = :v", ""},
		{"paths are free over", repeatJoin("a = :v", 150, " AND ") + " AND a.b[1].c.d[2] = :v", tooManyOperators},
		{"100 operands", "a IN (" + repeatJoin(":v", 100, ", ") + ")", ""},
		{"101 operands", "a IN (" + repeatJoin(":v", 101, ", ") + ")", tooManyOperands + "101"},
		{"600 operands", "a IN (" + repeatJoin(":v", 600, ", ") + ")", tooManyOperands + "600"},
		{"operands of two ins", "a IN (" + repeatJoin(":v", 100, ", ") + ") AND b IN (" + repeatJoin(":v", 100, ", ") + ")", ""},
		{"in before the count", "a IN (" + repeatJoin(":v", 101, ", ") + ") AND " + repeatJoin("a = :v", 151, " AND "), tooManyOperands + "101"},
		{"in after the count", repeatJoin("a = :v", 151, " AND ") + " AND a IN (" + repeatJoin(":v", 101, ", ") + ")", tooManyOperands + "101"},
		{"in operand error before the in", "b = :zz AND a IN (" + repeatJoin(":v", 101, ", ") + ")", "placeholder not declared: :zz"},
		{"in operand error after the in", "a IN (" + repeatJoin(":v", 101, ", ") + ") AND b = :zz", tooManyOperands + "101"},
		{"in operand error inside the in", "a IN (" + repeatJoin(":v", 101, ", ") + ", :zz)", "placeholder not declared: :zz"},
		{"operand error before the count", "b = :zz AND " + repeatJoin("a = :v", 151, " AND "), "placeholder not declared: :zz"},
		{"operand error after the count", repeatJoin("a = :v", 151, " AND ") + " AND b = :zz", "placeholder not declared: :zz"},
		{"arity error after the count", repeatJoin("a = :v", 151, " AND ") + " AND contains(a)", countText("contains", "1")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckConditionOperands(conditionOf(t, tc.input), OperandChecker{Values: limitValues()})

			got := ""
			if err != nil {
				got = err.Error()
			}

			if !strings.Contains(got, tc.want) || (tc.want == "" && got != "") {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func updateOf(t *testing.T, input string) *UpdateStatement {
	t.Helper()

	p := NewUpdateParser(NewLexer(input))
	stmt := p.ParseUpdateExpression()

	if len(p.Errors()) != 0 {
		t.Fatalf("%q: parse errors %v", input, p.Errors())
	}

	return stmt
}

func sumActions(prefix string, n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = prefix + strconv.Itoa(i) + "=:n+:n"
	}

	return strings.Join(parts, ",")
}

// functionActions is n actions of a function and a sum each, to distinct paths.
func functionActions(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = "f" + strconv.Itoa(i) + "=if_not_exists(a,:n)+:n"
	}

	return strings.Join(parts, ",")
}

func TestUpdateOperatorLimit(t *testing.T) {
	tests := []struct {
		name, input, want string
	}{
		{"300 sums", "SET " + sumActions("p", 300), ""},
		{"301 sums", "SET " + sumActions("p", 301), tooManyOperators},
		{"differences", "SET " + strings.ReplaceAll(sumActions("p", 301), "+", "-"), tooManyOperators},
		{"actions are free", "SET " + strings.ReplaceAll(sumActions("p", 400), "=:n+:n", "=:n"), ""},
		{"removes are free", "REMOVE " + strings.ReplaceAll(sumActions("p", 400), "=:n+:n", ""), ""},
		{"add and delete are free", "ADD " + strings.ReplaceAll(sumActions("p", 200), "=:n+:n", " :n") + " DELETE " + strings.ReplaceAll(sumActions("d", 100), "=:n+:n", " :ss"), ""},
		{"sums of two clauses", "SET " + sumActions("p", 150) + "," + sumActions("q", 151) + " ADD n :n REMOVE r", tooManyOperators},
		{"functions count", "SET " + functionActions(100) + "," + sumActions("q", 100), ""},
		{"functions count over", "SET " + functionActions(100) + "," + sumActions("q", 101), tooManyOperators},
		{"undefined value in a later action", "SET " + sumActions("p", 301) + ",z=:zz", "placeholder not declared: :zz"},
		{"undefined value in an earlier action", "SET z=:zz," + sumActions("p", 301), tooManyOperators},
		{"undefined value in the action that goes over", "SET z=:zz+:n," + sumActions("p", 300), "placeholder not declared: :zz"},
		{"arity error in the action that goes over", "SET z=if_not_exists(a)+:n," + sumActions("p", 300), countText("if_not_exists", "1")},
		{"type error in an earlier action", "SET z=:v+:n," + sumActions("p", 301), tooManyOperators},
		{"type error in a later action", "SET " + sumActions("p", 301) + ",z=:v+:n", "Incorrect operand type"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckUpdateOperands(updateOf(t, tc.input), OperandChecker{Values: limitValues()})

			got := ""
			if err != nil {
				got = err.Error()
			}

			if !strings.Contains(got, tc.want) || (tc.want == "" && got != "") {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestOperatorLimitErrorsCarryTheLimit(t *testing.T) {
	err := CheckConditionOperands(conditionOf(t, repeatJoin("a = :v", 151, " AND ")), OperandChecker{Values: limitValues()})
	if err == nil || !strings.Contains(err.Error(), "limit: 300") {
		t.Fatalf("got %v, want the limit in the detail", err)
	}

	err = CheckConditionOperands(conditionOf(t, "a IN ("+repeatJoin(":v", 101, ", ")+")"), OperandChecker{Values: limitValues()})
	if err == nil || !strings.Contains(err.Error(), "limit: 100") {
		t.Fatalf("got %v, want the limit in the detail", err)
	}
}

func TestOperatorLimitChecksDoNotAllocate(t *testing.T) {
	cond := conditionOf(t, repeatJoin("a = :v", 100, " AND ")+" AND a IN (:v, :v, :v) AND contains(a, :v)")
	stmt := updateOf(t, "SET a = :n + :n, b = if_not_exists(b, :n) REMOVE c ADD n :n")
	chk := OperandChecker{Values: limitValues()}

	if err := CheckConditionOperands(cond, chk); err != nil {
		t.Fatal(err)
	}

	if err := CheckUpdateOperands(stmt, chk); err != nil {
		t.Fatal(err)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckConditionOperands(cond, chk) }); allocs != 0 {
		t.Fatalf("condition: got %v allocations, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckUpdateOperands(stmt, chk) }); allocs != 0 {
		t.Fatalf("update: got %v allocations, want 0", allocs)
	}
}

func TestOperatorLimitExceeded(t *testing.T) {
	for input, want := range map[string]bool{
		repeatJoin("a = :v", 151, " AND "):                           true,
		"NOT " + repeatJoin("a = :v", 150, " AND "):                  false,
		"a = :v AND NOT (a IN (" + repeatJoin(":v", 101, ",") + "))": true,
		"NOT a IN (" + repeatJoin(":v", 100, ",") + ")":              false,
	} {
		if got := OperatorLimitExceeded(conditionOf(t, input)); got != want {
			t.Errorf("%.40q: got %v, want %v", input, got, want)
		}
	}

	for input, want := range map[string]bool{
		"SET " + sumActions("p", 301):                        true,
		"SET " + sumActions("p", 300):                        false,
		"SET " + sumActions("p", 150) + " REMOVE r ADD n :n": false,
	} {
		if got := OperatorLimitExceeded(updateOf(t, input).Expression); got != want {
			t.Errorf("%.40q: got %v, want %v", input, got, want)
		}
	}
}
