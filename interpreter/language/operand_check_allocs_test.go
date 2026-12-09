//go:build !tinygo

package language

import (
	"strconv"
	"strings"
	"testing"

	"github.com/truora/minidyn/types"
)

// The operator count adds no allocation to the checks, for a condition of a usual depth (a longer
// chain moves the stack of the walk to the heap) and an update.
func TestOperatorLimitChecksDoNotAllocate(t *testing.T) {
	cond := conditionOf(t, repeatJoin("a = :v", 12, " AND ")+" AND a IN (:v, :v, :v) AND contains(a, :v)")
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

// A valid update is checked without allocating: it runs up to four times per UpdateItem.
func TestCheckUpdateOperandsDoesNotAllocate(t *testing.T) {
	p := NewUpdateParser(NewLexer("SET a = :w + :w, b = if_not_exists(b, :v) REMOVE c ADD n :w DELETE s :ss"))
	stmt := p.ParseUpdateExpression()
	chk := OperandChecker{Values: operandValues()}

	if err := CheckUpdateOperands(stmt, chk); err != nil {
		t.Fatalf("got %v", err)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckUpdateOperands(stmt, chk) }); allocs != 0 {
		t.Fatalf("got %v allocations, want 0", allocs)
	}
}

// The check of the paths of a valid projection allocates nothing (#435).
func TestCheckDocumentPathsDoesNotAllocate(t *testing.T) {
	paths := NewParser(NewLexer("a, b.c, b.d, e[0], e[1], #n.f, g")).ParseProjectionExpression()
	aliases := map[string]string{"#n": "x"}

	if err := CheckDocumentPaths(paths, aliases); err != nil {
		t.Fatalf("got %v", err)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckDocumentPaths(paths, aliases) }); allocs != 0 {
		t.Fatalf("got %v allocations, want 0", allocs)
	}
}

// The walk of the targets reads them where they are: an update of more actions than any buffer
// holds (40) allocates nothing for the targets either.
func TestCheckTargetsOfManyActionsDoNotAllocate(t *testing.T) {
	var text strings.Builder

	text.WriteString("SET a0 = :w")

	for i := 1; i < 40; i++ {
		text.WriteString(", a" + strconv.Itoa(i) + ".b[" + strconv.Itoa(i) + "] = :w")
	}

	stmt := NewUpdateParser(NewLexer(text.String())).ParseUpdateExpression()
	aliases := map[string]string{"#n": "x"}

	if err := CheckUpdateTargets(stmt, aliases); err != nil {
		t.Fatalf("got %v", err)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckUpdateTargets(stmt, aliases) }); allocs != 0 {
		t.Fatalf("got %v allocations, want 0", allocs)
	}
}

// The check of the targets of a valid update, and of the operands of a valid condition, allocate
// nothing either.
func TestCheckTargetsAndConditionDoNotAllocate(t *testing.T) {
	p := NewUpdateParser(NewLexer("SET a = :w + :w, b.c = :w, d[0] = :w, d[1] = :w REMOVE e, f.g ADD n :w DELETE s :ss"))
	stmt := p.ParseUpdateExpression()
	aliases := map[string]string{"#n": "x"}

	if err := CheckUpdateTargets(stmt, aliases); err != nil {
		t.Fatalf("got %v", err)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckUpdateTargets(stmt, aliases) }); allocs != 0 {
		t.Fatalf("targets: got %v allocations, want 0", allocs)
	}

	cp := NewParser(NewLexer("a = :w AND b BETWEEN :w AND :two AND c IN (:w, d) AND begins_with(e, f) AND contains(g, :v)"))
	cond := cp.ParseConditionalExpression()
	chk := OperandChecker{CheckNames: true, Values: operandValues()}

	if err := CheckConditionOperands(cond.Expression, chk); err != nil {
		t.Fatalf("got %v", err)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckConditionOperands(cond.Expression, chk) }); allocs != 0 {
		t.Fatalf("condition: got %v allocations, want 0", allocs)
	}
}

// The order of two number bounds parses each once and allocates nothing for the spellings without
// a fractional part ("1e1", "+1"); one with a point ("1.0") costs the one string join of
// types.ParseDecimal per bound, no more.
func TestCheckBetweenNumberSpellingsDoNotAllocate(t *testing.T) {
	values := map[string]*types.Item{
		":a": {N: new("1.0")}, ":b": {N: new("1e1")}, ":c": {N: new("+1")},
	}
	cp := NewParser(NewLexer("y BETWEEN :c AND :b AND z BETWEEN :c AND :c"))
	cond := cp.ParseConditionalExpression()
	chk := OperandChecker{CheckNames: true, Values: values}

	if err := CheckConditionOperands(cond.Expression, chk); err != nil {
		t.Fatalf("got %v", err)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckConditionOperands(cond.Expression, chk) }); allocs != 0 {
		t.Fatalf("got %v allocations, want 0", allocs)
	}

	cp = NewParser(NewLexer("x BETWEEN :a AND :b"))
	cond = cp.ParseConditionalExpression()

	if err := CheckConditionOperands(cond.Expression, chk); err != nil {
		t.Fatalf("got %v", err)
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = CheckConditionOperands(cond.Expression, chk) }); allocs > 1 {
		t.Fatalf("1.0: got %v allocations, want at most 1", allocs)
	}
}

func BenchmarkCheckUpdateOperands(b *testing.B) {
	p := NewUpdateParser(NewLexer("SET a = :w + :w, b = if_not_exists(b, :v) REMOVE c ADD n :w DELETE s :ss"))
	stmt := p.ParseUpdateExpression()
	chk := OperandChecker{Values: operandValues()}

	b.ReportAllocs()

	for b.Loop() {
		_ = CheckUpdateOperands(stmt, chk)
	}
}
