//go:build !tinygo

package language

import "testing"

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

func BenchmarkCheckUpdateOperands(b *testing.B) {
	p := NewUpdateParser(NewLexer("SET a = :w + :w, b = if_not_exists(b, :v) REMOVE c ADD n :w DELETE s :ss"))
	stmt := p.ParseUpdateExpression()
	chk := OperandChecker{Values: operandValues()}

	b.ReportAllocs()

	for b.Loop() {
		_ = CheckUpdateOperands(stmt, chk)
	}
}
