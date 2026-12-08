package language

import (
	"testing"
)

func TestConditionalExpression(t *testing.T) {
	es := ConditionalExpression{
		Token: Token{Type: IDENT, Literal: "a"},
	}

	tl := es.TokenLiteral()
	if tl != "a" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "a", tl)
	}

	es.statementNode()

	if es.String() != "" {
		t.Fatalf("empty expression expected ")
	}
}

func TestIdentifier(t *testing.T) {
	es := Identifier{
		Token: Token{Type: IDENT, Literal: "a"},
		Value: "a",
	}

	tl := es.TokenLiteral()
	if tl != "a" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "a", tl)
	}

	es.expressionNode()
}

func TestPrefixExpression(t *testing.T) {
	es := PrefixExpression{
		Token:    Token{Type: NOT, Literal: "NOT"},
		Operator: NOT,
		Right: &Identifier{
			Token: Token{Type: IDENT, Literal: "a"},
			Value: "a",
		},
	}

	tl := es.TokenLiteral()
	if tl != "NOT" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "NOT", tl)
	}

	es.expressionNode()
}

func TestInfixExpression(t *testing.T) {
	ie := InfixExpression{
		Token:    Token{Type: EQ, Literal: "="},
		Operator: "=",
		Left: &Identifier{
			Token: Token{Type: IDENT, Literal: "a"},
			Value: "a",
		},
		Right: &Identifier{
			Token: Token{Type: IDENT, Literal: "b"},
			Value: "b",
		},
	}

	ie.expressionNode()

	tl := ie.TokenLiteral()
	if tl != "=" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "NOT", tl)
	}
}

func TestIndexExpression(t *testing.T) {
	ie := IndexExpression{
		Token: Token{Type: LBRACKET, Literal: "["},
		Left: &Identifier{
			Token: Token{Type: IDENT, Literal: "a"},
			Value: "a",
		},
		Index: &Identifier{
			Token: Token{Type: IDENT, Literal: ":i"},
			Value: ":i",
		},
	}

	tl := ie.TokenLiteral()
	if tl != "[" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "[", tl)
	}

	ie.expressionNode()
}

func TestCallExpression(t *testing.T) {
	ce := CallExpression{
		Token: Token{Type: LPAREN, Literal: "("},
		Function: &Identifier{
			Token: Token{Type: IDENT, Literal: "size"},
			Value: "size",
		},
		Arguments: []Expression{
			&Identifier{
				Token: Token{Type: IDENT, Literal: "a"},
				Value: "a",
			},
		},
	}

	tl := ce.TokenLiteral()
	if tl != "(" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "NOT", tl)
	}

	ce.expressionNode()
}

func TestBetweenExpression(t *testing.T) {
	be := BetweenExpression{
		Token: Token{Type: LPAREN, Literal: "("},
		Left: &Identifier{
			Token: Token{Type: IDENT, Literal: "b"},
			Value: "b",
		},
		Range: [2]Expression{
			&Identifier{
				Token: Token{Type: IDENT, Literal: "a"},
				Value: "a",
			},
			&Identifier{
				Token: Token{Type: IDENT, Literal: "b"},
				Value: "b",
			},
		},
	}

	tl := be.TokenLiteral()
	if tl != "(" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "NOT", tl)
	}

	if be.String() != "b BETWEEN a AND b" {
		t.Fatalf("wrong string representation. expected=%q, got=%q", "b BETWEEN a AND b", be.String())
	}

	be.expressionNode()
}

func TestInExpression(t *testing.T) {
	ine := InExpression{
		Token: Token{Type: LPAREN, Literal: "("},
		Left: &Identifier{
			Token: Token{Type: IDENT, Literal: "b"},
			Value: "b",
		},
		Range: []Expression{
			&Identifier{
				Token: Token{Type: IDENT, Literal: "a"},
				Value: "a",
			},
			&Identifier{
				Token: Token{Type: IDENT, Literal: "b"},
				Value: "b",
			},
		},
	}

	tl := ine.TokenLiteral()
	if tl != "(" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "NOT", tl)
	}

	if ine.String() != "(b IN (a, b))" {
		t.Fatalf("wrong string representation. expected=%q, got=%q", "b IN (a, b)", ine.String())
	}

	ine.expressionNode()
}

func TestUpdateExpression(t *testing.T) {
	es := UpdateExpression{
		Token: Token{Type: IDENT, Literal: "SET"},
	}

	tl := es.TokenLiteral()
	if tl != "SET" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "a", tl)
	}

	if es.String() != "()" {
		t.Fatalf("unexpected expression representation. expected=%q, got=%q", "SET ()", es.String())
	}

	es.expressionNode()
}

func TestActionExpression(t *testing.T) {
	ae := &ActionExpression{
		Token: Token{Type: SET, Literal: "SET"},
		Left:  &Identifier{Value: ":x", Token: Token{Type: IDENT, Literal: ":x"}},
		Right: &Identifier{Value: ":y", Token: Token{Type: IDENT, Literal: ":y"}},
	}

	tl := ae.TokenLiteral()
	if tl != "SET" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "SET", tl)
	}

	if ae.String() != "SET (:x = :y)" {
		t.Fatalf("wrong string representation. expected=%q, got=%q", "SET (:x = :y)", ae.String())
	}

	ae = &ActionExpression{
		Token: Token{Type: REMOVE, Literal: "REMOVE"},
		Left:  &Identifier{Value: ":x", Token: Token{Type: IDENT, Literal: ":x"}},
	}

	tl = ae.TokenLiteral()
	if tl != "REMOVE" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "REMOVE", tl)
	}

	if ae.String() != "REMOVE (:x)" {
		t.Fatalf("wrong string representation. expected=%q, got=%q", "SET (:x = :y)", ae.String())
	}

	ae.expressionNode()
}

func TestUpdateStatement(t *testing.T) {
	es := UpdateStatement{
		Token: Token{Type: IDENT, Literal: "SET"},
	}

	tl := es.TokenLiteral()
	if tl != "SET" {
		t.Fatalf("wrong token literal. expected=%q, got=%q", "a", tl)
	}

	if es.String() != "" {
		t.Fatalf("empty expression expected ")
	}

	es.statementNode()
}

// The text of every kind of node, written by a loop with a stack of its own (#406), is the text
// that each node has always had: an operator in parentheses, a path as a step in each, BETWEEN
// without them, and an update as its actions, each with the token of its clause.
func TestStringOfEveryKindOfNode(t *testing.T) {
	condition := "NOT (a = :v AND size(b) > :n) OR c BETWEEN :x AND :y OR l IN (:v, :n) OR m.k[0] = :v OR contains(a, :v)"
	wantCondition := "(((((NOT((a = :v) AND (size(b) > :n))) OR c BETWEEN :x AND :y) OR (l IN (:v, :n))) OR " +
		"(((m[k])[0]) = :v)) OR contains(a, :v))"

	cond := NewParser(NewLexer(condition)).ParseConditionalExpression()
	if got := cond.String(); got != wantCondition {
		t.Fatalf("condition\n got: %s\nwant: %s", got, wantCondition)
	}

	update := "SET a = :v, b = b + :n REMOVE c ADD d :x DELETE s :ss"
	wantUpdate := "(SET (a = :v)SET (b = (b + :n))REMOVE (c)ADD (d, :x)DELETE (s, :ss))"

	stmt := NewUpdateParser(NewLexer(update)).ParseUpdateExpression()
	if got := stmt.String(); got != wantUpdate {
		t.Fatalf("update\n got: %s\nwant: %s", got, wantUpdate)
	}

	for _, tt := range []struct {
		node Expression
		want string
	}{
		{&PrefixExpression{Operator: NOT, Right: &Identifier{Value: "a"}}, "(NOTa)"},
		{&InfixExpression{Operator: "=", Left: &Identifier{Value: "a"}, Right: &Identifier{Value: "b"}}, "(a = b)"},
	} {
		if got := tt.node.String(); got != tt.want {
			t.Errorf("got %s, want %s", got, tt.want)
		}
	}
}

// NOT is the only prefix operator the parser builds, so any other is a tree built by hand, and an
// error of the evaluation.
func TestEvalOfAnUnknownPrefixOperator(t *testing.T) {
	env := NewEnvironment()
	env.Set(":v", &String{Value: "x"})

	got := Eval(&PrefixExpression{Operator: "-", Right: &Identifier{Token: Token{Literal: ":v"}, Value: ":v"}}, env)

	if want := "unknown operator: - S"; !isError(got) || got.Inspect() != "ERROR: "+want {
		t.Fatalf("got %v, want an error %q", got, want)
	}
}

// A tree with a missing operand is a bug, which panics when its text is written, as the call of
// the String method of the missing node always did.
func TestStringOfAMissingOperandPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()

	_ = (&PrefixExpression{Operator: NOT}).String()
}

func BenchmarkCallExpression(b *testing.B) {
	ce := CallExpression{
		Token: Token{Type: LPAREN, Literal: "("},
		Function: &Identifier{
			Token: Token{Type: IDENT, Literal: "size"},
			Value: "size",
		},
		Arguments: []Expression{
			&Identifier{
				Token: Token{Type: IDENT, Literal: "a"},
				Value: "a",
			},
		},
	}

	for n := 0; n < b.N; n++ {
		if ce.String() != "size(a)" {
			b.Fatal("wrong call expression string")
		}
	}
}
