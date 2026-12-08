package language

import "testing"

// A malformed node reports the expression it came from after minidyn's text (D4, #192).
func TestMalformedNodeErrorsNameTheExpression(t *testing.T) {
	call := &CallExpression{Function: &PrefixExpression{Operator: "NOT", Right: &Identifier{Value: "f"}}, Arguments: []Expression{&Identifier{Value: "a"}}}

	update := &UpdateExpression{
		Token:       Token{Literal: "SET"},
		Expressions: []Expression{&Identifier{Value: "a"}},
	}

	tests := []struct {
		name string
		got  Object
		want string
	}{
		{"BadFunctionSyntax", evalFunctionCallIdentifer(call), "bad function syntax | expression: " + call.String()},
		{"InvalidInfixAction", evalUpdateExpression(update, NewEnvironment()), "invalid infix action | expression: " + update.String()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errObj, ok := tt.got.(*Error)
			if !ok {
				t.Fatalf("expected an error, got=%s", tt.got.Inspect())
			}

			if errObj.Message != tt.want {
				t.Errorf("wrong message.\n got=%q\nwant=%q", errObj.Message, tt.want)
			}
		})
	}
}
