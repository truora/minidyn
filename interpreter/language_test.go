package interpreter

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/truora/minidyn/types"
)

type matchTestCase struct {
	name        string
	input       MatchInput
	output      bool
	expectedErr error
	pending     bool
}

func matchTestCaseVerify(tc matchTestCase, t *testing.T) {
	if tc.pending {
		t.Skipf("%q expression support is not implemented yet", tc.input.Expression)
	}

	interpeter := Language{}

	actual, err := interpeter.Match(tc.input)
	if !errors.Is(err, tc.expectedErr) {
		t.Errorf("%q failed with unexpected error; expected=%v, got=%v", tc.input.Expression, tc.expectedErr, err)
	}

	if actual != tc.output {
		t.Errorf("%q return an unexpected result; expected=%v, got=%v", tc.input.Expression, tc.output, actual)
	}
}

func TestLanguageMatch(t *testing.T) {
	item := map[string]*types.Item{
		"a": {
			S: new("a"),
		},
		"n": {
			N: new("1"),
		},
		"b": {
			BOOL: &boolTrue,
		},
		"txt": {
			S: new("hello world"),
		},
	}

	testCases := []matchTestCase{
		{
			name: "successful",
			input: MatchInput{
				TableName:  "test",
				Expression: ":a = a",
				Item:       item,
				Attributes: map[string]*types.Item{
					":a": {
						S: new("a"),
					},
				},
			},
			output: true,
		},
		{
			name: "parentheses mismatch",
			input: MatchInput{
				TableName:  "test",
				Expression: "attribute_exists(b",
				Item:       item,
				Attributes: map[string]*types.Item{},
			},
			expectedErr: ErrSyntaxError,
		},
		{
			name: "type mismatch on stored value is false",
			input: MatchInput{
				TableName:  "test",
				Expression: "contains(n, :t) OR begins_with(b, :t) OR size(missing_attr) > :one",
				Item:       item,
				Attributes: map[string]*types.Item{
					":t":   {S: new("x")},
					":one": {N: new("1")},
				},
			},
		},
		{
			name: "static operand type error",
			input: MatchInput{
				TableName:  "test",
				Expression: "begins_with(txt, :n)",
				Item:       item,
				Attributes: map[string]*types.Item{
					":n": {N: new("1")},
				},
			},
			expectedErr: ErrSyntaxError,
		},
		{
			name: "empty expression",
			input: MatchInput{
				TableName:      "test",
				Expression:     "",
				Item:           item,
				Attributes:     map[string]*types.Item{},
				ExpressionType: ExpressionTypeConditional,
			},
			expectedErr: ErrSyntaxError,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			matchTestCaseVerify(tc, t)
		})
	}
}

func TestLanguageMatch_keyConditionSyntaxErrorPrefix(t *testing.T) {
	interp := Language{}
	_, err := interp.Match(MatchInput{
		TableName:      "test",
		Expression:     "#a != :a",
		ExpressionType: ExpressionTypeKey,
		Item: map[string]*types.Item{
			"a": {S: new("a")},
		},
		Attributes: map[string]*types.Item{
			":a": {S: new("x")},
		},
		Aliases: map[string]string{"#a": "a"},
	})
	if !errors.Is(err, ErrSyntaxError) {
		t.Fatalf("want ErrSyntaxError, got %v", err)
	}

	const wantPrefix = "Invalid KeyConditionExpression: Syntax error;"
	if !strings.Contains(err.Error(), wantPrefix) {
		t.Fatalf("message should contain %q, got %q", wantPrefix, err.Error())
	}
}

type updateTestCase struct {
	name           string
	input          UpdateInput
	output         map[string]*types.Item
	expectedErr    error
	expectedErrMsg string
	pending        bool
}

func updateTestCaseVerify(tc updateTestCase, t *testing.T) {
	if tc.pending {
		t.Skipf("%q expression support is not implemented yet", tc.input.Expression)
	}

	interpeter := Language{}

	err := interpeter.Update(tc.input)
	if tc.expectedErrMsg != "" {
		if err == nil || err.Error() != tc.expectedErrMsg {
			t.Errorf("%q failed with unexpected error; expected=%q, got=%v", tc.input.Expression, tc.expectedErrMsg, err)
		}

		return
	}

	if tc.expectedErr != nil {
		if !errors.Is(err, tc.expectedErr) {
			t.Errorf("%q failed with unexpected error; expected=%v, got=%v", tc.input.Expression, tc.expectedErr, err)
		}

		return
	}

	if !reflect.DeepEqual(tc.input.Item, tc.output) {
		t.Errorf("%q return an unexpected result; expected=%v, got=%v", tc.input.Expression, tc.output, tc.input.Item)
	}
}

func TestLanguageUpdate(t *testing.T) {
	testCases := []updateTestCase{
		{
			name: "successful",
			input: UpdateInput{
				TableName:  "test",
				Expression: "SET #t = :a + :a, a = :a",
				Item: map[string]*types.Item{
					"a": {
						S: new("a"),
					},
				},
				Attributes: map[string]*types.Item{
					":a": {
						N: new("1"),
					},
				},
				Aliases: map[string]string{
					"#t": "two",
				},
			},
			output: map[string]*types.Item{
				"a": {
					N: new("1"),
				},
				"two": {
					N: new("2"),
				},
			},
		},
		{
			name: "runtime validation error",
			input: UpdateInput{
				TableName:  "test",
				Expression: "SET",
				Item: map[string]*types.Item{
					"a": {
						S: new("a"),
					},
				},
				Attributes: map[string]*types.Item{
					":a": {
						N: new("1"),
					},
				},
			},
			expectedErrMsg: `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"`,
		},
		{
			name: "remove top-level attributes",
			input: UpdateInput{
				TableName:  "test",
				Expression: "REMOVE lease_owner, lease_until",
				Item: map[string]*types.Item{
					"id":          {S: new("001")},
					"lease_owner": {S: new("worker-1")},
					"lease_until": {N: new("1700000000")},
				},
			},
			output: map[string]*types.Item{
				"id": {S: new("001")},
			},
		},
		{
			name: "set and remove with alias",
			input: UpdateInput{
				TableName:  "test",
				Expression: "SET lvl = :lvl REMOVE second_type, #n",
				Item: map[string]*types.Item{
					"id":          {S: new("001")},
					"lvl":         {N: new("5")},
					"name":        {S: new("Bulbasaur")},
					"second_type": {S: new("poison")},
				},
				Attributes: map[string]*types.Item{
					":lvl": {N: new("6")},
				},
				Aliases: map[string]string{
					"#n": "name",
				},
			},
			output: map[string]*types.Item{
				"id":  {S: new("001")},
				"lvl": {N: new("6")},
			},
		},
		{
			name: "remove missing attribute is a no-op",
			input: UpdateInput{
				TableName:  "test",
				Expression: "REMOVE not_there",
				Item: map[string]*types.Item{
					"id": {S: new("001")},
				},
			},
			output: map[string]*types.Item{
				"id": {S: new("001")},
			},
		},
		{
			name: "remove nested attribute",
			input: UpdateInput{
				TableName:  "test",
				Expression: "REMOVE m.a",
				Item: map[string]*types.Item{
					"id": {S: new("001")},
					"m": {M: map[string]*types.Item{
						"a": {S: new("x")},
						"b": {S: new("y")},
					}},
				},
			},
			output: map[string]*types.Item{
				"id": {S: new("001")},
				"m": {M: map[string]*types.Item{
					"b": {S: new("y")},
				}},
			},
		},
		{
			name: "typo",
			input: UpdateInput{
				TableName:  "test",
				Expression: "REMOVE ,",
				Aliases: map[string]string{
					"#t": "two",
				},
			},
			output:      nil,
			expectedErr: ErrSyntaxError,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			updateTestCaseVerify(tc, t)
		})
	}
}

func TestLanguageProject(t *testing.T) {
	t.Parallel()

	inner := "v"
	item := map[string]*types.Item{
		"top": {S: new("x")},
		"nested": {
			M: map[string]*types.Item{
				"k": {S: &inner},
			},
		},
	}

	interp := Language{}
	out, err := interp.Project(ProjectInput{
		Expression: "top, nested.k",
		Item:       item,
		Aliases:    nil,
	})
	if err != nil {
		t.Fatal(err)
	}

	topWant := "x"
	want := map[string]*types.Item{
		"top": {S: &topWant},
		"nested": {
			M: map[string]*types.Item{
				"k": {S: &inner},
			},
		},
	}
	if diff := cmp.Diff(want, out); diff != "" {
		t.Fatal(diff)
	}
}

func TestFilterRootAttributes(t *testing.T) {
	t.Parallel()

	aliases := map[string]string{"#n": "real"}

	if diff := cmp.Diff([]string{"real", "b"}, FilterRootAttributes("#n = :v AND b.c > :w", aliases)); diff != "" {
		t.Fatal(diff)
	}

	// An expression that does not parse reads no attribute: the syntax error is reported elsewhere.
	if got := FilterRootAttributes("a = ", aliases); got != nil {
		t.Fatalf("got %v, want none", got)
	}

	if got := FilterRootAttributes("", aliases); got != nil {
		t.Fatalf("got %v, want none", got)
	}
}

func TestFilterNestedRootAttributes(t *testing.T) {
	t.Parallel()

	aliases := map[string]string{"#n": "real"}

	if diff := cmp.Diff([]string{"real", "b"}, FilterNestedRootAttributes("#n.x = :v AND a = :v AND b[0] > :w", aliases)); diff != "" {
		t.Fatal(diff)
	}

	if got := FilterNestedRootAttributes("a = :v", aliases); got != nil {
		t.Fatalf("got %v, want none", got)
	}

	// An expression that does not parse reads none: the syntax error is reported elsewhere.
	if got := FilterNestedRootAttributes("a.b = ", aliases); got != nil {
		t.Fatalf("got %v, want none", got)
	}

	if got := FilterNestedRootAttributes("", aliases); got != nil {
		t.Fatalf("got %v, want none", got)
	}
}

func TestKeyConditionNestedRootAttributes(t *testing.T) {
	t.Parallel()

	aliases := map[string]string{"#n": "real"}

	roots, ok := KeyConditionNestedRootAttributes("#n.x = :p AND sk[0] > :s", aliases)
	if !ok {
		t.Fatal("a key condition that parses must report ok")
	}

	if diff := cmp.Diff([]string{"real", "sk"}, roots); diff != "" {
		t.Fatal(diff)
	}

	roots, ok = KeyConditionNestedRootAttributes("pk = :p AND begins_with(sk, :s)", aliases)
	if !ok || roots != nil {
		t.Fatalf("got %v, %v, want no roots", roots, ok)
	}

	// An expression that does not parse reports !ok: its syntax error comes before the check.
	if _, ok = KeyConditionNestedRootAttributes("pk = ", aliases); ok {
		t.Fatal("a key condition that does not parse must not report ok")
	}
}

func TestCheckedProjectionNestedRootAttributes(t *testing.T) {
	t.Parallel()

	checked, err := CheckProjection("a[0], a[1], c, #n.x", map[string]string{"#n": "real"})
	if err != nil {
		t.Fatal(err)
	}

	if diff := cmp.Diff([]string{"a", "real"}, checked.NestedRootAttributes()); diff != "" {
		t.Fatal(diff)
	}
}

func TestCheckedProjectionRootAttributes(t *testing.T) {
	t.Parallel()

	checked, err := CheckProjection("#n, a.b, a.c, c", map[string]string{"#n": "real"})
	if err != nil {
		t.Fatal(err)
	}

	if diff := cmp.Diff([]string{"real", "a", "c"}, checked.RootAttributes()); diff != "" {
		t.Fatal(diff)
	}
}

func TestLanguageProject_skipsMissingPath(t *testing.T) {
	t.Parallel()

	item := map[string]*types.Item{
		"present": {S: new("a")},
	}

	interp := Language{}
	out, err := interp.Project(ProjectInput{
		Expression: "present, notThere",
		Item:       item,
	})
	if err != nil {
		t.Fatal(err)
	}

	val := "a"
	want := map[string]*types.Item{
		"present": {S: &val},
	}
	if diff := cmp.Diff(want, out); diff != "" {
		t.Fatal(diff)
	}
}

// Update reports a missing operand or an invalid document path from the last action to the first
// (#215): the wiring of language.UpdateErrorInWalkOrder.
func TestLanguageUpdateReportsPathAndOperandProblemsInWalkOrder(t *testing.T) {
	t.Parallel()

	const (
		missing = "The provided expression refers to an attribute that does not exist in the item"
		invalid = "The document path provided in the update expression is invalid for update"
	)

	values := map[string]*types.Item{":v": {S: new("v")}, ":one": {N: new("1")}}
	item := func() map[string]*types.Item { return map[string]*types.Item{"zs": {S: new("x")}} }

	for expr, want := range map[string]string{
		// the invalid path comes first in the text, the missing operand last: the last action wins
		"SET zm.q = :v, c = zy": missing,
		// one action, the target before its operand
		"SET zm.q = zy": invalid,
		// another error is the one of the text order, even with a missing operand after it
		"SET c = zs + :one, zx = zy": "An operand in the update expression has an incorrect data type",
	} {
		err := (&Language{}).Update(UpdateInput{Expression: expr, Item: item(), Attributes: values})

		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: got %v, want %q", expr, err, want)
		}
	}

	// a valid update is not touched
	in := item()

	if err := (&Language{}).Update(UpdateInput{Expression: "SET zx = :v", Item: in, Attributes: values}); err != nil {
		t.Fatal(err)
	}

	if in["zx"] == nil || in["zx"].S == nil || *in["zx"].S != "v" {
		t.Fatalf("got %v", in["zx"])
	}
}

func TestLanguageProject_rejectsUpdateExpressionSyntax(t *testing.T) {
	t.Parallel()

	// ProjectionExpression only accepts path expressions (comma-separated),
	// not UpdateExpression clauses like SET … = …
	interp := Language{}
	_, err := interp.Project(ProjectInput{
		Expression: "SET #n = :x",
		Item: map[string]*types.Item{
			"n": {S: new("v")},
		},
		Aliases: map[string]string{"#n": "n"},
	})
	if err == nil {
		t.Fatal("expected error when projection string uses SET clause")
	}
	if !errors.Is(err, ErrSyntaxError) {
		t.Fatalf("expected ErrSyntaxError, got %v", err)
	}
}

func BenchmarkLanguageMatch(b *testing.B) {
	li := Language{}
	input := MatchInput{
		TableName:  "test",
		Expression: ":a = a",
		Item:       map[string]*types.Item{"a": {S: new("a")}},
		Attributes: map[string]*types.Item{":a": {S: new("a")}},
	}

	b.ReportAllocs()

	for b.Loop() {
		if _, err := li.Match(input); err != nil {
			b.Fatal(err)
		}
	}
}

// A projected path through a value that is not a map or list is left out, not an error (#143).
func TestLanguageProject_skipsPathThroughOtherTypes(t *testing.T) {
	interp := &Language{}

	item := map[string]*types.Item{
		"id":  {S: new("1")},
		"nul": {NULL: &boolTrue},
		"s":   {S: new("abc")},
		"l":   {L: []*types.Item{{S: new("a")}}},
		"m":   {M: map[string]*types.Item{"k": {S: new("v")}}},
	}

	// one path at a time: a list step and a map step into the same parent in one projection conflict
	for _, path := range []string{"nul[0]", "nul.x", "s.x", "s[0]", "l.k", "m[0]", "l[9]"} {
		out, err := interp.Project(ProjectInput{Expression: "id, " + path, Item: item})
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", path, err)
		}

		if len(out) != 1 || out["id"] == nil {
			t.Fatalf("%s: expected only id, got=%v", path, out)
		}
	}
}

// Projecting a list element returns a list holding only the selected elements, in list order;
// a path past the end of the list, or through a missing list, is left out (#262).
func TestLanguageProject_listElements(t *testing.T) {
	t.Parallel()

	s := func(v string) *types.Item { return &types.Item{S: &v} }
	list := func(vs ...string) *types.Item {
		l := &types.Item{L: []*types.Item{}}
		for _, v := range vs {
			l.L = append(l.L, s(v))
		}

		return l
	}

	item := map[string]*types.Item{
		"l":    list("x", "y", "z"),
		"sh":   list("x"),
		"nest": {L: []*types.Item{list("p"), list("q", "r")}},
	}

	tests := map[string]struct {
		expression string
		want       map[string]*types.Item
	}{
		"element":          {"l[1]", map[string]*types.Item{"l": list("y")}},
		"in list order":    {"l[2], l[0]", map[string]*types.Item{"l": list("x", "z")}},
		"too short":        {"sh[1]", map[string]*types.Item{}},
		"past the end":     {"l[5]", map[string]*types.Item{}},
		"missing list":     {"nope[1]", map[string]*types.Item{}},
		"nested element":   {"nest[1][1]", map[string]*types.Item{"nest": {L: []*types.Item{list("r")}}}},
		"with other paths": {"l[1], sh[0]", map[string]*types.Item{"l": list("y"), "sh": list("x")}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			out, err := (&Language{}).Project(ProjectInput{Expression: tt.expression, Item: item})
			if err != nil {
				t.Fatal(err)
			}

			if diff := cmp.Diff(tt.want, out); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

// A whitespace-only condition is present, so it is a syntax error, as DynamoDB Local reports it
// (#296).
func TestLanguageMatch_blankConditionIsSyntaxError(t *testing.T) {
	t.Parallel()

	_, err := (&Language{}).Match(MatchInput{
		Expression: "   ", ExpressionType: ExpressionTypeConditional, Item: map[string]*types.Item{},
	})
	if err == nil || err.Error() != `Invalid ConditionExpression: Syntax error; token: "<EOF>", near: "   "` {
		t.Fatalf("Match error = %v", err)
	}
}

func TestUpdateNestedRootAttributes(t *testing.T) {
	t.Parallel()

	aliases := map[string]string{"#n": "real"}

	// Targets and operands, once each, in order of first appearance.
	if diff := cmp.Diff([]string{"real", "b", "c"},
		UpdateNestedRootAttributes("SET #n.x = :v, a = if_not_exists(b[0], :w) REMOVE c.d, real.y", aliases)); diff != "" {
		t.Fatal(diff)
	}

	if got := UpdateNestedRootAttributes("SET a = :v, b = c + :w", aliases); got != nil {
		t.Fatalf("got %v, want none", got)
	}

	// An expression that does not parse reads none: the syntax error is reported elsewhere.
	for _, expr := range []string{"SET a.b = ", "", "SET"} {
		if got := UpdateNestedRootAttributes(expr, aliases); got != nil {
			t.Fatalf("%q: got %v, want none", expr, got)
		}
	}
}
