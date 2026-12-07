package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Parity for the order in which Local reports the problems of an UpdateExpression that has more
// than one (#407):
//
//   - the #names and :values of the operands are read in one walk, from the last action to the
//     first, each action from left to right ("SET a = #b, c = #c" names #c, "SET a = #b, b = :x"
//     names :x); the #names of the targets come before, in the walk of the targets;
//
//   - a clause that is used twice is reported when that clause ends, so a function that is not one,
//     one that an update does not allow, a reserved word or a list index out of range in the text
//     up to there comes first ("SET a = :w SET b = foo(a)" names foo), and what comes after does
//     not ("SET a = :w SET b = :w REMOVE c SET d = foo(a)" is the repeated SET). A syntax error comes
//     before either.
//
//   - on an item that lacks what the update uses (#215), an invalid document path ("SET zm.q = :v"
//     with zm missing) and a missing operand ("SET zx = zy") are reported by walking the actions
//     from the last to the first, the target of each before its operand ("SET zm.q = zy" is the
//     invalid path, "SET zm.q = :v, c = zy" the missing operand).
//
// Not compared, a finding of #215: Local's answer for some pairs follows a hash order of the
// actions instead (#341), for example "SET zm.q = :v, a = zy" (the invalid path, minidyn: the
// missing operand). The README lists them.
//
// updateProblemOrder are updates with more than one problem. #m, #b and #c are never declared, #n
// is; :x, :y and :zz are never declared, :w, :v and the rest of the catalog are.
var updateProblemOrder = []string{
	// undeclared #names across actions: Local reads the last action first.
	"SET a = #b, c = #c", "SET a = #b REMOVE #c", "REMOVE #b SET a = #c", "ADD a :w DELETE b #c", "SET a = :w, b = #c, d = #b",
	"SET a = #b + #c", "SET a = if_not_exists(#b, #c)", "SET #b = :w, c = #c", "SET a = #b, #c = :w", "SET a = #b REMOVE a.#c",
	"REMOVE #b, #c", "SET a = #b SET c = #c", "SET a = :w, b = #c REMOVE #b",
	// undeclared :values across actions.
	"SET a = :x, b = :y", "SET a = :x REMOVE b", "SET a = :w, b = :y", "SET a = :x, b = :w", "REMOVE a ADD b :x", "ADD b :x DELETE c :y",
	"SET a = :x + :y", "SET a = if_not_exists(b, :x), c = :y", "SET a = :x, b = #b", "SET a = #b, b = :x", "SET a = #b, b = :x, c = #c",
	"SET a = :x REMOVE #b", "REMOVE #b SET a = :x", "SET #b = :x", "SET #b = :w, a = :x", "SET a = :x, #b = :w",
	"SET a = :y, b = :x REMOVE c", "ADD a :x ADD b :y",
	// a repeated clause against other errors.
	"SET a = :w SET b = :w", "REMOVE a REMOVE b", "ADD a :w ADD b :w", "DELETE a :ss DELETE b :ss",
	"SET a = foo(b) SET c = :w", "SET c = :w SET a = foo(b)", "SET a = :w SET b = foo(a)", "SET a = foo(b) REMOVE c REMOVE d",
	"REMOVE c SET a = foo(b) REMOVE d", "SET a = :w REMOVE c REMOVE d SET b = foo(a)", "SET a = foo(b), c = :w SET d = :w",
	"SET a = :w SET b = = :w", "SET a = = :w SET b = :w", "SET a = :w SET b = :w $", "REMOVE a REMOVE b =", "REMOVE a SET b = :w REMOVE c",
	"SET a = #b SET c = :w", "SET a = :w SET c = #c", "SET a = :x SET b = :w", "SET a = :w SET b = :x", "REMOVE a REMOVE #b", "REMOVE #b REMOVE a",
	"SET a = :w SET a = :w", "SET a = :w REMOVE a REMOVE b", "REMOVE a REMOVE b REMOVE a", "SET a = :w SET b = :w SET c = :w",
	"SET a = :w SET b = :w SET a = :w", "ADD a :ss ADD b :ss", "ADD a :w ADD b :v", "DELETE a :w DELETE b :w", "SET a = :w SET b = size(a)",
	"SET a = size(b) SET c = :w", "SET a = :w SET b = if_not_exists(a)", "SET a = :w SET b = list_append(a)",
	"SET a = :w SET #n = :w", "SET a = :w SET b.#m = :w", "ADD a :w ADD b.#m :w",
	"SET a = :w REMOVE b SET c = :w", "SET a = :w REMOVE b SET c = foo(a)", "SET a = foo(b) REMOVE c SET d = :w",
	"SET a = :w, a = :w SET b = :w", "SET a = :w SET a = :w, b = :w", "SET a = :w, a = :w SET b = foo(a)", "SET a = foo(a) SET a = :w",
	"SET a = :w SET a = foo(a)", "REMOVE a REMOVE a", "REMOVE a, b REMOVE a",
	// a repeated clause with an operand problem.
	"SET a = :w + :v SET b = :w", "SET a = :w SET b = :w + :v", "ADD a :v ADD b :w", "DELETE a :w DELETE b :ss",
	"DELETE a :ss DELETE b :w", "SET a = :v + :w SET b = :w", "SET a = list_append(:w, :w) SET b = :w",
	"SET a = :w SET b = list_append(:w, :w)",
	// a #name and a :value in one action.
	"SET a = :x + #b", "SET a = #b + :x", "SET a = if_not_exists(#b, :x)", "SET a = if_not_exists(:x, #b)", "SET a = list_append(:x, #b)",
	"SET a = list_append(#b, :x)", "SET a = :x, b = if_not_exists(#b, :w)", "ADD a :x REMOVE #b", "SET a = :x REMOVE b.#c",
	"SET a = :x, b = :y REMOVE #c", "SET a = :w REMOVE c, #c",
	// a repeated clause against the other static problems of the text.
	"SET l[2147483648] = :w SET c = :w", "SET a = :w SET l[2147483648] = :w", "SET a = :w SET name = :w", "SET name = :w SET a = :w",
	"SET a = :w SET b.name = :w", "SET a = :w SET b = :w REMOVE name", "SET a = :w SET b = :w REMOVE c[2147483648]", "REMOVE name REMOVE a",
	"REMOVE a REMOVE name", "SET a = :w SET b = list_append(a, :w) + :w", "SET a = :w SET b = attribute_exists(a)",
	"SET a = attribute_exists(a) SET b = :w", "SET a = :w REMOVE b SET c = foo(a) REMOVE d", "REMOVE b SET a = :w SET c = foo(a) REMOVE d",
	"SET a = :w SET b = :w REMOVE c SET d = foo(a)", "SET a = :w SET b = :w SET c = foo(a)", "SET a = :w SET b = foo(a) SET c = :w",
	"ADD a :w ADD b :w REMOVE name", "REMOVE c ADD a :w ADD b :w SET name = :w", "REMOVE c ADD a :w SET b = foo(a) ADD d :w",
	"REMOVE c ADD a :w SET b = :w ADD d :w SET e = foo(a)", "REMOVE c ADD a :w ADD d :w SET e = foo(a) SET f = foo(a)",
	"SET a = :w SET b = :w SET name = :w", "SET a = :w SET b = :w, name = :w", "SET a = :w SET b = size(:w), c = foo(a)",
	"SET a = :w SET b = :w, c = foo(a)", "SET a = :w SET b = if_not_exists(a, :w, :w)",
	"SET a = :w SET a = :w REMOVE a", "SET a = :w, a = :w SET a = :w", "REMOVE a REMOVE a SET a = :w",
	// #407, where an update repeats a clause and also overlaps, or has an undeclared name.
	"SET a = :w SET a = :w SET #b = :w", "SET #b = :w SET #b = :w", "SET a = :w SET a = :w REMOVE #b",
	// #215, an invalid document path against a missing operand, on an item without zm, zy, zw, zx,
	// zl: the actions are walked from the last to the first, the target of each before its operand
	// (the ones where Local's hash order differs are in the README).
	"SET zm.q = zy", "SET zm.q = zy, c = :v", "SET zm.q = zy, a = :v", "SET zm.q = zy, c = zw", "SET zm.q = zy + :n1",
	"SET zm.q = list_append(zy, :l)", "SET zm.q = zy, zx = zz", "SET zm.q = :v, c = zy", "SET zm.q = :v, zzz = zy",
	"SET zm.q = :v, zx = zy", "SET zl = list_append(zl, :l), zm.q = :v", "SET zl = list_append(zl, :l) ADD zm.ss :ss",
	"SET zm.q = :v, zx = zy, zl = list_append(zl, :l)", "ADD zm.ss :ss SET zx = zy", "REMOVE zm.q SET zx = zy",
	"DELETE zm.ss :ss SET zx = zy", "SET zl = list_append(zl, :l) REMOVE zm.q", "SET zm.q.r = :v, zx = zy", "SET zm[0] = :v, zx = zy",
	"SET zl = list_append(zl, :l), zm[0] = :v", "SET b1 = zy, zm.q = :v", "SET z9 = zy, zm.q = :v", "SET aa = zy, zm.q = :v",
	"SET zm.q = :v, d = zy", "SET zm.q = :v, e = zy", "SET zm.q = :v, f = zy", "SET zm.q = :v, g = zy", "SET zm.q = :v, h = zy",
	"SET zq.w = zy, zm.q = :v", "SET zm.q = :v, zq.w = zy", "SET zl = list_append(zl, :l), zm.q = zy",
}

func TestE2E_UpdateProblemOrder(t *testing.T) {
	table, key := fuzzTable, fuzzKey("a", "1")
	optional := func(s string) *string { return &s }

	updates := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"UpdateItem": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: invalidValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"TransactUpdate": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{
					TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: invalidValues(text), ExpressionAttributeNames: syntaxNames(text),
				},
			}}})

			return err
		},
	}

	for name, send := range updates {
		for _, withItem := range []bool{false, true} {
			t.Run(name+itemSuffix(withItem), func(t *testing.T) {
				RunE2E(t, invalidTexts(withItem, true, [][]string{updateProblemOrder}, send))
			})
		}
	}
}
