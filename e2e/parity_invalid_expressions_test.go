package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/truora/minidyn/interpreter/language"
)

// Parity for the checks DynamoDB makes of an expression without reading an item that minidyn used to
// skip (#164, #401), probed with the same texts:
//
//   - a parenthesized expression that holds only another one ("The expression has redundant
//     parentheses"), which is a syntax-level error: it comes after an earlier syntax error and ahead
//     of every other error of the text, a function that is not one or a placeholder included. A
//     redundant group of a bare operand is one only when a comparison follows it, and one inside a
//     function call is reported when the call closes;
//   - two paths of an update where one is the other or lies inside it ("Two document paths overlap
//     with each other"), ahead of the placeholders and operands of the actions and after the syntax
//     and the static walk. Local goes through the actions from the last to the first, resolving the
//     #names of each target before comparing it, so an undeclared name of a later action is reached
//     first;
//   - the bounds of a BETWEEN of a condition, a filter or a key condition, out of order, in the walk
//     of the operands (after the types, at the place of the BETWEEN in the text);
//   - a comparison, BETWEEN, IN, begins_with, contains, attribute_type or if_not_exists whose first
//     operand is a document path that another operand repeats, in the same walk.
//
// Not compared here, a finding of this issue: an update whose three or more paths overlap names, as
// "path two", a path of Local's hash order (#341), so only what comes before it is compared for
// those. The order of the #names of the operands and of a repeated clause against the other
// problems of an update is in parity_update_problem_order_test.go.

// invalidValues declares the values of the catalog a text uses, and the bounds of a BETWEEN.
func invalidValues(text string) map[string]dynamodbtypes.AttributeValue {
	values := operandValues(text)
	if values == nil {
		values = map[string]dynamodbtypes.AttributeValue{}
	}

	for name, v := range map[string]dynamodbtypes.AttributeValue{
		":hi": fzN("9"), ":lo": fzN("1"), ":s1": fzS("a"), ":s2": fzS("b"),
		":b1": &dynamodbtypes.AttributeValueMemberB{Value: []byte("a")}, ":b2": &dynamodbtypes.AttributeValueMemberB{Value: []byte("b")},
	} {
		if strings.Contains(text, name+" ") || strings.HasSuffix(text, name) || strings.Contains(text, name+")") || strings.Contains(text, name+",") {
			values[name] = v
		}
	}

	if len(values) == 0 {
		return nil
	}

	return values
}

// pathTwoOf cuts the second path out of an overlap message: Local names, among three or more
// paths, a "path two" that follows its own hash order (#341), not the text order, so only the
// prefix up to ", path two:" is compared.
func pathTwoOf(msg string) string {
	before, _, found := strings.Cut(msg, ", path two:")
	if !found {
		return msg
	}

	return before
}

// withoutPathTwo is msg, the answer to an update, without the second path of an overlap of three or
// more paths.
func withoutPathTwo(text, msg string) string {
	update, _, _ := strings.Cut(text, " || ")

	if language.CheckSyntax(language.UpdateSyntax, update) != "" {
		return msg
	}

	stmt := language.NewUpdateParser(language.NewLexer(update)).ParseUpdateExpression()
	if len(language.UpdateTargetPaths(stmt, nil)) <= 2 {
		return msg
	}

	return pathTwoOf(msg)
}

// invalidTexts sends every text of the lists, on a table with or without an item, and lists what
// each answered. With manyPaths set, an update of three or more paths is listed without its second
// path.
func invalidTexts(withItem, manyPaths bool, lists [][]string, send func(ctx context.Context, client *dynamodb.Client, text string) error) func(t *testing.T, client *dynamodb.Client) string {
	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()
		ctx := context.Background()

		var items []map[string]dynamodbtypes.AttributeValue

		if withItem {
			item := fuzzKey("a", "1")
			item["n"] = fzN("1")
			item["g"] = fzS("g1")
			items = append(items, item)
		}

		fuzzSetup(ctx, t, client, items...)

		var out strings.Builder

		for _, list := range lists {
			for _, text := range list {
				msg := fuzzErrString(send(ctx, client, text))

				if manyPaths {
					msg = withoutPathTwo(text, msg)
				}

				fmt.Fprintf(&out, "%q: %s\n", text, maskRealTexts(text, msg))
			}
		}

		return out.String()
	}
}

// redundantConditions are conditions with parentheses that hold only another group, and the texts around them that Local reads before and after them.
var redundantConditions = []string{
	"((attribute_exists(n)))", "(attribute_exists(n))", "((n = :v))", "(n = :v)", "((n)) = :v", "n = ((:v))", "(((n = :v)))",
	"(n = :v) AND ((n = :v))", "((n = :v) AND (n = :v))", "NOT ((n = :v))", "NOT (n = :v)", "((size(a))) = :w", "(size(a)) = :w",
	"((a)) IN (:v)", "n IN (((:v)))", "n BETWEEN ((:v)) AND :v", "attribute_exists(((n)))", "attribute_exists((n))", "( (n = :v) )",
	"( ( n = :v ) )", "((n = :v)) AND foo(a)", "foo(a) AND ((n = :v))", "((n = :v)) AND n = :zz", "n = :zz AND ((n = :v))",
	"((n = :v)) AND size(a)", "((n = :v)) AND attribute_exists(n, n)", "((n = :v)) AND name = :v", "((n = :v)) AND n[2147483648] = :v",
	"((n = :v)) AND ((n = :v)) AND foo(a)", "((n = :v)", "((n = :v)))", "((n = ))", "((attribute_exists(n))) AND ((n = :v))",
	"(a = :v AND (b = :v))", "((a = :v AND b = :v) OR c = :v)", "(((a = :v AND b = :v)) OR c = :v)", "((a)) = :v AND size(a, a)",
	"size(a, a) AND ((a)) = :v", "((n = :v)) AND a = = :v", "a = = :v AND ((n = :v))", "((n = :v)) AND", "AND ((n = :v))", "((n = :v)) $",
	"((n = :v)) AND a[x] = :v", "n IN ((:v))", "n IN ((:v), :v)", "n IN (:v, (:v))", "n IN ((:v), ((:v)))", "(( (n) )) = :v", "((n) = :v)",
	"(((n) = :v))", "((n = :v) AND ((n = :v)))", "size(((a))) = :w", "size((a)) = :w", "contains((a), ((:v)))", "((  ))", "(())", "()",
	"((a = :v)) OR ((b = :v))", "(a = :v) OR ((b = :v))", "n = ((:v)) AND ((n = :v)) AND foo(a", "((n = :v)) AND (a", "(a AND ((n = :v))",
	"((n)", "((n", "((n)))", "(n))", "((n))", "((n)) AND", "((n)) $", "((n)) )", "((n))) = :v", "a = ((n)) )", "a = ((n)))", "a = ((n)) $",
	"a = ((n)) b", "a = ((n)) AND", "a = ((n)) AND b = = :v", "a = ((n)", "((n = :v))))", "((n = :v)) )", "((n = :v) )", "a = ((n = :v))",
	"a = ((n)) = :v", "((n)) = :v $", "(((n)))", "((attribute_exists(n))))", "((attribute_exists(n))) $", "((attribute_exists(n)))))",
	"a = :v AND ((attribute_exists(n)) $", "((attribute_exists(n)) $", "attribute_exists(((n))) $", "attribute_exists(((n)) $",
	"attribute_exists(((n))))", "n IN (((:v))) $", "n IN (((:v)) $", "n IN (((:v))))", "contains(((a)), :v) $", "contains(((a)), $",
	"contains(((a)), :v", "contains(a, ((:v)) $", "contains(a, ((:v))) $", "contains(a, ((:v)), $", "size(((a))) = :v", "size(((a)) = :v",
	"size(((a)) $", "size(((a))) $", "attribute_exists(((n))", "attribute_exists(((n)) AND", "attribute_exists(((n)) = :v",
	"attribute_exists(((n)), b)", "attribute_exists(((n)), b", "n IN (((:v)), $", "n IN (a, ((:v)) $", "n BETWEEN ((:v)) $",
	"n BETWEEN ((:v)) AND $", "n = ((:v)) $", "n = ((:v) $", "attribute_exists(((n)) $ $", "((attribute_exists(n)))", "((n = :v))",
	"((n = :v))", "((attribute_exists(n)))",
}

// redundantUpdates are updates with redundant parentheses.
var redundantUpdates = []string{
	"SET a = ((n))", "SET a = :v + ((n))", "SET a = (n)", "SET a = (n + :w)", "SET a = ((n + :w))", "SET a = (((n)))",
	"SET a = if_not_exists(((n)), :w)", "SET a = if_not_exists((n), :w)", "SET a = if_not_exists(n, ((:w)))", "SET a = ((n)) REMOVE b",
	"REMOVE b SET a = ((n))", "SET a = ((n)), b = foo(a)", "SET a = foo(a), b = ((n))", "SET a = ((n)), b = :zz",
	"SET a = ((n)), b = size(n)", "SET a = ((n)) + :zz", "SET a = ((n)), a = :w", "SET a = :w, a = ((n))", "SET ((a)) = :w", "SET (a) = :w",
	"ADD ((n)) :w", "ADD n ((:w))", "ADD n (:w)", "REMOVE ((a))", "REMOVE (a)", "DELETE a ((:ss))", "SET a = ((:w))", "SET a = (:w)",
	"SET a = ((n)) REMOVE ((a))", "SET a = list_append(((:l)), :l)", "SET a = list_append((:l), :l)", "SET a = ((list_append(:l, :l)))",
	"SET a = (list_append(:l, :l))", "SET a = ((size(n)))", "SET a = ((n)) , b = = :w", "SET a = = :w, b = ((n))", "SET a = ((n)) SET b = :w",
	"SET a = ((n)) b", "SET a = (((n) + :w))", "SET a = ((n) + :w)", "SET a = (n) + ((:w))", "SET a = ((n)))", "SET a = (( (n) ))",
	"SET a = ((n)) REMOVE b REMOVE c", "SET a = ((n)) , a = :w, b = foo(a)", "SET a = foo(a), b = ((n)), b = :w",
	"SET a = foo(a), ((b)) = :w", "SET a = ((n)) $", "SET a = ((n)) )", "SET a = ((n)", "SET a = ((n + :w)) $", "SET a = ((n + :w)))",
	"SET a = ((n + :w)", "SET a = ((n)) +", "SET a = ((n)) b =", "SET a = ((n)), b", "SET a = ((n)), b =", "SET a = if_not_exists(((n)) $",
	"SET a = if_not_exists(((n))) $", "SET a = if_not_exists(a, ((n)) $", "SET a = if_not_exists(a, ((n)) , $", "SET a = foo(((n)) $",
}

// redundantUpdateConditions are an update and a condition for one UpdateItem, joined by " || ".
var redundantUpdateConditions = []string{
	"SET a = :w || ((n = :v))", "SET a = ((n)) || ((n = :v))", "SET a = ((n)) || foo(a)", "SET a = foo(:w) || ((n = :v))",
	"SET a = :w || foo(a) AND ((n = :v))",
}

// redundantKeyConditions are key conditions for the table.
var redundantKeyConditions = []string{
	"((pk = :v))", "pk = :v AND ((sk = :v))", "((pk = :v) AND (sk = :v))", "(pk = :v) AND (sk = :v)", "pk = :v AND ((begins_with(sk, :v)))",
	"pk = :v AND begins_with(sk, ((:v)))", "pk = ((:v))", "((pk)) = :v", "((pk = :v)) AND foo(a)", "foo(a) AND ((pk = :v))",
	"((pk = :v)) AND pk = :zz",
}

// overlapUpdates are updates whose paths overlap, or that Local reads before or after it does. For
// three or more paths Local's "path two" follows its hash order (#341), so only the prefix up to
// ", path two:" is compared (see withoutPathTwo).
var overlapUpdates = []string{
	"ADD n :w, n :w", "SET n = :w, n = :w", "SET a = :w, a = :w", "SET a.b = :w, a = :w", "SET a = :w, a.b = :w", "SET a.b = :w, a.c = :w",
	"SET a.b = :w, a.b = :w", "SET a.b.c = :w, a.b = :w", "SET a[0] = :w, a[1] = :w", "SET a[0] = :w, a[0] = :w", "SET a[0] = :w, a = :w",
	"SET a = :w, a[0] = :w", "SET a[0].b = :w, a[0] = :w", "SET a[0].b = :w, a[1].b = :w", "SET a[0].b = :w, a[0].c = :w",
	"SET a = :w REMOVE a", "REMOVE a REMOVE a", "REMOVE a, a", "REMOVE a.b, a", "REMOVE a, a.b", "REMOVE a[0], a[0]", "REMOVE a[0], a[1]",
	"ADD a :w DELETE a :ss", "ADD a :w ADD a :w", "DELETE a :ss, a :ss", "SET a = :w, A = :w", "SET #n = :w, x = :w", "SET #n = :w, #n = :w",
	"SET #n = :w, #n.y = :w", "SET a = a, a = :w", "SET a = :w, b = a", "SET a = :w, b = a, b = :w", "SET a = :w, a = :w, a = :w",
	"SET a = :w, b = :w, a = :w", "SET a = :w, b = :w, b = :w, a = :w", "SET a.b = :w, b = :w, a = :w",
	"SET b = :w, a.b = :w, a = :w, c = :w", "SET a = :w, b.c = :w, b = :w", "SET z = :w, y = :w, a = :w, b = :w, a = :w, b = :w",
	"SET a = :w, a = :w REMOVE b", "SET a = :w, a = :w, b = :w", "SET a = :w, a = foo(a)", "SET a = foo(a), a = :w", "SET a = :w, a = :zz",
	"SET a = :zz, a = :w", "SET a = :w, a = size(a)", "SET a = :w, a = if_not_exists(a)", "SET a = :w, a = if_not_exists(:w, :w)",
	"SET a = :w, a = :l + :l", "SET a = :w, a = :ss", "SET a = :w, b = :w, a = if_not_exists(:w, :w)",
	"SET a = if_not_exists(:w, :w), a = :w", "SET a = :w, a = list_append(:w, :w)", "ADD a :v, a :v", "ADD a :w, a :v", "ADD a :zz, a :w",
	"ADD a :w, a :zz", "ADD a :w, a", "ADD a :w, a = :w", "SET a = :w, a = = :w", "SET a = :w, a = ((n))", "SET name = :w, name = :w",
	"SET a = :w, name = :w, a = :w", "SET a = :w, a = :w, name = :w", "SET a = :w, a.name = :w", "SET a = :w, a[2147483648] = :w",
	"SET a = :w, a[2147483648] = :w, a = :w", "SET a = :w, b[2147483648] = :w, a = :w", "SET a = :w, a = foo(a) REMOVE a",
	"SET a = :w, b = foo(:w), a = :w", "SET a = :w, a = :w, a = :w, a = :w", "SET a = :w, b = :w, c = :w, a = :w",
	"SET a = :w, b = :w, c = :w, d = :w, b = :w", "SET #m = :w, #m = :w", "SET #m = :w, a = :w, a = :w", "SET a = :w, a = :w, b = #m",
	"SET pk = :w, pk = :w", "SET pk = :w, a = :w, a = :w", "SET a = :w, a = :w, pk = :w", "SET a = :w, a = :w, sk = :w",
	"SET n = n + :v, n = :w", "SET n = n + :w, n = :w", "SET n.x = :w, n = :w", "SET zz.x = :w, zz.y = :w", "SET zz = :w, zz.y = :w",
	"SET a = :w, a = :w, a = if_not_exists(:w)", "SET a = if_not_exists(:w), a = :w", "SET a = if_not_exists(:w), b = if_not_exists(:w)",
	"SET a = if_not_exists(:w), a = if_not_exists(:w), b = :zz", "SET a = :zz, b = if_not_exists(:w)", "REMOVE a, a, b =",
	"SET a = :w REMOVE a, a", "REMOVE a SET a = :w", "ADD a :w SET a = :w", "ADD a :w SET a.b = :w", "SET a.b = :w ADD a :w",
	"ADD a.b :w DELETE a.b :ss", "ADD a.b :w DELETE a :ss", "SET a = :w, a = :big", "SET a = :big, a = :big", "SET a = :w, a = :w, #m = :w",
	"SET a = :w, #m = :w, a = :w", "SET #m.x = :w, a = :w, a = :w", "SET a.#m = :w, a = :w, a = :w", "SET a = :w, a.#m = :w, a = :w",
	"REMOVE a, #m, a", "REMOVE #m, a, a", "REMOVE a, a, #m", "SET a = #m, a = :w, b = :w", "SET #m = :w, a = :w, b = :w, a = :w",
	"SET a = :w, a = :w REMOVE #m", "SET a = :w REMOVE #m SET a = :w", "ADD #m :w, a :w, a :w", "ADD a :w, a :w, #m :w",
	"SET #n = :w, x = :w, #m = :w", "SET #m = :w, #n = :w, x = :w", "SET #n = :w, #m = :w, x = :w", "SET #n = :w, x = :w, b = #m",
	"SET a = :w, b = #m, c = foo", "SET #b = :w REMOVE #c", "SET #b = :w, #c = :w", "REMOVE #b, #c", "SET #b = :w, c = #c",
	"SET a = #b, #c = :w", "SET #c = #b", "SET #c.#b = :w", "SET #b.#c = :w", "SET #b = :w, a = if_not_exists(#c, :w)",
	"SET #c = :w, a = if_not_exists(#b, :w)", "REMOVE #c SET #b = :w", "ADD #b :w SET #c = :w", "SET #b = :zz REMOVE #c",
	"SET #b = :w REMOVE #c, #c.x", "SET #b = :w, #b.x = :w", "SET #b = :w, c = :w, #b.x = :w",
}

// overlapUpdateConditions are an update and a condition for one UpdateItem, joined by " || ".
var overlapUpdateConditions = []string{
	"SET a = :w, a = :w || foo(a)", "SET a = :w, a = :w || a = = :v", "SET a = :w, a = :w || n = :zz", "SET a = :w || n BETWEEN :hi AND :lo",
	"SET a = :w, a = :w || n BETWEEN :hi AND :lo", "SET a = :w, a = :w || ((n = :w))", "SET a = :w, a = :w || size(n)",
	"SET a = :w, a = :w || n = n", "SET a = :w || n = :zz", "SET a = :w, a = :w || n = #m", "SET #m = :w, a = :w, a = :w || n = :w",
}

// betweenConditions are conditions with a BETWEEN whose bounds are out of order, or of different types, among other errors of the text.
var betweenConditions = []string{
	"n BETWEEN :hi AND :lo", "n BETWEEN :lo AND :lo", "n BETWEEN :lo AND :hi", "n BETWEEN :s2 AND :s1", "n BETWEEN :s1 AND :s2",
	"n BETWEEN :b2 AND :b1", "n BETWEEN :b1 AND :b2", "n BETWEEN :hi AND :s1", "n BETWEEN :s1 AND :hi", "n BETWEEN :hi AND n",
	"n BETWEEN a AND :lo", "n BETWEEN :hi AND :lo AND foo(a)", "foo(a) AND n BETWEEN :hi AND :lo", "n BETWEEN :hi AND :lo AND a = :zz",
	"a = :zz AND n BETWEEN :hi AND :lo", "n BETWEEN :hi AND :lo AND size(size(a)) = :w", "size(size(a)) = :w AND n BETWEEN :hi AND :lo",
	"n BETWEEN :hi AND :lo AND attribute_exists(size(a))", "n BETWEEN :hi AND :lo AND size(a, a) = :w",
	"n BETWEEN :hi AND :lo AND n BETWEEN :s1 AND :hi", "n BETWEEN :s1 AND :hi AND n BETWEEN :hi AND :lo",
	"n BETWEEN :hi AND :lo AND n BETWEEN :hi AND :lo", "n BETWEEN :hi AND :lo AND name = :w", "n BETWEEN :hi AND :lo AND ((a = :w))",
	"((a = :w)) AND n BETWEEN :hi AND :lo", "n BETWEEN :hi AND :lo OR n = :w", "NOT n BETWEEN :hi AND :lo", "size(a) BETWEEN :hi AND :lo",
	"size(a) BETWEEN :lo AND :hi", "n BETWEEN :hi AND :lo AND n BETWEEN :b2 AND :b1", "n BETWEEN :b2 AND :b1 AND n BETWEEN :hi AND :lo",
	"n BETWEEN :nl AND :nl", "n BETWEEN :t AND :t", "n BETWEEN :ss AND :ss", "n BETWEEN :l AND :l", "n BETWEEN :m AND :m",
	"n BETWEEN :hi AND :t", "n BETWEEN :t AND :hi", "n BETWEEN :zz AND :lo", "n BETWEEN :hi AND :zz",
	"n BETWEEN :hi AND :lo AND n BETWEEN :zz AND :lo", "n BETWEEN #n AND :lo", ":hi BETWEEN :hi AND :lo", ":lo BETWEEN :hi AND :lo",
	"n BETWEEN :hi AND :lo AND n < :t", "n < :t AND n BETWEEN :hi AND :lo", "n BETWEEN :hi AND :lo", "n BETWEEN :hi AND :lo",
	"n BETWEEN :hi AND :lo",
}

// betweenKeyConditions are key conditions for the table.
var betweenKeyConditions = []string{
	"pk = :s1 AND sk BETWEEN :s2 AND :s1", "pk = :s1 AND sk BETWEEN :s1 AND :s2", "pk = :s1 AND sk BETWEEN :s1 AND :s1",
	"pk = :s1 AND sk BETWEEN :b2 AND :b1", "pk = :s1 AND sk BETWEEN :s2 AND :s1 AND foo(a)",
	"pk = :s1 AND sk BETWEEN :s2 AND :s1 AND sk = :s1", "pk = :s1 AND sk BETWEEN :hi AND :lo", "pk = :s1 AND sk BETWEEN :s2 AND :hi",
	"pk = :s1 AND sk BETWEEN :s2 AND :s1 AND a = :zz", "pk = :s1 AND sk BETWEEN :s2 AND :s1 AND size(size(a)) = :w",
	"pk = :s1 AND sk BETWEEN :s2 AND :s1 OR pk = :s1", "pk = :s1 AND n BETWEEN :s2 AND :s1", "pk = :s1 AND sk.x BETWEEN :s2 AND :s1",
	"pk BETWEEN :s2 AND :s1",
}

// betweenGSIKeyConditions are key conditions for the GSI.
var betweenGSIKeyConditions = []string{
	"g = :s1 AND sk BETWEEN :s2 AND :s1",
}

// betweenUpdateConditions are an update and a condition for one UpdateItem, joined by " || ".
var betweenUpdateConditions = []string{
	"SET a = :w || n BETWEEN :hi AND :lo", "SET a = :zz || n BETWEEN :hi AND :lo", "SET a = foo(a) || n BETWEEN :hi AND :lo",
}

// distinctConditions are conditions whose first operand is repeated, or is not, among the others.
var distinctConditions = []string{
	"n < n", "n <= n", "n > n", "n >= n", "n = n", "n <> n", "n = a", "a = n", "n BETWEEN a AND n", "n BETWEEN n AND a", "n BETWEEN n AND n",
	"n BETWEEN a AND a", "a BETWEEN n AND n", "n IN (a, n)", "n IN (n)", "n IN (n, n)", "n IN (a, b)", "a IN (n, n)", "n IN (:v, n)",
	"begins_with(n, n)", "contains(n, n)", "contains(n, a)", "attribute_type(n, n)", "attribute_type(n, :v)", "attribute_exists(n)",
	"size(n) = size(n)", "size(n) = n", "n = size(n)", "size(n) < size(n)", "size(n) BETWEEN size(n) AND :w",
	"size(n) BETWEEN :w AND size(n)", ":v = :v", ":v < :v", ":w < :w", ":w = :w", ":w BETWEEN :w AND :w", ":w BETWEEN :lo AND :w",
	":lo BETWEEN :lo AND :hi", ":w IN (:w)", ":w IN (:lo, :w)", "#n = n", "#n = x", "n = #n", "#n = #n", "a.b = a.b", "a.b = a.c", "a.b = a",
	"a = a.b", "a[0] = a[0]", "a[0] = a[1]", "a[0] = a.b", "a = (a)", "(a) = a", "(a) = (a)", "a = ((a))", "a = A", "a < a AND b = :v",
	"b = :v AND a < a", "a < a AND foo(b)", "foo(b) AND a < a", "a < a AND b = :zz", "b = :zz AND a < a", "a < a AND size(size(b)) = :w",
	"size(size(b)) = :w AND a < a", "a < a AND size(b, b)", "size(b, b) AND a < a", "a < a AND name = :v", "a < a AND ((b = :v))",
	"a = a AND b = b", "b = b AND a = a", "a = a OR b = b", "NOT a = a", "a < a AND n BETWEEN :hi AND :lo", "n BETWEEN :hi AND :lo AND a < a",
	"a < a AND a BETWEEN :hi AND :hi", "a BETWEEN :s1 AND :hi AND a = a", "a = a AND a BETWEEN :s1 AND :hi", "n < n AND n < :t",
	"n < :t AND n < n", ":t < :t", ":ss = :ss", ":l = :l", ":m = :m", ":t = :t", ":nl = :nl", ":zz = :zz", ":zz < :zz AND n = n",
	"size(:w) = :w", "size(:v) = size(:v)", "size(n) < :t AND n < n", "begins_with(n, n) AND foo(a)", "begins_with(n, :v)",
	"begins_with(:v, :v)", "contains(:v, :v)", "contains(:ss, :v)", "attribute_type(:v, :v)", "attribute_type(a, a)", "contains(a, a.b)",
	"contains(a.b, a)", "contains(a, #n)", "contains(#n, x)", "contains(a, size(a))", "contains(size(a), a)", "contains(size(a), size(a))",
	"begins_with(size(a), size(a))", "begins_with(a, size(a))", "n < n AND begins_with(size(a), :v)", "begins_with(size(a), :v) AND n < n",
	"(n) < n", "n BETWEEN (n) AND :hi", "n BETWEEN :lo AND (n)", "n IN ((n))", "n IN (a, (n))", "n = n OR n = n",
	"n = n AND n BETWEEN :s1 AND :hi", "n BETWEEN :t AND n", "n BETWEEN n AND :t", "n IN (:t, n)", "n IN (n, :t)", "begins_with(n, n, n)",
	"contains(n, n, n)", "attribute_type(n, n, n)", "attribute_type(n, n, :zz)", "attribute_type(n)", "attribute_type(n, n) AND a = :zz",
	"a = :zz AND attribute_type(n, n)", "begins_with(n, :zz)", "begins_with(n, n) AND ((a = :v))", "n BETWEEN :zz AND n",
	"n BETWEEN n AND :zz", "n IN (:zz, n)", "n IN (n, :zz)", "n = :zz AND n = n", "n < n AND n < n", "contains(size(n), n)",
	"contains(n, size(n)) AND n = n", "size(n) = n AND n = n", "n = n AND size(n) = :zz", "attribute_exists(n) AND n = n",
	"attribute_exists(n, n)", "attribute_exists(n, n) AND n = n", "n = n AND attribute_exists(n, n)", "n BETWEEN :s1 AND n",
	"n BETWEEN :hi AND :s1 AND n = n", "n = n AND n BETWEEN :hi AND :s1", "n = n AND n BETWEEN :hi AND :lo",
	"n BETWEEN :hi AND :lo AND n = n", "n BETWEEN n AND :lo AND n BETWEEN :hi AND :lo", "n BETWEEN :hi AND :lo AND n BETWEEN n AND :lo",
	"a = a", "n = n", "a = a", "a = a",
}

// distinctUpdates are updates with if_not_exists, whose first operand is repeated or not.
var distinctUpdates = []string{
	"SET a = a", "SET a = a + a", "SET a = n + n", "SET n = n + n", "SET a = if_not_exists(a, a)", "SET a = if_not_exists(b, b)",
	"SET a = list_append(a, a)", "SET a = list_append(b, b)", "SET a = :w + :w", "ADD n :w", "SET a = if_not_exists(a, a, a)",
	"SET a = if_not_exists(a, :zz)", "SET a = if_not_exists(a, a) , b = :zz", "SET b = :zz, a = if_not_exists(a, a)",
	"SET b = if_not_exists(b, b), a = if_not_exists(a, a)", "SET a = if_not_exists(a, a), b = if_not_exists(b, b)",
	"SET a = if_not_exists(a, a) + :w", "SET a = :w + if_not_exists(a, a)", "SET a = if_not_exists(a, if_not_exists(a, :w))",
	"SET a = if_not_exists(b, if_not_exists(b, :w))", "SET a = if_not_exists(b, if_not_exists(c, b))", "SET a = if_not_exists(#n, x)",
	"SET a = if_not_exists(a, :w), a = :w", "SET a = if_not_exists(a, a), a = :w", "SET a = :w, a = if_not_exists(a, a)",
	"SET a = if_not_exists(a, a), a.b = :w", "SET a = if_not_exists(:w, :w)", "SET a = if_not_exists(a, a) REMOVE b REMOVE c",
	"SET a = if_not_exists(a, a) REMOVE ((b))", "SET a = if_not_exists(a, a), b = if_not_exists(:w)",
	"SET a = if_not_exists(a, a), b = foo(b)", "SET a = if_not_exists(a, a), name = :w", "REMOVE b SET a = if_not_exists(a, a)",
	"SET l[1.5] = :w", "SET l[:w] = :w", "SET a = n + a, b = if_not_exists(b, b)",
}

// distinctUpdateConditions are an update and a condition for one UpdateItem, joined by " || ".
var distinctUpdateConditions = []string{
	"SET a = if_not_exists(a, a) || n = n", "SET a = :w || n = n AND b = :zz", "SET a = :w, a = :w || n = n",
	"SET a = if_not_exists(a, a) || n = :zz", "SET b = :zz || n = n", "SET a = :w || n = :zz AND n = n",
}

// distinctKeyConditions are key conditions for the table.
var distinctKeyConditions = []string{
	"pk = :v AND sk = sk", "pk = pk", "pk = :v AND sk < sk", "pk = :v AND sk BETWEEN :v AND sk", "pk = :v AND sk BETWEEN sk AND :v",
	"pk = :v AND begins_with(sk, sk)", "pk = :v AND begins_with(pk, pk)", "pk = :v AND begins_with(pk, sk)", "pk = :v AND sk = :v AND a = a",
	"pk = :v AND a = a", "a = a AND pk = :v", "pk = :v AND sk = sk AND foo(a)", "pk = :v AND foo(a) AND sk = sk",
	"pk = :v AND sk = sk AND a = :zz", "pk = :v AND sk = sk AND sk = :v", "pk = :v AND sk = :v AND sk = sk", "pk = :v AND sk = sk OR pk = :v",
	"pk = :v AND sk = sk AND size(sk, sk) = :w", "pk = :v AND sk = sk AND pk.x = :v", "pk = :v AND a = a AND b = b",
	"pk = :v AND ((sk = sk))", "pk = :v AND sk BETWEEN :s2 AND :s1 AND sk = sk", "pk = :v AND sk = sk AND sk BETWEEN :s2 AND :s1",
	"pk = :v AND sk = n", "pk = :v AND n = n", "pk = :v AND n = :v AND n = n", "pk = :v AND n < n", "pk = :v AND attribute_type(sk, sk)",
	"pk = :v AND contains(sk, sk)", "pk = :v AND sk IN (sk)", "pk = pk AND foo(a)", "pk = :v AND sk = sk AND ((a = :v))",
	"pk = :v AND sk = sk AND sk BETWEEN :hi AND :lo", "pk = :v AND sk BETWEEN :hi AND :lo AND sk = sk", "pk = :v AND sk BETWEEN :hi AND :lo",
	"pk = :hi AND sk BETWEEN :s2 AND :s1",
}

// distinctGSIKeyConditions are key conditions for the GSI.
var distinctGSIKeyConditions = []string{
	"g = :v AND sk = sk", "g = g", "g = :v AND g = g", "g = :v AND begins_with(sk, sk)",
}

func TestE2E_InvalidExpressionChecks(t *testing.T) {
	table, key := fuzzTable, fuzzKey("a", "1")
	optional := func(s string) *string { return &s }

	conditionLists := [][]string{redundantConditions, betweenConditions, distinctConditions}

	conditions := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"PutItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: &table, Item: fuzzKey("a", "2"), ConditionExpression: optional(text), ExpressionAttributeValues: invalidValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"UpdateItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional("REMOVE zz"), ConditionExpression: optional(text),
				ExpressionAttributeValues: invalidValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"TransactConditionCheck": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: invalidValues(text), ExpressionAttributeNames: syntaxNames(text),
				},
			}}})

			return err
		},
		"ScanFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName: &table, FilterExpression: optional(text), ExpressionAttributeValues: invalidValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"QueryFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			values := invalidValues(text)
			if values == nil {
				values = map[string]dynamodbtypes.AttributeValue{}
			}

			values[":p"] = fzS("a")

			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: optional("pk = :p"), FilterExpression: optional(text),
				ExpressionAttributeValues: values, ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"GSIQueryFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			values := invalidValues(text)
			if values == nil {
				values = map[string]dynamodbtypes.AttributeValue{}
			}

			values[":p"] = fzS("g1")

			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, IndexName: aws.String(fuzzGSI), KeyConditionExpression: optional("g = :p"), FilterExpression: optional(text),
				ExpressionAttributeValues: values, ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
	}

	for name, send := range conditions {
		for _, withItem := range []bool{false, true} {
			t.Run(name+itemSuffix(withItem), func(t *testing.T) {
				RunE2E(t, invalidTexts(withItem, false, conditionLists, send))
			})
		}
	}

	updateLists := [][]string{redundantUpdates, overlapUpdates, distinctUpdates}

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
				RunE2E(t, invalidTexts(withItem, true, updateLists, send))
			})
		}
	}

	updateAndCondition := func(ctx context.Context, client *dynamodb.Client, text string) error {
		update, condition, _ := strings.Cut(text, " || ")

		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: &table, Key: key, UpdateExpression: optional(update), ConditionExpression: optional(condition),
			ExpressionAttributeValues: invalidValues(text), ExpressionAttributeNames: syntaxNames(text),
		})

		return err
	}

	for _, withItem := range []bool{false, true} {
		t.Run("UpdateItemUpdateThenCondition"+itemSuffix(withItem), func(t *testing.T) {
			RunE2E(t, invalidTexts(withItem, true, [][]string{redundantUpdateConditions, overlapUpdateConditions, betweenUpdateConditions, distinctUpdateConditions}, updateAndCondition))
		})
	}

	queryKey := func(index string) func(ctx context.Context, client *dynamodb.Client, text string) error {
		return func(ctx context.Context, client *dynamodb.Client, text string) error {
			in := &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: optional(text), ExpressionAttributeValues: invalidValues(text), ExpressionAttributeNames: syntaxNames(text),
			}
			if index != "" {
				in.IndexName = aws.String(index)
			}

			_, err := client.Query(ctx, in)

			return err
		}
	}

	for _, withItem := range []bool{false, true} {
		t.Run("QueryKeyCondition"+itemSuffix(withItem), func(t *testing.T) {
			RunE2E(t, invalidTexts(withItem, false, [][]string{redundantKeyConditions, betweenKeyConditions, distinctKeyConditions}, queryKey("")))
		})

		t.Run("GSIQueryKeyCondition"+itemSuffix(withItem), func(t *testing.T) {
			RunE2E(t, invalidTexts(withItem, false, [][]string{betweenGSIKeyConditions, distinctGSIKeyConditions}, queryKey(fuzzGSI)))
		})
	}
}

// boundPairs are the bounds of a BETWEEN of one type whose order the types decide: numbers by value
// (whatever the spelling), strings by their UTF-8 bytes (U+FF5E is below U+1F600, though its UTF-16
// unit is above), binary values by their bytes.
func TestE2E_BetweenBoundOrderByType(t *testing.T) {
	bn := func(b ...byte) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberB{Value: b} }
	pairs := [][2]dynamodbtypes.AttributeValue{
		{fzN("10.0"), fzN("9")},
		{fzN("1e1"), fzN("9")},
		{fzN("-1"), fzN("-2")},
		{fzN("-2"), fzN("-1")},
		{fzN("1.0"), fzN("1")},
		{fzN("0.5"), fzN("1E-1")},
		{fzN("12345678901234567890123456789012345679"), fzN("12345678901234567890123456789012345678")},
		{fzS("b"), fzS("a")},
		{fzS("a"), fzS("a")},
		{fzS("a"), fzS("ab")},
		{fzS("ab"), fzS("a")},
		{fzS("Z"), fzS("a")},
		{fzS("\U0001F600"), fzS("～")},
		{fzS("～"), fzS("\U0001F600")},
		{fzS("é"), fzS("z")},
		{bn('b'), bn('a')},
		{bn('a'), bn('a', 0)},
		{bn('a', 0), bn('a')},
		{bn(0xff), bn(0x01)},
		{bn(0x01), bn(0xff)},
	}

	for _, withItem := range []bool{false, true} {
		t.Run(itemSuffix(withItem), func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()
				ctx := context.Background()

				var items []map[string]dynamodbtypes.AttributeValue

				if withItem {
					items = append(items, fuzzKey("a", "1"))
				}

				fuzzSetup(ctx, t, client, items...)

				var out strings.Builder

				for _, p := range pairs {
					values := map[string]dynamodbtypes.AttributeValue{":lo": p[0], ":hi": p[1]}

					_, err := client.Scan(ctx, &dynamodb.ScanInput{
						TableName: aws.String(fuzzTable), FilterExpression: aws.String("n BETWEEN :lo AND :hi"), ExpressionAttributeValues: values,
					})
					fmt.Fprintf(&out, "scan %s %s: %s\n", parityAttrValueString(p[0]), parityAttrValueString(p[1]), fuzzErrString(err))

					_, err = client.Query(ctx, &dynamodb.QueryInput{
						TableName: aws.String(fuzzTable), KeyConditionExpression: aws.String("pk = :p AND sk BETWEEN :lo AND :hi"),
						ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": fzS("a"), ":lo": p[0], ":hi": p[1]},
					})
					fmt.Fprintf(&out, "query %s %s: %s\n", parityAttrValueString(p[0]), parityAttrValueString(p[1]), fuzzErrString(err))
				}

				return out.String()
			})
		})
	}
}

// unusedBeforeInvalid are texts whose problem Local reports ahead of the names and values that no
// expression uses (#u and :u are declared and unused), in a Scan filter and in the condition of an
// UpdateItem, a PutItem and a DeleteItem (#243).
var unusedBeforeInvalid = []string{
	"((n = :v))", "n BETWEEN :hi AND :lo", "n = n", "a IN (:v, a)", "contains(a, a)", "((n = :v)) AND n = n",
}

func TestE2E_InvalidExpressionsBeforeUnusedPlaceholders(t *testing.T) {
	table := fuzzTable
	optional := func(s string) *string { return &s }
	unused := func(text string) (map[string]string, map[string]dynamodbtypes.AttributeValue) {
		values := invalidValues(text)
		if values == nil {
			values = map[string]dynamodbtypes.AttributeValue{}
		}

		values[":u"] = fzS("u")

		return map[string]string{"#u": "u"}, values
	}

	run := func(lists [][]string, send func(ctx context.Context, client *dynamodb.Client, text string) error) func(t *testing.T) {
		return func(t *testing.T) {
			RunE2E(t, invalidTexts(true, true, lists, send))
		}
	}

	t.Run("ScanFilter", run([][]string{unusedBeforeInvalid}, func(ctx context.Context, client *dynamodb.Client, text string) error {
		names, values := unused(text)
		_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: &table, FilterExpression: optional(text), ExpressionAttributeNames: names, ExpressionAttributeValues: values})

		return err
	}))

	t.Run("UpdateItemCondition", run([][]string{unusedBeforeInvalid}, func(ctx context.Context, client *dynamodb.Client, text string) error {
		names, values := unused(text)
		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: &table, Key: fuzzKey("a", "1"), UpdateExpression: optional("REMOVE zz"), ConditionExpression: optional(text),
			ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		})

		return err
	}))

	t.Run("PutItemCondition", run([][]string{unusedBeforeInvalid}, func(ctx context.Context, client *dynamodb.Client, text string) error {
		names, values := unused(text)
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: &table, Item: fuzzKey("a", "1"), ConditionExpression: optional(text),
			ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		})

		return err
	}))

	t.Run("DeleteItemCondition", run([][]string{unusedBeforeInvalid}, func(ctx context.Context, client *dynamodb.Client, text string) error {
		names, values := unused(text)
		_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName: &table, Key: fuzzKey("a", "1"), ConditionExpression: optional(text),
			ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		})

		return err
	}))

	t.Run("QueryKeyCondition", run([][]string{{"pk = :p AND sk = sk", "pk = :p AND sk BETWEEN :hi AND :lo", "pk = :p AND ((sk = :v))"}}, func(ctx context.Context, client *dynamodb.Client, text string) error {
		names, values := unused(text)
		values[":p"] = fzS("a")
		_, err := client.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: optional(text), ExpressionAttributeNames: names, ExpressionAttributeValues: values})

		return err
	}))
}
