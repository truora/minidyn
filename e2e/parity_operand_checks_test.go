package e2e

import (
	"context"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Parity for what DynamoDB rejects in the operands of an expression without reading an item (#368),
// after the syntax and the static walk of #338: the type of what size returns (size(size(a))), of
// a value (begins_with, attribute_type, an ordering comparison, BETWEEN) and of the operands of ADD,
// DELETE, + and - and list_append; a function that needs a document path (attribute_exists(size(a)),
// a nested if_not_exists); and the order of all of it against the undefined placeholders and the
// operand counts. Local reads a condition once, from left to right, a call after its operands; it
// reads an update's #names first, then its actions from the LAST to the first, each from left to right.
// An update is checked in full before the condition, and before the early size check of its SET and ADD
// operands (#343). Every text is sent on an empty table, where no expression is ever evaluated, and on
// a table that holds an item.
//
// Not compared here, each a finding of #368: overlapping paths (#164), the order of an invalid
// document path against a missing operand (#215), and attribute_type(a, b) with a path for the name of
// the type (Local lists a Java hash set of type names whose order changes from run to run: #341).
// A comparison of two values of different types (:w < :v), which Local answers false, was one of
// them; #389 fixed it, and TestE2E_MixedTypeComparisons covers it.

// operandValueCatalog are the values a text may use. :zz, :x, #m are never declared: they are the
// undefined ones.
func operandValueCatalog() map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{
		":v": fzS("x"), ":w": fzN("1"), ":n1": fzN("1"), ":n2": fzN("2"), ":t": &dynamodbtypes.AttributeValueMemberBOOL{Value: true},
		":nl": &dynamodbtypes.AttributeValueMemberNULL{Value: true}, ":b": &dynamodbtypes.AttributeValueMemberB{Value: []byte("zz")},
		":ss": &dynamodbtypes.AttributeValueMemberSS{Value: []string{"q"}}, ":ns": &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1"}},
		":bs":  &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{[]byte("zz")}},
		":l":   &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{fzN("1")}},
		":m":   &dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{"k": fzN("1")}},
		":big": fzS(strings.Repeat("y", 409700)),
	}
}

var operandPlaceholderRE = regexp.MustCompile(`:[a-z0-9]+`)

// operandValues declares the values of the catalog a text uses, and no other.
func operandValues(text string) map[string]dynamodbtypes.AttributeValue {
	catalog := operandValueCatalog()
	values := map[string]dynamodbtypes.AttributeValue{}

	for _, name := range operandPlaceholderRE.FindAllString(text, -1) {
		if v, ok := catalog[name]; ok {
			values[name] = v
		}
	}

	if len(values) == 0 {
		return nil
	}

	return values
}

var operandConditions = []string{
	"size(size(a)) = :v", "size(size(a)) = :x", "size(a) = :x AND size(size(a)) = :v", "contains(size(a), :v)",
	"begins_with(size(a), :v)", "contains(a, size(b))", "begins_with(a, size(b))", "attribute_type(size(a), :v)",
	"attribute_type(a, size(b))", "attribute_type(a, :w)", "attribute_type(a, :l)", "begins_with(a, :w)",
	"begins_with(:w, :v)", "contains(a, :l)", "contains(:w, :v)", "size(:t)", "size(:w) = :w", "size(:v) = :w",
	"size(:l) = :w", "size(:m) = :w", "size(:ss) = :w", "size(:t) = :x", "size(#n) = :w", "size(size(size(a))) = :w",
	"size(a) = size(size(a))", "size(size(a)) BETWEEN :w AND :w", "a IN (size(size(a)))", "attribute_not_exists(size(a))",
	"attribute_exists(:v)", "attribute_exists(:x)", "attribute_exists(a = :v)", "attribute_exists(a + :w)",
	"attribute_exists((a))", "attribute_exists(a.b)", "attribute_exists(a[0])", "attribute_exists(#n)",
	"attribute_exists(if_not_exists(a, :v))", "attribute_exists(contains(a, :v))",
	"attribute_type(size(a), :v) AND b = :x", "size(size(a), b) = :v", "attribute_exists(size(a, b))",
	"attribute_exists(size(a, b)) AND b = :x", "attribute_exists() AND b = :x", "a = :x AND attribute_exists(a, b)",
	"size(a) = :v AND size(size(a)) = :v", ":v = :w", "a = :v AND :v = :w", ":v BETWEEN :w AND :w",
	":v IN (:w)", "a BETWEEN :v AND :w", "a IN (:v, :w)", "size(a) = :v", "size(a) < :v", "size(a) BETWEEN :v AND :w",
	"size(a) IN (:v)", "size(a) = :l", "size(size(a, b, c), d) = :v", "size(size(a, b), c, d) = :v",
	"attribute_exists(size(a), b)", "begins_with(size(a), :x)", "begins_with(:x, size(a))", "begins_with(size(a))",
	"begins_with(size(a), b, c)", "size(size(:x)) = :v", ":x = size(size(a))", "begins_with(a, size(b)) AND a = :x",
	"attribute_exists(size(:x))", "attribute_exists(size(a), :x)", "attribute_exists(:x, size(a))",
	"attribute_exists(size(a, b), :x)", "begins_with(size(a, b), size(c))", "begins_with(size(a), size(c, d))",
	"begins_with(size(c, d), size(a))", "contains(a, size(b, c))", "size(a) = :v AND #m = :v AND b = :x",
	"a.#m = :v AND size(size(a)) = :v", "a = = :v AND attribute_exists(size(a))",
	"attribute_exists(foo(a)) AND size(size(a)) = :v", "size(size(a)) AND size(a, b)",
	"size(size(a)) = :v AND size(a, b) = :v AND foo(a)", "attribute_exists(attribute_exists(a))",
	"a BETWEEN size(size(a)) AND :w", "a BETWEEN :x AND size(size(a))", "a IN (:x, size(size(a)))",
	"a IN (size(size(a)), :x)", "attribute_exists(:x, b)", "size(:x, b) = :v", "attribute_exists(b, :x)",
	"attribute_exists(size(size(a)))", "attribute_exists(size(a, b, c))", "size(a, b, c) = size(a)",
	"attribute_exists(a, size(size(a)))", "attribute_exists(size(size(a)), b)", "size(attribute_exists(a, b), c) = :v",
	"contains(a, :x, b) AND size(a, b) = :v", "contains(a, b, c) AND size(a, b) = :v",
	"a = :v AND begins_with(size(a), :v)", "begins_with(size(a), size(b)) AND foo(a)", "attribute_type(size(a), :w)",
	"attribute_type(:x, :w)", "attribute_type(a, :x)", "attribute_type(a, :v, b)", "attribute_type(a, :t)",
	"attribute_type(a, :ss)", "attribute_type(a, size(a))", "begins_with(a, :l)", "begins_with(a, :t)",
	"begins_with(a, b)", "begins_with(:l, :v)", "begins_with(:v, :v)", "begins_with(:ss, :v)", "begins_with(:v, :ss)",
	"contains(:l, :v)", "contains(:ss, :v)", "contains(a, :t)", "contains(a, :m)", "a = :v AND begins_with(a, :w)",
	"begins_with(a, :w) AND a = :x", "a = :x AND begins_with(a, :w)", "begins_with(a, :w) AND size(a, b) = :v",
	"begins_with(a, :w) AND foo(a)", "begins_with(a, :w) AND begins_with(size(a), :v)", ":v < :w AND size(a, b) = :v",
	"a BETWEEN :v AND :w AND b = :x", "b = :x AND a BETWEEN :v AND :w", "a BETWEEN :w AND :v", "a BETWEEN :v AND :l",
	"a BETWEEN :l AND :l", "a BETWEEN :m AND :m", "a BETWEEN :t AND :t", "a BETWEEN :ss AND :ss",
	"a BETWEEN :w AND size(a)", "a BETWEEN :v AND size(a)", "a BETWEEN size(a) AND :v",
	"a BETWEEN :v AND :w AND begins_with(size(a), :v)", "a < :l", "a < :m", "a < :t", "a < :ss", "a > :l", ":l > :l",
	":l = :v", ":m < :m", ":t < :t", ":ss < :ss", "a IN (:v, :l)", "a IN (:ss)", "a = :ss AND b = :x",
	"attribute_type(:v, :v)", "attribute_type(:w, :v)", "attribute_exists(:v) AND b = :x", "contains(:x, :v)",
	"contains(size(b), :v)", "contains(:w, :w)", "begins_with(:b, :b)", "begins_with(:v, :b)", "begins_with(:b, :v)",
	"begins_with(a, :b)", "begins_with(:ss, :w)", "begins_with(:w, :ss)", "begins_with(:l, :w)", "attribute_type(a, :b)",
	"attribute_type(a, :nl)", "attribute_type(a, :m)", "attribute_type(a, :n1)", "attribute_type(a, :v) AND foo(a)",
	"attribute_type(a, :v) AND b = :x", "attribute_type(a, :w) AND b = :x", ":b < :b", "a < :b", "size(a) < :l",
	"size(a) <> :l", "size(a) = :nl", "a < :nl", "a <= :t", "a BETWEEN :v AND :v", "a BETWEEN :b AND :b",
	"a BETWEEN :n1 AND :n2", "a BETWEEN :nl AND :nl", "a BETWEEN :l AND :w", "a BETWEEN :w AND :l",
	"a BETWEEN :nl AND :w", ":l BETWEEN :w AND :w", "a BETWEEN :w AND :x", "a BETWEEN :x AND :l", "a BETWEEN :l AND :x",
	"size(:ss) = :ss AND a < :l", "a = :v AND size(:nl) = :w", "a BETWEEN :v AND :b", "a BETWEEN :b AND :v",
	"a BETWEEN :b AND :w", "a BETWEEN :w AND :b", "a BETWEEN :n1 AND :w", "a BETWEEN :w AND :n1", ":v BETWEEN :v AND :w",
	":w BETWEEN :v AND :w", "a BETWEEN :v AND :x", "a BETWEEN :x AND :w", "a BETWEEN :w AND :v AND b = :x",
	"b = :x AND a BETWEEN :w AND :v", "a BETWEEN :w AND :v AND size(a, b) = :v", "a BETWEEN :w AND :v AND foo(a)",
	"a BETWEEN :nl AND :v", "a BETWEEN :v AND :nl", "a BETWEEN :l AND :v", "size(size(a)) = :v AND size(a) = :x",
	"size(size(a)) = :v AND attribute_exists(size(a))", "size(size(a)) = :v AND #m = :v",
	"size(size(a)) = :v AND a.#m = :v", "attribute_exists(size(a)) AND size(size(a)) = :v",
	"attribute_exists(size(a)) AND b = :x", "attribute_exists(size(a)) AND size(a, b) = :v",
	"attribute_exists(size(a)) AND a = = :v", "b = :x AND attribute_exists(size(a))", "b = :x AND attribute_exists(a, b)",
	"b = :x AND #m = :v", "b = :x AND attribute_type(a, :w)", "size(a, b) = :v AND attribute_exists(size(a))",
	"size(a, b) = :v AND contains(a, b, c)", "size(a, b) = :v AND begins_with(a, :w)", "size(a, b) = :v AND foo(a) = :v",
	"attribute_exists(a, b) AND b = :x", "attribute_exists(a, b) AND foo(a)", "attribute_exists(a, b) AND foo(a) = :v",
	"attribute_exists(a, b) AND size(a)", "begins_with(size(a), :v) AND :x = a", "begins_with(size(a), :v) AND a = :v",
	"begins_with(size(a), :v) AND begins_with(a, :w)", "begins_with(size(a), :v) AND foo(a) = :v",
	"#m = :v AND size(size(a)) = :v", "#m = :v AND foo(a) = :v", "#m = :v AND size(a)", "#m = :v AND name = :v",
	"foo(a) = :v AND size(a)", "foo(a) = :v AND name = :v", "foo(a) = :v AND a[2147483648] = :v",
	"foo(a) = :v AND b = :x", "size(a) AND foo(a) = :v", "size(a) AND name = :v", "size(a) AND a[2147483648] = :v",
	"size(a) AND b = :x", "name = :v AND foo(a) = :v", "name = :v AND size(a)", "name = :v AND a[2147483648] = :v",
	"name = :v AND b = :x", "a[2147483648] = :v AND foo(a) = :v", "a[2147483648] = :v AND size(a)",
	"a[2147483648] = :v AND name = :v", "a[2147483648] = :v AND b = :x",
}

var operandUpdates = []string{
	"SET a = :v + :x", "SET a = :x + :v", "SET a = :w + :v", "SET a = :v + :w", "SET a = :v - :w", "SET a = :t + :v",
	"SET a = :v + :t", "SET a = :v + if_not_exists(a, :x)", "SET a = if_not_exists(a, :x) + :v",
	"SET a = if_not_exists(a, :v) + :w", "SET a = if_not_exists(a, :w) + :w", "SET a = if_not_exists(:v, :w)",
	"SET a = if_not_exists(:w, :w)", "SET a = if_not_exists(a + :w, :w)", "SET a = if_not_exists(b, :v) + :w",
	"SET a = list_append(:v, :l)", "SET a = list_append(:l, :v)", "SET a = list_append(:l, :l)",
	"SET a = list_append(:w, :l)", "SET a = list_append(l, :w)", "SET a = list_append(l, :l, :x)",
	"SET a = list_append(:x, :v)", "SET a = list_append(:v, :x)", "SET a = list_append(if_not_exists(l, :v), :l)",
	"SET a = list_append(if_not_exists(l, :l), :l)", "SET a = if_not_exists(b, :l) + :w",
	"SET a = if_not_exists(b, :w), l = :v", "ADD s :v", "ADD n :v", "ADD zz :v", "ADD s :big", "ADD zz :big", "ADD n :w",
	"ADD ss :v", "ADD ss :ss", "ADD ss :ns", "ADD ss :w", "ADD n :ss", "ADD l :l", "ADD m :m", "ADD zz :t", "ADD zz :nl",
	"ADD zz :b", "ADD zz :bs", "ADD zz :l", "ADD zz :m", "DELETE s :v", "DELETE n :w", "DELETE ss :ss", "DELETE ss :ns",
	"DELETE ss :v", "DELETE zz :v", "DELETE zz :ss", "DELETE zz :ns", "DELETE ss :big", "DELETE zz :big",
	"SET a = :v + :v", "SET a = :w + :w", "SET a = n + :v", "SET a = s + :w", "SET a = :t + :w", "SET a = :l + :l",
	"SET a = :ss + :ss", "SET a = :w - :v", "SET a = :big + :v", "SET a = :w + :w + :v", "SET a = :v + :w + :w",
	"SET a = b + :v", "SET a = :v + b", "SET a = :big", "SET a = :big, b = :big", "SET a = :v + :v || size(b) = :w",
	"SET a = :v + :v || size(size(b)) = :w", "SET a = :v + :v, b = if_not_exists(b)",
	"SET b = if_not_exists(b), a = :v + :v", "SET a = :v + :v, b = if_not_exists(b, :x)",
	"SET b = if_not_exists(b, :x), a = :v + :v", "ADD s :v, b = if_not_exists(b)", "SET b = if_not_exists(b) ADD s :v",
	"ADD s :v SET b = if_not_exists(b)", "ADD s :v SET b = :x", "SET b = :x ADD s :v", "DELETE n :w SET b = :x",
	"SET b = :x DELETE n :w", "ADD s :v, n :w", "ADD n :w, s :v", "ADD s :v DELETE n :w", "DELETE n :w ADD s :v",
	"SET a = :v + :v ADD s :v", "ADD s :v SET a = :v + :v", "SET a = :v + :v ADD zz :ss", "SET a = :w + :w ADD s :v",
	"SET a = foo(:v), a = size(a)", "SET a = foo(:v), name = :v", "SET a = foo(:v), a[2147483648] = :v",
	"SET a = foo(:v), b = :x", "SET a = foo(:v), #m = :v", "SET a = foo(:v), a = if_not_exists(a)",
	"SET a = foo(:v), a = if_not_exists(if_not_exists(a, :v), :v)", "SET a = foo(:v), a = list_append(a, :v) + :w",
	"SET a = size(a), a = foo(:v)", "SET a = size(a), name = :v", "SET a = size(a), a[2147483648] = :v",
	"SET a = size(a), b = :x", "SET a = size(a), #m = :v", "SET a = size(a), a = if_not_exists(a)",
	"SET a = size(a), a = if_not_exists(if_not_exists(a, :v), :v)", "SET a = size(a), a = list_append(a, :v) + :w",
	"SET name = :v, a = foo(:v)", "SET name = :v, a = size(a)", "SET name = :v, a[2147483648] = :v",
	"SET name = :v, b = :x", "SET name = :v, #m = :v", "SET name = :v, a = if_not_exists(a)",
	"SET name = :v, a = if_not_exists(if_not_exists(a, :v), :v)", "SET name = :v, a = list_append(a, :v) + :w",
	"SET a[2147483648] = :v, a = foo(:v)", "SET a[2147483648] = :v, a = size(a)", "SET a[2147483648] = :v, name = :v",
	"SET a[2147483648] = :v, b = :x", "SET a[2147483648] = :v, #m = :v", "SET a[2147483648] = :v, a = if_not_exists(a)",
	"SET a[2147483648] = :v, a = if_not_exists(if_not_exists(a, :v), :v)",
	"SET a[2147483648] = :v, a = list_append(a, :v) + :w", "SET b = :x, a = foo(:v)", "SET b = :x, a = size(a)",
	"SET b = :x, name = :v", "SET b = :x, a[2147483648] = :v", "SET b = :x, #m = :v", "SET b = :x, a = if_not_exists(a)",
	"SET b = :x, a = if_not_exists(if_not_exists(a, :v), :v)", "SET b = :x, a = list_append(a, :v) + :w",
	"SET #m = :v, a = foo(:v)", "SET #m = :v, a = size(a)", "SET #m = :v, name = :v", "SET #m = :v, a[2147483648] = :v",
	"SET #m = :v, b = :x", "SET #m = :v, a = if_not_exists(a)",
	"SET #m = :v, a = if_not_exists(if_not_exists(a, :v), :v)", "SET #m = :v, a = list_append(a, :v) + :w",
	"SET a = if_not_exists(a), a = foo(:v)", "SET a = if_not_exists(a), a = size(a)",
	"SET a = if_not_exists(a), name = :v", "SET a = if_not_exists(a), a[2147483648] = :v",
	"SET a = if_not_exists(a), b = :x", "SET a = if_not_exists(a), #m = :v",
	"SET a = if_not_exists(a), a = list_append(a, :v) + :w",
	"SET a = if_not_exists(if_not_exists(a, :v), :v), a = foo(:v)",
	"SET a = if_not_exists(if_not_exists(a, :v), :v), a = size(a)",
	"SET a = if_not_exists(if_not_exists(a, :v), :v), name = :v",
	"SET a = if_not_exists(if_not_exists(a, :v), :v), a[2147483648] = :v",
	"SET a = if_not_exists(if_not_exists(a, :v), :v), b = :x", "SET a = if_not_exists(if_not_exists(a, :v), :v), #m = :v",
	"SET a = if_not_exists(if_not_exists(a, :v), :v), a = list_append(a, :v) + :w",
	"SET a = list_append(a, :v) + :w, a = foo(:v)", "SET a = list_append(a, :v) + :w, a = size(a)",
	"SET a = list_append(a, :v) + :w, name = :v", "SET a = list_append(a, :v) + :w, a[2147483648] = :v",
	"SET a = list_append(a, :v) + :w, b = :x", "SET a = list_append(a, :v) + :w, #m = :v",
	"SET a = list_append(a, :v) + :w, a = if_not_exists(a)",
	"SET a = list_append(a, :v) + :w, a = if_not_exists(if_not_exists(a, :v), :v)",
	"SET b = :x, c = if_not_exists(c), d = if_not_exists(if_not_exists(d, :v), :v)",
	"SET b = :x, c = if_not_exists(c), e = :y",
	"SET b = :x, d = if_not_exists(if_not_exists(d, :v), :v), c = if_not_exists(c)",
	"SET b = :x, d = if_not_exists(if_not_exists(d, :v), :v), e = :y", "SET b = :x, e = :y, c = if_not_exists(c)",
	"SET b = :x, e = :y, d = if_not_exists(if_not_exists(d, :v), :v)",
	"SET c = if_not_exists(c), b = :x, d = if_not_exists(if_not_exists(d, :v), :v)",
	"SET c = if_not_exists(c), b = :x, e = :y",
	"SET c = if_not_exists(c), d = if_not_exists(if_not_exists(d, :v), :v), b = :x",
	"SET c = if_not_exists(c), d = if_not_exists(if_not_exists(d, :v), :v), e = :y",
	"SET c = if_not_exists(c), e = :y, b = :x",
	"SET c = if_not_exists(c), e = :y, d = if_not_exists(if_not_exists(d, :v), :v)",
	"SET d = if_not_exists(if_not_exists(d, :v), :v), b = :x, c = if_not_exists(c)",
	"SET d = if_not_exists(if_not_exists(d, :v), :v), b = :x, e = :y",
	"SET d = if_not_exists(if_not_exists(d, :v), :v), c = if_not_exists(c), b = :x",
	"SET d = if_not_exists(if_not_exists(d, :v), :v), c = if_not_exists(c), e = :y",
	"SET d = if_not_exists(if_not_exists(d, :v), :v), e = :y, b = :x",
	"SET d = if_not_exists(if_not_exists(d, :v), :v), e = :y, c = if_not_exists(c)",
	"SET e = :y, b = :x, c = if_not_exists(c)", "SET e = :y, b = :x, d = if_not_exists(if_not_exists(d, :v), :v)",
	"SET e = :y, c = if_not_exists(c), b = :x",
	"SET e = :y, c = if_not_exists(c), d = if_not_exists(if_not_exists(d, :v), :v)",
	"SET e = :y, d = if_not_exists(if_not_exists(d, :v), :v), b = :x",
	"SET e = :y, d = if_not_exists(if_not_exists(d, :v), :v), c = if_not_exists(c)", "SET b = :x REMOVE r",
	"REMOVE r SET b = :x", "SET c = if_not_exists(c) ADD n :x", "ADD n :x SET c = if_not_exists(c)", "ADD n :x, m :y",
	"ADD m :y, n :x", "SET c = if_not_exists(c) REMOVE r[x]", "SET b = :x, c = if_not_exists(c) ADD n :y DELETE ss :v",
	"DELETE ss :v ADD n :y SET b = :x, c = if_not_exists(c)", "SET c = if_not_exists(c, :x, :y)",
	"SET c = if_not_exists(c, :x) + :y", "SET c = :y + if_not_exists(c)", "SET c = if_not_exists(c) + :y",
	"SET c = if_not_exists(:y) + :x", "SET c = if_not_exists(if_not_exists(c, :y), :x)", "SET c = list_append(:x)",
	"SET c = list_append(:x, :y)", "SET c = list_append(:y, :x)", "SET c = list_append(if_not_exists(c, :v), :y, :x)",
	"SET c = :x, d = :y", "SET c = :y, d = :x",
}

var operandUpdateConditions = []string{
	"SET a = :v || attribute_exists(g.x) AND size(size(a)) = :w", "SET a = :v + :v || attribute_exists(g.x)",
	"SET a = :v || attribute_exists(g.x) AND size(a, b) = :v", "SET a = :v || attribute_exists(g.x) AND b = :x",
	"SET g.x = :v || attribute_exists(a) AND size(a, b) = :v", "SET a = :v + :v || foo(b)", "SET a = :v + :v || b = :x",
	"SET a = :w + :w || size(size(b)) = :w", "SET a = :w || size(size(b)) = :w", "ADD s :v || size(size(b)) = :w",
	"ADD s :v || foo(b)", "ADD s :v || b = :x", "DELETE n :w || size(size(b)) = :w", "SET a = :big || size(size(b)) = :w",
	"SET a = :big || foo(b)", "SET a = :big, b = :big || size(size(b)) = :w", "ADD s :v, a :big || size(size(b)) = :w",
	"ADD zz :big, a :v || size(size(b)) = :w", "SET a = :v + :v, b = :big || size(b) = :w",
	"SET b = :big, a = :v + :v || size(b) = :w", "SET a = :v + :v || a = :x", "SET b = :x, a = :v + :v",
	"SET a = :v + :v, b = :x",
}

var operandKeyConditions = []string{
	"pk = :v AND size(size(sk)) = :w", "pk = :v AND attribute_exists(size(sk))", "pk = :v AND begins_with(sk, :w)",
	"pk = :v AND begins_with(size(sk), :v)", "pk = :v AND sk BETWEEN :v AND :w", "pk = :v AND sk < :l",
	"pk = :v AND sk = :x AND size(sk, sk) = :w", "pk = :v AND size(sk, sk) = :w AND sk = :x",
	"pk = :v AND sk = :x AND size(size(sk)) = :w", "pk = :v AND size(size(sk)) = :w AND sk = :x",
	"pk = :v AND attribute_type(sk, :w)", "pk = :v AND attribute_type(sk, :v)", "#m = :v AND pk = :x",
	"pk = :x AND #m = :v", "pk = :v AND sk = :b", "pk = :b",
}

// operandTexts is staticTexts without the parts of a text that minidyn takes from real DynamoDB (#473).
func operandTexts(withItem bool, lists [][]string, send func(ctx context.Context, client *dynamodb.Client, text string) error) func(t *testing.T, client *dynamodb.Client) string {
	run := staticTexts(withItem, lists, send)

	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		var out strings.Builder

		for line := range strings.Lines(run(t, client)) {
			quoted, err := strconv.QuotedPrefix(line)
			require.NoError(t, err)

			text, err := strconv.Unquote(quoted)
			require.NoError(t, err)

			out.WriteString(maskRealTexts(text, line))
		}

		return out.String()
	}
}

func TestE2E_OperandChecks(t *testing.T) {
	table, key := fuzzTable, fuzzKey("a", "1")
	optional := func(s string) *string { return &s }
	names := syntaxNames

	conditions := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"PutItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: &table, Item: key, ConditionExpression: optional(text), ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
			})

			return err
		},
		"DeleteItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
			})

			return err
		},
		"UpdateItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional("REMOVE zz"), ConditionExpression: optional(text),
				ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
			})

			return err
		},
		"TransactConditionCheck": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
				},
			}}})

			return err
		},
		"ScanFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName: &table, FilterExpression: optional(text), ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
			})

			return err
		},
		"QueryFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			values := operandValues(text)
			if values == nil {
				values = map[string]dynamodbtypes.AttributeValue{}
			}

			values[":p"] = fzS("a")

			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: optional("pk = :p"), FilterExpression: optional(text),
				ExpressionAttributeValues: values, ExpressionAttributeNames: names(text),
			})

			return err
		},
	}

	for name, send := range conditions {
		for _, withItem := range []bool{false, true} {
			t.Run(name+itemSuffix(withItem), func(t *testing.T) {
				RunE2E(t, operandTexts(withItem, [][]string{operandConditions}, send))
			})
		}
	}

	updates := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"UpdateItem": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
			})

			return err
		},
		"TransactUpdate": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{
					TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
				},
			}}})

			return err
		},
	}

	for name, send := range updates {
		for _, withItem := range []bool{false, true} {
			t.Run(name+itemSuffix(withItem), func(t *testing.T) {
				RunE2E(t, operandTexts(withItem, [][]string{operandUpdates}, send))
			})
		}
	}

	// the update is checked in full before the condition, joined by " || "
	updateAndCondition := func(ctx context.Context, client *dynamodb.Client, text string) error {
		update, condition, hasCondition := strings.Cut(text, " || ")

		in := &dynamodb.UpdateItemInput{
			TableName: &table, Key: key, UpdateExpression: optional(update),
			ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
		}

		// A text with no " || " has no condition: an empty one is sent as ConditionExpression "" (#336).
		if hasCondition {
			in.ConditionExpression = optional(condition)
		}

		_, err := client.UpdateItem(ctx, in)

		return err
	}

	for _, withItem := range []bool{false, true} {
		t.Run("UpdateItemUpdateThenCondition"+itemSuffix(withItem), func(t *testing.T) {
			RunE2E(t, operandTexts(withItem, [][]string{operandUpdateConditions}, updateAndCondition))
		})
	}

	queryKey := func(ctx context.Context, client *dynamodb.Client, text string) error {
		_, err := client.Query(ctx, &dynamodb.QueryInput{
			TableName: &table, KeyConditionExpression: optional(text), ExpressionAttributeValues: operandValues(text), ExpressionAttributeNames: names(text),
		})

		return err
	}

	for _, withItem := range []bool{false, true} {
		t.Run("QueryKeyCondition"+itemSuffix(withItem), func(t *testing.T) {
			RunE2E(t, operandTexts(withItem, [][]string{operandKeyConditions}, queryKey))
		})
	}
}
