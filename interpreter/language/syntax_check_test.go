package language

import (
	"strings"
	"testing"
)

// Cases are DynamoDB Local's answers (probed with the same texts), as `token`, `near`.
var syntaxErrorCases = []struct {
	kind  SyntaxKind
	input string
	token string
	near  string
}{
	{ConditionSyntax, "a = = :v", "=", "= = :v"},
	{ConditionSyntax, "a =", "<EOF>", "="},
	{ConditionSyntax, "a", "<EOF>", "a"},
	{ConditionSyntax, "attribute_exists", "<EOF>", "attribute_exists"},
	{ConditionSyntax, "attribute_exists(a", "<EOF>", "a"},
	{ConditionSyntax, "attribute_exists(a))", ")", "))"},
	{ConditionSyntax, "a = :v AND", "<EOF>", "AND"},
	{ConditionSyntax, "AND a = :v", "AND", "AND a"},
	{ConditionSyntax, "a = :v AND OR b = :v", "OR", "AND OR b"},
	{ConditionSyntax, "a = :v b", "b", ":v b"},
	{ConditionSyntax, "NOT", "<EOF>", "NOT"},
	{ConditionSyntax, "NOT NOT", "<EOF>", "NOT"},
	{ConditionSyntax, "(a = :v", "<EOF>", ":v"},
	{ConditionSyntax, "a = :v)", ")", ":v)"},
	{ConditionSyntax, "a BETWEEN :v", "<EOF>", ":v"},
	{ConditionSyntax, "a BETWEEN :v AND", "<EOF>", "AND"},
	{ConditionSyntax, "a BETWEEN AND :v", "AND", "BETWEEN AND :v"},
	{ConditionSyntax, "a IN", "<EOF>", "IN"},
	{ConditionSyntax, "a IN (", "<EOF>", "("},
	{ConditionSyntax, "a IN (:v", "<EOF>", ":v"},
	{ConditionSyntax, "a IN ()", ")", "()"},
	{ConditionSyntax, "a IN (:v,)", ")", ",)"},
	{ConditionSyntax, "a IN :v", ":v", "IN :v"},
	{ConditionSyntax, "a <> ", "<EOF>", "<> "},
	{ConditionSyntax, "a ! :v", "!", "a ! :v"},
	{ConditionSyntax, "a == :v", "=", "== :v"},
	{ConditionSyntax, "size(a) = ", "<EOF>", "= "},
	{ConditionSyntax, "size", "<EOF>", "size"},
	{ConditionSyntax, "size(", "<EOF>", "("},
	{ConditionSyntax, "a.b. = :v", "=", ". = :v"},
	{ConditionSyntax, "a[ = :v", "=", "[ = :v"},
	{ConditionSyntax, "a[x] = :v", "x", "[x]"},
	{ConditionSyntax, "a[1 = :v", "=", "1 = :v"},
	{ConditionSyntax, "#a = :v b", "b", ":v b"},
	{ConditionSyntax, "contains(a,)", ")", ",)"},
	{ConditionSyntax, "contains(,a)", ",", "(,a"},
	{ConditionSyntax, "contains(a b)", "b", "a b)"},
	{ConditionSyntax, "begins_with(a,:v", "<EOF>", ":v"},
	{ConditionSyntax, "a = :v ,", ",", ":v ,"},
	{ConditionSyntax, "a = :v;", ";", ":v;"},
	{ConditionSyntax, "attribute_exists a", "a", "attribute_exists a"},
	{ConditionSyntax, "a = (:v", "<EOF>", ":v"},
	{ConditionSyntax, "a ='x", "'", "='x"},
	{ConditionSyntax, "(a) = :v AND", "<EOF>", "AND"},
	{ConditionSyntax, "(a = :v) = :v", "=", ") = :v"},
	{ConditionSyntax, "a = :v = :v", "=", ":v = :v"},
	{ConditionSyntax, "a < :v < :v", "<", ":v < :v"},
	{ConditionSyntax, "a + :v = :v", "+", "a + :v"},
	{ConditionSyntax, "a = :v + :v", "+", ":v + :v"},
	{ConditionSyntax, "a BETWEEN :v AND :v AND", "<EOF>", "AND"},
	{ConditionSyntax, "a BETWEEN :v AND :v b", "b", ":v b"},
	{ConditionSyntax, "contains(a, :v) AND", "<EOF>", "AND"},
	{ConditionSyntax, "contains(a, :v) b", "b", ") b"},
	{ConditionSyntax, "attribute_exists()", ")", "()"},
	{ConditionSyntax, "a = :v AND (", "<EOF>", "("},
	{ConditionSyntax, "a = :v AND )", ")", "AND )"},
	{ConditionSyntax, "()", ")", "()"},
	{ConditionSyntax, "(", "<EOF>", "("},
	{ConditionSyntax, ")", ")", ")"},
	{ConditionSyntax, "a = :v OR", "<EOF>", "OR"},
	{ConditionSyntax, "a = :v NOT", "NOT", ":v NOT"},
	{ConditionSyntax, "a NOT = :v", "NOT", "a NOT ="},
	{ConditionSyntax, "a = NOT :v", "NOT", "= NOT :v"},
	{ConditionSyntax, "a NOT IN (:v)", "NOT", "a NOT IN"},
	{ConditionSyntax, "a IN (:v) b", "b", ") b"},
	{ConditionSyntax, "a IN (:v,:v", "<EOF>", ":v"},
	{ConditionSyntax, "a = :v AND NOT", "<EOF>", "NOT"},
	{ConditionSyntax, "a = :v AND (NOT)", ")", "NOT)"},
	{ConditionSyntax, ",", ",", ","},
	{ConditionSyntax, "a , b", ",", "a , b"},
	{ConditionSyntax, "a = :v, b = :v", ",", ":v, b"},
	{ConditionSyntax, "= :v", "=", "= :v"},
	{ConditionSyntax, ":v", "<EOF>", ":v"},
	{ConditionSyntax, "1 = 1", "1", "1 ="},
	{ConditionSyntax, "a = 1", "1", "= 1"},
	{ConditionSyntax, "NOT (a)", "<EOF>", ")"},
	{ConditionSyntax, "(a) AND (b = :v)", "AND", ") AND ("},
	{ConditionSyntax, "attribute_exists(a) AND (a)", "<EOF>", ")"},
	{ConditionSyntax, "a IN (:v = :v)", "=", ":v = :v"},
	{ConditionSyntax, "a BETWEEN :v AND (:v = :v)", "=", ":v = :v"},
	{ConditionSyntax, "size(a = :v) = :v", "=", "a = :v"},
	{ConditionSyntax, "contains(a = :v, :v)", "=", "a = :v"},
	{ConditionSyntax, "(a = :v) b", "b", ") b"},
	{ConditionSyntax, "(a = :v))", ")", "))"},
	{ConditionSyntax, "NOT (a = :v) b", "b", ") b"},
	{ConditionSyntax, "1a = :v", "1", "1a"},
	{ConditionSyntax, "_a = :v", "_", "_a"},
	{ConditionSyntax, "a-b = :v", "-", "a-b"},
	{ConditionSyntax, "a.AND = :v", "AND", ".AND ="},
	{ConditionSyntax, "AND.a = :v", "AND", "AND."},
	{ConditionSyntax, "a AND = :v", "AND", "a AND ="},
	{ConditionSyntax, "a = AND", "AND", "= AND"},
	{ConditionSyntax, "a = IN", "IN", "= IN"},
	{ConditionSyntax, "a.in = :v", "in", ".in ="},
	{ConditionSyntax, "a >  = :v", "=", ">  = :v"},
	{ConditionSyntax, "a < > :v", ">", "< > :v"},
	{ConditionSyntax, "a ><  :v", "<", "><  :v"},
	{ConditionSyntax, "a =< :v", "<", "=< :v"},
	{ConditionSyntax, "a => :v", ">", "=> :v"},
	{ConditionSyntax, "a!= :v", "!", "a!="},
	{ConditionSyntax, "a BETWEEN :v :v", ":v", ":v :v"},
	{ConditionSyntax, "a BETWEEN :v OR :v", "OR", ":v OR :v"},
	{ConditionSyntax, "a BETWEEN :v, :v", ",", ":v, :v"},
	{ConditionSyntax, "a = $x", "$", "= $x"},
	{ConditionSyntax, "a = :", ":", "= :"},
	{ConditionSyntax, "a = #", "#", "= #"},
	{ConditionSyntax, "a = ::v", ":", "= ::v"},
	{ConditionSyntax, "a = :v:w", ":w", ":v:w"},
	{ConditionSyntax, "a:b = :v", ":b", "a:b ="},
	{ConditionSyntax, "a#b = :v", "#b", "a#b ="},
	{ConditionSyntax, "é = :v", "é", "é ="},
	{ConditionSyntax, "12ab = a", "12", "12ab"},
	{ConditionSyntax, "a = 0x1", "0", "= 0x1"},
	{ConditionSyntax, "a = 01", "0", "= 01"},
	{ConditionSyntax, "a = 007", "0", "= 00"},
	{ConditionSyntax, "a = 0.5", "0", "= 0."},
	{ConditionSyntax, "a = 1_2", "1", "= 1_"},
	{ConditionSyntax, "a = -1", "-", "= -1"},
	{ConditionSyntax, "  = x", "=", "  = x"},
	{ConditionSyntax, "  FOO a", "a", "FOO a"},
	{ConditionSyntax, "  a = = :v", "=", "= = :v"},
	{ConditionSyntax, " ", "<EOF>", " "},
	{ConditionSyntax, " a  ", "<EOF>", "a  "},
	{ConditionSyntax, "a[01] = :v", "1", "01]"},
	{ConditionSyntax, "a[007] = :v", "0", "007"},
	{ConditionSyntax, "a[:i] = :v", ":i", "[:i]"},
	{ConditionSyntax, "a[-1] = :v", "-", "[-1"},
	{ConditionSyntax, "a[ x ] = :v", "x", "[ x ]"},
	{ConditionSyntax, "a[0 1] = :v", "1", "0 1]"},
	{ConditionSyntax, "a = :v b   ", "b", ":v b   "},
	{ConditionSyntax, "a = :v AND b = = ", "=", "= = "},
	{UpdateSyntax, "SET", "<EOF>", "SET"},
	{UpdateSyntax, "SET n = =", "=", "= ="},
	{UpdateSyntax, "SET a = :v,", "<EOF>", ","},
	{UpdateSyntax, "SET a", "<EOF>", "a"},
	{UpdateSyntax, "SET a = ", "<EOF>", "= "},
	{UpdateSyntax, "REMOVE", "<EOF>", "REMOVE"},
	{UpdateSyntax, "SET a = :v b = :v", "b", ":v b ="},
	{UpdateSyntax, "SET a = (:v", "<EOF>", ":v"},
	{UpdateSyntax, "SET a.b. = :v", "=", ". = :v"},
	{UpdateSyntax, "FOO a", "FOO", "FOO a"},
	{UpdateSyntax, "SET a = :v)", ")", ":v)"},
	{UpdateSyntax, "SET a = :v, = x", "=", ", = x"},
	{UpdateSyntax, "SET a = $", "$", "= $"},
	{UpdateSyntax, "SET a = a b c d e f", "b", "a b c"},
	{UpdateSyntax, "SET a = :v + ", "<EOF>", "+ "},
	{UpdateSyntax, "SET a = :v ,", "<EOF>", ","},
	{UpdateSyntax, "SET a = :v , ,", ",", ", ,"},
	{UpdateSyntax, "SET a = :v,b", "<EOF>", "b"},
	{UpdateSyntax, "ADD", "<EOF>", "ADD"},
	{UpdateSyntax, "DELETE", "<EOF>", "DELETE"},
	{UpdateSyntax, "REMOVE a,", "<EOF>", ","},
	{UpdateSyntax, "REMOVE a b", "b", "a b"},
	{UpdateSyntax, "REMOVE a = :v", "=", "a = :v"},
	{UpdateSyntax, "SET a = if_not_exists(a,", "<EOF>", ","},
	{UpdateSyntax, "SET a = if_not_exists(a,:v", "<EOF>", ":v"},
	{UpdateSyntax, "SET a = if_not_exists(,:v)", ",", "(,:v"},
	{UpdateSyntax, "SET a = list_append(:v :v)", ":v", ":v :v)"},
	{UpdateSyntax, "SET a = :v - - :v", "-", "- - :v"},
	{UpdateSyntax, "ADD a :v b", "b", ":v b"},
	{UpdateSyntax, "DELETE a :v :v", ":v", ":v :v"},
	{UpdateSyntax, "SET a = :v REMOVE", "<EOF>", "REMOVE"},
	{UpdateSyntax, "SET a = :v + :v + :v", "+", ":v + :v"},
	{UpdateSyntax, "SET a = -:v", "-", "= -:v"},
	{UpdateSyntax, "SET (a) = :v", "(", "SET (a"},
	{UpdateSyntax, "SET a + :v = :v", "+", "a + :v"},
	{UpdateSyntax, "SET a = if_not_exists(b, :v + :v)", "+", ":v + :v"},
	{UpdateSyntax, "SET a = :v SET", "<EOF>", "SET"},
	{UpdateSyntax, "SET a = :v SET b", "<EOF>", "b"},
	{UpdateSyntax, "SET a = :v SET b = ", "<EOF>", "= "},
	{UpdateSyntax, "SET a = :v SET b = :v SET", "<EOF>", "SET"},
	{UpdateSyntax, "REMOVE a REMOVE", "<EOF>", "REMOVE"},
	{UpdateSyntax, "ADD a", "<EOF>", "a"},
	{UpdateSyntax, "ADD a, b", ",", "a, b"},
	{UpdateSyntax, "ADD a = :v", "=", "a = :v"},
	{UpdateSyntax, "ADD a :v + :v", "+", ":v + :v"},
	{UpdateSyntax, "ADD a (:v)", "(", "a (:v"},
	{UpdateSyntax, "ADD a size(b)", "size", "a size("},
	{UpdateSyntax, "DELETE a", "<EOF>", "a"},
	{UpdateSyntax, "DELETE a :v, ", "<EOF>", ", "},
	{UpdateSyntax, "SET a = :v ADD", "<EOF>", "ADD"},
	{UpdateSyntax, "SET a = :v, REMOVE b", "REMOVE", ", REMOVE b"},
	{UpdateSyntax, "SET a = :v REMOVE b, ", "<EOF>", ", "},
	{UpdateSyntax, "SET a = :v ,, b = :v", ",", ",, b"},
	{UpdateSyntax, "SET a = b = :v", "=", "b = :v"},
	{UpdateSyntax, "SET a = :v < :v", "<", ":v < :v"},
	{UpdateSyntax, "SET a = :v AND b", "AND", ":v AND b"},
	{UpdateSyntax, "SET a b = :v", "b", "a b ="},
	{UpdateSyntax, "SET a, b = :v", ",", "a, b"},
	{UpdateSyntax, ", SET a = :v", ",", ", SET"},
	{UpdateSyntax, "a = :v", "a", "a ="},
	{UpdateSyntax, ":v", ":v", ":v"},
	{UpdateSyntax, "SET :v = :v", ":v", "SET :v ="},
	{UpdateSyntax, "SET 1 = :v", "1", "SET 1 ="},
	{UpdateSyntax, "SET a = 1", "1", "= 1"},
	{UpdateSyntax, "SET a = :v, SET b = :v", "SET", ", SET b"},
	{UpdateSyntax, "SET a = :v  b = :v", "b", ":v  b ="},
	{UpdateSyntax, "SET a = foo(", "<EOF>", "("},
	{UpdateSyntax, "SET a = foo(:v", "<EOF>", ":v"},
	{UpdateSyntax, "SET a = foo()", ")", "()"},
	{UpdateSyntax, "SET a = foo(:v,)", ")", ",)"},
	{UpdateSyntax, "SET a = foo(,)", ",", "(,)"},
	{UpdateSyntax, "SET a = foo(:v) b", "b", ") b"},
	{UpdateSyntax, "SET a.1 = :v", "1", ".1 ="},
	{UpdateSyntax, "SET a.[1] = :v", "[", ".[1"},
	{UpdateSyntax, "SET a[1]b = :v", "b", "]b ="},
	{UpdateSyntax, "SET a[1].[2] = :v", "[", ".[2"},
	{UpdateSyntax, "SET a = :v.b", ".", ":v.b"},
	{UpdateSyntax, "SET a = :v[1]", "[", ":v[1"},
	{UpdateSyntax, "ADD a b", "b", "a b"},
	{UpdateSyntax, "ADD a #n", "#n", "a #n"},
	{UpdateSyntax, "ADD a b.c", "b", "a b."},
	{UpdateSyntax, "SET a = (:v +", "<EOF>", "+"},
	{UpdateSyntax, "SET a = ()", ")", "()"},
	{UpdateSyntax, "SET a = (:v)) ", ")", ")) "},
	{UpdateSyntax, "SET a = if_not_exists(b,(:v + :v))", "+", ":v + :v"},
	{UpdateSyntax, "set a = = x", "=", "= = x"},
	{UpdateSyntax, "SET SET = :v", "SET", "SET SET ="},
	{UpdateSyntax, "   ", "<EOF>", "   "},
	{ProjectionSyntax, "a,", "<EOF>", ","},
	{ProjectionSyntax, ",a", ",", ",a"},
	{ProjectionSyntax, "a b", "b", "a b"},
	{ProjectionSyntax, "a.", "<EOF>", "."},
	{ProjectionSyntax, "a..b", ".", "..b"},
	{ProjectionSyntax, "(a)", "(", "(a"},
	{ProjectionSyntax, "a[", "<EOF>", "["},
	{ProjectionSyntax, "a[1", "<EOF>", "1"},
	{ProjectionSyntax, "a[x]", "x", "[x]"},
	{ProjectionSyntax, "a[1]]", "]", "]]"},
	{ProjectionSyntax, "#", "#", "#"},
	{ProjectionSyntax, ":v", ":v", ":v"},
	{ProjectionSyntax, "a = b", "=", "a = b"},
	{ProjectionSyntax, "a,,b", ",", ",,b"},
	{ProjectionSyntax, "a.b c", "c", "b c"},
	{ProjectionSyntax, "#n.", "<EOF>", "."},
	{ProjectionSyntax, "a[1].", "<EOF>", "."},
	{ProjectionSyntax, "size(a)", "(", "size(a"},
	{ProjectionSyntax, "a +", "+", "a +"},
	{ProjectionSyntax, "a ,  ", "<EOF>", ",  "},
	{ProjectionSyntax, "a[01]", "1", "01]"},
	{UpdateSyntax, "SET a = :v - (b - :w)", "-", "b - :w"},
	{UpdateSyntax, "SET a = :v - (b + :w)", "+", "b + :w"},
	{UpdateSyntax, "SET a = :v + (b + :w)", "+", "b + :w"},
	{UpdateSyntax, "SET a = (b + :v) + :w", "+", ") + :w"},
	{UpdateSyntax, "SET a = (b + :v) - :w", "-", ") - :w"},
	{UpdateSyntax, "SET a = (b + :v) + (a + :w)", "+", ") + ("},
	{UpdateSyntax, "SET a = ((b + :v) + :w)", "+", ") + :w"},
	{UpdateSyntax, "SET a = ((b + :v) + (a + :w))", "+", ") + ("},
	{UpdateSyntax, "SET a = (b + (a + :v))", "+", "a + :v"},
	{UpdateSyntax, "SET a = (b + :v + :w)", "+", ":v + :w"},
	{UpdateSyntax, "SET a = (b", "<EOF>", "b"},
	{ConditionSyntax, "a\t= = :v", "=", "= = :v"},
	{ConditionSyntax, "a\n= = :v", "=", "= = :v"},
	{ConditionSyntax, "a = :v\t b", "b", ":v\t b"},
	{ConditionSyntax, "a = :v\"", "\"", ":v\""},
	{ConditionSyntax, "a = = \"x\"", "=", "= = \""},
	{ProjectionSyntax, "\t", "<EOF>", "\t"},
	{ProjectionSyntax, "a[007]", "0", "007"},
	{ProjectionSyntax, "a[0 1]", "1", "0 1]"},
	{ProjectionSyntax, "a[ x ]", "x", "[ x ]"},
	{ProjectionSyntax, "a[-1]", "-", "[-1"},
	{ProjectionSyntax, "a[]", "]", "[]"},
	{ProjectionSyntax, "a[ ", "<EOF>", "[ "},
}

var validSyntaxCases = []struct {
	kind  SyntaxKind
	input string
}{
	{ConditionSyntax, "(a) = :v"},
	{ConditionSyntax, "a = (:v)"},
	{ConditionSyntax, "NOT (a = :v)"},
	{ConditionSyntax, "NOT a = :v"},
	{ConditionSyntax, "NOT attribute_exists(a)"},
	{ConditionSyntax, "a = :v AND b = :v OR c = :v"},
	{ConditionSyntax, "(a = :v AND (b = :v))"},
	{ConditionSyntax, "((a = :v) AND (b = :v))"},
	{ConditionSyntax, "a IN (:v, :v)"},
	{ConditionSyntax, "a IN (:v, (:v))"},
	{ConditionSyntax, "a IN (size(a))"},
	{ConditionSyntax, "a BETWEEN :v AND :v AND b = :v"},
	{ConditionSyntax, "a BETWEEN (:v) AND :v"},
	{ConditionSyntax, "size(a) = :v"},
	{ConditionSyntax, "size(size(a)) = :v"},
	{ConditionSyntax, "attribute_exists(a, b)"},
	{ConditionSyntax, "attribute_exists(size(a))"},
	{ConditionSyntax, "contains(a, :v)"},
	{ConditionSyntax, "contains(a, :v) = :v"},
	{ConditionSyntax, "a = size(b)"},
	{ConditionSyntax, "a = foo(b)"},
	{ConditionSyntax, "foo(a)"},
	{ConditionSyntax, "size(a)"},
	{ConditionSyntax, "a.b[1].c = :v"},
	{ConditionSyntax, "a.#n = :v"},
	{ConditionSyntax, "a[1][2] = :v"},
	{ConditionSyntax, "a. b = :v"},
	{ConditionSyntax, "a .b = :v"},
	{ConditionSyntax, "a [1] = :v"},
	{ConditionSyntax, "a IN ((:v))"},
	{ConditionSyntax, "size((a)) = :v"},
	{ConditionSyntax, "contains((a), :v)"},
	{ConditionSyntax, "(contains(a, :v)) = :v"},
	{ConditionSyntax, "(size(a)) = :v"},
	{ConditionSyntax, "NOT size(a)"},
	{ConditionSyntax, "a1 = :v"},
	{ConditionSyntax, "a_b = :v"},
	{ConditionSyntax, "a__ = :v"},
	{ConditionSyntax, ":_x = :v"},
	{ConditionSyntax, "a = :1"},
	{ConditionSyntax, "a = #1"},
	{ConditionSyntax, "a = #_"},
	{ConditionSyntax, "a = :v AND a.b.c.d[3][4].e <> :v"},
	{ConditionSyntax, "a >= :v"},
	{ConditionSyntax, "a BETWEEN a.b AND :v"},
	{ConditionSyntax, "a BETWEEN size(b) AND :v"},
	{ConditionSyntax, ":v = a"},
	{ConditionSyntax, ":v = :v"},
	{ConditionSyntax, "(a) = (b)"},
	{ConditionSyntax, "((a) = :v)"},
	{ConditionSyntax, "a = (:v)"},
	{ConditionSyntax, "name = :v"},
	{ConditionSyntax, "a = a"},
	{UpdateSyntax, "SET a = (:v)"},
	{UpdateSyntax, "SET a = ((:v) + :v)"},
	{UpdateSyntax, "SET a = (:v + :v)"},
	{UpdateSyntax, "SET a = (:v) + :v"},
	{UpdateSyntax, "SET a = :v + (:v)"},
	{UpdateSyntax, "SET a = b.c"},
	{UpdateSyntax, "SET a = b[1]"},
	{UpdateSyntax, "SET a.b[1].c = :v"},
	{UpdateSyntax, "SET a[1] = :v"},
	{UpdateSyntax, "SET a = size(b)"},
	{UpdateSyntax, "SET a = if_not_exists(b, :v) + :v"},
	{UpdateSyntax, "SET a = if_not_exists(b, (:v))"},
	{UpdateSyntax, "SET a = if_not_exists(b, if_not_exists(c, :v))"},
	{UpdateSyntax, "SET a = list_append(b, :v), c = :v"},
	{UpdateSyntax, "SET a = :v REMOVE b SET c = :v"},
	{UpdateSyntax, "REMOVE a SET b = :v ADD c :v DELETE d :v"},
	{UpdateSyntax, "REMOVE a, b.c, d[1]"},
	{UpdateSyntax, "REMOVE a REMOVE b"},
	{UpdateSyntax, "ADD a :v"},
	{UpdateSyntax, "ADD a :v, b :v"},
	{UpdateSyntax, "SET #n = :v"},
	{UpdateSyntax, "SET a = foo"},
	{UpdateSyntax, "SET a = foo(b) + :v"},
	{UpdateSyntax, "SET a = :v, b = :v"},
	{UpdateSyntax, "SET a = (b)"},
	{UpdateSyntax, "SET a = (b + :v)"},
	{UpdateSyntax, "SET a = (b - :v)"},
	{UpdateSyntax, "SET a = (b) + :v"},
	{UpdateSyntax, "SET a = :v + (b)"},
	{UpdateSyntax, "SET a = (if_not_exists(b, :v) + :w)"},
	{UpdateSyntax, "SET a = :v - (if_not_exists(b, :w))"},
	{UpdateSyntax, "SET a\t= :v"},
	{UpdateSyntax, "SET\na = :v\r\nREMOVE b"},
	{ConditionSyntax, "size = :v"},
	{ConditionSyntax, "size(size) > :v"},
	{ConditionSyntax, "a\t=\n:v"},
	{ProjectionSyntax, "size"},
	{UpdateSyntax, "SET a = ((b) + :v)"},
	{UpdateSyntax, "SET a = if_not_exists((b),:v)"},
	{UpdateSyntax, "SET a = :v SET b = :v"},
	{UpdateSyntax, "SET a=:v,b=:v"},
	{UpdateSyntax, "set a = :v"},
	{ProjectionSyntax, "a"},
	{ProjectionSyntax, "a,b"},
	{ProjectionSyntax, "a.b"},
	{ProjectionSyntax, "a[1]"},
	{ProjectionSyntax, "a[0]"},
	{ProjectionSyntax, "a[2147483648]"},
	{ProjectionSyntax, "#n"},
	{ProjectionSyntax, "#n.#m[3].c"},
	{ProjectionSyntax, "a , b"},
	{ProjectionSyntax, "a, b[1].c"},
}

func TestCheckSyntaxReportsTokenAndContext(t *testing.T) {
	for _, tt := range syntaxErrorCases {
		want := `token: "` + tt.token + `", near: "` + tt.near + `"`

		if got := CheckSyntax(tt.kind, tt.input); got != want {
			t.Errorf("CheckSyntax(%d, %q)\n got  %s\n want %s", tt.kind, tt.input, got, want)
		}
	}
}

func TestCheckSyntaxAcceptsWhatDynamoDBParses(t *testing.T) {
	for _, tt := range validSyntaxCases {
		if got := CheckSyntax(tt.kind, tt.input); got != "" {
			t.Errorf("CheckSyntax(%d, %q) = %s, want no syntax error", tt.kind, tt.input, got)
		}
	}
}

// The parser builds the tree of every text the syntax check accepts.
func TestParserAcceptsWhatSyntaxCheckAccepts(t *testing.T) {
	for _, tt := range validSyntaxCases {
		var errs []string

		switch tt.kind {
		case UpdateSyntax:
			p := NewUpdateParser(NewLexer(tt.input))
			p.ParseUpdateExpression()

			errs = p.Errors()
		case ProjectionSyntax:
			p := NewParser(NewLexer(tt.input))
			p.ParseProjectionExpression()

			errs = p.Errors()
		default:
			p := NewParser(NewLexer(tt.input))
			p.ParseConditionalExpression()

			errs = p.Errors()
		}

		// A repeated clause is the parser's to report, not the syntax's.
		if len(errs) != 0 && !strings.HasPrefix(errs[0], "duplicate update clause") {
			t.Errorf("parsing %q (kind %d): %v", tt.input, tt.kind, errs)
		}
	}
}

// DynamoDB Local rejects a parenthesized expression that holds only another parenthesized one, the
// moment it reads the second closing parenthesis (probed with the same texts, #164): before every
// other error of the text that comes after it, and after any syntax error that comes before. A
// function call's and an IN list's parentheses are not groups.
var redundantParenthesesCases = []struct {
	kind  SyntaxKind
	input string
}{
	{ConditionSyntax, "((attribute_exists(n)))"},
	{ConditionSyntax, "((a = :v))"},
	{ConditionSyntax, "((a)) = :v"},
	{ConditionSyntax, "a = ((:v))"},
	{ConditionSyntax, "(((a = :v)))"},
	{ConditionSyntax, "( ( a = :v ) )"},
	{ConditionSyntax, "(a = :v) AND ((b = :v))"},
	{ConditionSyntax, "NOT ((a = :v))"},
	{ConditionSyntax, "((size(a))) = :v"},
	{ConditionSyntax, "a IN (((:v)))"},
	{ConditionSyntax, "a IN ((:v), ((:v)))"},
	{ConditionSyntax, "a BETWEEN ((:v)) AND :v"},
	{ConditionSyntax, "attribute_exists(((a)))"},
	{ConditionSyntax, "size(((a))) = :v"},
	{ConditionSyntax, "(((a = :v AND b = :v)) OR c = :v)"},
	{ConditionSyntax, "((a = :v) AND ((b = :v)))"},
	{ConditionSyntax, "(((a) = :v))"},
	{ConditionSyntax, "((a = :v)) AND a = = :v"},
	{ConditionSyntax, "((a)) = :v $"},
	{ConditionSyntax, "(((a))) = :v"},
	{ConditionSyntax, "(((a)) = :v)"},
	{ConditionSyntax, "a = ((n)) $"},
	{ConditionSyntax, "a = ((n)) AND b = = :v"},
	{ConditionSyntax, "((attribute_exists(n))) $"},
	{ConditionSyntax, "attribute_exists(((n))) $"},
	{ConditionSyntax, "a IN (((:v)) $"},
	{ConditionSyntax, "contains(((a)), :v) $"},
	{ConditionSyntax, "contains(a, ((:v))) $"},
	{UpdateSyntax, "SET a = if_not_exists(((n))) $"},
	{ConditionSyntax, "((a = :v)) AND"},
	{ConditionSyntax, "((a = :v)) $"},
	{ConditionSyntax, "((a = :v))) AND"},
	{ConditionSyntax, "((a = :v)) AND (b"},
	{UpdateSyntax, "SET a = ((n))"},
	{UpdateSyntax, "SET a = :v + ((n))"},
	{UpdateSyntax, "SET a = (((n)))"},
	{UpdateSyntax, "SET a = ((n + :v))"},
	{UpdateSyntax, "SET a = (((n) + :v))"},
	{UpdateSyntax, "SET a = if_not_exists(((n)), :v)"},
	{UpdateSyntax, "SET a = (n) + ((:v))"},
	{UpdateSyntax, "SET a = ((n)), b = = :v"},
	{UpdateSyntax, "SET a = ((n)) b"},
	{UpdateSyntax, "SET a = ((n))) "},
}

// A group that holds a comparison, a sum or two groups is not redundant, nor are the parentheses
// of a call or an IN list around a group.
var parenthesesNotRedundantCases = []struct {
	kind  SyntaxKind
	input string
}{
	{ConditionSyntax, "(a = :v)"},
	{ConditionSyntax, "((a) = :v)"},
	{ConditionSyntax, "((a = :v) AND (b = :v))"},
	{ConditionSyntax, "(a = :v) AND (b = :v)"},
	{ConditionSyntax, "((a = :v) OR b = :v)"},
	{ConditionSyntax, "a IN ((:v))"},
	{ConditionSyntax, "a IN ((:v), :v)"},
	{ConditionSyntax, "size((a)) = :v"},
	{ConditionSyntax, "attribute_exists((a))"},
	{ConditionSyntax, "contains((a), (:v))"},
	{UpdateSyntax, "SET a = (n)"},
	{UpdateSyntax, "SET a = (n + :v)"},
	{UpdateSyntax, "SET a = ((n) + :v)"},
	{UpdateSyntax, "SET a = if_not_exists((n), :v)"},
}

func TestCheckSyntaxRejectsRedundantParentheses(t *testing.T) {
	for _, tt := range redundantParenthesesCases {
		if got := CheckSyntax(tt.kind, tt.input); got != RedundantParentheses {
			t.Errorf("CheckSyntax(%d, %q) = %q, want %q", tt.kind, tt.input, got, RedundantParentheses)
		}
	}

	for _, tt := range parenthesesNotRedundantCases {
		if got := CheckSyntax(tt.kind, tt.input); got != "" {
			t.Errorf("CheckSyntax(%d, %q) = %q, want no error", tt.kind, tt.input, got)
		}
	}
}

// A syntax error that comes before the second closing parenthesis is the one reported.
func TestCheckSyntaxReportsEarlierSyntaxErrorBeforeRedundantParentheses(t *testing.T) {
	for input, want := range map[string]string{
		"a = = :v AND ((b = :v))":    `token: "=", near: "= = :v"`,
		"AND ((a = :v))":             `token: "AND", near: "AND ("`,
		"(a AND ((b = :v))":          `token: "AND", near: "a AND ("`,
		"((a = ))":                   `token: ")", near: "= ))"`,
		"((n)))":                     `token: ")", near: "))"`,
		"((n))":                      `token: "<EOF>", near: ")"`,
		"((n)) AND":                  `token: "AND", near: ") AND"`,
		"((n)) $":                    `token: "$", near: ") $"`,
		"((n)) )":                    `token: ")", near: ") )"`,
		"(((n)))":                    `token: "<EOF>", near: ")"`,
		"((attribute_exists(n)) $":   `token: "$", near: ") $"`,
		"contains(((a)), $":          `token: "$", near: ", $"`,
		"size(((a)) = :v":            `token: "=", near: ") = :v"`,
		"attribute_exists(((n)) AND": `token: "AND", near: ") AND"`,
		"a = ((n = :v))":             `token: "=", near: "n = :v"`,
	} {
		if got := CheckSyntax(ConditionSyntax, input); got != want {
			t.Errorf("CheckSyntax(%q) = %q, want %q", input, got, want)
		}
	}
}
